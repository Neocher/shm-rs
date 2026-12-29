//! R9-12 启动预热单测（T7 / T10）：fail-open（失败/空结果/缺文件/解码失败 → Skipped，不 panic）。
//!
//! hermetic：tmp DB（`fresh_dir` 硬拒绝生产 data/ 路径）+ 只读 `snapshots/vector_corpus.json`；
//! 不 bind 端口、不联网。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use shm_server::warm::{
    self, WarmOutcome, decode_f32le_hex, default_corpus_path, format_outcome,
    load_first_query_vector, warm_vector_search,
};
use shm_store::{NodeLabel, PropValue, Props, Query, Store};
use shm_store_overgraph::{DENSE_DIM, OverGraphStore};

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);
static DB_SERIAL: Mutex<()> = Mutex::new(());

fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

fn fresh_dir(name: &str) -> PathBuf {
    let n = DIR_SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "shm_r9_12_warm_{}_{}_{}",
        std::process::id(),
        name,
        n
    ));
    let comps: Vec<String> = dir
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => s.to_str().map(str::to_string),
            _ => None,
        })
        .collect();
    assert!(
        !comps
            .windows(2)
            .any(|w| w[0] == "data" && w[1] == "shm_overgraph_db"),
        "warm 测试目录必须落在 tmp，不得指向生产 data/"
    );
    std::fs::create_dir_all(&dir).expect("create tmp dir");
    dir
}

fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

/// T10：`snapshots/vector_corpus.json` 的 q0 hex 解码长度 == 512（全有限）。
#[test]
fn t10_snapshot_q0_decodes_to_512() {
    let q = load_first_query_vector(&default_corpus_path()).expect("q0 应可解码");
    assert_eq!(q.len(), 512);
    assert_eq!(q.len(), DENSE_DIM);
    assert!(q.iter().all(|x| x.is_finite()));
    assert!(q.iter().any(|x| *x != 0.0), "q0 不应是全零");
}

/// T7-a：空库（`open`，无 dense 配置；无向量）→ Skipped，不 panic。
#[test]
fn t7_warm_on_empty_plain_db_is_skipped() {
    let _g = db_guard();
    let dir = fresh_dir("empty_plain");
    let store = OverGraphStore::open(&dir).expect("open");
    let outcome = warm_vector_search(&store, &default_corpus_path());
    assert!(
        matches!(outcome, WarmOutcome::Skipped { .. }),
        "空库预热必须 Skipped，得 {outcome:?}"
    );
    assert!(!outcome.is_warmed());
    let line = format_outcome(&outcome, 64);
    assert!(
        line.contains("ef_search=64"),
        "日志必须含 ef_search=：{line}"
    );
    assert!(line.contains("ms"), "日志必须含耗时 ms：{line}");
    drop(store);
    cleanup(&dir);
}

/// T7-b：dense 库但无向量（空结果）→ Skipped（reason 提到 empty）。
#[test]
fn t7_warm_on_dense_db_without_vectors_is_skipped() {
    let _g = db_guard();
    let dir = fresh_dir("dense_no_vectors");
    let store = OverGraphStore::open_dense(&dir).expect("open_dense");
    let outcome = warm_vector_search(&store, &default_corpus_path());
    match &outcome {
        WarmOutcome::Skipped { reason, .. } => {
            assert!(
                reason.contains("empty") || reason.contains("no vectors"),
                "空结果 reason 应说明空：{reason}"
            );
        }
        other => panic!("dense 空库必须 Skipped，得 {other:?}"),
    }
    drop(store);
    cleanup(&dir);
}

/// T7-c：快照缺文件 → Skipped（不 panic、不阻断）。
#[test]
fn t7_warm_missing_snapshot_is_skipped() {
    let _g = db_guard();
    let dir = fresh_dir("missing_snapshot");
    let store = OverGraphStore::open_dense(&dir).expect("open_dense");
    let missing = dir.join("definitely-missing-vector-corpus.json");
    let outcome = warm_vector_search(&store, &missing);
    match &outcome {
        WarmOutcome::Skipped { reason, .. } => {
            assert!(reason.contains("open"), "缺文件 reason 应含 open：{reason}");
        }
        other => panic!("缺快照必须 Skipped，得 {other:?}"),
    }
    drop(store);
    cleanup(&dir);
}

/// T7-d：解码失败 / 维度不符 / 缺 `queries` → Skipped。
#[test]
fn t7_warm_decode_failures_are_skipped() {
    let _g = db_guard();
    let dir = fresh_dir("bad_snapshot");
    let store = OverGraphStore::open_dense(&dir).expect("open_dense");

    // 非 hex
    let bad_hex = dir.join("bad_hex.json");
    std::fs::write(
        &bad_hex,
        "{\"queries\":[{\"qid\":0,\"vector\":\"zzzzzzzz\"}]}",
    )
    .expect("write");
    assert!(matches!(
        warm_vector_search(&store, &bad_hex),
        WarmOutcome::Skipped { .. }
    ));

    // hex 合法但长度不是 8 的倍数
    let odd = dir.join("odd_hex.json");
    std::fs::write(&odd, "{\"queries\":[{\"qid\":0,\"vector\":\"abc\"}]}").expect("write");
    assert!(matches!(
        warm_vector_search(&store, &odd),
        WarmOutcome::Skipped { .. }
    ));

    // 维度不符（8 字节 → 2 个 f32）
    let short = dir.join("short.json");
    std::fs::write(
        &short,
        "{\"queries\":[{\"qid\":0,\"vector\":\"0000803f0000003f\"}]}",
    )
    .expect("write");
    match warm_vector_search(&store, &short) {
        WarmOutcome::Skipped { reason, .. } => {
            assert!(reason.contains("dimension"), "应为维度不符：{reason}");
        }
        other => panic!("短向量必须 Skipped，得 {other:?}"),
    }

    // 缺 queries 字段
    let no_queries = dir.join("no_queries.json");
    std::fs::write(&no_queries, "{\"dim\":512}").expect("write");
    assert!(matches!(
        warm_vector_search(&store, &no_queries),
        WarmOutcome::Skipped { .. }
    ));

    drop(store);
    cleanup(&dir);
}

/// T7-e：有向量 + q0 命中 → Warmed（hits > 0，日志含 ef_search 与 ms）。
#[test]
fn t7_warm_with_vectors_is_warmed() {
    let _g = db_guard();
    let dir = fresh_dir("with_vectors");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");
    let q0 = load_first_query_vector(&default_corpus_path()).expect("q0");
    let mut p = Props::new();
    p.insert("content".to_string(), PropValue::Str("seed".to_string()));
    store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: "vec_warm_seed".to_string(),
            props: p,
            dense_vector: Some(q0),
        })
        .expect("UpsertNode q0");
    store.flush().expect("flush");

    let outcome = warm_vector_search(&store, &default_corpus_path());
    match &outcome {
        WarmOutcome::Warmed { hits, .. } => {
            assert!(*hits >= 1, "应命中至少 1 条，得 {hits}");
            assert!(*hits <= warm::WARM_TOP_K, "hits 不得超 k");
        }
        other => panic!("有向量库预热应成功，得 {other:?}"),
    }
    assert!(outcome.is_warmed());
    let line = format_outcome(&outcome, 96);
    assert!(line.contains("ef_search=96"), "日志含 ef_search：{line}");
    assert!(line.contains("ms"), "日志含 ms：{line}");
    assert!(line.contains("done in"), "Warmed 日志形状：{line}");

    drop(store);
    cleanup(&dir);
}

/// T7-f：日志文本在 Skipped 分支也含 `ef_search=` 与 `ms`。
#[test]
fn t7_log_outcome_contains_ef_search_and_ms_for_skipped() {
    let o = WarmOutcome::Skipped {
        reason: "boom".to_string(),
        ms: 3,
    };
    let line = format_outcome(&o, 32);
    assert!(line.contains("ef_search=32"), "{line}");
    assert!(line.contains("3ms"), "{line}");
    assert!(line.contains("skipped"), "{line}");
}

/// T7-g：hex f32le 解码往返（小端、8 字符一个 f32）。
#[test]
fn decode_f32le_hex_roundtrip() {
    let v = vec![1.0f32, -2.5f32, 0.0f32];
    let hex: String = v
        .iter()
        .flat_map(|x| x.to_le_bytes())
        .map(|b| format!("{b:02x}"))
        .collect();
    let got = decode_f32le_hex(&hex).expect("decode");
    assert_eq!(got, v);
    assert!(decode_f32le_hex("abc").is_err());
    assert!(decode_f32le_hex("zzzzzzzz").is_err());
}
