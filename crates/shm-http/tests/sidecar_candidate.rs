//! TASK-20261229-03（R8W-3）— `FileDreamCandidateStore`（C1–C5）。
//!
//! hermetic：只写 `temp_dir()` 唯一目录，不碰生产 data/。

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::Value;
use shm_http::FileDreamCandidateStore;
use shm_http::dream_candidate::{
    CommunitySummary, DreamCandidateRecord, DreamCandidateStore, MergeOp, PruneOp,
};

static SEQ: AtomicUsize = AtomicUsize::new(0);

fn fresh_dir(name: &str) -> PathBuf {
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "shm_r8w3_cand_{}_{}_{}",
        std::process::id(),
        name,
        n
    ));
    let _ = fs::create_dir_all(&dir);
    dir
}

fn fixture(name: &str) -> String {
    let p = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/sidecar")
        .join(name);
    fs::read_to_string(&p).unwrap_or_else(|e| panic!("read {}: {e}", p.display()))
}

fn golden_record() -> DreamCandidateRecord {
    let mut stats = BTreeMap::new();
    stats.insert("created".to_string(), 1);
    stats.insert("updated".to_string(), 0);
    stats.insert("deleted".to_string(), 0);
    DreamCandidateRecord {
        dream_id: "dream_0_1".to_string(),
        created_at: 1_700_000_000.0,
        trigger_mode: "explicit".to_string(),
        stats,
        community_count: 1,
        prune_count: 1,
        conflict_count: 0,
        community_summaries: vec![CommunitySummary {
            id: "c0".to_string(),
            member_count: 2,
            member_ids: vec!["ep-1".to_string(), "ep-2".to_string()],
            text: None,
        }],
        prune_ops: vec![PruneOp {
            node_id: "ep-1".to_string(),
            reason: "tau_decay".to_string(),
        }],
        merge_ops: vec![],
        applied: false,
        discarded: false,
    }
}

fn simple(id: &str) -> DreamCandidateRecord {
    let mut stats = BTreeMap::new();
    stats.insert("created".to_string(), 0);
    stats.insert("updated".to_string(), 0);
    stats.insert("deleted".to_string(), 0);
    DreamCandidateRecord {
        dream_id: id.to_string(),
        created_at: 100.0,
        trigger_mode: "explicit".to_string(),
        stats,
        community_count: 1,
        prune_count: 0,
        conflict_count: 0,
        community_summaries: vec![],
        prune_ops: vec![],
        merge_ops: vec![],
        applied: false,
        discarded: false,
    }
}

// ═══ C1：save → get 往返字段全等 ═══

#[test]
fn c1_save_get_roundtrip() {
    let dir = fresh_dir("c1");
    let store = FileDreamCandidateStore::new(dir.join("dream_candidates"));
    let mut rec = golden_record();
    rec.merge_ops.push(MergeOp {
        node_id: "ep-9".to_string(),
        target: "ep-8".to_string(),
        reason: "community_merge".to_string(),
    });
    store.save(rec.clone());

    let got = store.get("dream_0_1").expect("get 命中");
    assert_eq!(
        got, rec,
        "save→get 必须字段全等（含 applied/discarded/ops）"
    );
    assert!(!got.applied);
    assert!(!got.discarded);

    let _ = fs::remove_dir_all(&dir);
}

// ═══ C2：save 后磁盘文件内容逐字节 == Python `to_dict` golden ═══

#[test]
fn c2_save_file_bytes_equal_python_golden() {
    let dir = fresh_dir("c2");
    let store = FileDreamCandidateStore::new(dir.join("dream_candidates"));
    store.save(golden_record());

    let written = fs::read_to_string(dir.join("dream_candidates/dream_0_1.json")).unwrap();
    let golden = fixture("candidate_golden.json");
    assert_eq!(
        written, golden,
        "候选文件必须与 Python json.dumps(to_dict, ensure_ascii=False) 逐字节相等"
    );

    // 原子写：不残留 .tmp。
    let leftovers: Vec<String> = fs::read_dir(dir.join("dream_candidates"))
        .unwrap()
        .filter_map(|e| e.ok())
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|n| n.ends_with(".tmp"))
        .collect();
    assert!(leftovers.is_empty(), "不得残留 tmp: {leftovers:?}");

    let _ = fs::remove_dir_all(&dir);
}

// ═══ C3：list 过滤 !applied && !discarded + 文件名倒序 + 截 limit ═══

#[test]
fn c3_list_filters_orders_and_limits() {
    let dir = fresh_dir("c3");
    let store = FileDreamCandidateStore::new(dir.join("dream_candidates"));
    store.save(simple("dream_1_1"));
    store.save(simple("dream_2_1"));
    store.save(simple("dream_3_1"));
    store.save(simple("dream_4_1"));
    store.save(simple("dream_5_1"));
    assert!(store.apply("dream_4_1"));
    assert!(store.discard("dream_5_1"));

    let all: Vec<String> = store.list(10).into_iter().map(|s| s.dream_id).collect();
    assert_eq!(
        all,
        vec!["dream_3_1", "dream_2_1", "dream_1_1"],
        "list 必须只含未处理候选且文件名倒序"
    );

    let limited: Vec<String> = store.list(2).into_iter().map(|s| s.dream_id).collect();
    assert_eq!(limited, vec!["dream_3_1", "dream_2_1"], "list(limit) 截断");

    let _ = fs::remove_dir_all(&dir);
}

// ═══ C4：apply/discard 持久化 + list 不再返回 + 幂等/互斥 ═══

#[test]
fn c4_apply_and_discard_persist() {
    let dir = fresh_dir("c4");
    let cdir = dir.join("dream_candidates");
    let store = FileDreamCandidateStore::new(&cdir);
    store.save(simple("dream_1_1"));
    store.save(simple("dream_2_1"));

    assert!(store.apply("dream_1_1"));
    // 文件持久化 applied=true
    let v: Value =
        serde_json::from_str(&fs::read_to_string(cdir.join("dream_1_1.json")).unwrap()).unwrap();
    assert_eq!(v["applied"], true);
    assert_eq!(v["discarded"], false);
    // list 不再返回
    let ids: Vec<String> = store.list(10).into_iter().map(|s| s.dream_id).collect();
    assert_eq!(ids, vec!["dream_2_1"]);
    // 再次 apply → false（已 applied）；discard 已 applied → 仍 true（Python discard 幂等）
    assert!(!store.apply("dream_1_1"));

    assert!(store.discard("dream_2_1"));
    let v2: Value =
        serde_json::from_str(&fs::read_to_string(cdir.join("dream_2_1.json")).unwrap()).unwrap();
    assert_eq!(v2["discarded"], true);
    assert!(store.list(10).is_empty());
    // discard 幂等（再次 true）；对已 discarded 的 apply → false
    assert!(store.discard("dream_2_1"));
    assert!(!store.apply("dream_2_1"));
    // 不存在 → false
    assert!(!store.apply("nope"));
    assert!(!store.discard("nope"));

    let _ = fs::remove_dir_all(&dir);
}

// ═══ C5：坏 JSON 候选文件 → get None / list 跳过（不 panic）═══

#[test]
fn c5_bad_json_returns_none_without_panic() {
    let dir = fresh_dir("c5");
    let cdir = dir.join("dream_candidates");
    fs::create_dir_all(&cdir).unwrap();
    fs::write(cdir.join("bad_id.json"), "{not json").unwrap();
    fs::write(cdir.join("not_object.json"), "[1,2,3]").unwrap();
    let store = FileDreamCandidateStore::new(&cdir);

    assert!(store.get("bad_id").is_none());
    assert!(store.get("not_object").is_none());
    assert!(store.list(10).is_empty(), "坏文件在 list 中被跳过");
    assert!(!store.apply("bad_id"));
    assert!(!store.discard("bad_id"));

    let _ = fs::remove_dir_all(&dir);
}

// ═══ 容错：缺省字段/Python-only 额外字段可读（D5 单向兼容）═══

#[test]
fn tolerate_missing_and_extra_fields() {
    let dir = fresh_dir("tolerate");
    let cdir = dir.join("dream_candidates");
    fs::create_dir_all(&cdir).unwrap();
    // 仅 dream_id（缺其余字段）+ Python-only 额外字段。
    fs::write(
        cdir.join("dream_7_7.json"),
        r#"{"dream_id": "dream_7_7", "applied_at": 123.0, "compressed_topics": 2, "keywords_extracted": 3, "community_summaries": [{"id": "c0", "member_ids": ["a"], "report": "long report ignored"}]}"#,
    )
    .unwrap();
    let store = FileDreamCandidateStore::new(&cdir);

    let rec = store.get("dream_7_7").expect("缺省字段仍可解析");
    assert_eq!(rec.dream_id, "dream_7_7");
    assert_eq!(rec.trigger_mode, "unknown");
    assert_eq!(rec.created_at, 0.0);
    assert_eq!(rec.community_count, 0);
    assert_eq!(rec.community_summaries.len(), 1);
    assert_eq!(
        rec.community_summaries[0].member_count, 1,
        "缺 member_count 时按 member_ids 长度"
    );
    assert_eq!(rec.community_summaries[0].member_ids, vec!["a".to_string()]);
    assert!(!rec.applied && !rec.discarded);

    let list = store.list(10);
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].dream_id, "dream_7_7");

    let _ = fs::remove_dir_all(&dir);
}
