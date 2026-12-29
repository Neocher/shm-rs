//! TASK-20261229-03（R8W-3）— `evidence_tracker.json` 只读载入器（E1–E4）。
//!
//! hermetic：只写 `temp_dir()` 唯一目录，不碰生产 data/。

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use shm_http::{
    AppContext, Clock, EvidenceFile, EvidenceLoader, EvidenceStats, FixedClock, HttpConfig,
    HttpRequest, TokenInfo, handle, test_context,
};

static SEQ: AtomicUsize = AtomicUsize::new(0);

fn fresh_dir(name: &str) -> PathBuf {
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let dir =
        std::env::temp_dir().join(format!("shm_r8w3_ev_{}_{}_{}", std::process::id(), name, n));
    let _ = fs::create_dir_all(&dir);
    dir
}

fn admin_cfg() -> HttpConfig {
    let mut cfg = HttpConfig::default();
    cfg.auth.tokens.insert(
        "secret".to_string(),
        TokenInfo {
            scope: "admin".to_string(),
        },
    );
    cfg
}

fn get(path: &str) -> HttpRequest {
    HttpRequest::new("GET", path).header("Authorization", "Bearer secret")
}

fn write_evidence(dir: &std::path::Path, value: &Value) -> PathBuf {
    let path = dir.join("evidence_tracker.json");
    fs::write(&path, serde_json::to_string(value).unwrap()).unwrap();
    path
}

/// 3 条 evidence（count 1/2/5）+ 4 条 source_hash；count=5 的 content_sample 200 字符（测试截断）。
fn sample_evidence() -> Value {
    let long = "字".repeat(200);
    json!({
        "evidence": {
            "ev_c1": {
                "key": "ev_c1",
                "content_sample": "fact one",
                "count": 1,
                "sources": ["user"]
            },
            "ev_c2": {
                "key": "ev_c2",
                "content_sample": "fact two",
                "count": 2,
                "sources": ["web", "rss"]
            },
            "ev_c5": {
                "key": "ev_c5",
                "content_sample": long,
                "count": 5,
                "sources": ["user", "user", "web"]
            }
        },
        "source_hash": {
            "h1": "ev_c1",
            "h2": "ev_c2",
            "h3": "ev_c5",
            "h4": "ev_c5"
        }
    })
}

// ═══ E1–E3：stats 公式（count 降序 ≤10 / content ≤80 / boost / sources_agg 去重）═══

#[test]
fn e1_e2_e3_evidence_stats_formula() {
    let dir = fresh_dir("formula");
    let path = write_evidence(&dir, &sample_evidence());
    let file = EvidenceFile::new(&path);

    let stats: EvidenceStats = file.load_stats().expect("evidence 可载入");

    // E1：计数与排序
    assert_eq!(stats.total_records, 3);
    assert_eq!(stats.total_sources, 4);
    let counts: Vec<u64> = stats.top_evidence.iter().map(|it| it.count).collect();
    assert_eq!(counts, vec![5, 2, 1], "top_evidence 必须 count 降序");

    // content ≤80（字符）
    for it in &stats.top_evidence {
        assert!(
            it.content.chars().count() <= 80,
            "content 必须 ≤80 字符: {}",
            it.content.chars().count()
        );
    }
    assert_eq!(
        stats.top_evidence[0].content.chars().count(),
        80,
        "200 字符 content_sample 必须截断到 80"
    );
    assert_eq!(stats.top_evidence[0].content, "字".repeat(80));

    // E2：boost = round(min(5, log2(count+1)), 2)（Python 现算 1.0/1.58/2.58）
    assert!(
        (stats.top_evidence[0].boost - 2.58).abs() < 1e-9,
        "count=5 → 2.58"
    );
    assert!(
        (stats.top_evidence[1].boost - 1.58).abs() < 1e-9,
        "count=2 → 1.58"
    );
    assert!(
        (stats.top_evidence[2].boost - 1.0).abs() < 1e-9,
        "count=1 → 1.0"
    );

    // E3：sources_agg = len(set(sources))（重复 "user" 只算一次）
    assert_eq!(
        stats.top_evidence[0].sources_agg, 2,
        "[\"user\",\"user\",\"web\"] → 2"
    );
    assert_eq!(stats.top_evidence[1].sources_agg, 2);
    assert_eq!(stats.top_evidence[2].sources_agg, 1);

    // trait 方法与 inherent 一致
    let via_trait: Option<EvidenceStats> = EvidenceLoader::load(&file);
    assert_eq!(via_trait, Some(stats));

    let _ = fs::remove_dir_all(&dir);
}

// ═══ E1 补充：top_evidence 上限 10（12 条 → 只取 10 条，count 降序）═══

#[test]
fn e1_top_evidence_capped_at_10() {
    let dir = fresh_dir("cap10");
    let mut evidence = serde_json::Map::new();
    for c in 1..=12u64 {
        evidence.insert(
            format!("ev_{c:02}"),
            json!({
                "key": format!("ev_{c:02}"),
                "content_sample": format!("fact {c}"),
                "count": c,
                "sources": ["user"]
            }),
        );
    }
    let value = json!({"evidence": Value::Object(evidence), "source_hash": {}});
    let path = write_evidence(&dir, &value);

    let stats = EvidenceFile::new(&path).load_stats().expect("load");
    assert_eq!(stats.total_records, 12);
    assert_eq!(stats.top_evidence.len(), 10, "top_evidence 必须 ≤10 条");
    let counts: Vec<u64> = stats.top_evidence.iter().map(|it| it.count).collect();
    assert_eq!(counts, (3..=12).rev().collect::<Vec<_>>());

    let _ = fs::remove_dir_all(&dir);
}

// ═══ E4：缺文件 / 坏 JSON → None → handler 200 disabled ═══

#[test]
fn e4_missing_or_bad_file_is_disabled_not_panic() {
    let dir = fresh_dir("e4");
    let missing = EvidenceFile::new(dir.join("evidence_tracker.json"));
    assert!(missing.load_stats().is_none(), "缺文件 → None");

    let bad_path = dir.join("bad.json");
    fs::write(&bad_path, "{not json").unwrap();
    assert!(
        EvidenceFile::new(&bad_path).load_stats().is_none(),
        "坏 JSON → None"
    );

    // handler：evidence None → 200 disabled（既有语义）
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(0));
    let ctx = test_context(clock);
    let resp = handle(get("/evidence/stats"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["status"], "disabled");
    assert_eq!(v["message"], "Evidence tracker not initialized");

    let _ = fs::remove_dir_all(&dir);
}

// ═══ 接线：EvidenceFile 载入结果填 AppContext.evidence → handler 200 真实统计 ═══

#[test]
fn evidence_stats_handler_with_loaded_file() {
    let dir = fresh_dir("handler");
    let path = write_evidence(&dir, &sample_evidence());
    let stats = EvidenceFile::new(&path).load_stats().expect("load");
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(0));
    let mut ctx: AppContext = test_context(clock);
    ctx.evidence = Some(stats);

    let resp = handle(get("/evidence/stats"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["total_records"], 3);
    assert_eq!(v["total_sources"], 4);
    let top = v["top_evidence"].as_array().unwrap();
    assert_eq!(top.len(), 3);
    assert_eq!(top[0]["count"], 5);
    assert!((top[0]["boost"].as_f64().unwrap() - 2.58).abs() < 1e-9);
    assert_eq!(top[0]["sources_agg"], 2);
    assert_eq!(top[0]["content"].as_str().unwrap().chars().count(), 80);

    let _ = fs::remove_dir_all(&dir);
}

// ═══ 空 evidence 文件 → Some(空) → handler `{total_records:0, top_evidence:[]}` ═══

#[test]
fn evidence_empty_file_yields_empty_stats_shape() {
    let dir = fresh_dir("empty");
    let path = write_evidence(&dir, &json!({"evidence": {}, "source_hash": {}}));
    let stats = EvidenceFile::new(&path)
        .load_stats()
        .expect("空文件仍 Some");
    assert_eq!(stats.total_records, 0);
    assert!(stats.top_evidence.is_empty());

    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(0));
    let mut ctx = test_context(clock);
    ctx.evidence = Some(stats);
    let resp = handle(get("/evidence/stats"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["total_records"], 0);
    assert!(v["top_evidence"].as_array().unwrap().is_empty());
    assert!(
        v.get("total_sources").is_none(),
        "空 evidence 不输出 total_sources（对齐 Python）"
    );

    let _ = fs::remove_dir_all(&dir);
}
