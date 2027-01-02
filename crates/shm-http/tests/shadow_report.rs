//! TASK-20261226-04 — M8 前置 阴影双读真实对拍 + shadow_report。
//!
//! 「真实双读对拍」可判定的诚实范围：只有 `/search/vector` 有真实 value 级对拍
//! （Rust `FlatVectorIndex` 余弦 vs 26-03 冻结的独立 Python oracle
//! `snapshots/vector_topk.json`）。`/health` 只有 shape（字段集合）可比、value 全是
//! 占位；`/memories/retrieve` 在 Rust 侧仍是占位空返回（真实检索融合属 M4，未接 HTTP）。
//!
//! - `run_real_shadow()`：真实 backend 跑 3 面 → 比较 → 一致率报告（纯函数，无网络/时钟）。
//! - `report_is_real()` / `committed_report_matches_computed()` / `committed_report_schema_valid()`
//!   / `report_deterministic_across_runs()`：断言报告真实数字 + 字节一致 + schema。
//! - `#[ignore] write_report()`：一次性写 `ops/shadow_report.json`（默认测试只读、不写 repo）。

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{Value, json};
use shm_http::{
    AppContext, Clock, FixedClock, FlatVectorRetrievalBackend, HttpConfig, HttpRequest,
    InMemoryStoreBackend, InMemoryWriterBackend, RateLimitConfig, RateLimiter, TokenInfo, handle,
    load_fixed_embedder, load_flat_index,
};

use common::{ComparableResponse, CompareConfig, Dim, compare_dimension, passes};

const THRESHOLD: f64 = 0.98;

// ─────────────────────────── 路径 ───────────────────────────

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn corpus_path() -> PathBuf {
    repo_root().join("snapshots/vector_corpus.json")
}

fn topk_path() -> PathBuf {
    repo_root().join("snapshots/vector_topk.json")
}

fn report_path() -> PathBuf {
    repo_root().join("ops/shadow_report.json")
}

// ─────────────────────────── 测试辅助（复用 30/26-05 注入构造） ───────────────────────────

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

fn default_clock() -> (Arc<FixedClock>, Arc<dyn Clock>) {
    let c = Arc::new(FixedClock::new(0));
    let d: Arc<dyn Clock> = c.clone();
    (c, d)
}

fn default_rl() -> RateLimitConfig {
    RateLimitConfig {
        window: 60,
        max: 100,
        retry_after: 60,
    }
}

/// 由快照构造真实 backend（load_flat_index + load_fixed_embedder）。
fn real_backend() -> FlatVectorRetrievalBackend {
    let p = corpus_path();
    let idx = load_flat_index(&p).expect("load_flat_index");
    let emb = load_fixed_embedder(&p).expect("load_fixed_embedder");
    FlatVectorRetrievalBackend::new(idx, Box::new(emb))
}

/// 读 `vector_topk.json` 的 golden：`(qid, [(id, score), ...])`（score 已 round4）。
fn golden_queries() -> Vec<(u64, Vec<(String, f64)>)> {
    let text = std::fs::read_to_string(topk_path()).expect("read vector_topk.json");
    let v: Value = serde_json::from_str(&text).expect("parse vector_topk.json");
    v["queries"]
        .as_array()
        .expect("queries array")
        .iter()
        .map(|q| {
            let qid = q["qid"].as_u64().expect("qid");
            let results = q["results"]
                .as_array()
                .expect("results array")
                .iter()
                .map(|r| {
                    let pair = r.as_array().expect("result pair");
                    (
                        pair[0].as_str().expect("id").to_string(),
                        pair[1].as_f64().expect("score"),
                    )
                })
                .collect();
            (qid, results)
        })
        .collect()
}

/// Python `round(cos, 4)` 对齐（f64 运算）。
fn round4(x: f64) -> f64 {
    (x * 10000.0).round() / 10000.0
}

// ─────────────────────────── 报告结构 + 序列化 ───────────────────────────

struct SurfaceReport {
    matched: usize,
    total: usize,
    comparable: bool,
    note: String,
}

struct DiffSample {
    request: String,
    dimension: String,
    expected: String,
    actual: String,
}

struct ShadowReport {
    matched: usize,
    total: usize,
    rate: f64,
    passed: bool,
    reason: String,
    diff_samples: Vec<DiffSample>,
    surfaces: BTreeMap<String, SurfaceReport>,
}

/// 报告 → 完整 JSON（schema：原 9 字段 + `mode` + `surfaces`，键序由 BTreeMap 定序）。
fn report_to_json(r: &ShadowReport) -> Value {
    let mut surfaces = serde_json::Map::new();
    for (name, s) in &r.surfaces {
        surfaces.insert(
            name.clone(),
            json!({
                "matched": s.matched,
                "total": s.total,
                "comparable": s.comparable,
                "note": s.note,
            }),
        );
    }
    let diffs: Vec<Value> = r
        .diff_samples
        .iter()
        .map(|d| {
            json!({
                "request": d.request,
                "dimension": d.dimension,
                "expected": d.expected,
                "actual": d.actual,
            })
        })
        .collect();
    json!({
        "schema_version": 1,
        "mode": "offline",
        "generated_at": Value::Null,
        "rate": r.rate,
        "matched": r.matched,
        "total": r.total,
        "threshold": THRESHOLD,
        "passed": r.passed,
        "reason": r.reason,
        "diff_samples": diffs,
        "surfaces": surfaces,
    })
}

fn serialize_report(r: &ShadowReport) -> String {
    serde_json::to_string_pretty(&report_to_json(r)).expect("serialize report")
}

// ─────────────────────────── 真实双读（纯函数） ───────────────────────────

/// 真实 backend 跑 3 面，只对 value 可比的 `/search/vector` 8 条计入分母。
fn run_real_shadow() -> ShadowReport {
    let golden = golden_queries();
    let cfg = CompareConfig::default();
    let (_c, clock) = default_clock();
    let http_cfg = admin_cfg();
    let ctx = AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(real_backend()),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(default_rl(), clock),
        working_memory: shm_http::WorkingMemory::new(),
        dream: shm_http::DreamShared::default(),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    };

    let mut matched = 0usize;
    let mut total = 0usize;
    let mut diff_samples: Vec<DiffSample> = Vec::new();

    for (qid, g_results) in golden {
        total += 1;
        let expected = ComparableResponse {
            status: 200,
            body: json!({
                "results": g_results
                    .iter()
                    .map(|(id, score)| json!({"node_id": id, "score": score}))
                    .collect::<Vec<_>>()
            }),
        };

        let req = HttpRequest::new("POST", "/search/vector")
            .json(&format!("{{\"query\":\"q{qid}\",\"limit\":10}}"))
            .header("Authorization", "Bearer secret");
        let resp = handle(req, &http_cfg, &ctx);
        let raw: Value = serde_json::from_str(&resp.body).unwrap_or(Value::Null);
        // round4 后重构 actual body（score 对齐 golden 已 round4 的口径）。
        let actual_results: Vec<Value> = raw
            .get("results")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .map(|it| {
                        json!({
                            "node_id": it["node_id"].as_str().unwrap_or("").to_string(),
                            "score": round4(it["score"].as_f64().unwrap_or(0.0)),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        let actual = ComparableResponse {
            status: resp.status,
            body: json!({"results": actual_results}),
        };

        let status_ok = compare_dimension(&Dim::Status, &expected, &actual, &cfg);
        let ids_ok = compare_dimension(&Dim::TopKIds, &expected, &actual, &cfg);
        let score_ok = compare_dimension(&Dim::Score, &expected, &actual, &cfg);
        if status_ok && ids_ok && score_ok {
            matched += 1;
        } else {
            if !status_ok {
                diff_samples.push(DiffSample {
                    request: format!("q{qid}"),
                    dimension: "status".to_string(),
                    expected: "200".to_string(),
                    actual: resp.status.to_string(),
                });
            }
            if !ids_ok {
                diff_samples.push(DiffSample {
                    request: format!("q{qid}"),
                    dimension: "topk_ids".to_string(),
                    expected: format!(
                        "{:?}",
                        g_results
                            .iter()
                            .map(|(i, _)| i.as_str())
                            .collect::<Vec<_>>()
                    ),
                    actual: format!(
                        "{:?}",
                        raw["results"]
                            .as_array()
                            .map(|a| a
                                .iter()
                                .map(|x| x["node_id"].as_str().unwrap_or("").to_string())
                                .collect::<Vec<_>>())
                            .unwrap_or_default()
                    ),
                });
            }
            if !score_ok {
                diff_samples.push(DiffSample {
                    request: format!("q{qid}"),
                    dimension: "score".to_string(),
                    expected: format!(
                        "{:?}",
                        g_results.iter().map(|(_, s)| *s).collect::<Vec<_>>()
                    ),
                    actual: format!(
                        "{:?}",
                        raw["results"]
                            .as_array()
                            .map(|a| a
                                .iter()
                                .map(|x| x["score"].as_f64().unwrap_or(0.0))
                                .collect::<Vec<_>>())
                            .unwrap_or_default()
                    ),
                });
            }
        }
    }

    let rate = matched as f64 / total as f64;
    let passed = passes(rate, THRESHOLD);

    let mut surfaces = BTreeMap::new();
    surfaces.insert(
        "/search/vector".to_string(),
        SurfaceReport {
            matched,
            total,
            comparable: true,
            note: "value 可比：Rust FlatVectorIndex 余弦 vs 26-03 冻结 Python oracle，id 逐位 + round4 score ≤1e-6".to_string(),
        },
    );
    surfaces.insert(
        "/health".to_string(),
        SurfaceReport {
            matched: 0,
            total: 0,
            comparable: false,
            note: "placeholder：Rust 占位值（node_count=0 等），仅 shape 可比，value 不可比对"
                .to_string(),
        },
    );
    surfaces.insert(
        "/memories/retrieve".to_string(),
        SurfaceReport {
            matched: 0,
            total: 0,
            comparable: false,
            note: "placeholder：Rust 占位空 results，真实检索未接 HTTP，不可比".to_string(),
        },
    );

    ShadowReport {
        matched,
        total,
        rate,
        passed,
        reason: "vector search 8/8 对齐冻结 Python oracle；/health 仅 shape 可比（占位值）；/memories/retrieve 占位不可比（真实检索未接 HTTP）→ 整体阴影一致率尚不可评估".to_string(),
        diff_samples,
        surfaces,
    }
}

// ─────────────────────────── 断言（§6） ───────────────────────────

#[test]
fn report_is_real() {
    let r = run_real_shadow();
    assert_eq!(r.matched, 8, "#1 匹配数谎报");
    assert_eq!(
        r.total, 8,
        "#2 分母只含 value 可比面（禁止把不可比面硬塞进分母）"
    );
    assert_eq!(r.rate, 1.0, "#3 rate 应为 8/8");
    assert!(r.passed, "#3 passed（threshold 0.98）");

    let vector = &r.surfaces["/search/vector"];
    assert!(vector.comparable, "vector 面应 value 可比");
    assert_eq!(vector.matched, 8);
    assert_eq!(vector.total, 8);

    // #4 /health comparable==false 且 note 含 "placeholder"（把 shape 当 value 假对拍）。
    let health = &r.surfaces["/health"];
    assert!(!health.comparable, "#4 /health 不可比");
    assert!(
        health.note.to_lowercase().contains("placeholder"),
        "#4 /health note 应含 placeholder"
    );
    assert_eq!(health.total, 0);

    // #5 /memories/retrieve comparable==false（占位 retrieve 假对拍）。
    let retrieve = &r.surfaces["/memories/retrieve"];
    assert!(!retrieve.comparable, "#5 /memories/retrieve 不可比");
    assert_eq!(retrieve.total, 0);

    // #7 diff_samples 空（全命中，有 diff 却报全绿）。
    assert!(r.diff_samples.is_empty(), "#7 diff_samples 应空");
}

#[test]
fn committed_report_matches_computed() {
    let computed = serialize_report(&run_real_shadow());
    let committed = std::fs::read_to_string(report_path()).expect("read committed report");
    assert_eq!(
        committed, computed,
        "#6 提交报告被手改/过期：与计算报告字节不一致"
    );
}

#[test]
fn committed_report_schema_valid() {
    let text = std::fs::read_to_string(report_path()).expect("read report");
    let v: Value = serde_json::from_str(&text).expect("#8 报告应可解析");
    assert_eq!(v["schema_version"].as_u64(), Some(1), "#8 schema_version");
    assert_eq!(v["mode"].as_str(), Some("offline"), "#8 mode");
    assert_eq!(v["generated_at"], Value::Null, "#8 generated_at null");

    let keys: BTreeSet<String> = v
        .as_object()
        .expect("#8 报告应为对象")
        .keys()
        .cloned()
        .collect();
    let expected_keys: BTreeSet<String> = [
        "schema_version",
        "generated_at",
        "rate",
        "matched",
        "total",
        "threshold",
        "passed",
        "reason",
        "diff_samples",
        "mode",
        "surfaces",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    assert_eq!(keys, expected_keys, "#8 字段集漂移");
}

#[test]
fn report_deterministic_across_runs() {
    let a = serialize_report(&run_real_shadow());
    let b = serialize_report(&run_real_shadow());
    assert_eq!(a, b, "#10 连续两次跑应逐字节一致（时钟/无序 map/网络）");
}

/// 一次性写 `ops/shadow_report.json`（Developer 手动 `--ignored` 跑；默认不写 repo）。
#[test]
#[ignore = "Developer 一次性生成 ops/shadow_report.json；默认测试只读、不写 repo"]
fn write_report() {
    let s = serialize_report(&run_real_shadow());
    std::fs::write(report_path(), s).expect("write report");
}
