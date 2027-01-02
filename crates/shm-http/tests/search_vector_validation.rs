//! TASK-20261228-18 — `/search/vector` 入参校验（design §6 #1–#13）。
//!
//! hermetic：不起 server、不 bind 端口；真实 backend 只读 `snapshots/vector_corpus.json`
//! （`load_flat_index` + `load_fixed_embedder`），空索引 backend 用于契约回归。

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{Value, json};
use shm_http::{
    AppContext, Clock, FixedClock, FlatVectorRetrievalBackend, HttpConfig, HttpRequest,
    InMemoryStoreBackend, InMemoryWriterBackend, RateLimitConfig, RateLimiter, TokenInfo, handle,
    load_fixed_embedder, load_flat_index,
};
use shm_store::FlatVectorIndex;

fn corpus_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../snapshots/vector_corpus.json")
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

fn make_ctx(clock: Arc<dyn Clock>, backend: FlatVectorRetrievalBackend) -> AppContext {
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(backend),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(default_rl(), clock),
        working_memory: shm_http::WorkingMemory::new(),
        dream: shm_http::DreamShared::default(),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}

/// 真实 64 向量索引 + 固定 embedder（q0..q7 已知 key），只读快照。
fn real_backend() -> FlatVectorRetrievalBackend {
    let p = corpus_path();
    let idx = load_flat_index(&p).expect("load_flat_index");
    let emb = load_fixed_embedder(&p).expect("load_fixed_embedder");
    FlatVectorRetrievalBackend::new(idx, Box::new(emb))
}

/// 快照独立 oracle：hex f32le 解码 → f64 余弦，数 q 余弦 > 0 的向量数
///（`FlatVectorIndex::search` 剔除 s<=0 的语义）。
fn decode_f32le(hex: &str) -> Vec<f64> {
    assert_eq!(hex.len() % 8, 0);
    (0..hex.len())
        .step_by(8)
        .map(|i| {
            let bits = u32::from_str_radix(&hex[i..i + 8], 16)
                .unwrap()
                .swap_bytes();
            f32::from_bits(bits) as f64
        })
        .collect()
}

fn expected_positive_hits(qid: u64) -> usize {
    let text = std::fs::read_to_string(corpus_path()).unwrap();
    let v: Value = serde_json::from_str(&text).unwrap();
    let q = v["queries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|q| q["qid"].as_u64() == Some(qid))
        .expect("qid");
    let qv = decode_f32le(q["vector"].as_str().unwrap());
    v["vectors"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|h| {
            let vec = decode_f32le(h.as_str().unwrap());
            let dot: f64 = qv.iter().zip(vec.iter()).map(|(a, b)| a * b).sum();
            dot > 0.0
        })
        .count()
}

/// 空索引 + 已知 key embedder（`q0` 有向量）。
fn empty_index_with_embedder() -> FlatVectorRetrievalBackend {
    let emb = load_fixed_embedder(&corpus_path()).expect("load_fixed_embedder");
    FlatVectorRetrievalBackend::new(FlatVectorIndex::new(512), Box::new(emb))
}

fn authed(body: &Value) -> HttpRequest {
    HttpRequest::new("POST", "/search/vector")
        .json(&body.to_string())
        .header("Authorization", "Bearer secret")
}

fn call(backend: FlatVectorRetrievalBackend, body: &Value) -> (u16, String) {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, backend);
    let resp = handle(authed(body), &cfg, &ctx);
    (resp.status, resp.body)
}

const LIMIT_MSG: &str = "{\"detail\":\"limit must be an integer between 1 and 200\"}";

fn assert_limit_422(limit: Value) {
    let (status, body) = call(real_backend(), &json!({"query": "q0", "limit": limit}));
    assert_eq!(status, 422, "limit={limit} 应 422，实际 {status} {body}");
    assert_eq!(body, LIMIT_MSG, "limit={limit}");
}

// ── 1–5. limit 非法类型/范围 → 422 同文案 ───────────────────────────────────

#[test]
fn limit_zero_422() {
    assert_limit_422(json!(0));
}

#[test]
fn limit_201_422() {
    assert_limit_422(json!(201));
}

#[test]
fn limit_string_422() {
    assert_limit_422(json!("5"));
}

#[test]
fn limit_float_422() {
    assert_limit_422(json!(5.5));
}

#[test]
fn limit_negative_422() {
    assert_limit_422(json!(-1));
}

// ── 6–8. limit 缺省/边界 → 200 且截断到 limit ───────────────────────────────

#[test]
fn limit_default_is_10() {
    // 缺省与显式 null 均落默认 10；64 向量索引上应恰好返回 10 条（非恒真）。
    for body in [
        json!({"query": "q0"}),
        json!({"query": "q0", "limit": null}),
    ] {
        let (status, resp_body) = call(real_backend(), &body);
        assert_eq!(status, 200, "{resp_body}");
        let v: Value = serde_json::from_str(&resp_body).unwrap();
        assert_eq!(v["results"].as_array().unwrap().len(), 10, "{resp_body}");
    }
}

#[test]
fn limit_one_truncates_to_1() {
    let (status, resp_body) = call(real_backend(), &json!({"query": "q0", "limit": 1}));
    assert_eq!(status, 200, "{resp_body}");
    let v: Value = serde_json::from_str(&resp_body).unwrap();
    assert_eq!(v["results"].as_array().unwrap().len(), 1, "{resp_body}");
}

#[test]
fn limit_200_returns_all_positive_hits() {
    let expected = expected_positive_hits(0);
    assert!(
        expected > 10,
        "oracle 自检：必须多于默认 10，否则与默认截断不可区分"
    );
    let (status, resp_body) = call(real_backend(), &json!({"query": "q0", "limit": 200}));
    assert_eq!(status, 200, "{resp_body}");
    let v: Value = serde_json::from_str(&resp_body).unwrap();
    let len = v["results"].as_array().unwrap().len();
    assert_eq!(len, expected, "limit=200 应返回全部正余弦命中：{resp_body}");
    assert!(len <= 200);
}

// ── 9–11. query 校验 ────────────────────────────────────────────────────────

#[test]
fn query_empty_422() {
    let (status, body) = call(real_backend(), &json!({"query": ""}));
    assert_eq!(status, 422);
    assert_eq!(body, "{\"detail\":\"query must not be empty\"}");
}

#[test]
fn query_over_10000_422() {
    let long = "a".repeat(10001);
    let (status, body) = call(real_backend(), &json!({"query": long}));
    assert_eq!(status, 422);
    assert_eq!(body, "{\"detail\":\"query exceeds max length 10000\"}");

    // 边界：恰好 10000 通过校验（未知 key → 503 而非 422），锁 `>` 而非 `>=`。
    let at_limit = "a".repeat(10000);
    let (status, body) = call(real_backend(), &json!({"query": at_limit}));
    assert_eq!(status, 503, "10000 不应 422：{body}");
}

#[test]
fn query_missing_or_non_str_422() {
    for body in [json!({}), json!({"query": 123}), json!({"query": null})] {
        let (status, resp_body) = call(real_backend(), &body);
        assert_eq!(status, 422, "{body}");
        assert_eq!(resp_body, "{\"detail\":\"query field required\"}");
    }
}

// ── 12. namespace：空串/null = 不限；不支持过滤的后端 fail-closed ──────────────

#[test]
fn namespace_unsupported_backend_fails_closed() {
    let (s1, b1) = call(real_backend(), &json!({"query": "q0", "limit": 5}));
    assert_eq!(s1, 200, "{b1}");
    for ns in [json!(null), json!("")] {
        let (s, b) = call(
            real_backend(),
            &json!({"query": "q0", "limit": 5, "namespace": ns}),
        );
        assert_eq!((s, b), (200, b1.clone()));
    }
    // 平面索引没有 namespace 属性：宁可 503，也不返回未过滤结果。
    let (s, b) = call(
        real_backend(),
        &json!({"query": "q0", "limit": 5, "namespace": "ns_other"}),
    );
    assert_eq!(s, 503, "{b}");
    let (s, _) = call(real_backend(), &json!({"query": "q0", "namespace": 1}));
    assert_eq!(s, 422);
}

// ── 13. 空索引 + 已知 key → 200 空结果契约 ───────────────────────────────────

#[test]
fn empty_index_known_key_200() {
    let (status, body) = call(empty_index_with_embedder(), &json!({"query": "q0"}));
    assert_eq!(status, 200);
    assert_eq!(body, "{\"results\":[],\"faiss_id\":0}");
}
