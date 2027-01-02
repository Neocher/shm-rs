//! search_vector 接 FlatVectorIndex 的对拍 + 错误映射（TASK-20261226-05）。
//!
//! 独立 oracle：golden results 来自 `snapshots/vector_topk.json`（`scripts/revector_topk.py`
//! 的 Python 纯函数余弦 top-k，26-03），本测试只读该文件与 `vector_corpus.json`，用
//! `FlatVectorRetrievalBackend`（load_flat_index + load_fixed_embedder）经 HTTP `handle()`
//! 复现 → 真对拍（非自比）。
//!
//! - 错误映射：embed 失败（未知 key）/ 维度不匹配 / 非有限向量 → 503
//!   `{"detail":"vector search unavailable"}`；空索引/k=0 → 200 空 results；缺 query → 422。

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use serde_json::Value;
use shm_http::{
    AppContext, Clock, Embed, FixedClock, FixedEmbedder, FlatVectorRetrievalBackend, HttpConfig,
    HttpRequest, InMemoryStoreBackend, InMemoryWriterBackend, RateLimitConfig, RateLimiter,
    TokenInfo, handle, load_fixed_embedder, load_flat_index,
};
use shm_store::{FlatVectorIndex, VectorIndex};

fn snapshots_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../snapshots")
}

fn corpus_path() -> PathBuf {
    snapshots_dir().join("vector_corpus.json")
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

fn make_ctx(
    clock: Arc<dyn Clock>,
    rl: RateLimitConfig,
    backend: FlatVectorRetrievalBackend,
) -> AppContext {
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(backend),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(rl, clock),
        working_memory: shm_http::WorkingMemory::new(),
        dream: shm_http::DreamShared::default(),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}

fn post(path: &str, body: &str) -> HttpRequest {
    HttpRequest::new("POST", path).json(body)
}

fn authed(path: &str, body: &str) -> HttpRequest {
    post(path, body).header("Authorization", "Bearer secret")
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
    let path = snapshots_dir().join("vector_topk.json");
    let text = std::fs::read_to_string(&path).expect("read vector_topk.json");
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

// ─────────────────────────── A 组：加载正确性 ───────────────────────────

/// hex f32le 解码（测试内独立于 src 加载器，只读快照核对范数）。
fn decode_f32le(hex: &str) -> Vec<f32> {
    assert_eq!(hex.len() % 8, 0);
    let mut v = Vec::with_capacity(hex.len() / 8);
    for i in (0..hex.len()).step_by(8) {
        let u = u32::from_str_radix(&hex[i..i + 8], 16)
            .expect("hex")
            .swap_bytes();
        v.push(f32::from_bits(u));
    }
    v
}

fn norm(v: &[f32]) -> f64 {
    v.iter()
        .map(|&x| (x as f64) * (x as f64))
        .sum::<f64>()
        .sqrt()
}

#[test]
fn load_flat_index_size_and_dim() {
    let idx = load_flat_index(&corpus_path()).expect("load_flat_index");
    assert_eq!(idx.size(), 64);
    assert_eq!(idx.dimension(), 512);
}

#[test]
fn load_fixed_embedder_maps_q0_to_q7() {
    let emb = load_fixed_embedder(&corpus_path()).expect("load_fixed_embedder");
    assert_eq!(emb.len(), 8);
    for qid in 0..8u64 {
        let key = format!("q{qid}");
        let v = emb.embed(&key).expect("known key");
        assert_eq!(v.len(), 512);
    }
    // 未知 key → EmbedError。
    assert!(emb.embed("q9").is_err());
}

#[test]
fn corpus_vectors_unit_norm() {
    // 语料向量解码 512 f32 且单位范数 |norm-1|≤1e-6（hex 解码错位/归一化丢失）。
    let path = corpus_path();
    let text = std::fs::read_to_string(&path).expect("read corpus");
    let v: Value = serde_json::from_str(&text).expect("parse corpus");
    let count = v["count"].as_u64().expect("count");
    assert_eq!(count, 64);
    for hex in v["vectors"].as_array().expect("vectors") {
        let vec = decode_f32le(hex.as_str().expect("hex str"));
        assert_eq!(vec.len(), 512, "每向量 512 f32");
        let n = norm(&vec);
        assert!((n - 1.0).abs() <= 1e-6, "范数 {n} 偏离 1");
    }
}

// ─────────────────────────── B 组：真实 top-k 对拍 ───────────────────────────

/// 经 HTTP 层复现 golden：id 序列逐位相等 + round4 后 score |Δ| ≤ 1e-6。
#[test]
fn http_search_vector_matches_golden() {
    let golden = golden_queries();
    assert_eq!(golden.len(), 8);

    for (qid, g_results) in golden {
        let (_c, clock) = default_clock();
        let cfg = admin_cfg();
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
        let req = authed(
            "/search/vector",
            &format!("{{\"query\":\"q{qid}\",\"limit\":10}}"),
        );
        let resp = handle(req, &cfg, &ctx);
        assert_eq!(resp.status, 200);
        let v: Value = serde_json::from_str(&resp.body).expect("json body");
        let results = v["results"].as_array().expect("results array");
        assert_eq!(results.len(), g_results.len(), "q{qid} 结果数");

        for (r, (gid, gscore)) in results.iter().zip(g_results.iter()) {
            let got_id = r["node_id"].as_str().expect("node_id");
            assert_eq!(got_id, gid, "q{qid} id 序列逐位");
            let got_score = r["score"].as_f64().expect("score");
            let rr = round4(got_score);
            assert!(
                (rr - gscore).abs() <= 1e-6,
                "q{qid} round4 score {rr} 偏离 golden {gscore}"
            );
        }
    }
}

/// 同 query 重复 handle 100 次 → 响应体逐字节一致（确定性）。
/// 限流 max=100：首次 + 99 次重复 = 恰好 100 次（第 101 次会 429，故不测）。
#[test]
fn http_search_vector_deterministic() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock.clone(), default_rl(), real_backend());
    let req = authed("/search/vector", "{\"query\":\"q0\",\"limit\":10}");
    let first = handle(req.clone(), &cfg, &ctx);
    for _ in 0..99 {
        let again = handle(req.clone(), &cfg, &ctx);
        assert_eq!(again.status, first.status);
        assert_eq!(again.body, first.body, "响应体逐字节一致");
    }
}

// ─────────────────────────── C 组：边界 / 错误映射 ───────────────────────────

/// 解析响应体的 `detail` 字段。
fn detail_of(resp: &shm_http::HttpResponse) -> String {
    let v: Value = serde_json::from_str(&resp.body).expect("json body");
    v["detail"].as_str().expect("detail").to_string()
}

#[test]
fn k_zero_rejected_422() {
    // 原 200 空结果断言是 -05 未做校验时的形状，R5-18 按 Python `ge=1` 收紧为 422（孔明裁定 A）。
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl(), real_backend());
    let req = authed("/search/vector", "{\"query\":\"q0\",\"limit\":0}");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 422);
    assert_eq!(
        resp.body,
        "{\"detail\":\"limit must be an integer between 1 and 200\"}"
    );
}

#[test]
fn empty_index_known_key_returns_empty_200() {
    // 空索引 + 已知 key（真实 embedder 有 q0，索引 0 条）→ 200 空结果（不 503）。
    let emb = load_fixed_embedder(&corpus_path()).expect("load_fixed_embedder");
    let backend = FlatVectorRetrievalBackend::new(FlatVectorIndex::new(512), Box::new(emb));
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl(), backend);
    let req = authed("/search/vector", "{\"query\":\"q0\",\"limit\":10}");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 200);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert!(v["results"].as_array().unwrap().is_empty(), "空索引空结果");
}

#[test]
fn dimension_mismatch_maps_503() {
    let mut map = BTreeMap::new();
    map.insert("q0".to_string(), vec![0.0f32; 511]);
    let emb = FixedEmbedder::from_pairs(map);
    let backend = FlatVectorRetrievalBackend::new(FlatVectorIndex::new(512), Box::new(emb));
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl(), backend);
    let req = authed("/search/vector", "{\"query\":\"q0\",\"limit\":10}");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 503);
    assert_eq!(detail_of(&resp), "vector search unavailable");
}

#[test]
fn nan_vector_maps_503() {
    let mut map = BTreeMap::new();
    map.insert("q0".to_string(), vec![f32::NAN; 512]);
    let emb = FixedEmbedder::from_pairs(map);
    let backend = FlatVectorRetrievalBackend::new(FlatVectorIndex::new(512), Box::new(emb));
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl(), backend);
    let req = authed("/search/vector", "{\"query\":\"q0\",\"limit\":10}");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 503);
    assert_eq!(detail_of(&resp), "vector search unavailable");
}

#[test]
fn unknown_key_maps_503() {
    // 空 embedder（无任何 key）→ embed("q9") 失败 → 503。
    let backend = FlatVectorRetrievalBackend::empty(512);
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl(), backend);
    let req = authed("/search/vector", "{\"query\":\"q9\",\"limit\":10}");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 503);
    assert_eq!(detail_of(&resp), "vector search unavailable");
}

#[test]
fn missing_query_maps_422() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl(), real_backend());
    let req = authed("/search/vector", "{\"limit\":10}");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 422);
    assert_eq!(detail_of(&resp), "query field required");
}
