//! SHM-RS R5 `/memories/retrieve` FUSION + degraded 断言 #9–#16（design §7）。
//!
//! hermetic：不起 server、不 bind 端口；注入 `FixedCandidateSource` + `ManualClock` 直调
//! `handle()`。断言全部可证伪（错权重/错归一/错排序/错校验/未降级 → 必挂）。

use std::sync::Arc;

use serde_json::Value;
use shm_http::{
    AppContext, CandidateSource, Clock, FixedClock, FusionRetrievalBackend, HttpConfig,
    HttpRequest, InMemoryStoreBackend, InMemoryWriterBackend, RateLimitConfig, RateLimiter,
    RetrievalBackend, TokenInfo, handle,
};
use shm_retrieval::{Candidate, Clock as BudgetClock, FusedItem, ManualClock, Reranker};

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

fn default_clock() -> Arc<dyn Clock> {
    Arc::new(FixedClock::new(0))
}

fn default_rl() -> RateLimitConfig {
    RateLimitConfig {
        window: 60,
        max: 100,
        retry_after: 60,
    }
}

fn ctx_with(retrieval: Box<dyn RetrievalBackend>) -> AppContext {
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval,
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(default_rl(), default_clock()),
        working_memory: shm_http::WorkingMemory::new(),
        dream: shm_http::DreamShared::default(),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
    }
}

fn post(path: &str, body: &str) -> HttpRequest {
    HttpRequest::new("POST", path)
        .json(body)
        .header("Authorization", "Bearer secret")
}

fn cand(id: &str, score: f64) -> Candidate {
    Candidate {
        node_id: id.to_string(),
        score,
    }
}

/// 固定三路候选源。
struct FixedCandidateSource {
    vector: Vec<Candidate>,
    bm25: Vec<Candidate>,
    entity: Vec<Candidate>,
}

impl CandidateSource for FixedCandidateSource {
    fn vector(&self, _q: &str) -> Vec<Candidate> {
        self.vector.clone()
    }
    fn bm25(&self, _q: &str) -> Vec<Candidate> {
        self.bm25.clone()
    }
    fn entity(&self, _q: &str) -> Vec<Candidate> {
        self.entity.clone()
    }
}

/// 三路固定候选（a 三路命中 / b vector+entity / c bm25-only）。
fn three_channel_source() -> FixedCandidateSource {
    FixedCandidateSource {
        vector: vec![cand("a", 0.8), cand("b", 0.2)],
        bm25: vec![cand("a", 3.0), cand("c", 0.5)],
        entity: vec![cand("a", 0.5), cand("b", 0.9)],
    }
}

fn fusion_backend(src: Box<dyn CandidateSource>) -> FusionRetrievalBackend {
    let clock: Arc<dyn BudgetClock> = Arc::new(ManualClock::new(0.0));
    FusionRetrievalBackend::new(src, clock)
}

/// 重打分器：反转并把分数全部改成 `99.0 - i`（证明 rerank 是否被执行）。
struct ExtremeReranker;

impl Reranker for ExtremeReranker {
    fn rerank(&self, _q: &str, items: Vec<FusedItem>) -> Vec<FusedItem> {
        let mut out = items;
        out.reverse();
        for (i, it) in out.iter_mut().enumerate() {
            it.score = 99.0 - i as f64;
        }
        out
    }
}

/// 慢候选源：取 vector 候选时把 ManualClock 推进到 5.0（≥ 3.0 预算）。
struct SlowSource {
    clock: Arc<ManualClock>,
    vector: Vec<Candidate>,
}

impl CandidateSource for SlowSource {
    fn vector(&self, _q: &str) -> Vec<Candidate> {
        self.clock.set(5.0);
        self.vector.clone()
    }
    fn bm25(&self, _q: &str) -> Vec<Candidate> {
        Vec::new()
    }
    fn entity(&self, _q: &str) -> Vec<Candidate> {
        Vec::new()
    }
}

fn assert_detail_only_422(resp: &shm_http::HttpResponse) {
    assert_eq!(resp.status, 422, "应 422，实际 body={}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).expect("422 body JSON");
    let keys: Vec<&String> = v.as_object().expect("object").keys().collect();
    assert_eq!(keys, vec!["detail"], "错误体只 {{\"detail\"}}");
}

// ── #9 全字段请求 + 三路候选 → 200 + 手算融合分 ──────────────────────────────
#[test]
fn full_request_three_channel_fusion_scores() {
    let cfg = admin_cfg();
    let ctx = ctx_with(Box::new(fusion_backend(Box::new(three_channel_source()))));
    let body = r#"{"query":"hello","top_k":5,"strategy":"hybrid","include_shared":false,"include_archived":true,"namespace":"ns1","session_ts":123.5,"include_audit":true}"#;
    let resp = handle(post("/memories/retrieve", body), &cfg, &ctx);
    assert_eq!(resp.status, 200);
    let v: Value = serde_json::from_str(&resp.body).unwrap();

    // 顶层恰 golden 4 字段 + 本请求带了未实现参数才有的 ignored_params。
    let mut keys: Vec<&str> = v.as_object().unwrap().keys().map(|k| k.as_str()).collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        vec!["degraded", "ignored_params", "query", "results", "strategy"]
    );
    assert_eq!(
        v["ignored_params"],
        serde_json::json!(["session_ts", "include_audit"]),
        "未实现的参数必须告知调用方"
    );
    assert_eq!(v["degraded"], Value::Bool(false));
    assert_eq!(v["strategy"], Value::String("hybrid".to_string()));
    assert_eq!(v["query"], Value::String("hello".to_string()));

    let results = v["results"].as_array().unwrap();
    assert_eq!(results.len(), 3);
    let ids: Vec<&str> = results
        .iter()
        .map(|r| r["node_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["a", "b", "c"]);
    let exp_a = 0.8 * 0.35 + 0.75 * 0.4 + 0.5 * 0.25;
    let exp_b = 0.2 * 0.35 + 0.9 * 0.25;
    let exp_c = (0.5_f64 / 1.5) * 0.4;
    assert!((results[0]["score"].as_f64().unwrap() - exp_a).abs() < 1e-12);
    assert!((results[1]["score"].as_f64().unwrap() - exp_b).abs() < 1e-12);
    assert!((results[2]["score"].as_f64().unwrap() - exp_c).abs() < 1e-12);
    // 来源位掩码：a 三路 = 7 且 multi=true。
    assert_eq!(results[0]["sources"], Value::from(7));
    assert_eq!(results[0]["multi"], Value::Bool(true));
    assert_eq!(results[1]["sources"], Value::from(0b101));
    assert_eq!(results[2]["sources"], Value::from(0b010));
}

// ── #10 top_k=0 / 201 / "x" → 422 {"detail":...} ─────────────────────────────
#[test]
fn top_k_bounds_and_type_422() {
    let cfg = admin_cfg();
    let ctx = ctx_with(Box::new(fusion_backend(Box::new(three_channel_source()))));
    for top_k in ["0", "201", "\"x\"", "3.5", "-1"] {
        let body = format!("{{\"query\":\"q\",\"top_k\":{top_k}}}");
        let resp = handle(post("/memories/retrieve", &body), &cfg, &ctx);
        assert_detail_only_422(&resp);
    }
    // 边界合法：1 与 200 → 200。
    for top_k in [1, 200] {
        let body = format!("{{\"query\":\"q\",\"top_k\":{top_k}}}");
        let resp = handle(post("/memories/retrieve", &body), &cfg, &ctx);
        assert_eq!(resp.status, 200, "top_k={top_k}");
    }
}

// ── #11 缺 query → 422 {"detail":"query field required"} ─────────────────────
#[test]
fn missing_query_422_exact_detail() {
    let cfg = admin_cfg();
    let ctx = ctx_with(Box::new(fusion_backend(Box::new(three_channel_source()))));
    let resp = handle(post("/memories/retrieve", "{}"), &cfg, &ctx);
    assert_eq!(resp.status, 422);
    assert_eq!(resp.body, "{\"detail\":\"query field required\"}");

    // 非 str query 同款 422。
    let resp2 = handle(post("/memories/retrieve", "{\"query\":5}"), &cfg, &ctx);
    assert_eq!(resp2.status, 422);
    assert_eq!(resp2.body, "{\"detail\":\"query field required\"}");
}

// ── #12 strategy="bogus" → 200 且 strategy=="auto"（不 422）───────────────────
#[test]
fn unknown_strategy_falls_back_to_auto() {
    let cfg = admin_cfg();
    let ctx = ctx_with(Box::new(fusion_backend(Box::new(three_channel_source()))));
    let resp = handle(
        post(
            "/memories/retrieve",
            "{\"query\":\"q\",\"strategy\":\"bogus\"}",
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["strategy"], Value::String("auto".to_string()));
}

// ── #13 默认空后端 → 200 契约回归 ─────────────────────────────────────────────
#[test]
fn default_backend_empty_contract() {
    let cfg = admin_cfg();
    let ctx = shm_http::test_context(default_clock());
    let resp = handle(
        post("/memories/retrieve", "{\"query\":\"remember this\"}"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200);
    assert_eq!(
        resp.body,
        "{\"results\":[],\"degraded\":false,\"strategy\":\"auto\",\"query\":\"remember this\"}"
    );
}

// ── #14 no-op 参数合法值 → 200（不崩）─────────────────────────────────────────
#[test]
fn noop_params_accepted() {
    let cfg = admin_cfg();
    let ctx = ctx_with(Box::new(fusion_backend(Box::new(FixedCandidateSource {
        vector: vec![cand("a", 0.5)],
        bm25: Vec::new(),
        entity: Vec::new(),
    }))));
    let resp = handle(
        post(
            "/memories/retrieve",
            "{\"query\":\"q\",\"include_shared\":true,\"include_archived\":true,\"namespace\":\"ns\",\"session_ts\":123.0,\"include_audit\":true}",
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["results"].as_array().unwrap().len(), 1);
    assert_eq!(v["degraded"], Value::Bool(false));
    assert_eq!(v["query"], Value::String("q".to_string()));
}

// ── #15 非 bool / 非 str / 非 number 参数 → 422 ──────────────────────────────
#[test]
fn invalid_field_types_422() {
    let cfg = admin_cfg();
    let ctx = ctx_with(Box::new(fusion_backend(Box::new(three_channel_source()))));
    let bodies = [
        "{\"query\":\"q\",\"include_archived\":\"yes\"}",
        "{\"query\":\"q\",\"include_shared\":\"yes\"}",
        "{\"query\":\"q\",\"include_audit\":1}",
        "{\"query\":\"q\",\"namespace\":123}",
        "{\"query\":\"q\",\"session_ts\":\"x\"}",
    ];
    for body in bodies {
        let resp = handle(post("/memories/retrieve", body), &cfg, &ctx);
        assert_detail_only_422(&resp);
    }
}

// ── #16 预算耗尽（慢 CandidateSource + ManualClock）→ 200 + degraded + partial ──
#[test]
fn budget_exhausted_returns_200_degraded_partial() {
    let cfg = admin_cfg();
    let clock = Arc::new(ManualClock::new(0.0));
    let bclock: Arc<dyn BudgetClock> = clock.clone();
    let src = SlowSource {
        clock: Arc::clone(&clock),
        vector: vec![cand("a", 0.8), cand("b", 0.4)],
    };
    let backend =
        FusionRetrievalBackend::new(Box::new(src), bclock).with_reranker(Box::new(ExtremeReranker));
    let ctx = ctx_with(Box::new(backend));

    let resp = handle(post("/memories/retrieve", "{\"query\":\"q\"}"), &cfg, &ctx);
    assert_eq!(resp.status, 200, "预算耗尽仍 200（不 5xx）");
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["degraded"], Value::Bool(true));
    let results = v["results"].as_array().unwrap();
    assert_eq!(results.len(), 2, "保留 fusion partial（非空）");
    let ids: Vec<&str> = results
        .iter()
        .map(|r| r["node_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["a", "b"]);
    // rerank 未执行（仍是 fusion 分 0.35×vector 分，未被改写成 99）。
    assert!((results[0]["score"].as_f64().unwrap() - 0.28).abs() < 1e-12);
    assert!((results[1]["score"].as_f64().unwrap() - 0.14).abs() < 1e-12);
}
