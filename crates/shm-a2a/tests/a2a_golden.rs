//! A2A golden 测试（hermetic：真读 golden/a2a.json，不起 server/socket）。

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;

use serde_json::Value;
use shm_a2a::{
    A2aConfig, A2aRequest, A2aResponse, DreamResult, EchoBackend, GatewayBackend, GatewayError,
    GatewayResult, HealthResult, ROUTES, RetrieveInput, RetrieveResult, SearchInput, SearchResult,
    StoreEpisodeInput, StoreResult, WriteResult, handle,
};

const A2A_GOLDEN: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../golden/a2a.json"
));

/// 捕获 retrieve/search 入参的探针后端（用于断言默认值）。
struct Probe {
    retrieves: RefCell<Vec<RetrieveInput>>,
    searches: RefCell<Vec<SearchInput>>,
}

impl GatewayBackend for Probe {
    fn write_sensory(&self, _c: &str, _s: &str, _n: Option<&str>) -> GatewayResult<WriteResult> {
        Ok(WriteResult {
            record_id: "r".into(),
            buffer_usage: 0,
        })
    }
    fn store_episode(&self, req: &StoreEpisodeInput) -> GatewayResult<StoreResult> {
        Ok(StoreResult {
            episode_id: "e".into(),
            status: "ok".into(),
            tau_initial: 0.0,
            created_at: 0.0,
            source: req.source.clone(),
        })
    }
    fn retrieve(&self, req: &RetrieveInput) -> GatewayResult<RetrieveResult> {
        self.retrieves.borrow_mut().push(req.clone());
        Ok(RetrieveResult {
            query: req.query.clone(),
            strategy_used: "hybrid".into(),
            results: vec![],
            total_found: 0,
            latency_ms: 0.0,
            degraded: false,
        })
    }
    fn search_vector(&self, req: &SearchInput) -> GatewayResult<SearchResult> {
        self.searches.borrow_mut().push(req.clone());
        Ok(SearchResult {
            query: req.query.clone(),
            results: vec![],
            total_found: 0,
            latency_ms: 0.0,
            degraded: false,
        })
    }
    fn health(&self) -> GatewayResult<HealthResult> {
        Ok(HealthResult {
            status: "ok".into(),
            graph_connected: true,
            faiss_loaded: true,
            dream_scheduler_running: true,
            stats: Value::Object(Default::default()),
            timestamp: 0.0,
        })
    }
    fn trigger_dream(&self, _m: &str) -> GatewayResult<DreamResult> {
        Ok(DreamResult {
            accepted: true,
            message: "ok".into(),
        })
    }
}

fn post(path: &str, body: &str) -> A2aRequest {
    A2aRequest::new("POST", path).json(body)
}

// ── 1. golden 路由集合（D1：golden 只锁路径，不含字段） ──────────────

#[test]
fn golden_routes_match() {
    let golden: Value = serde_json::from_str(A2A_GOLDEN).expect("golden/a2a.json 可解析");
    let arr = golden.as_array().expect("golden 是数组");
    assert_eq!(arr.len(), 7, "golden 应恰 7 条路由");

    let mut golden_set = BTreeSet::new();
    for e in arr {
        // D1：golden 条目只含 method/path/summary，不含字段
        let keys: BTreeSet<String> = e.as_object().expect("条目是对象").keys().cloned().collect();
        assert_eq!(
            keys,
            ["method", "path", "summary"]
                .iter()
                .map(|s| s.to_string())
                .collect(),
            "D1: golden 条目只锁 method/path/summary，无字段"
        );
        golden_set.insert(format!(
            "{} {}",
            e["method"].as_str().unwrap(),
            e["path"].as_str().unwrap()
        ));
    }

    let code_set: BTreeSet<String> = ROUTES.iter().map(|(m, p)| format!("{m} {p}")).collect();
    assert_eq!(
        golden_set, code_set,
        "golden 路由集合 == 代码 ROUTES（无缺无多）"
    );
}

// ── 2-5. 422（缺 required / 类型错）与默认值 ─────────────────────────

#[test]
fn write_missing_content_422() {
    let r = handle(
        post("/memory/write", "{}"),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 422);
    assert!(
        r.body.contains("\"detail\""),
        "422 body 为 {{\"detail\":...}} 形状"
    );
}

#[test]
fn write_type_error_422() {
    let r = handle(
        post("/memory/write", r#"{"content":123}"#),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 422, "content 非字符串 → 类型错 422");
}

#[test]
fn store_episode_missing_content_422() {
    let r = handle(
        post("/memory/store_episode", "{}"),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 422);
}

#[test]
fn store_episode_default_source() {
    let r = handle(
        post("/memory/store_episode", r#"{"content":"hi"}"#),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 200);
    let v: Value = serde_json::from_str(&r.body).unwrap();
    assert_eq!(v["source"], "user", "缺 source → 默认 user");
}

#[test]
fn retrieve_missing_query_422() {
    let r = handle(
        post("/memory/retrieve", "{}"),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 422);
}

#[test]
fn retrieve_defaults() {
    let probe = Rc::new(Probe {
        retrieves: RefCell::new(vec![]),
        searches: RefCell::new(vec![]),
    });
    let r = handle(
        post("/memory/retrieve", r#"{"query":"hi"}"#),
        &A2aConfig::default(),
        probe.as_ref(),
    );
    assert_eq!(r.status, 200);
    let calls = probe.retrieves.borrow();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].top_k, 20, "缺 top_k → 默认 20");
    assert!(calls[0].include_shared, "缺 include_shared → 默认 true");
}

#[test]
fn search_missing_query_422() {
    let r = handle(
        post("/memory/search", "{}"),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 422);
}

#[test]
fn search_default_top_k() {
    let probe = Rc::new(Probe {
        retrieves: RefCell::new(vec![]),
        searches: RefCell::new(vec![]),
    });
    let r = handle(
        post("/memory/search", r#"{"query":"hi"}"#),
        &A2aConfig::default(),
        probe.as_ref(),
    );
    assert_eq!(r.status, 200);
    assert_eq!(probe.searches.borrow()[0].top_k, 10, "缺 top_k → 默认 10");
}

#[test]
fn search_ignores_limit() {
    // drift-07：A2A /memory/search 请求字段是 top_k 非 limit。
    // 请求体带 limit:5 → a2a 只读 top_k，limit 被忽略 → top_k 取默认 10。
    let probe = Rc::new(Probe {
        retrieves: RefCell::new(vec![]),
        searches: RefCell::new(vec![]),
    });
    let r = handle(
        post("/memory/search", r#"{"query":"q","limit":5}"#),
        &A2aConfig::default(),
        probe.as_ref(),
    );
    assert_eq!(r.status, 200);
    assert_eq!(
        probe.searches.borrow()[0].top_k,
        10,
        "limit 被忽略，top_k 取默认 10"
    );
}

// ── 6. 认证（D2：401 用 {"detail"} 整句英文） ────────────────────────

#[test]
fn auth_disabled_no_key() {
    let r = handle(
        A2aRequest::new("GET", "/memory/health"),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 200, "未设 A2A_API_KEY → 不要求认证");
}

#[test]
fn auth_401_exact_body() {
    let cfg = A2aConfig {
        api_key: Some("secret".into()),
        ..A2aConfig::default()
    };
    let r = handle(A2aRequest::new("GET", "/memory/health"), &cfg, &EchoBackend);
    assert_eq!(r.status, 401);
    assert_eq!(
        r.body,
        r#"{"detail":"Invalid or missing API key. Set A2A_API_KEY env var or provide Authorization: Bearer <key> header."}"#,
        "401 body 逐字节对齐 Python"
    );
}

#[test]
fn auth_three_mechanisms() {
    let cfg = A2aConfig {
        api_key: Some("secret".into()),
        ..A2aConfig::default()
    };
    // Bearer / ApiKey / X-API-Key 三取一，各 1 正 1 反
    let ok = |r: A2aResponse| assert_eq!(r.status, 200, "body={}", r.body);
    let bad = |r: A2aResponse| assert_eq!(r.status, 401);

    ok(handle(
        A2aRequest::new("GET", "/memory/health").header("Authorization", "Bearer secret"),
        &cfg,
        &EchoBackend,
    ));
    bad(handle(
        A2aRequest::new("GET", "/memory/health").header("Authorization", "Bearer wrong"),
        &cfg,
        &EchoBackend,
    ));

    ok(handle(
        A2aRequest::new("GET", "/memory/health").header("Authorization", "ApiKey secret"),
        &cfg,
        &EchoBackend,
    ));
    bad(handle(
        A2aRequest::new("GET", "/memory/health").header("Authorization", "ApiKey wrong"),
        &cfg,
        &EchoBackend,
    ));

    ok(handle(
        A2aRequest::new("GET", "/memory/health").header("X-API-Key", "secret"),
        &cfg,
        &EchoBackend,
    ));
    bad(handle(
        A2aRequest::new("GET", "/memory/health").header("X-API-Key", "wrong"),
        &cfg,
        &EchoBackend,
    ));
}

#[test]
fn auth_before_body_limit() {
    // 中间件顺序：auth → body_limit → route（无 key + 超大 body → 先 401 不是 413）
    let cfg = A2aConfig {
        api_key: Some("secret".into()),
        ..A2aConfig::default()
    };
    let r = handle(
        post("/memory/write", "{}").header("Content-Length", "99999999"),
        &cfg,
        &EchoBackend,
    );
    assert_eq!(r.status, 401, "无认证 + 超大 body → 401 先于 413");
}

// ── 7. 体限（D3：10MB） ──────────────────────────────────────────────

#[test]
fn body_size_limit_413() {
    let r = handle(
        post("/memory/write", r#"{"content":"hi"}"#).header("Content-Length", "10485761"),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 413);
    assert_eq!(r.body, r#"{"detail":"Request body too large (max 10 MB)"}"#);
}

#[test]
fn body_size_limit_400_invalid() {
    let r = handle(
        post("/memory/write", r#"{"content":"hi"}"#).header("Content-Length", "abc"),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 400);
    assert_eq!(r.body, r#"{"detail":"Invalid Content-Length: 'abc'"}"#);
}

#[test]
fn body_size_limit_400_negative() {
    let r = handle(
        post("/memory/write", r#"{"content":"hi"}"#).header("Content-Length", "-5"),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 400);
    assert_eq!(r.body, r#"{"detail":"Invalid Content-Length: '-5'"}"#);
}

// ── 8-10. 响应字段名/顺序逐字节（以 Python 为准） ───────────────────

#[test]
fn write_field_order() {
    let r = handle(
        post("/memory/write", r#"{"content":"hi"}"#),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 200);
    assert_eq!(r.body, r#"{"record_id":"rec-0001","buffer_usage":3}"#);
}

#[test]
fn store_episode_field_order() {
    let r = handle(
        post("/memory/store_episode", r#"{"content":"hi"}"#),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 200);
    assert_eq!(
        r.body,
        r#"{"episode_id":"ep-0001","status":"ok","tau_initial":0.5,"created_at":1735689600.0,"source":"user"}"#
    );
}

#[test]
fn retrieve_field_order() {
    let r = handle(
        post("/memory/retrieve", r#"{"query":"hi"}"#),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 200);
    assert_eq!(
        r.body,
        r#"{"query":"hi","strategy_used":"hybrid","results":[{"node_id":"n1","content":"hello world","score":0.95,"retrieval_level":"semantic"}],"total_found":1,"latency_ms":12.34,"degraded":false}"#
    );
}

#[test]
fn search_field_order() {
    let r = handle(
        post("/memory/search", r#"{"query":"hi"}"#),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 200);
    assert_eq!(
        r.body,
        r#"{"query":"hi","results":[{"node_id":"n1","content":"hello world","score":0.95,"faiss_id":42}],"total_found":1,"latency_ms":12.34,"degraded":false}"#
    );
}

#[test]
fn health_fields() {
    let r = handle(
        A2aRequest::new("GET", "/memory/health"),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 200);
    assert_eq!(
        r.body,
        r#"{"status":"ok","graph_connected":true,"faiss_loaded":true,"dream_scheduler_running":true,"stats":{},"timestamp":1735689600.0}"#
    );
}

#[test]
fn dream_fields() {
    let r = handle(
        A2aRequest::new("POST", "/memory/dream"),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 200);
    assert_eq!(r.body, r#"{"accepted":true,"message":"dream triggered"}"#);
}

// ── 10. AgentCard 逐字节（默认 url/version；宿主可覆盖） ───────────────

#[test]
fn agent_card_exact() {
    let r = handle(
        A2aRequest::new("GET", "/.well-known/agent-card.json"),
        &A2aConfig::default(),
        &EchoBackend,
    );
    assert_eq!(r.status, 200);
    assert_eq!(
        r.body,
        r#"{"name":"SHM Memory Agent","description":"Self-evolving Hypergraph Memory — 让 AI Agent 拥有类人记忆能力：写入、检索、演化的全周期记忆管理。","url":"http://localhost:8001","version":"5.10.0","capabilities":[{"name":"memory.write","description":"将原始文本写入 Layer1 感觉缓冲区"},{"name":"memory.store_episode","description":"直接创建 Layer2 情节记忆节点"},{"name":"memory.retrieve","description":"三级融合检索（语义+关键词+图）"},{"name":"memory.search","description":"纯向量检索（FAISS）"},{"name":"memory.health","description":"深度健康检查"},{"name":"memory.dream","description":"显式触发梦境整合管道"}]}"#
    );
}

// ── 11. 确定性 ───────────────────────────────────────────────────────

#[test]
fn determinism() {
    let req = post("/memory/retrieve", r#"{"query":"hi"}"#);
    let r1 = handle(req.clone(), &A2aConfig::default(), &EchoBackend);
    let r2 = handle(req, &A2aConfig::default(), &EchoBackend);
    assert_eq!(r1, r2, "同请求同 cfg → byte 级一致");
}

// ── 12. 后端失败 → 对应状态码 + {"detail"}，不冒充成功 ────────────────

struct Failing(GatewayError);

impl GatewayBackend for Failing {
    fn write_sensory(&self, _: &str, _: &str, _: Option<&str>) -> GatewayResult<WriteResult> {
        Err(self.0.clone())
    }
    fn store_episode(&self, _: &StoreEpisodeInput) -> GatewayResult<StoreResult> {
        Err(self.0.clone())
    }
    fn retrieve(&self, _: &RetrieveInput) -> GatewayResult<RetrieveResult> {
        Err(self.0.clone())
    }
    fn search_vector(&self, _: &SearchInput) -> GatewayResult<SearchResult> {
        Err(self.0.clone())
    }
    fn health(&self) -> GatewayResult<HealthResult> {
        Err(self.0.clone())
    }
    fn trigger_dream(&self, _: &str) -> GatewayResult<DreamResult> {
        Err(self.0.clone())
    }
}

#[test]
fn backend_errors_surface_with_status() {
    let gw = Failing(GatewayError::new(503, "store \"down\""));
    let cases = [
        post("/memory/write", r#"{"content":"x"}"#),
        post("/memory/store_episode", r#"{"content":"x"}"#),
        post("/memory/retrieve", r#"{"query":"x"}"#),
        post("/memory/search", r#"{"query":"x"}"#),
        A2aRequest::new("GET", "/memory/health"),
        A2aRequest::new("POST", "/memory/dream"),
    ];
    for req in cases {
        let path = req.path.clone();
        let r = handle(req, &A2aConfig::default(), &gw);
        assert_eq!(r.status, 503, "{path}");
        assert_eq!(r.body, r#"{"detail":"store \"down\""}"#, "{path}");
    }
}

#[test]
fn agent_card_uses_configured_url_and_version() {
    let cfg = A2aConfig {
        url: "http://127.0.0.1:8000".into(),
        version: "6.28.2".into(),
        ..A2aConfig::default()
    };
    let r = handle(
        A2aRequest::new("GET", "/.well-known/agent-card.json"),
        &cfg,
        &EchoBackend,
    );
    let v: Value = serde_json::from_str(&r.body).unwrap();
    assert_eq!(v["url"], "http://127.0.0.1:8000");
    assert_eq!(v["version"], "6.28.2");
}
