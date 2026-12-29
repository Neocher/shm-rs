//! TASK-20261228-24 — R7-2 六条系统/记忆读路由（design §4 断言 #1–#13）。
//!
//! hermetic：dev_mode 跳过鉴权与限流，直接经 `shm_http::handle`；fake `StoreBackend` 注入数据。

use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use shm_http::{
    AppContext, Clock, CommunityNode, Concept, EvidenceItem, EvidenceStats, FixedClock, HttpConfig,
    HttpRequest, HttpResponse, InMemoryDreamCandidateStore, InMemoryRetrievalBackend,
    InMemoryStoreBackend, InMemoryWriterBackend, OntologyRegistry, ProceduralPattern,
    RateLimitConfig, RateLimiter, SessionMemory, StoreBackend, WorkingMemory, handle,
};

// ------------------------------------------------------------------ fake store

#[derive(Default)]
struct FakeStore {
    memories: Option<Vec<SessionMemory>>,
    patterns: Option<Vec<ProceduralPattern>>,
    concepts: Option<Vec<Concept>>,
    communities: Option<Vec<CommunityNode>>,
    last_limit: Mutex<Option<usize>>,
    last_session_id: Mutex<String>,
    last_min_confidence: Mutex<Option<f64>>,
    last_level: Mutex<Option<Option<String>>>,
}

impl StoreBackend for FakeStore {
    fn node_exists(&self, _id: &str) -> bool {
        false
    }

    fn get_session_memories(&self, session_id: &str, limit: usize) -> Option<Vec<SessionMemory>> {
        *self.last_session_id.lock().unwrap() = session_id.to_string();
        *self.last_limit.lock().unwrap() = Some(limit);
        self.memories.clone()
    }

    fn get_procedural_patterns(&self, min_confidence: f64) -> Option<Vec<ProceduralPattern>> {
        *self.last_min_confidence.lock().unwrap() = Some(min_confidence);
        self.patterns.clone()
    }

    fn get_concepts(&self, level: Option<&str>) -> Option<Vec<Concept>> {
        *self.last_level.lock().unwrap() = Some(level.map(str::to_string));
        self.concepts.clone()
    }

    fn get_community_nodes(&self) -> Option<Vec<CommunityNode>> {
        self.communities.clone()
    }
}

// ------------------------------------------------------------------ helpers

fn cfg() -> HttpConfig {
    let mut c = HttpConfig::default();
    c.auth.dev_mode = true;
    c
}

fn default_rl() -> RateLimitConfig {
    RateLimitConfig {
        window: 60,
        max: 100,
        retry_after: 60,
    }
}

fn ctx_with(store: Box<dyn StoreBackend>, evidence: Option<EvidenceStats>) -> AppContext {
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(0));
    AppContext {
        store,
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(default_rl(), clock),
        working_memory: WorkingMemory::new(),
        dream: shm_http::DreamShared::default(),
        candidates: Arc::new(InMemoryDreamCandidateStore::default()),
        ontology: OntologyRegistry::default(),
        evidence,
    }
}

fn default_ctx() -> AppContext {
    ctx_with(Box::new(InMemoryStoreBackend::default()), None)
}

fn call(ctx: &AppContext, req: HttpRequest) -> HttpResponse {
    handle(req, &cfg(), ctx)
}

fn get(ctx: &AppContext, path: &str) -> HttpResponse {
    call(ctx, HttpRequest::new("GET", path))
}

fn post(ctx: &AppContext, path: &str) -> HttpResponse {
    call(ctx, HttpRequest::new("POST", path))
}

fn body(resp: &HttpResponse) -> Value {
    serde_json::from_str(&resp.body)
        .unwrap_or_else(|e| panic!("body is not JSON: {} ({e})", resp.body))
}

fn detail(resp: &HttpResponse) -> String {
    let v = body(resp);
    let obj = v.as_object().expect("object");
    assert_eq!(
        obj.len(),
        1,
        "error body must only have `detail`: {}",
        resp.body
    );
    v["detail"].as_str().expect("detail string").to_string()
}

// ------------------------------------------------------------------ #1–#3 sessions memories

#[test]
fn session_memories_without_store_returns_503() {
    let ctx = default_ctx();
    let resp = get(&ctx, "/sessions/s-1/memories");
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(detail(&resp), "GraphLite store not available");
}

#[test]
fn session_memories_truncates_content_and_keeps_defaults() {
    let long = "x".repeat(250);
    let store = FakeStore {
        memories: Some(vec![
            SessionMemory {
                id: "m-1".to_string(),
                content: long.clone(),
                created_at: 0.0,
                source: String::new(),
            },
            SessionMemory {
                id: "m-2".to_string(),
                content: "short".to_string(),
                created_at: 12.5,
                source: "chat".to_string(),
            },
        ]),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(store), None);
    let resp = get(&ctx, "/sessions/s-9/memories");
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = body(&resp);
    assert_eq!(v["session_id"], "s-9");
    assert_eq!(v["total"], 2);
    let mems = v["memories"].as_array().expect("array");
    assert_eq!(mems.len(), 2);
    assert_eq!(mems[0]["id"], "m-1");
    assert_eq!(mems[0]["content"].as_str().unwrap().chars().count(), 200);
    assert_eq!(mems[0]["created_at"].as_f64(), Some(0.0));
    assert_eq!(mems[0]["source"], "");
    assert_eq!(mems[1]["content"], "short");
    assert_eq!(mems[1]["created_at"].as_f64(), Some(12.5));
    assert_eq!(mems[1]["source"], "chat");
}

#[test]
fn session_memories_limit_validation_and_passthrough() {
    // 非整数 / 越界 → 422
    for bad in ["abc", "0", "501", "-1"] {
        let ctx = default_ctx();
        let resp = call(
            &ctx,
            HttpRequest::new("GET", "/sessions/s-1/memories").with_query("limit", bad),
        );
        assert_eq!(resp.status, 422, "limit={bad}: {}", resp.body);
        assert_eq!(detail(&resp), "limit must be an integer in [1, 500]");
    }

    // 缺省 → 50；store 3 行 → total == 3（返回条数）
    let store = FakeStore {
        memories: Some(vec![
            SessionMemory {
                id: "a".into(),
                content: "a".into(),
                created_at: 0.0,
                source: String::new(),
            },
            SessionMemory {
                id: "b".into(),
                content: "b".into(),
                created_at: 0.0,
                source: String::new(),
            },
            SessionMemory {
                id: "c".into(),
                content: "c".into(),
                created_at: 0.0,
                source: String::new(),
            },
        ]),
        ..Default::default()
    };
    let shared = Arc::new(store);
    struct Share(Arc<FakeStore>);
    impl StoreBackend for Share {
        fn node_exists(&self, _id: &str) -> bool {
            false
        }
        fn get_session_memories(
            &self,
            session_id: &str,
            limit: usize,
        ) -> Option<Vec<SessionMemory>> {
            self.0.get_session_memories(session_id, limit)
        }
    }
    let ctx = ctx_with(Box::new(Share(shared.clone())), None);
    let resp = get(&ctx, "/sessions/s-1/memories");
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(*shared.last_limit.lock().unwrap(), Some(50));
    assert_eq!(shared.last_session_id.lock().unwrap().as_str(), "s-1");
    assert_eq!(body(&resp)["total"], 3);

    // ?limit=1：原样传给 store（收到 1），store 多返时 handler 截断，total == 1
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/sessions/s-1/memories").with_query("limit", "1"),
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(*shared.last_limit.lock().unwrap(), Some(1));
    let v = body(&resp);
    assert_eq!(v["total"], 1);
    assert_eq!(v["memories"].as_array().unwrap().len(), 1);

    // ?limit=7：原样传给 store
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/sessions/s-1/memories").with_query("limit", "7"),
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(*shared.last_limit.lock().unwrap(), Some(7));
}

// ------------------------------------------------------------------ #4–#6 evidence stats

#[test]
fn evidence_stats_none_returns_disabled() {
    let ctx = default_ctx();
    let resp = get(&ctx, "/evidence/stats");
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = body(&resp);
    assert_eq!(v["status"], "disabled");
    assert_eq!(v["message"], "Evidence tracker not initialized");
    assert!(v.get("total_records").is_none(), "{}", resp.body);
}

#[test]
fn evidence_stats_some_empty_omits_total_sources() {
    let ctx = ctx_with(
        Box::new(InMemoryStoreBackend::default()),
        Some(EvidenceStats {
            total_records: 0,
            total_sources: 0,
            top_evidence: vec![],
        }),
    );
    let resp = get(&ctx, "/evidence/stats");
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = body(&resp);
    assert_eq!(v, json!({"total_records": 0, "top_evidence": []}));
    assert!(
        v.get("total_sources").is_none(),
        "empty branch must omit total_sources: {}",
        resp.body
    );
}

#[test]
fn evidence_stats_some_nonempty_sorts_truncates_and_rounds() {
    let long = "y".repeat(120);
    let stats = EvidenceStats {
        total_records: 42,
        total_sources: 7,
        top_evidence: vec![
            EvidenceItem {
                content: "low".to_string(),
                count: 1,
                boost: 1.2345,
                sources_agg: 3,
            },
            EvidenceItem {
                content: long.clone(),
                count: 9,
                boost: 2.5,
                sources_agg: 5,
            },
            EvidenceItem {
                content: "mid".to_string(),
                count: 4,
                boost: 0.984,
                sources_agg: 1,
            },
        ],
    };
    let ctx = ctx_with(Box::new(InMemoryStoreBackend::default()), Some(stats));
    let resp = get(&ctx, "/evidence/stats");
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = body(&resp);
    assert_eq!(v["total_records"], 42);
    assert_eq!(v["total_sources"], 7);
    let top = v["top_evidence"].as_array().expect("array");
    assert_eq!(top.len(), 3);
    // count 降序
    assert_eq!(top[0]["count"], 9);
    assert_eq!(top[1]["count"], 4);
    assert_eq!(top[2]["count"], 1);
    // content 截 80
    assert_eq!(top[0]["content"].as_str().unwrap().chars().count(), 80);
    // boost 四舍五入到 2 位（非边界值）
    assert_eq!(top[0]["boost"].as_f64(), Some(2.5));
    assert_eq!(top[1]["boost"].as_f64(), Some(0.98));
    assert_eq!(top[2]["boost"].as_f64(), Some(1.23));
    // sources_agg 透传
    assert_eq!(top[0]["sources_agg"], 5);
    assert_eq!(top[1]["sources_agg"], 1);
    assert_eq!(top[2]["sources_agg"], 3);
}

// ------------------------------------------------------------------ #7 index rebuild

#[test]
fn index_rebuild_returns_503_without_store_or_encoder() {
    let ctx = default_ctx();
    let resp = post(&ctx, "/index/rebuild");
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(detail(&resp), "GraphLite store not available");
}

// ------------------------------------------------------------------ #8–#9 procedural patterns

#[test]
fn procedural_patterns_without_store_returns_empty_200() {
    let ctx = default_ctx();
    let resp = get(&ctx, "/procedural/patterns");
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(body(&resp), json!({"patterns": [], "total": 0}));
}

#[test]
fn procedural_patterns_validation_and_min_confidence_passthrough() {
    // 非 float → 422
    let ctx = default_ctx();
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/procedural/patterns").with_query("min_confidence", "abc"),
    );
    assert_eq!(resp.status, 422, "{}", resp.body);
    assert_eq!(detail(&resp), "min_confidence must be a number");

    // 缺省 → 0.3；?min_confidence=0.5 → 0.5；?min_confidence=0.0 → 0.3（P7：0.0 视作缺省）
    let store = FakeStore {
        patterns: Some(vec![
            ProceduralPattern {
                signature: "s-1".to_string(),
                confidence: 0.8,
                frequency: 3,
            },
            ProceduralPattern {
                signature: "s-2".to_string(),
                confidence: 0.5,
                frequency: 1,
            },
        ]),
        ..Default::default()
    };
    let shared = Arc::new(store);
    struct Share(Arc<FakeStore>);
    impl StoreBackend for Share {
        fn node_exists(&self, _id: &str) -> bool {
            false
        }
        fn get_procedural_patterns(&self, min_confidence: f64) -> Option<Vec<ProceduralPattern>> {
            self.0.get_procedural_patterns(min_confidence)
        }
    }
    let ctx = ctx_with(Box::new(Share(shared.clone())), None);

    let resp = get(&ctx, "/procedural/patterns");
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(*shared.last_min_confidence.lock().unwrap(), Some(0.3));
    let v = body(&resp);
    assert_eq!(v["total"], 2);
    assert_eq!(v["patterns"].as_array().unwrap().len(), 2);
    assert_eq!(v["patterns"][0]["signature"], "s-1");
    assert_eq!(v["patterns"][0]["confidence"].as_f64(), Some(0.8));
    assert_eq!(v["patterns"][0]["frequency"], 3);

    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/procedural/patterns").with_query("min_confidence", "0.5"),
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(*shared.last_min_confidence.lock().unwrap(), Some(0.5));
    assert_eq!(body(&resp)["total"], 2);

    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/procedural/patterns").with_query("min_confidence", "0.0"),
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        *shared.last_min_confidence.lock().unwrap(),
        Some(0.3),
        "0.0 must fall back to default 0.3 (P7)"
    );
}

// ------------------------------------------------------------------ #10–#11 conceptual

#[test]
fn conceptual_concepts_without_store_returns_empty_200() {
    let ctx = default_ctx();
    let resp = get(&ctx, "/conceptual/concepts");
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(body(&resp), json!({"concepts": [], "total": 0}));
}

#[test]
fn conceptual_concepts_passes_level_and_serializes() {
    let store = FakeStore {
        concepts: Some(vec![Concept {
            concept_name: "c-1".to_string(),
            abstraction_level: "theory".to_string(),
            confidence: 0.75,
        }]),
        ..Default::default()
    };
    let shared = Arc::new(store);
    struct Share(Arc<FakeStore>);
    impl StoreBackend for Share {
        fn node_exists(&self, _id: &str) -> bool {
            false
        }
        fn get_concepts(&self, level: Option<&str>) -> Option<Vec<Concept>> {
            self.0.get_concepts(level)
        }
    }
    let ctx = ctx_with(Box::new(Share(shared.clone())), None);

    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/conceptual/concepts").with_query("abstraction_level", "theory"),
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        shared.last_level.lock().unwrap().clone(),
        Some(Some("theory".to_string()))
    );
    let v = body(&resp);
    assert_eq!(v["total"], 1);
    assert_eq!(v["concepts"][0]["concept_name"], "c-1");
    assert_eq!(v["concepts"][0]["abstraction_level"], "theory");
    assert_eq!(v["concepts"][0]["confidence"].as_f64(), Some(0.75));

    let resp = get(&ctx, "/conceptual/concepts");
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(shared.last_level.lock().unwrap().clone(), Some(None));
}

#[test]
fn conceptual_analyze_503_without_store_and_empty_200_with_store() {
    // 无 store → 503
    let ctx = default_ctx();
    let resp = post(&ctx, "/conceptual/analyze");
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(detail(&resp), "GraphLite store not available");

    // 有 store，1 个社区（<2）→ 200 空
    let one = FakeStore {
        communities: Some(vec![CommunityNode {
            id: "c-1".to_string(),
            name: "n".to_string(),
            summary: "s".to_string(),
            keywords: vec!["k".to_string()],
        }]),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(one), None);
    let resp = post(&ctx, "/conceptual/analyze");
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(body(&resp), json!({"concepts_found": 0, "concepts": []}));

    // 有 store，2 个社区（≥2）→ 仍 200 空（无概念引擎，不伪造）
    let two = FakeStore {
        communities: Some(vec![
            CommunityNode {
                id: "c-1".to_string(),
                name: "n1".to_string(),
                summary: "s1".to_string(),
                keywords: vec![],
            },
            CommunityNode {
                id: "c-2".to_string(),
                name: "n2".to_string(),
                summary: "s2".to_string(),
                keywords: vec![],
            },
        ]),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(two), None);
    let resp = post(&ctx, "/conceptual/analyze");
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(body(&resp), json!({"concepts_found": 0, "concepts": []}));
}

// ------------------------------------------------------------------ #12–#13 dispatch gate

#[test]
fn six_routes_are_not_404_and_return_json() {
    let ctx = default_ctx();
    let cases = [
        ("GET", "/sessions/s-1/memories"),
        ("GET", "/evidence/stats"),
        ("POST", "/index/rebuild"),
        ("GET", "/procedural/patterns"),
        ("GET", "/conceptual/concepts"),
        ("POST", "/conceptual/analyze"),
    ];
    for (method, path) in cases {
        let resp = call(&ctx, HttpRequest::new(method, path));
        assert_ne!(
            resp.status, 404,
            "{method} {path} missed router: {}",
            resp.body
        );
        assert_eq!(
            resp.headers.get("content-type").map(String::as_str),
            Some("application/json"),
            "{method} {path} content-type wrong: {:?}",
            resp.headers
        );
        // 错误体只用 {"detail"}（非 404 的所有响应都是 JSON 对象）
        assert!(body(&resp).is_object(), "{method} {path}: {}", resp.body);
    }
}

#[test]
fn episodes_get_is_implemented_default_backend_503() {
    // R7-25：episodes/{id} 已 Implemented（无占位）；默认 store 无 episode 读后端 → 503（非 501/404）。
    let ctx = default_ctx();
    let resp = get(&ctx, "/memories/episodes/ep_x");
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(resp.body, "{\"detail\":\"GraphLite store not available\"}");
    assert_ne!(resp.status, 501, "不得再是占位 501");
    assert_ne!(resp.status, 404, "不得是 404（路由已命中）");
}
