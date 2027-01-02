//! TASK-20261228-25 — R7 audit + visual/heatmap + episode 读回（design §7 断言 #1–#16）。
//!
//! hermetic：dev_mode 跳过鉴权与限流，直接经 `shm_http::handle`；fake `StoreBackend` 注入数据。

use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use shm_http::{
    AppContext, AuditOperation, AuditTrace, Clock, CommunityNode, Concept, EpisodeRead, FixedClock,
    HttpConfig, HttpRequest, HttpResponse, InMemoryDreamCandidateStore, InMemoryRetrievalBackend,
    InMemoryStoreBackend, InMemoryWriterBackend, OntologyRegistry, ProceduralPattern,
    RateLimitConfig, RateLimiter, SessionMemory, StoreBackend, VisualNode, WorkingMemory, handle,
};

// ------------------------------------------------------------------ fake store

#[derive(Default)]
struct FakeStore {
    visuals: Option<Vec<VisualNode>>,
    visual_node: Option<Option<VisualNode>>,
    episode: Option<Option<EpisodeRead>>,
    audit: Option<AuditTrace>,
}

impl StoreBackend for FakeStore {
    fn node_exists(&self, _id: &str) -> bool {
        false
    }

    fn get_session_memories(&self, _session_id: &str, _limit: usize) -> Option<Vec<SessionMemory>> {
        None
    }

    fn get_procedural_patterns(&self, _min_confidence: f64) -> Option<Vec<ProceduralPattern>> {
        None
    }

    fn get_concepts(&self, _level: Option<&str>) -> Option<Vec<Concept>> {
        None
    }

    fn get_community_nodes(&self) -> Option<Vec<CommunityNode>> {
        None
    }

    fn get_visual_nodes(&self, _limit: usize) -> Option<Vec<VisualNode>> {
        self.visuals.clone()
    }

    fn get_visual_node(&self, _id: &str) -> Option<Option<VisualNode>> {
        self.visual_node.clone()
    }

    fn get_episode(&self, _id: &str) -> Option<Option<EpisodeRead>> {
        self.episode.clone()
    }

    fn get_audit_trace(&self, _node_id: &str) -> Option<AuditTrace> {
        self.audit.clone()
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

fn ctx_with(store: Box<dyn StoreBackend>) -> AppContext {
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
        evidence: None,
        passages: None,
        usage: None,
    }
}

fn default_ctx() -> AppContext {
    ctx_with(Box::new(InMemoryStoreBackend::default()))
}

fn call(ctx: &AppContext, req: HttpRequest) -> HttpResponse {
    handle(req, &cfg(), ctx)
}

fn get(ctx: &AppContext, path: &str) -> HttpResponse {
    call(ctx, HttpRequest::new("GET", path))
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

fn visual(id: &str, caption: &str) -> VisualNode {
    VisualNode {
        id: id.to_string(),
        caption: caption.to_string(),
        image_path: format!("/tmp/{id}.png"),
        source: "user".to_string(),
        created_at: 12.5,
    }
}

fn episode(id: &str) -> EpisodeRead {
    EpisodeRead {
        episode_id: id.to_string(),
        content: "hello".to_string(),
        tau_initial: 1.0,
        tau_decay_seconds: 1800.0,
        created_at: 99.0,
        source: "unknown".to_string(),
        status: "created".to_string(),
        error: None,
    }
}

// ------------------------------------------------------------------ #1–#5 visual list

/// #1：默认 store（不覆写 get_visual_nodes）→ 503。
#[test]
fn visual_list_without_store_returns_503() {
    let ctx = default_ctx();
    let resp = get(&ctx, "/memories/visual");
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(detail(&resp), "GraphLite store not available");
}

/// #2–#4：limit 越界/非整数 → 422。
#[test]
fn visual_list_limit_validation() {
    let ctx = default_ctx();
    for bad in ["0", "501", "abc", "-1"] {
        let resp = call(
            &ctx,
            HttpRequest::new("GET", "/memories/visual").with_query("limit", bad),
        );
        assert_eq!(resp.status, 422, "limit={bad}: {}", resp.body);
        assert_eq!(detail(&resp), "limit must be an integer in [1, 500]");
    }
}

/// #5：fake store 2 条 → 200 字段齐全；total == 返回条数；handler 截断到 limit。
#[test]
fn visual_list_returns_items_and_total() {
    let store = FakeStore {
        visuals: Some(vec![visual("v-1", "cat"), visual("v-2", "dog")]),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(store));
    let resp = get(&ctx, "/memories/visual");
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = body(&resp);
    assert_eq!(v["total"], 2);
    let items = v["visuals"].as_array().expect("array");
    assert_eq!(items.len(), 2);
    for it in items {
        let keys: Vec<&str> = it.as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(
            keys,
            vec!["caption", "created_at", "id", "image_path", "source"]
        );
    }
    assert_eq!(items[0]["id"], "v-1");
    assert_eq!(items[0]["caption"], "cat");
    assert_eq!(items[0]["image_path"], "/tmp/v-1.png");
    assert_eq!(items[0]["source"], "user");
    assert_eq!(items[0]["created_at"].as_f64(), Some(12.5));

    // 后端多返 → handler 截断到 limit，total == 实际返回条数。
    let store = FakeStore {
        visuals: Some(vec![
            visual("v-1", "a"),
            visual("v-2", "b"),
            visual("v-3", "c"),
        ]),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(store));
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/memories/visual").with_query("limit", "2"),
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = body(&resp);
    assert_eq!(v["visuals"].as_array().unwrap().len(), 2);
    assert_eq!(v["total"], 2);
}

/// #2b（硬要求）：缺省 50 / 显式值原样透传给 StoreBackend::get_visual_nodes。
#[test]
fn visual_list_passes_limit_to_backend() {
    struct SpyStore {
        seen: Arc<Mutex<Option<usize>>>,
    }
    impl StoreBackend for SpyStore {
        fn node_exists(&self, _id: &str) -> bool {
            false
        }
        fn get_visual_nodes(&self, limit: usize) -> Option<Vec<VisualNode>> {
            *self.seen.lock().unwrap() = Some(limit);
            Some(vec![])
        }
    }
    let seen = Arc::new(Mutex::new(None));
    let ctx = ctx_with(Box::new(SpyStore { seen: seen.clone() }));
    assert_eq!(get(&ctx, "/memories/visual").status, 200);
    assert_eq!(*seen.lock().unwrap(), Some(50), "缺省 limit 必须为 50");
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/memories/visual").with_query("limit", "7"),
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(*seen.lock().unwrap(), Some(7), "显式 limit 必须原样透传");
}

// ------------------------------------------------------------------ #6–#7 visual detail

/// #6：缺失（fake Some(None)）→ 404 `Visual node not found`。
#[test]
fn visual_detail_missing_returns_404() {
    let store = FakeStore {
        visual_node: Some(None),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(store));
    let resp = get(&ctx, "/memories/visual/v-missing");
    assert_eq!(resp.status, 404, "{}", resp.body);
    assert_eq!(detail(&resp), "Visual node not found");
}

/// #7：命中 → 200 字段齐全、`image_base64 == ""`。
#[test]
fn visual_detail_returns_200_with_empty_image_base64() {
    let store = FakeStore {
        visual_node: Some(Some(visual("v-1", "a cat"))),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(store));
    let resp = get(&ctx, "/memories/visual/v-1");
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = body(&resp);
    let keys: Vec<&str> = v.as_object().unwrap().keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        vec!["caption", "created_at", "id", "image_base64", "source"]
    );
    assert_eq!(v["id"], "v-1");
    assert_eq!(v["caption"], "a cat");
    assert_eq!(v["image_base64"], "");
    assert_eq!(v["source"], "user");
    assert_eq!(v["created_at"].as_f64(), Some(12.5));
}

/// #7b：默认 store → 503。
#[test]
fn visual_detail_without_store_returns_503() {
    let ctx = default_ctx();
    let resp = get(&ctx, "/memories/visual/v-1");
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(detail(&resp), "GraphLite store not available");
}

// ------------------------------------------------------------------ #8–#9 heatmap

/// #8：caption "a b c" → heat_regions 精确锁定 + note 逐字节。
#[test]
fn visual_heatmap_locks_exact_values() {
    let store = FakeStore {
        visual_node: Some(Some(visual("v-1", "a b c"))),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(store));
    let resp = get(&ctx, "/memories/visual/v-1/heatmap");
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        resp.headers.get("content-type").map(String::as_str),
        Some("application/json")
    );
    let v = body(&resp);
    assert_eq!(v["visual_id"], "v-1");
    assert_eq!(v["caption"], "a b c");
    assert_eq!(
        v["heat_regions"],
        json!([
            {"word": "a", "weight": 0.5, "position": 0.0},
            {"word": "b", "weight": 0.833, "position": 0.333},
            {"word": "c", "weight": 0.833, "position": 0.667},
        ])
    );
    assert_eq!(
        v["note"],
        "Synthetic attention (real VLM attention when vision encoder is available)"
    );
}

/// 1 词 → weight 0.5（pos=0）。
#[test]
fn visual_heatmap_single_word() {
    let store = FakeStore {
        visual_node: Some(Some(visual("v-1", "solo"))),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(store));
    let resp = get(&ctx, "/memories/visual/v-1/heatmap");
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = body(&resp);
    assert_eq!(
        v["heat_regions"],
        json!([{"word": "solo", "weight": 0.5, "position": 0.0}])
    );
}

/// #9：空 caption → heat_regions:[]（不除零、不 panic）。
#[test]
fn visual_heatmap_empty_caption_returns_empty_regions() {
    let store = FakeStore {
        visual_node: Some(Some(visual("v-1", "   "))),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(store));
    let resp = get(&ctx, "/memories/visual/v-1/heatmap");
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = body(&resp);
    assert_eq!(v["heat_regions"], json!([]));
}

/// heatmap 缺失 → 404；默认 store → 503。
#[test]
fn visual_heatmap_three_states() {
    let store = FakeStore {
        visual_node: Some(None),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(store));
    let resp = get(&ctx, "/memories/visual/v-x/heatmap");
    assert_eq!(resp.status, 404, "{}", resp.body);
    assert_eq!(detail(&resp), "Visual node not found");

    let ctx = default_ctx();
    let resp = get(&ctx, "/memories/visual/v-1/heatmap");
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(detail(&resp), "GraphLite store not available");
}

// ------------------------------------------------------------------ #10–#11 episode

/// #10：缺失（fake Some(None)）→ 404 `Episode ep-missing not found`。
#[test]
fn episode_missing_returns_404() {
    let store = FakeStore {
        episode: Some(None),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(store));
    let resp = get(&ctx, "/memories/episodes/ep-missing");
    assert_eq!(resp.status, 404, "{}", resp.body);
    assert_eq!(detail(&resp), "Episode ep-missing not found");
}

/// #11：命中 → 200 恰好 8 字段（默认 tau_decay_seconds=1800.0 / status="created" / error=null）。
#[test]
fn episode_detail_returns_eight_fields() {
    let store = FakeStore {
        episode: Some(Some(episode("ep-1"))),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(store));
    let resp = get(&ctx, "/memories/episodes/ep-1");
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = body(&resp);
    let keys: Vec<&str> = v.as_object().unwrap().keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        vec![
            "content",
            "created_at",
            "episode_id",
            "error",
            "source",
            "status",
            "tau_decay_seconds",
            "tau_initial"
        ]
    );
    assert_eq!(v["episode_id"], "ep-1");
    assert_eq!(v["content"], "hello");
    assert_eq!(v["tau_initial"].as_f64(), Some(1.0));
    assert_eq!(v["tau_decay_seconds"].as_f64(), Some(1800.0));
    assert_eq!(v["created_at"].as_f64(), Some(99.0));
    assert_eq!(v["source"], "unknown");
    assert_eq!(v["status"], "created");
    assert_eq!(v["error"], Value::Null);
}

/// 默认 store → 503。
#[test]
fn episode_detail_without_store_returns_503() {
    let ctx = default_ctx();
    let resp = get(&ctx, "/memories/episodes/ep-1");
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(detail(&resp), "GraphLite store not available");
}

// ------------------------------------------------------------------ #12–#14 audit

/// #12：默认 store → 503 `Audit chain not available`。
#[test]
fn audit_without_backend_returns_503() {
    let ctx = default_ctx();
    let resp = get(&ctx, "/memories/audit/node-1");
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(detail(&resp), "Audit chain not available");
}

/// #13：fake store 返 trace → 200 真实形状（非占位 `{chain,blocks}`）。
#[test]
fn audit_returns_real_shape() {
    let store = FakeStore {
        audit: Some(AuditTrace {
            node_id: "node-1".to_string(),
            operations: vec![AuditOperation {
                op_type: "create".to_string(),
                node_id: "node-1".to_string(),
                old_value: None,
                new_value: Some("v".to_string()),
                reason: "explicit".to_string(),
            }],
            chain_verified: true,
            total_blocks: 3,
        }),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(store));
    let resp = get(&ctx, "/memories/audit/node-1");
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = body(&resp);
    let keys: Vec<&str> = v.as_object().unwrap().keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        vec!["chain_verified", "node_id", "operations", "total_blocks"]
    );
    assert_eq!(v["node_id"], "node-1");
    assert_eq!(v["chain_verified"], true);
    assert_eq!(v["total_blocks"], 3);
    let ops = v["operations"].as_array().expect("array");
    assert_eq!(ops.len(), 1);
    assert_eq!(
        ops[0],
        json!({
            "op_type": "create",
            "node_id": "node-1",
            "old_value": null,
            "new_value": "v",
            "reason": "explicit",
        })
    );
}

/// #14：audit 支持但 trace_node 空（未知节点）→ 200 `operations:[]`（非 404）。
#[test]
fn audit_unknown_node_returns_200_empty_operations_not_404() {
    let store = FakeStore {
        audit: Some(AuditTrace {
            node_id: "unknown".to_string(),
            operations: vec![],
            chain_verified: false,
            total_blocks: 0,
        }),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(store));
    let resp = get(&ctx, "/memories/audit/unknown");
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = body(&resp);
    assert_eq!(v["node_id"], "unknown");
    assert_eq!(v["operations"], json!([]));
    assert_eq!(v["chain_verified"], false);
    assert_eq!(v["total_blocks"], 0);
}

// ------------------------------------------------------------------ #16 确定性

/// #16：同请求同 ctx 两次 `to_bytes()` 相等（热图/audit 无引入非确定）。
#[test]
fn responses_are_deterministic() {
    let store = FakeStore {
        visual_node: Some(Some(visual("v-1", "a b c"))),
        audit: Some(AuditTrace {
            node_id: "node-1".to_string(),
            operations: vec![],
            chain_verified: true,
            total_blocks: 1,
        }),
        ..Default::default()
    };
    let ctx = ctx_with(Box::new(store));
    for path in [
        "/memories/visual/v-1/heatmap",
        "/memories/visual/v-1",
        "/memories/audit/node-1",
    ] {
        let a = get(&ctx, path).to_bytes();
        let b = get(&ctx, path).to_bytes();
        assert_eq!(a, b, "{path} must be deterministic");
    }
}
