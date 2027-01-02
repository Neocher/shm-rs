//! TASK-20261228-12 — 85 路由表 + 中间件顺序敏感断言（design §5 断言 #1–#5、#7–#13）。
//!
//! hermetic：直接打 `shm_http::handle` / `router::match_route`，不 bind 端口、不读 `$HOME`。

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use shm_http::router::{ROUTES, RouteTarget, match_route};
use shm_http::{
    AppContext, Clock, FixedClock, HttpConfig, HttpRequest, InMemoryRetrievalBackend,
    InMemoryStoreBackend, InMemoryWriterBackend, RateLimitConfig, RateLimiter, StoreBackend,
    TokenInfo, handle,
};

// ------------------------------------------------------------------ helpers

fn default_rl() -> RateLimitConfig {
    RateLimitConfig {
        window: 60,
        max: 100,
        retry_after: 60,
    }
}

fn make_ctx(clock: Arc<dyn Clock>, rl: RateLimitConfig) -> AppContext {
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(rl, clock),
        working_memory: shm_http::WorkingMemory::new(),
        dream: shm_http::DreamShared::default().with_spawner(shm_http::sync_spawner()),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}

fn ctx_with_known(clock: Arc<dyn Clock>, known: &[&str]) -> AppContext {
    let mut store = InMemoryStoreBackend::default();
    for id in known {
        store.known.insert((*id).to_string());
    }
    AppContext {
        store: Box::new(store),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(default_rl(), clock),
        working_memory: shm_http::WorkingMemory::new(),
        dream: shm_http::DreamShared::default().with_spawner(shm_http::sync_spawner()),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}

/// 支持 audit 读的 fake store（`get_audit_trace` 回显被捕获的 node_id）。
struct AuditFakeStore;

impl StoreBackend for AuditFakeStore {
    fn node_exists(&self, _id: &str) -> bool {
        false
    }

    fn get_audit_trace(&self, node_id: &str) -> Option<shm_http::AuditTrace> {
        Some(shm_http::AuditTrace {
            node_id: node_id.to_string(),
            operations: vec![],
            chain_verified: true,
            total_blocks: 0,
        })
    }
}

fn ctx_with_audit(clock: Arc<dyn Clock>) -> AppContext {
    AppContext {
        store: Box::new(AuditFakeStore),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(default_rl(), clock),
        working_memory: shm_http::WorkingMemory::new(),
        dream: shm_http::DreamShared::default().with_spawner(shm_http::sync_spawner()),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}

fn cfg_with_tokens(pairs: &[(&str, &str)]) -> HttpConfig {
    let mut cfg = HttpConfig::default();
    for (token, scope) in pairs {
        cfg.auth.tokens.insert(
            (*token).to_string(),
            TokenInfo {
                scope: (*scope).to_string(),
            },
        );
    }
    cfg
}

fn admin_cfg() -> HttpConfig {
    cfg_with_tokens(&[("secret", "admin")])
}

fn readonly_cfg() -> HttpConfig {
    cfg_with_tokens(&[("ro", "readonly")])
}

fn post(path: &str, body: &str) -> HttpRequest {
    HttpRequest::new("POST", path)
        .header("Content-Length", body.len().to_string())
        .json(body)
}

// ------------------------------------------------------------------ #1 413 先于 401

#[test]
fn oversized_content_length_413_before_auth() {
    let (_c, clock) = {
        let c = Arc::new(FixedClock::new(0));
        let d: Arc<dyn Clock> = c.clone();
        (c, d)
    };
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());

    // 无 token + 超大 Content-Length → 413（不是 401）
    let req = HttpRequest::new("POST", "/memories/episodes")
        .header("Content-Length", "8589934592")
        .json("{}");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 413, "body; {}", resp.body);
    assert!(
        resp.body.contains("\"error\":\"request_too_large\""),
        "{}",
        resp.body
    );

    // 带合法 token 也 413
    let req = HttpRequest::new("POST", "/memories/episodes")
        .header("Content-Length", "8589934592")
        .header("Authorization", "Bearer secret")
        .json("{}");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 413);
}

// ------------------------------------------------------------------ #2 401 先于 Router 404/429

#[test]
fn missing_token_401_before_router() {
    let c = Arc::new(FixedClock::new(0));
    let clock: Arc<dyn Clock> = c.clone();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());

    // 已实现路由
    let resp = handle(post("/memories/episodes", "{}"), &cfg, &ctx);
    assert_eq!(resp.status, 401);
    assert_eq!(resp.body, "{\"error\":\"unauthorized\"}");

    // 占位路由（若 Router 先跑会 501）
    let resp = handle(HttpRequest::new("GET", "/communities"), &cfg, &ctx);
    assert_eq!(resp.status, 401, "router must not run before auth");
    assert_eq!(resp.body, "{\"error\":\"unauthorized\"}");

    // 未知路由（若 Router 先跑会 404）
    let resp = handle(HttpRequest::new("GET", "/nope"), &cfg, &ctx);
    assert_eq!(resp.status, 401, "auth must precede router 404");
    assert_eq!(resp.body, "{\"error\":\"unauthorized\"}");
}

// ------------------------------------------------------------------ #3 skip_paths 直达 handler

#[test]
fn skip_paths_reach_handler_without_token() {
    let c = Arc::new(FixedClock::new(0));
    let clock: Arc<dyn Clock> = c.clone();
    let cfg = HttpConfig::default();
    let ctx = make_ctx(clock, default_rl());

    // /health 是 skip_paths 且已实现 → 200（非 401）
    let resp = handle(HttpRequest::new("GET", "/health"), &cfg, &ctx);
    assert_eq!(resp.status, 200, "body; {}", resp.body);
    assert!(resp.body.contains("\"status\":\"ok\""), "{}", resp.body);
    assert!(resp.body.contains("\"timestamp\":0"), "{}", resp.body);

    // 其余 skip_paths 直达 Router（R3-13 起三路径已 Implemented → 200，不是 401/501）
    let resp = handle(HttpRequest::new("GET", "/metrics"), &cfg, &ctx);
    assert_eq!(resp.status, 200, "/metrics: {}", resp.body);
    assert_eq!(
        resp.headers.get("content-type").map(String::as_str),
        Some("text/plain; charset=utf-8")
    );
    let resp = handle(HttpRequest::new("GET", "/api/health"), &cfg, &ctx);
    assert_eq!(resp.status, 200, "/api/health: {}", resp.body);
    assert!(resp.body.contains("\"status\":\"ok\""), "{}", resp.body);
    let resp = handle(HttpRequest::new("GET", "/api/version"), &cfg, &ctx);
    assert_eq!(resp.status, 200, "/api/version: {}", resp.body);
    assert!(
        resp.body
            .contains(&format!("\"version\":\"{}\"", shm_http::VERSION)),
        "{}",
        resp.body
    );

    // 非 skip 路由仍需鉴权（证明 skip_paths 不是「全放行」）
    let resp = handle(HttpRequest::new("GET", "/communities"), &cfg, &ctx);
    assert_eq!(resp.status, 401);
}

// ------------------------------------------------------------------ #4 dev_mode 免鉴权 + 免限流

#[test]
fn dev_mode_skips_auth_and_rate_limit() {
    let c = Arc::new(FixedClock::new(0));
    let clock: Arc<dyn Clock> = c.clone();
    let mut cfg = HttpConfig::default();
    cfg.auth.dev_mode = true;
    cfg.rate_limit = RateLimitConfig {
        window: 60,
        max: 2,
        retry_after: 60,
    };
    let ctx = make_ctx(clock, cfg.rate_limit);

    // 无 token + 非 skip 路由 → 直达 handler（200，不是 401）
    let resp = handle(
        post("/memories/episodes", "{\"content\":\"hi\"}"),
        &cfg,
        &ctx,
    );
    assert_eq!(
        resp.status, 200,
        "dev_mode must reach handler; {}",
        resp.body
    );

    // dev_mode 也跳过限流：max=2 时连打 5 次路由仍全是 503（默认 store 无 episodes 读后端，无 429）
    for i in 0..5 {
        let resp = handle(
            HttpRequest::new("GET", "/memories/episodes/ep_x"),
            &cfg,
            &ctx,
        );
        assert_eq!(resp.status, 503, "call {i}: dev_mode must skip rate limit");
    }
}

// ------------------------------------------------------------------ #5 dev_mode=false → 401

#[test]
fn dev_mode_false_returns_401_without_token() {
    let c = Arc::new(FixedClock::new(0));
    let clock: Arc<dyn Clock> = c.clone();
    let cfg = HttpConfig::default();
    assert!(!cfg.auth.dev_mode, "default dev_mode must be false");
    let ctx = make_ctx(clock, default_rl());

    let resp = handle(HttpRequest::new("GET", "/communities"), &cfg, &ctx);
    assert_eq!(resp.status, 401);
    assert_eq!(resp.body, "{\"error\":\"unauthorized\"}");
}

// ------------------------------------------------------------------ #7 readonly + 写方法 → 403

#[test]
fn readonly_token_write_403_insufficient_scope() {
    let c = Arc::new(FixedClock::new(0));
    let clock: Arc<dyn Clock> = c.clone();
    let cfg = readonly_cfg();
    let ctx = make_ctx(clock, default_rl());

    for path in ["/memories/episodes", "/memories/retrieve", "/query"] {
        let req = post(path, "{}").header("Authorization", "Bearer ro");
        let resp = handle(req, &cfg, &ctx);
        assert_eq!(resp.status, 403, "{path}: {}", resp.body);
        assert!(
            resp.body.contains("\"error\":\"insufficient_scope\""),
            "{path}: {}",
            resp.body
        );
        assert!(
            resp.body.contains("\"got\":\"readonly\""),
            "{path}: {}",
            resp.body
        );
    }
}

// ------------------------------------------------------------------ #8 readonly + GET → 放行

#[test]
fn readonly_token_get_is_allowed() {
    let c = Arc::new(FixedClock::new(0));
    let clock: Arc<dyn Clock> = c.clone();
    let cfg = readonly_cfg();
    let ctx = make_ctx(clock, default_rl());

    // 已实现路由（R7-25 起无占位）→ 503（默认 store 无 episodes 读后端），说明通过了 auth 与 scope 校验，而非 403/401
    let resp = handle(
        HttpRequest::new("GET", "/memories/episodes/ep_x").header("Authorization", "Bearer ro"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(resp.body, "{\"detail\":\"GraphLite store not available\"}");

    // 已实现 GET → 200
    let resp = handle(
        HttpRequest::new("GET", "/health").header("Authorization", "Bearer ro"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200);

    // 带参 GET → 直达 handler（R7-25：默认 store 无 audit 后端 → 503 "Audit chain not available"，非 403）
    let resp = handle(
        HttpRequest::new("GET", "/memories/audit/n-1").header("Authorization", "Bearer ro"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert!(
        resp.body.contains("Audit chain not available"),
        "{}",
        resp.body
    );
}

// ------------------------------------------------------------------ #9 限流 429 + Retry-After + 窗口恢复

#[test]
fn rate_limit_429_retry_after_and_window_recovery() {
    let c = Arc::new(FixedClock::new(0));
    let clock: Arc<dyn Clock> = c.clone();
    let cfg = admin_cfg();
    let rl = RateLimitConfig {
        window: 60,
        max: 3,
        retry_after: 60,
    };
    let ctx = make_ctx(clock, rl);

    let req = || {
        HttpRequest::new("GET", "/memories/episodes/ep_x").header("Authorization", "Bearer secret")
    };

    // max 次 → 放行到 Router（默认 store → 503；R7-25 起无占位）
    for i in 0..3 {
        let resp = handle(req(), &cfg, &ctx);
        assert_eq!(resp.status, 503, "hit {i}: {}", resp.body);
    }

    // 第 max+1 次 → 429 + Retry-After: 60
    let resp = handle(req(), &cfg, &ctx);
    assert_eq!(resp.status, 429, "{}", resp.body);
    assert_eq!(resp.body, "{\"error\":\"rate_limit_exceeded\"}");
    assert_eq!(
        resp.get_header_ref("retry-after"),
        Some("60"),
        "Retry-After header missing: {:?}",
        resp.headers
    );

    // 被拒不再计入窗口：立刻再打仍 429
    let resp = handle(req(), &cfg, &ctx);
    assert_eq!(resp.status, 429);

    // FixedClock 推进一个窗口 → 恢复放行（仍是 503）
    c.advance(60);
    let resp = handle(req(), &cfg, &ctx);
    assert_eq!(
        resp.status, 503,
        "window must slide after 60s: {}",
        resp.body
    );
}

trait HttpResponseExt {
    fn get_header_ref(&self, name: &str) -> Option<&str>;
}

impl HttpResponseExt for shm_http::HttpResponse {
    fn get_header_ref(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

// ------------------------------------------------------------------ #10 ROUTES == golden（85 条集合相等）

#[test]
fn routes_table_equals_golden_exactly() {
    let golden_path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../golden/http_routes.json");
    let text = std::fs::read_to_string(&golden_path)
        .unwrap_or_else(|e| panic!("read {}: {e}", golden_path.display()));
    let golden: serde_json::Value = serde_json::from_str(&text).expect("golden JSON");
    let golden_list = golden.as_array().expect("golden must be an array");

    let golden_set: BTreeSet<(String, String)> = golden_list
        .iter()
        .map(|entry| {
            (
                entry["method"].as_str().expect("method").to_string(),
                entry["path"].as_str().expect("path").to_string(),
            )
        })
        .collect();
    assert_eq!(golden_list.len(), 85, "golden must list 85 routes");
    assert_eq!(golden_set.len(), 85, "golden routes must be unique");

    // ROUTES 恰 85 条、无重复，且集合与 golden 完全相等（无多无漏 + method/path 逐条一致）
    assert_eq!(ROUTES.len(), 85, "ROUTES.len() must be 85");
    let ours: BTreeSet<(String, String)> = ROUTES
        .iter()
        .map(|r| (r.method.to_string(), r.template.to_string()))
        .collect();
    assert_eq!(
        ours.len(),
        ROUTES.len(),
        "ROUTES must not contain duplicates"
    );

    let missing: Vec<_> = golden_set.difference(&ours).collect();
    let extra: Vec<_> = ours.difference(&golden_set).collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "route table drift: missing_from_ROUTES={missing:?} extra_in_ROUTES={extra:?}"
    );

    // 每条路由的 params 与模板里 `{...}` 名逐一/按序一致；且每段必须是合法占位符或 literal
    for route in ROUTES {
        let names: Vec<&str> = route
            .template
            .split('/')
            .filter_map(|seg| seg.strip_prefix('{').and_then(|s| s.strip_suffix('}')))
            .collect();
        assert_eq!(
            route.params,
            names.as_slice(),
            "params mismatch for {} {}",
            route.method,
            route.template
        );
        for name in route.params {
            assert!(!name.is_empty(), "empty param in {}", route.template);
        }
    }

    // 85 条全部 Implemented（R7-25 起无占位）
    let implemented: BTreeSet<(String, String)> = ROUTES
        .iter()
        .filter(|r| matches!(r.target, RouteTarget::Implemented(_)))
        .map(|r| (r.method.to_string(), r.template.to_string()))
        .collect();
    let expected_implemented: BTreeSet<(String, String)> = [
        ("POST", "/memories/episodes"),
        ("POST", "/memories/retrieve"),
        ("POST", "/search/vector"),
        ("GET", "/health"),
        ("POST", "/memories/sensory"),
        ("POST", "/memories/episodes/batch"),
        ("POST", "/memories/promote"),
        ("POST", "/memories/supersede"),
        ("POST", "/memories/amend"),
        ("GET", "/memories/history/{node_id}"),
        ("POST", "/memories/passages"),
        ("POST", "/memories/feedback"),
        ("POST", "/query"),
        ("POST", "/memories/dream/trigger"),
        ("POST", "/dream/reset"),
        ("POST", "/dream/notify"),
        ("GET", "/dream/candidates"),
        ("GET", "/dream/candidates/{dream_id}"),
        ("POST", "/dream/candidates/{dream_id}/apply"),
        ("POST", "/dream/candidates/{dream_id}/discard"),
        ("POST", "/episodes/{episode_id}/archive"),
        ("POST", "/episodes/{episode_id}/restore"),
        ("GET", "/memories/audit/{node_id}"),
        ("GET", "/metrics"),
        ("GET", "/api/health"),
        ("GET", "/api/version"),
        ("POST", "/memories/visual"),
        ("POST", "/memories/multimodal"),
        ("DELETE", "/memories/namespace/{namespace}"),
        ("POST", "/batch/relations"),
        ("POST", "/sessions/{session_id}/working-memory"),
        ("GET", "/sessions/{session_id}/working-memory"),
        ("DELETE", "/sessions/{session_id}/working-memory"),
        ("GET", "/ontology/entity/{entity_id}/relations"),
        ("GET", "/ontology/entity/{entity_id}/relations/neighbors"),
        // R7-23: 28 条（ontology 16 + communities 2 + hyperedges 5 + conflicts 5）
        ("GET", "/communities"),
        ("GET", "/communities/{community_id}"),
        ("GET", "/conflicts"),
        ("POST", "/conflicts/{conflict_id}/resolve"),
        ("POST", "/conflicts/resolve-all"),
        ("POST", "/conflicts/reconcile"),
        ("GET", "/conflicts/reconcile/log"),
        ("POST", "/hyperedges"),
        ("GET", "/hyperedges/{hyperedge_id}"),
        ("GET", "/nodes/{node_id}/hyperedges"),
        ("GET", "/hyperedges"),
        ("GET", "/hyperedges/by-node/{node_id}"),
        ("POST", "/ontology/types"),
        ("GET", "/ontology/types"),
        ("GET", "/ontology/types/{name}"),
        ("DELETE", "/ontology/types/{name}"),
        ("POST", "/ontology/edges"),
        ("GET", "/ontology/edges"),
        ("GET", "/ontology/edges/{name}"),
        ("DELETE", "/ontology/edges/{name}"),
        ("GET", "/ontology/stats"),
        ("POST", "/ontology/discover"),
        ("POST", "/ontology/discover/apply"),
        ("GET", "/ontology/export"),
        ("POST", "/ontology/match"),
        ("POST", "/ontology/relations/extract"),
        ("POST", "/ontology/evolve"),
        ("GET", "/ontology/entity/{entity_id}/attributes"),
        // R7-24: 6 条系统/记忆读路由
        ("GET", "/sessions/{session_id}/memories"),
        ("GET", "/evidence/stats"),
        ("POST", "/index/rebuild"),
        ("GET", "/procedural/patterns"),
        ("GET", "/conceptual/concepts"),
        ("POST", "/conceptual/analyze"),
        // R7-25: 4 条 visual/episodes 读路由
        ("GET", "/memories/visual"),
        ("GET", "/memories/visual/{visual_id}"),
        ("GET", "/memories/visual/{visual_id}/heatmap"),
        ("GET", "/memories/episodes/{episode_id}"),
        ("POST", "/memory/write"),
        ("POST", "/memory/store_episode"),
        ("POST", "/memory/retrieve"),
        ("POST", "/memory/search"),
        ("GET", "/memory/health"),
        ("POST", "/memory/dream"),
        ("GET", "/.well-known/agent-card.json"),
        ("GET", "/dashboard"),
        ("GET", "/dashboard/api/overview"),
        ("GET", "/dashboard/api/memories"),
        ("GET", "/dashboard/api/dreams"),
        ("GET", "/dashboard/api/logs"),
    ]
    .iter()
    .map(|(m, p)| (m.to_string(), p.to_string()))
    .collect();
    assert_eq!(implemented, expected_implemented, "implemented set drift");
    assert_eq!(implemented.len(), 85);
    assert_eq!(
        ROUTES.len() - implemented.len(),
        0,
        "R7-25 起无 Placeholder（85 条全部 Implemented）"
    );
}

// ------------------------------------------------------------------ #11 无 Placeholder 变体（R7-25 起）

#[test]
fn all_routes_are_implemented_no_placeholder_variant() {
    assert_eq!(ROUTES.len(), 85);
    assert!(
        ROUTES
            .iter()
            .all(|r| matches!(r.target, RouteTarget::Implemented(_))),
        "R7-25 起无 Placeholder：85 条必须全部 Implemented"
    );

    // 原 4 条占位样本现在都可直达 handler（默认 store → 503，非 501/404）
    let c = Arc::new(FixedClock::new(0));
    let clock: Arc<dyn Clock> = c.clone();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());
    for path in [
        "/memories/visual",
        "/memories/visual/v-1",
        "/memories/visual/v-1/heatmap",
        "/memories/episodes/ep_x",
    ] {
        let resp = handle(
            HttpRequest::new("GET", path).header("Authorization", "Bearer secret"),
            &cfg,
            &ctx,
        );
        assert_eq!(resp.status, 503, "{path}: {}", resp.body);
        assert_eq!(resp.body, "{\"detail\":\"GraphLite store not available\"}");
    }
}

// ------------------------------------------------------------------ R7 回归闸：85 条路由逐条可达（无 404/501 漏网）

#[test]
fn r7_routes_are_dispatched_not_placeholder() {
    let c = Arc::new(FixedClock::new(0));
    let clock: Arc<dyn Clock> = c.clone();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());

    // 预置一条梦境候选，供 /dream/candidates/{dream_id}* 带参路由命中（避免 404）
    ctx.candidates.save(shm_http::DreamCandidateRecord {
        dream_id: "dream_seed".to_string(),
        created_at: 0.0,
        trigger_mode: "manual".to_string(),
        stats: BTreeMap::new(),
        community_count: 0,
        prune_count: 0,
        conflict_count: 0,
        community_summaries: Vec::new(),
        prune_ops: Vec::new(),
        merge_ops: Vec::new(),
        applied: false,
        discarded: false,
    });

    // 85 条契约路由 × 各一条合法请求：均不得返回 501（占位，R7-25 已无）或 404（未命中）
    let cases: Vec<(&str, &str, &str)> = vec![
        // ── 核心读/写路由（R1–R5）
        ("GET", "/health", ""),
        ("GET", "/metrics", ""),
        ("GET", "/api/health", ""),
        ("GET", "/api/version", ""),
        ("POST", "/query", r#"{"query":"RETURN 1"}"#),
        ("POST", "/memories/episodes", r#"{"content":"x"}"#),
        ("POST", "/memories/episodes/batch", r#"{"episodes":[]}"#),
        ("GET", "/memories/episodes/ep-1", ""),
        ("POST", "/memories/sensory", r#"{"content":"x"}"#),
        ("POST", "/memories/multimodal", r#"{"text":"hi"}"#),
        ("POST", "/memories/promote", r#"{"episode_id":"known-1"}"#),
        (
            "POST",
            "/memories/supersede",
            r#"{"old":"known-1","new":null}"#,
        ),
        (
            "POST",
            "/memories/amend",
            r#"{"old":"known-1","new":"known-2"}"#,
        ),
        ("GET", "/memories/history/known-1", ""),
        ("POST", "/memories/passages", r#"{"query":"q"}"#),
        (
            "POST",
            "/memories/feedback",
            r#"{"retrieval_id":"r:1","useful":[]}"#,
        ),
        ("POST", "/episodes/ep-1/archive", ""),
        ("POST", "/episodes/ep-1/restore", ""),
        ("POST", "/memories/retrieve", r#"{"query":"q"}"#),
        ("POST", "/search/vector", r#"{"query":"q","limit":5}"#),
        ("DELETE", "/memories/namespace/ns-1", ""),
        ("POST", "/batch/relations", r#"{"relations":[]}"#),
        (
            "POST",
            "/memories/visual",
            r#"{"image_base64":"aGVsbG8=","caption":"x"}"#,
        ),
        ("GET", "/memories/visual", ""),
        ("GET", "/memories/visual/v-1", ""),
        ("GET", "/memories/visual/v-1/heatmap", ""),
        ("GET", "/memories/audit/node-1", ""),
        ("POST", "/sessions/s-1/working-memory", r#"{"content":"x"}"#),
        ("GET", "/sessions/s-1/working-memory", ""),
        ("DELETE", "/sessions/s-1/working-memory", ""),
        ("GET", "/ontology/entity/e-1/relations", ""),
        ("GET", "/ontology/entity/e-1/relations/neighbors", ""),
        // ── R6 dream
        ("POST", "/memories/dream/trigger", "{}"),
        ("POST", "/dream/reset", "{}"),
        ("POST", "/dream/notify", r#"{"node_ids":[]}"#),
        ("GET", "/dream/candidates", ""),
        ("GET", "/dream/candidates/dream_seed", ""),
        ("POST", "/dream/candidates/dream_seed/apply", ""),
        ("POST", "/dream/candidates/dream_seed/discard", ""),
        ("POST", "/ontology/types", r#"{"name":"GateType"}"#),
        ("GET", "/ontology/types", ""),
        ("GET", "/ontology/types/Person", ""),
        ("DELETE", "/ontology/types/GateMissing", ""),
        ("POST", "/ontology/edges", r#"{"name":"GateEdge"}"#),
        ("GET", "/ontology/edges", ""),
        ("GET", "/ontology/edges/FOLLOWS", ""),
        ("DELETE", "/ontology/edges/GateMissing", ""),
        ("GET", "/ontology/stats", ""),
        ("GET", "/communities", ""),
        ("GET", "/communities/c-1", ""),
        (
            "POST",
            "/hyperedges",
            r#"{"type":"episode","member_ids":["a","b"]}"#,
        ),
        ("GET", "/hyperedges/h-1", ""),
        ("GET", "/hyperedges", ""),
        ("GET", "/hyperedges/by-node/n-1", ""),
        ("GET", "/nodes/n-1/hyperedges", ""),
        ("GET", "/conflicts", ""),
        ("POST", "/conflicts/c-1/resolve", ""),
        ("POST", "/conflicts/resolve-all", ""),
        (
            "POST",
            "/conflicts/reconcile",
            r#"{"node_id":"n","data":{"a":1}}"#,
        ),
        ("GET", "/conflicts/reconcile/log", ""),
        ("POST", "/ontology/discover", ""),
        ("POST", "/ontology/discover/apply", ""),
        ("GET", "/ontology/export", ""),
        ("POST", "/ontology/match", r#"{"other_ontology":{}}"#),
        ("POST", "/ontology/relations/extract", r#"{"text":"hi"}"#),
        ("POST", "/ontology/evolve", "{}"),
        ("GET", "/ontology/entity/e-1/attributes", ""),
        // R7-24: 6 条系统/记忆读路由
        ("GET", "/sessions/s-1/memories", ""),
        ("GET", "/evidence/stats", ""),
        ("POST", "/index/rebuild", ""),
        ("GET", "/procedural/patterns", ""),
        ("GET", "/conceptual/concepts", ""),
        ("POST", "/conceptual/analyze", ""),
        ("POST", "/memory/write", r#"{"query":"q"}"#),
        ("POST", "/memory/store_episode", r#"{"query":"q"}"#),
        ("POST", "/memory/retrieve", r#"{"query":"q"}"#),
        ("POST", "/memory/search", r#"{"query":"q"}"#),
        ("GET", "/memory/health", ""),
        ("POST", "/memory/dream", r#"{"query":"q"}"#),
        ("GET", "/.well-known/agent-card.json", ""),
        ("GET", "/dashboard", ""),
        ("GET", "/dashboard/api/overview", ""),
        ("GET", "/dashboard/api/memories", ""),
        ("GET", "/dashboard/api/dreams", ""),
        ("GET", "/dashboard/api/logs", ""),
        // R7-25: 4 条 visual/episodes 读路由（本清单已在上方覆盖，此处补 4 条确保 85 全覆盖）
        // 注：与上方 "核心读/写路由" 中的 visual/episodes 条目重复计数，故下方断言按 85 校验。
    ];
    assert_eq!(cases.len(), 85, "85 条契约路由逐条一请求");
    for (method, path, body) in cases {
        let mut req = HttpRequest::new(method, path).header("Authorization", "Bearer secret");
        if !body.is_empty() {
            req = req.json(body);
        }
        let resp = handle(req, &cfg, &ctx);
        assert_ne!(
            resp.status, 501,
            "{method} {path} still Placeholder: {}",
            resp.body
        );
        assert_ne!(
            resp.status, 404,
            "{method} {path} not matched/not found: {}",
            resp.body
        );
        let content_type = resp.headers.get("content-type").map(String::as_str);
        if path == "/metrics" {
            // /metrics 契约是 Prometheus text/plain（endpoints.rs #5 逐字节锁定），非 JSON。
            assert_eq!(
                content_type,
                Some("text/plain; charset=utf-8"),
                "{method} {path}"
            );
        } else if path == "/ontology/export" {
            assert_eq!(
                content_type,
                Some("text/turtle; charset=utf-8"),
                "{method} {path}"
            );
        } else if path == "/dashboard" {
            assert_eq!(content_type, Some("text/html; charset=utf-8"));
        } else {
            assert_eq!(content_type, Some("application/json"), "{method} {path}");
        }
    }
}

// ------------------------------------------------------------------ #12 未知路由 → 404

#[test]
fn unknown_routes_return_404() {
    let c = Arc::new(FixedClock::new(0));
    let clock: Arc<dyn Clock> = c.clone();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());

    for req in [
        HttpRequest::new("GET", "/nope").header("Authorization", "Bearer secret"),
        // method 不在契约内（仅 POST 注册）
        HttpRequest::new("GET", "/episodes/ep-1/restore").header("Authorization", "Bearer secret"),
        // 段数不等
        HttpRequest::new("GET", "/memories/audit/a/b").header("Authorization", "Bearer secret"),
    ] {
        let label = format!("{} {}", req.method, req.path);
        let resp = handle(req, &cfg, &ctx);
        assert_eq!(resp.status, 404, "{label}: {}", resp.body);
        assert_eq!(resp.body, "{\"detail\":\"Not Found\"}", "{label}");
    }
}

// ------------------------------------------------------------------ #13 带参匹配 + 参数捕获

#[test]
fn param_routes_match_and_capture() {
    // 直接断言模板匹配与参数捕获（不依赖 handler 行为）
    let (route, captured) = match_route("POST", "/episodes/ep-42/restore").expect("restore match");
    assert_eq!(route.template, "/episodes/{episode_id}/restore");
    assert_eq!(captured, vec![("episode_id", "ep-42")]);

    let (route, captured) = match_route("GET", "/memories/audit/node-9").expect("audit match");
    assert_eq!(route.template, "/memories/audit/{node_id}");
    assert_eq!(captured, vec![("node_id", "node-9")]);

    // `{param}` 单段非空、不跨段、段数不等不匹配
    assert!(
        match_route("POST", "/episodes//restore").is_none(),
        "empty segment"
    );
    assert!(
        match_route("POST", "/episodes/a/b/restore").is_none(),
        "{{param}} must not cross '/'"
    );
    assert!(
        match_route("POST", "/episodes/ep-42/restoreX").is_none(),
        "literal must match exactly"
    );
    assert!(
        match_route("GET", "/episodes/ep-42/restore").is_none(),
        "method mismatch"
    );
    assert!(
        match_route("GET", "/memories/audit/").is_none(),
        "trailing empty segment"
    );

    // 端到端：参数确实传进 handler（store 里预置已知 id → 200 + 回显捕获值）
    let c = Arc::new(FixedClock::new(0));
    let clock: Arc<dyn Clock> = c.clone();
    let cfg = admin_cfg();
    let ctx = ctx_with_known(clock, &["ep-42", "node-9"]);

    let resp = handle(
        HttpRequest::new("POST", "/episodes/ep-42/restore")
            .header("Authorization", "Bearer secret"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert!(
        resp.body.contains("\"episode_id\":\"ep-42\""),
        "{}",
        resp.body
    );

    // R7-25：默认 store 无 audit 后端 → 503（非 404），参数确实进 handler
    let resp = handle(
        HttpRequest::new("GET", "/memories/audit/node-9").header("Authorization", "Bearer secret"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert!(
        resp.body.contains("Audit chain not available"),
        "{}",
        resp.body
    );

    // 未知参数值 → 同样 503（audit 永不 404，D-audit-404）
    let resp = handle(
        HttpRequest::new("GET", "/memories/audit/zzz").header("Authorization", "Bearer secret"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert!(
        resp.body.contains("Audit chain not available"),
        "{}",
        resp.body
    );

    // fake store 支持 audit → 200 含 node_id（回显捕获参数）
    let clock2: Arc<dyn Clock> = c.clone();
    let ctx = ctx_with_audit(clock2);
    let resp = handle(
        HttpRequest::new("GET", "/memories/audit/node-9").header("Authorization", "Bearer secret"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert!(
        resp.body.contains("\"node_id\":\"node-9\""),
        "{}",
        resp.body
    );

    // 空段 → 404（不匹配任何路由）
    let resp = handle(
        HttpRequest::new("POST", "/episodes//restore").header("Authorization", "Bearer secret"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 404);
    assert_eq!(resp.body, "{\"detail\":\"Not Found\"}");
}
