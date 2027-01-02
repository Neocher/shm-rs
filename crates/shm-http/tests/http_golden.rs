//! TASK-20261224-30 — HTTP golden 全绿（design §8 20 条 + 状态码矩阵 + 顺序敏感）。
//!
//! hermetic：不起 server、不 bind 端口，构造 `HttpRequest` 直调 `handle()`，注入 `FixedClock`。

use std::sync::Arc;

use serde_json::Value;
use shm_engine::PipelineOutcome;
use shm_http::{
    AppContext, AuditOperation, AuditTrace, BodySizeLimit, Clock, FixedClock, HttpConfig,
    HttpRequest, InMemoryRetrievalBackend, InMemoryStoreBackend, InMemoryWriterBackend,
    RateLimitConfig, RateLimiter, StoreBackend, TokenInfo, handle,
};

/// 默认 + admin token。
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

/// 默认 + readonly token。
fn readonly_cfg() -> HttpConfig {
    let mut cfg = HttpConfig::default();
    cfg.auth.tokens.insert(
        "ro".to_string(),
        TokenInfo {
            scope: "readonly".to_string(),
        },
    );
    cfg
}

fn make_ctx(clock: Arc<dyn Clock>, rl: RateLimitConfig) -> AppContext {
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(InMemoryRetrievalBackend),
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

fn post(path: &str, body: &str) -> HttpRequest {
    HttpRequest::new("POST", path).json(body)
}

// ── 1. /health 200 含全部 golden 键 ──────────────────────────────────────────
#[test]
fn health_contains_all_golden_keys() {
    let (_c, clock) = default_clock();
    let cfg = HttpConfig::default();
    let ctx = make_ctx(clock, default_rl());
    let resp = handle(HttpRequest::new("GET", "/health"), &cfg, &ctx);
    assert_eq!(resp.status, 200);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    let golden = include_str!("../../../golden/health.json");
    let keys: Value = serde_json::from_str(golden).unwrap();
    let required = keys["keys"].as_array().unwrap();
    // `record_if_present`（如 `community_metrics.*`）键「有值才录，可缺省」（P2=A）。
    let optional: Vec<&str> = keys["record_if_present"]
        .as_array()
        .map(|a| a.iter().filter_map(|x| x.as_str()).collect())
        .unwrap_or_default();
    for k in required {
        let path = k.as_str().unwrap();
        if optional.iter().any(|pat| is_record_if_present(pat, path)) {
            continue;
        }
        assert!(has_dot_path(&v, path), "missing health key: {path}");
    }
    // status ∈ {ok,degraded,error}
    let status = v["status"].as_str().unwrap();
    assert!(matches!(status, "ok" | "degraded" | "error"));
}

/// `record_if_present` 通配匹配：`community_metrics.*` 匹配任意 `community_metrics.<seg>`。
fn is_record_if_present(pattern: &str, path: &str) -> bool {
    match pattern.strip_suffix(".*") {
        Some(prefix) => path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('.') && rest.len() > 1),
        None => pattern == path,
    }
}

fn has_dot_path(v: &Value, path: &str) -> bool {
    let mut cur = v;
    for seg in path.split('.') {
        match cur.get(seg) {
            Some(next) => cur = next,
            None => return false,
        }
    }
    true
}

// ── 2. 无 token → 401 ───────────────────────────────────────────────────────
#[test]
fn no_token_401() {
    let (_c, clock) = default_clock();
    let cfg = HttpConfig::default();
    let ctx = make_ctx(clock, default_rl());
    let resp = handle(
        post("/memories/episodes", "{\"content\":\"x\"}"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 401);
    assert_eq!(resp.body, "{\"error\":\"unauthorized\"}");
}

// ── 3. readonly scope POST → 403 ────────────────────────────────────────────
#[test]
fn readonly_scope_post_403() {
    let (_c, clock) = default_clock();
    let cfg = readonly_cfg();
    let ctx = make_ctx(clock, default_rl());
    let req =
        post("/memories/episodes", "{\"content\":\"x\"}").header("Authorization", "Bearer ro");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 403);
    assert_eq!(
        resp.body,
        "{\"error\":\"insufficient_scope\",\"required\":\"admin scope for write operations\",\"got\":\"readonly\"}"
    );
}

// ── 4. 同 IP 打满 → 429 + Retry-After:60 ────────────────────────────────────
#[test]
fn rate_limit_429() {
    let (clock, dyn_clock) = default_clock();
    let mut cfg = admin_cfg();
    cfg.rate_limit.max = 1;
    let ctx = make_ctx(dyn_clock, cfg.rate_limit);
    let req =
        post("/memories/episodes", "{\"content\":\"x\"}").header("Authorization", "Bearer secret");
    let first = handle(req.clone(), &cfg, &ctx);
    assert_eq!(first.status, 200);
    let second = handle(req, &cfg, &ctx);
    assert_eq!(second.status, 429);
    assert_eq!(second.body, "{\"error\":\"rate_limit_exceeded\"}");
    assert_eq!(
        second.headers.get("retry-after").map(|s| s.as_str()),
        Some("60")
    );
    // 推进窗口 → 再次放行
    clock.advance(60);
    let third = handle(
        post("/memories/episodes", "{\"content\":\"x\"}").header("Authorization", "Bearer secret"),
        &cfg,
        &ctx,
    );
    assert_eq!(third.status, 200);
}

// ── 5. Content-Length 超限 → 413 ────────────────────────────────────────────
#[test]
fn body_too_large_413() {
    let (_c, clock) = default_clock();
    let mut cfg = admin_cfg();
    cfg.body_size = BodySizeLimit { max_body: 1024 };
    let ctx = make_ctx(clock, default_rl());
    let req = post("/memories/episodes", "{}").header("Content-Length", "2048");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 413);
    assert_eq!(
        resp.body,
        "{\"error\":\"request_too_large\",\"detail\":\"Max body size: 1024 bytes\"}"
    );
}

// ── 6. 非法 Content-Length → 400 ────────────────────────────────────────────
#[test]
fn invalid_content_length_400() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());
    for cl in ["abc", "-1"] {
        let req = post("/memories/episodes", "{}").header("Content-Length", cl);
        let resp = handle(req, &cfg, &ctx);
        assert_eq!(resp.status, 400);
        assert_eq!(
            resp.body,
            format!("{{\"error\":\"bad_request\",\"detail\":\"Invalid Content-Length: '{cl}'\"}}")
        );
    }
}

// ── 7. BlockedByDefense → 403 ───────────────────────────────────────────────
#[test]
fn blocked_by_defense_403() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let mut ctx = make_ctx(clock, default_rl());
    ctx.writer = Box::new(InMemoryWriterBackend::new(
        PipelineOutcome::BlockedByDefense {
            reason: "x".to_string(),
        },
    ));
    let req =
        post("/memories/episodes", "{\"content\":\"hi\"}").header("Authorization", "Bearer secret");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 403);
    assert_eq!(
        resp.body,
        "{\"error\":\"blocked_by_defense\",\"reason\":\"x\"}"
    );
}

// ── 8. WriteQueueBusy → 503 ─────────────────────────────────────────────────
#[test]
fn write_queue_busy_503() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let mut ctx = make_ctx(clock, default_rl());
    ctx.writer = Box::new(InMemoryWriterBackend::new(PipelineOutcome::Error(
        "write queue busy".to_string(),
    )));
    let req =
        post("/memories/episodes", "{\"content\":\"hi\"}").header("Authorization", "Bearer secret");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 503);
    assert_eq!(resp.body, "{\"detail\":\"write queue busy\"}");
}

// ── 9. 缺 content → 422 ─────────────────────────────────────────────────────
#[test]
fn missing_content_422() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());
    let req = post("/memories/episodes", "{}").header("Authorization", "Bearer secret");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 422);
    assert!(resp.body.starts_with("{\"detail\""));
}

// ── 10. 成功 → 200 字段序/名对齐 golden ─────────────────────────────────────
#[test]
fn episodes_success_200_field_order() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());
    let req = post(
        "/memories/episodes",
        "{\"content\":\"hello\",\"source\":\"test\",\"force_promote\":true}",
    )
    .header("Authorization", "Bearer secret");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 200);
    let fields = [
        "\"episode_id\"",
        "\"content\"",
        "\"tau_initial\"",
        "\"tau_decay_seconds\"",
        "\"created_at\"",
        "\"source\"",
        "\"status\"",
        "\"error\"",
    ];
    let mut prev = 0usize;
    for f in fields {
        let pos = resp.body.find(f).expect(f);
        assert!(pos >= prev, "字段序错乱: {f}");
        prev = pos;
    }
    assert!(resp.body.contains("\"status\":\"created\""));
    assert!(resp.body.contains("\"error\":null"));
}

// ── 11. retrieve 成功 ───────────────────────────────────────────────────────
#[test]
fn retrieve_success_200() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());
    let req = post("/memories/retrieve", "{\"query\":\"remember this\"}")
        .header("Authorization", "Bearer secret");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 200);
    assert_eq!(
        resp.body,
        "{\"results\":[],\"degraded\":false,\"strategy\":\"auto\",\"query\":\"remember this\"}"
    );
}

// ── 12. search/vector 成功 ──────────────────────────────────────────────────
#[test]
fn search_vector_success_200() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());
    let req = post("/search/vector", "{\"query\":\"q\",\"limit\":5}")
        .header("Authorization", "Bearer secret");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 200);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert!(v["results"].is_array());
    assert!(v["faiss_id"].is_number());
}

// ── 13. /query 合法 MATCH → 过白名单，但没有执行引擎 → 503 ─────────────────────────────────────────────
#[test]
fn query_readonly_passes_whitelist_then_503() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());
    let req = post("/query", "{\"query\":\"MATCH (n) RETURN n\"}")
        .header("Authorization", "Bearer secret");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 503);
    assert_eq!(
        resp.body,
        "{\"detail\":\"Query execution is not implemented in this server\"}"
    );
}

// ── 14. /query 非 MATCH → 400 ───────────────────────────────────────────────
#[test]
fn query_non_match_400() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());
    let req = post("/query", "{\"query\":\"RETURN 1\"}").header("Authorization", "Bearer secret");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 400);
    assert_eq!(
        resp.body,
        "{\"detail\":\"Only read-only MATCH queries are allowed\"}"
    );
}

// ── 15. /query 写关键字 + 注释绕过 → 400 ────────────────────────────────────
#[test]
fn query_write_keyword_400() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());
    for q in ["MATCH (n) DELETE n", "MATCH (n) /* x */ DELETE n"] {
        let req = post("/query", &format!("{{\"query\":\"{q}\"}}"))
            .header("Authorization", "Bearer secret");
        let resp = handle(req, &cfg, &ctx);
        assert_eq!(resp.status, 400);
        assert_eq!(resp.body, "{\"detail\":\"Write query blocked: DELETE\"}");
    }
}

// ── 16. /query 字符串内写关键字 → 不被拦（503 而非 400） ───────────────────────────────────────
#[test]
fn query_string_literal_not_blocked() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());
    let req = post("/query", "{\"query\":\"MATCH (n) RETURN \\\"DELETE\\\"\"}")
        .header("Authorization", "Bearer secret");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 503);
    assert_eq!(
        resp.body,
        "{\"detail\":\"Query execution is not implemented in this server\"}"
    );
}

// ── 17. 未知路径 → 404 ──────────────────────────────────────────────────────
#[test]
fn unknown_path_404() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());
    let resp = handle(
        HttpRequest::new("GET", "/nope").header("Authorization", "Bearer secret"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 404);
    assert_eq!(resp.body, "{\"detail\":\"Not Found\"}");
}

// ── 18. audit（R7-25：后端不可用 → 503；可用 → 200 真实形状；未知节点 → operations:[]，永不 404）──
#[test]
fn audit_known_and_unknown() {
    // 默认 store 无 audit 后端 → 503
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock.clone(), default_rl());
    let unavailable_resp = handle(
        HttpRequest::new("GET", "/memories/audit/node-1").header("Authorization", "Bearer secret"),
        &cfg,
        &ctx,
    );
    assert_eq!(unavailable_resp.status, 503, "{}", unavailable_resp.body);
    assert_eq!(
        unavailable_resp.body,
        "{\"detail\":\"Audit chain not available\"}"
    );

    // fake store 支持 audit → 200 真实形状（D-audit-shape）
    struct AuditStore;
    impl StoreBackend for AuditStore {
        fn node_exists(&self, _id: &str) -> bool {
            false
        }
        fn get_audit_trace(&self, node_id: &str) -> Option<AuditTrace> {
            Some(AuditTrace {
                node_id: node_id.to_string(),
                operations: vec![AuditOperation {
                    op_type: "create".to_string(),
                    node_id: node_id.to_string(),
                    old_value: None,
                    new_value: Some("v".to_string()),
                    reason: "explicit".to_string(),
                }],
                chain_verified: true,
                total_blocks: 2,
            })
        }
    }
    let mut ok_ctx = make_ctx(clock.clone(), default_rl());
    ok_ctx.store = Box::new(AuditStore);
    let ok = handle(
        HttpRequest::new("GET", "/memories/audit/node-1").header("Authorization", "Bearer secret"),
        &cfg,
        &ok_ctx,
    );
    assert_eq!(ok.status, 200, "{}", ok.body);
    let body: Value = serde_json::from_str(&ok.body).expect("audit 200 JSON");
    assert_eq!(body["node_id"], "node-1");
    assert_eq!(body["chain_verified"], true);
    assert_eq!(body["total_blocks"], 2);
    assert_eq!(body["operations"].as_array().expect("ops").len(), 1);
    assert_eq!(body["operations"][0]["op_type"], "create");
    assert!(
        body.get("chain").is_none() && body.get("blocks").is_none(),
        "占位字段 chain/blocks 必须移除: {}",
        ok.body
    );

    // 未知节点 → 200 operations:[]（永不 404，D-audit-404）
    struct EmptyAuditStore;
    impl StoreBackend for EmptyAuditStore {
        fn node_exists(&self, _id: &str) -> bool {
            false
        }
        fn get_audit_trace(&self, node_id: &str) -> Option<AuditTrace> {
            Some(AuditTrace {
                node_id: node_id.to_string(),
                operations: vec![],
                chain_verified: false,
                total_blocks: 0,
            })
        }
    }
    let mut unknown_ctx = make_ctx(clock.clone(), default_rl());
    unknown_ctx.store = Box::new(EmptyAuditStore);
    let unknown = handle(
        HttpRequest::new("GET", "/memories/audit/node-2").header("Authorization", "Bearer secret"),
        &cfg,
        &unknown_ctx,
    );
    assert_eq!(unknown.status, 200, "{}", unknown.body);
    let ub: Value = serde_json::from_str(&unknown.body).expect("audit 200 JSON");
    assert_eq!(ub["operations"], serde_json::json!([]));
    assert_eq!(ub["node_id"], "node-2");
}

// ── 19. 确定性：同请求同 cfg → byte 级一致 ──────────────────────────────────
#[test]
fn deterministic() {
    let (_c, clock) = default_clock();
    let cfg = HttpConfig::default();
    let ctx = make_ctx(clock, default_rl());
    let req = HttpRequest::new("GET", "/health");
    let a = handle(req.clone(), &cfg, &ctx);
    let b = handle(req, &cfg, &ctx);
    // R9-11（孔明裁定 A）：`stats.memory.rss_mb` / `stats.memory.vms_mb` 是每次真读 /proc 的易变值；
    // 比较前把这两字段归零（仅在存在时，保留 number 类型），其余字段（含 FixedClock 固定
    // timestamp）仍逐字节一致。
    let norm = |body: &str| -> String {
        let mut v: Value = serde_json::from_str(body).expect("health body JSON");
        for key in ["rss_mb", "vms_mb"] {
            if let Some(slot) = v
                .get_mut("stats")
                .and_then(|s| s.get_mut("memory"))
                .and_then(|m| m.get_mut(key))
                .filter(|s| s.is_number())
            {
                *slot = serde_json::json!(0);
            }
        }
        v.to_string()
    };
    assert_eq!(norm(&a.body), norm(&b.body));
}

// ── 20. 免认证白名单 /health 无 token 不 401 ────────────────────────────────
#[test]
fn health_skip_auth() {
    let (_c, clock) = default_clock();
    let cfg = HttpConfig::default();
    let ctx = make_ctx(clock, default_rl());
    let resp = handle(HttpRequest::new("GET", "/health"), &cfg, &ctx);
    assert_eq!(resp.status, 200);
}

// ── PM#2: 状态码矩阵全覆盖（9 码） ──────────────────────────────────────────
#[test]
fn status_code_matrix_covers_all() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock.clone(), default_rl());
    let mut codes: std::collections::BTreeSet<u16> = std::collections::BTreeSet::new();

    // 200
    codes.insert(
        handle(
            HttpRequest::new("GET", "/health").header("Authorization", "Bearer secret"),
            &cfg,
            &ctx,
        )
        .status,
    );
    // 400
    codes.insert(
        handle(
            post("/query", "{\"query\":\"RETURN 1\"}").header("Authorization", "Bearer secret"),
            &cfg,
            &ctx,
        )
        .status,
    );
    // 401
    codes.insert(handle(post("/memories/episodes", "{}"), &cfg, &ctx).status);
    // 403 (readonly scope)
    let ro = readonly_cfg();
    codes.insert(
        handle(
            post("/memories/episodes", "{\"content\":\"x\"}").header("Authorization", "Bearer ro"),
            &ro,
            &ctx,
        )
        .status,
    );
    // 404（未知路由，稳定不依赖 backend）
    codes.insert(
        handle(
            HttpRequest::new("GET", "/nope").header("Authorization", "Bearer secret"),
            &cfg,
            &ctx,
        )
        .status,
    );
    // 413
    codes.insert(
        handle(
            post("/memories/episodes", "{}")
                .header("Content-Length", "99999999")
                .header("Authorization", "Bearer secret"),
            &cfg,
            &ctx,
        )
        .status,
    );
    // 422
    codes.insert(
        handle(
            post("/memories/episodes", "{}").header("Authorization", "Bearer secret"),
            &cfg,
            &ctx,
        )
        .status,
    );
    // 503 (注入 Error)
    let mut c503 = make_ctx(clock.clone(), default_rl());
    c503.writer = Box::new(InMemoryWriterBackend::new(PipelineOutcome::Error(
        "down".into(),
    )));
    codes.insert(
        handle(
            post("/memories/episodes", "{\"content\":\"x\"}")
                .header("Authorization", "Bearer secret"),
            &cfg,
            &c503,
        )
        .status,
    );
    // 429 (打满)
    let c429 = make_ctx(
        clock.clone(),
        RateLimitConfig {
            window: 60,
            max: 1,
            retry_after: 60,
        },
    );
    let _ = handle(
        post("/memories/episodes", "{\"content\":\"x\"}").header("Authorization", "Bearer secret"),
        &cfg,
        &c429,
    );
    codes.insert(
        handle(
            post("/memories/episodes", "{\"content\":\"x\"}")
                .header("Authorization", "Bearer secret"),
            &cfg,
            &c429,
        )
        .status,
    );

    assert_eq!(
        codes,
        [200, 400, 401, 403, 404, 413, 422, 429, 503]
            .into_iter()
            .collect()
    );
}

// ── PM#2: 顺序敏感 — 401 先于 429 ───────────────────────────────────────────
#[test]
fn auth_before_rate_limit() {
    let (_c, clock) = default_clock();
    let mut cfg = admin_cfg();
    cfg.rate_limit.max = 1;
    let ctx = make_ctx(clock, cfg.rate_limit);
    // 打满限流（合法 token 通过 auth）
    let _ = handle(
        post("/memories/episodes", "{\"content\":\"x\"}").header("Authorization", "Bearer secret"),
        &cfg,
        &ctx,
    );
    // 无 token → 401（而非 429）
    let resp = handle(
        post("/memories/episodes", "{\"content\":\"x\"}"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 401);
}

// ── PM#2: 顺序敏感 — 413 先于 401 ───────────────────────────────────────────
#[test]
fn body_size_before_auth() {
    let (_c, clock) = default_clock();
    let mut cfg = admin_cfg();
    cfg.body_size = BodySizeLimit { max_body: 10 };
    let ctx = make_ctx(clock, default_rl());
    // 超限 + 无 token → 413（而非 401）
    let resp = handle(
        post("/memories/episodes", "{}").header("Content-Length", "100"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 413);
}
// ── PM#2: 顺序敏感 — 401 先于 404（Auth 先于 Router）─────────────────────────
#[test]
fn auth_before_router() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());
    // 无 token 打未知路径 → 401（而非 404）
    let resp = handle(HttpRequest::new("GET", "/nope"), &cfg, &ctx);
    assert_eq!(resp.status, 401);
    assert_eq!(resp.body, "{\"error\":\"unauthorized\"}");
}

// ── PM#2 建议1: /query 白名单词边界反例（`MATCHED` 不匹配 `MATCH`）────────────
#[test]
fn query_word_boundary_matched_400() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());
    let req = post("/query", "{\"query\":\"MATCHED (n) RETURN n\"}")
        .header("Authorization", "Bearer secret");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 400);
    assert_eq!(
        resp.body,
        "{\"detail\":\"Only read-only MATCH queries are allowed\"}"
    );
}
