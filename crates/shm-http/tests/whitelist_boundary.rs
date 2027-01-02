//! TASK-20261228-18 — `/query` 白名单边界 + `params` 校验（design §6 #14–#29）。
//!
//! hermetic：构造 `HttpRequest` 直调 `handle()`，无 store。真值按 Python 现跑结果。

use std::sync::Arc;

use serde_json::{Value, json};
use shm_http::{
    AppContext, Clock, FixedClock, HttpConfig, HttpRequest, InMemoryRetrievalBackend,
    InMemoryStoreBackend, InMemoryWriterBackend, RateLimitConfig, RateLimiter, TokenInfo, handle,
};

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

fn call(body: &Value) -> (u16, String) {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(InMemoryRetrievalBackend),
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
    let req = HttpRequest::new("POST", "/query")
        .json(&body.to_string())
        .header("Authorization", "Bearer secret");
    let resp = handle(req, &cfg, &ctx);
    (resp.status, resp.body)
}

fn call_query(q: &str) -> (u16, String) {
    call(&json!({"query": q}))
}

/// 过了白名单、但没有查询执行引擎。
const PASSED: &str = "{\"detail\":\"Query execution is not implemented in this server\"}";

fn assert_passes(q: &str) {
    let (status, body) = call_query(q);
    assert_eq!(status, 503, "query={q:?} 应过白名单，实际 {status} {body}");
    assert_eq!(body, PASSED, "query={q:?}");
}

fn assert_write_blocked(q: &str, kw: &str) {
    let (status, body) = call_query(q);
    assert_eq!(status, 400, "query={q:?} 应 400，实际 {status} {body}");
    assert_eq!(
        body,
        format!("{{\"detail\":\"Write query blocked: {kw}\"}}")
    );
}

// ── 14–16. 基础契约 ─────────────────────────────────────────────────────────

#[test]
fn readonly_match_passes() {
    assert_passes("MATCH (n) RETURN n");
}

#[test]
fn non_match_400() {
    let (status, body) = call_query("RETURN 1");
    assert_eq!(status, 400);
    assert_eq!(
        body,
        "{\"detail\":\"Only read-only MATCH queries are allowed\"}"
    );
}

#[test]
fn write_keyword_blocked() {
    assert_write_blocked("MATCH (n) DELETE n", "DELETE");
}

// ── 17–26. 注释/字符串/空白/拆分关键字边界 ──────────────────────────────────

#[test]
fn lowercase_write_keyword_uppercase_echo() {
    assert_write_blocked("match (n) delete n", "DELETE");
}

#[test]
fn string_literal_keyword_not_blocked() {
    assert_passes("MATCH (n) RETURN \"DELETE\"");
}

#[test]
fn block_comment_keyword_not_blocked() {
    // 若未先剥离块注释，会把注释内 DELETE 误判为写查询（抓误杀）。
    assert_passes("MATCH (n) /* DELETE */ RETURN n");
}

#[test]
fn line_comment_keyword_not_blocked() {
    // `--[^\n]*` 应整行剥掉；未剥离即查关键字会误 400。
    assert_passes("MATCH (n) -- DELETE\nRETURN n");
}

#[test]
fn double_dash_inside_string_is_not_comment() {
    assert_passes("MATCH (n) RETURN \"-- DELETE\"");
}

#[test]
fn unterminated_quote_not_blocked() {
    assert_passes("MATCH \"unterminated");
}

#[test]
fn newline_after_match_ok() {
    assert_passes("MATCH (n)\nRETURN n");
}

#[test]
fn load_csv_multi_space_blocked_normalized() {
    // `LOAD\s+CSV` 多空格命中，回显按 Rust 归一为 "LOAD CSV"（D9）。
    assert_write_blocked("MATCH (n) RETURN 1 LOAD   CSV", "LOAD CSV");
}

#[test]
fn split_write_keyword_by_comment_blocked() {
    // 注释拆分写关键字：剥离后为 `MATCH (n) DELETE n` → 命中 DELETE。
    assert_write_blocked("MATCH (n) DELE/*x*/TE n", "DELETE");
}

#[test]
fn optional_match_multi_space_ok() {
    assert_passes("OPTIONAL  MATCH (n)");
}

#[test]
fn word_boundary_matched_400() {
    let (status, body) = call_query("MATCHED (n)");
    assert_eq!(status, 400);
    assert_eq!(
        body,
        "{\"detail\":\"Only read-only MATCH queries are allowed\"}"
    );
}

// ── 28–29. params 校验 ──────────────────────────────────────────────────────

#[test]
fn params_non_object_400() {
    for params in [json!("x"), json!(42), json!([1, 2])] {
        let (status, body) = call(&json!({"query": "MATCH (n) RETURN n", "params": params}));
        assert_eq!(status, 400, "params={params}");
        assert_eq!(body, "{\"detail\":\"params must be an object\"}");
    }
}

#[test]
fn params_object_or_missing_ignored() {
    let (s1, b1) = call(&json!({"query": "MATCH (n) RETURN n", "params": {}}));
    assert_eq!((s1, b1.as_str()), (503, PASSED));
    let (s2, b2) = call(&json!({"query": "MATCH (n) RETURN n"}));
    assert_eq!((s2, b2.as_str()), (503, PASSED));
}
