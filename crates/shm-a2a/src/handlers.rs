//! A2A 7 路由 handler（纯函数）。
//!
//! 422 = Pydantic 缺 required / 类型错（`{"detail":...}` 形状）；成功字段名/顺序逐字节对齐
//! `a2a_server.py` register_routes。

use serde_json::Value;

use crate::agent_card;
use crate::request::A2aRequest;
use crate::response::{A2aResponse, fmt_f64, json_escape};
use crate::{
    A2aConfig, GatewayBackend, GatewayError, RetrieveInput, RetrieveResult, SearchInput,
    SearchResult, StoreEpisodeInput,
};

/// 7 路由（method, path）集合 —— 与 golden/a2a.json 一一对应，无缺无多。
pub const ROUTES: [(&str, &str); 7] = [
    ("POST", "/memory/write"),
    ("POST", "/memory/store_episode"),
    ("POST", "/memory/retrieve"),
    ("POST", "/memory/search"),
    ("GET", "/memory/health"),
    ("POST", "/memory/dream"),
    ("GET", "/.well-known/agent-card.json"),
];

/// 路由分发（认证/体限已在前置中间件处理）。
pub fn route(req: &A2aRequest, cfg: &A2aConfig, gw: &dyn GatewayBackend) -> A2aResponse {
    match (req.method.as_str(), req.path.as_str()) {
        ("POST", "/memory/write") => write(req, gw),
        ("POST", "/memory/store_episode") => store_episode(req, gw),
        ("POST", "/memory/retrieve") => retrieve(req, gw),
        ("POST", "/memory/search") => search(req, gw),
        ("GET", "/memory/health") => health(gw),
        ("POST", "/memory/dream") => dream(req, gw),
        ("GET", "/.well-known/agent-card.json") => agent_card::agent_card(&cfg.url, &cfg.version),
        _ => A2aResponse::json(404, r#"{"detail":"Not Found"}"#),
    }
}

fn write(req: &A2aRequest, gw: &dyn GatewayBackend) -> A2aResponse {
    let v = match parse_body(&req.body) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let content = match required_str(&v, "content") {
        Ok(c) => c,
        Err(r) => return r,
    };
    let source = match opt_str(&v, "source") {
        Ok(Some(s)) => s,
        Ok(None) => "api".to_string(),
        Err(r) => return r,
    };
    let namespace = match opt_str(&v, "namespace") {
        Ok(n) => n,
        Err(r) => return r,
    };
    let r = match gw.write_sensory(&content, &source, namespace.as_deref()) {
        Ok(r) => r,
        Err(e) => return gateway_error(e),
    };
    A2aResponse::json(
        200,
        format!(
            r#"{{"record_id":"{}","buffer_usage":{}}}"#,
            json_escape(&r.record_id),
            r.buffer_usage
        ),
    )
}

fn store_episode(req: &A2aRequest, gw: &dyn GatewayBackend) -> A2aResponse {
    let v = match parse_body(&req.body) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let content = match required_str(&v, "content") {
        Ok(c) => c,
        Err(r) => return r,
    };
    let source = match opt_str(&v, "source") {
        Ok(Some(s)) => s,
        Ok(None) => "user".to_string(),
        Err(r) => return r,
    };
    let metadata = match opt_object(&v, "metadata") {
        Ok(m) => m,
        Err(r) => return r,
    };
    let namespace = match opt_str(&v, "namespace") {
        Ok(n) => n,
        Err(r) => return r,
    };
    let force_promote = match opt_bool(&v, "force_promote", false) {
        Ok(b) => b,
        Err(r) => return r,
    };
    let visibility = match opt_str(&v, "visibility") {
        Ok(Some(s)) => s,
        Ok(None) => "private".to_string(),
        Err(r) => return r,
    };
    let r = match gw.store_episode(&StoreEpisodeInput {
        content,
        source,
        metadata,
        namespace,
        force_promote,
        visibility,
    }) {
        Ok(r) => r,
        Err(e) => return gateway_error(e),
    };
    A2aResponse::json(
        200,
        format!(
            r#"{{"episode_id":"{}","status":"{}","tau_initial":{},"created_at":{},"source":"{}"}}"#,
            json_escape(&r.episode_id),
            json_escape(&r.status),
            fmt_f64(r.tau_initial),
            fmt_f64(r.created_at),
            json_escape(&r.source)
        ),
    )
}

fn retrieve(req: &A2aRequest, gw: &dyn GatewayBackend) -> A2aResponse {
    let v = match parse_body(&req.body) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let query = match required_str(&v, "query") {
        Ok(q) => q,
        Err(r) => return r,
    };
    let top_k = match opt_int(&v, "top_k", 20) {
        Ok(k) => k,
        Err(r) => return r,
    };
    let namespace = match opt_str(&v, "namespace") {
        Ok(n) => n,
        Err(r) => return r,
    };
    let include_shared = match opt_bool(&v, "include_shared", true) {
        Ok(b) => b,
        Err(r) => return r,
    };
    let session_ts = match opt_f64(&v, "session_ts") {
        Ok(t) => t,
        Err(r) => return r,
    };
    let strategy = match opt_str(&v, "strategy") {
        Ok(s) => s,
        Err(r) => return r,
    };
    match gw.retrieve(&RetrieveInput {
        query,
        top_k,
        namespace,
        include_shared,
        session_ts,
        strategy,
    }) {
        Ok(r) => retrieve_response(r),
        Err(e) => gateway_error(e),
    }
}

fn retrieve_response(r: RetrieveResult) -> A2aResponse {
    let results: Vec<String> = r
        .results
        .iter()
        .map(|it| {
            format!(
                r#"{{"node_id":"{}","content":"{}","score":{},"retrieval_level":"{}"}}"#,
                json_escape(&it.node_id),
                json_escape(&it.content),
                fmt_f64(it.score),
                json_escape(&it.retrieval_level)
            )
        })
        .collect();
    A2aResponse::json(
        200,
        format!(
            r#"{{"query":"{}","strategy_used":"{}","results":[{}],"total_found":{},"latency_ms":{},"degraded":{}}}"#,
            json_escape(&r.query),
            json_escape(&r.strategy_used),
            results.join(","),
            r.total_found,
            fmt_f64(r.latency_ms),
            r.degraded
        ),
    )
}

fn search(req: &A2aRequest, gw: &dyn GatewayBackend) -> A2aResponse {
    let v = match parse_body(&req.body) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let query = match required_str(&v, "query") {
        Ok(q) => q,
        Err(r) => return r,
    };
    let top_k = match opt_int(&v, "top_k", 10) {
        Ok(k) => k,
        Err(r) => return r,
    };
    match gw.search_vector(&SearchInput { query, top_k }) {
        Ok(r) => search_response(r),
        Err(e) => gateway_error(e),
    }
}

fn search_response(r: SearchResult) -> A2aResponse {
    let results: Vec<String> = r
        .results
        .iter()
        .map(|it| {
            format!(
                r#"{{"node_id":"{}","content":"{}","score":{},"faiss_id":{}}}"#,
                json_escape(&it.node_id),
                json_escape(&it.content),
                fmt_f64(it.score),
                it.faiss_id
            )
        })
        .collect();
    A2aResponse::json(
        200,
        format!(
            r#"{{"query":"{}","results":[{}],"total_found":{},"latency_ms":{},"degraded":{}}}"#,
            json_escape(&r.query),
            results.join(","),
            r.total_found,
            fmt_f64(r.latency_ms),
            r.degraded
        ),
    )
}

fn health(gw: &dyn GatewayBackend) -> A2aResponse {
    let h = match gw.health() {
        Ok(h) => h,
        Err(e) => return gateway_error(e),
    };
    A2aResponse::json(
        200,
        format!(
            r#"{{"status":"{}","graph_connected":{},"faiss_loaded":{},"dream_scheduler_running":{},"stats":{},"timestamp":{}}}"#,
            json_escape(&h.status),
            h.graph_connected,
            h.faiss_loaded,
            h.dream_scheduler_running,
            h.stats,
            fmt_f64(h.timestamp)
        ),
    )
}

fn dream(req: &A2aRequest, gw: &dyn GatewayBackend) -> A2aResponse {
    // Python `memory_dream(req: DreamRequest = DreamRequest())`：空 body → 默认 mode="auto"。
    let mode = if req.body.trim().is_empty() {
        "auto".to_string()
    } else {
        let v = match parse_body(&req.body) {
            Ok(v) => v,
            Err(r) => return r,
        };
        match opt_str(&v, "mode") {
            Ok(Some(m)) => m,
            Ok(None) => "auto".to_string(),
            Err(r) => return r,
        }
    };
    let r = match gw.trigger_dream(&mode) {
        Ok(r) => r,
        Err(e) => return gateway_error(e),
    };
    A2aResponse::json(
        200,
        format!(
            r#"{{"accepted":{},"message":"{}"}}"#,
            r.accepted,
            json_escape(&r.message)
        ),
    )
}

// ── 校验助手 ────────────────────────────────────────────────────────

fn gateway_error(e: GatewayError) -> A2aResponse {
    A2aResponse::json(
        e.status,
        format!(r#"{{"detail":"{}"}}"#, json_escape(&e.detail)),
    )
}

fn parse_body(body: &str) -> Result<Value, A2aResponse> {
    serde_json::from_str(body)
        .map_err(|_| A2aResponse::json(422, r#"{"detail":"invalid JSON body"}"#))
}

fn validation_error(field: &str, msg: &str, typ: &str) -> A2aResponse {
    A2aResponse::json(
        422,
        format!(
            r#"{{"detail":[{{"loc":["body","{}"],"msg":"{}","type":"{}"}}]}}"#,
            json_escape(field),
            json_escape(msg),
            json_escape(typ)
        ),
    )
}

fn missing_required(field: &str) -> A2aResponse {
    validation_error(field, "field required", "value_error.missing")
}

fn type_error(field: &str) -> A2aResponse {
    validation_error(field, "value is not a valid type", "type_error")
}

fn required_str(v: &Value, field: &str) -> Result<String, A2aResponse> {
    match v.get(field) {
        None | Some(Value::Null) => Err(missing_required(field)),
        Some(Value::String(s)) => Ok(s.clone()),
        Some(_) => Err(type_error(field)),
    }
}

fn opt_str(v: &Value, field: &str) -> Result<Option<String>, A2aResponse> {
    match v.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(type_error(field)),
    }
}

fn opt_int(v: &Value, field: &str, default: i64) -> Result<i64, A2aResponse> {
    match v.get(field) {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Number(n)) if n.is_i64() => Ok(n.as_i64().unwrap()),
        Some(_) => Err(type_error(field)),
    }
}

fn opt_bool(v: &Value, field: &str, default: bool) -> Result<bool, A2aResponse> {
    match v.get(field) {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(type_error(field)),
    }
}

fn opt_f64(v: &Value, field: &str) -> Result<Option<f64>, A2aResponse> {
    match v.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => Ok(Some(n.as_f64().unwrap())),
        Some(_) => Err(type_error(field)),
    }
}

fn opt_object(v: &Value, field: &str) -> Result<Option<Value>, A2aResponse> {
    match v.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Object(_)) => Ok(Some(v[field].clone())),
        Some(_) => Err(type_error(field)),
    }
}
