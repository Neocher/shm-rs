//! 12 个冻结契约端点的 handler（纯函数，占位 backend，字段对齐 golden）。

use serde_json::Value;
use shm_engine::{ErrorBody, PipelineOutcome, WriteResponse, WriteStatus};
use shm_retrieval::FusedItem;

use crate::request::HttpRequest;
use crate::response::{HttpResponse, json_escape};
use crate::whitelist::{QueryBlock, validate_readonly_query};

/// 请求体 JSON 解析失败 → 422（`{"detail":...}` 形状）。
fn parse_json(req: &HttpRequest) -> Result<Value, HttpResponse> {
    match serde_json::from_slice::<Value>(&req.body) {
        Ok(v) => Ok(v),
        Err(e) => Err(unprocessable(&format!("request body parse failed: {e}"))),
    }
}

/// 422 `{"detail": <msg>}`。
fn unprocessable(msg: &str) -> HttpResponse {
    HttpResponse::json(422, format!("{{\"detail\":\"{}\"}}", json_escape(msg)))
}

/// 503 `{"detail": <msg>}`。
fn unavailable(msg: &str) -> HttpResponse {
    HttpResponse::json(503, format!("{{\"detail\":\"{}\"}}", json_escape(msg)))
}

/// 404 `{"detail": <msg>}`。
fn not_found(msg: &str) -> HttpResponse {
    HttpResponse::json(404, format!("{{\"detail\":\"{}\"}}", json_escape(msg)))
}

/// 写入 outcome → 200/403/503 响应（复用 16 的 WriteResponse/ErrorBody）。
fn write_outcome(
    outcome: &PipelineOutcome,
    episode_id: &str,
    content: &str,
    source: &str,
    now: f64,
) -> HttpResponse {
    match outcome {
        PipelineOutcome::BlockedByDefense { reason } => HttpResponse::json(
            403,
            ErrorBody::Error {
                value: "blocked_by_defense".to_string(),
                reason: Some(reason.clone()),
            }
            .to_json(),
        ),
        PipelineOutcome::Error(s) => unavailable(s),
        other => {
            let (status, error) = match other {
                PipelineOutcome::Created => (WriteStatus::Created, None),
                PipelineOutcome::Filtered => (WriteStatus::Filtered, None),
                PipelineOutcome::RpeFiltered => (WriteStatus::RpeFiltered, None),
                PipelineOutcome::RejectedCredential => (
                    WriteStatus::RejectedCredential,
                    Some("Content rejected: credential-like pattern detected".to_string()),
                ),
                _ => (WriteStatus::Error, None),
            };
            let wr = WriteResponse {
                episode_id: episode_id.to_string(),
                content: truncate(content, 200),
                tau_initial: 1.0,
                tau_decay_seconds: 3600.0,
                created_at: now,
                source: source.to_string(),
                status,
                error,
            };
            HttpResponse::json(200, wr.to_json())
        }
    }
}

/// 截断到 `n` 字符（Python 端 content 截断 200 的占位复刻）。
fn truncate(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

/// POST /memories/episodes
pub fn write_episodes(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let content = match body.get("content").and_then(|v| v.as_str()) {
        Some(c) => c.to_string(),
        None => return unprocessable("content field required"),
    };
    let source = body
        .get("source")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();
    let force_promote = body
        .get("force_promote")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let outcome = ctx.writer.run_pipeline(&content, &source, force_promote);
    let episode_id = format!("ep_{}", ctx.now());
    write_outcome(&outcome, &episode_id, &content, &source, ctx.now() as f64)
}

/// POST /memories/sensory
pub fn write_sensory(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let content = match body.get("content").and_then(|v| v.as_str()) {
        Some(c) => c.to_string(),
        None => return unprocessable("content field required"),
    };
    let source = body
        .get("source")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();
    let force_promote = body
        .get("force_promote")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let outcome = ctx.writer.run_pipeline(&content, &source, force_promote);
    let episode_id = format!("ep_{}", ctx.now());
    match outcome {
        PipelineOutcome::BlockedByDefense { reason } => HttpResponse::json(
            403,
            ErrorBody::Error {
                value: "blocked_by_defense".to_string(),
                reason: Some(reason),
            }
            .to_json(),
        ),
        PipelineOutcome::Error(s) => unavailable(&s),
        other => {
            let (status, error) = write_status_error(&other);
            let body = format!(
                "{{\"episode_id\":\"{}\",\"content\":\"{}\",\"source\":\"{}\",\"status\":\"{}\",\"error\":{}}}",
                json_escape(&episode_id),
                json_escape(&truncate(&content, 200)),
                json_escape(&source),
                status.as_str(),
                error
                    .as_ref()
                    .map(|e| format!("\"{}\"", json_escape(e)))
                    .unwrap_or_else(|| "null".to_string())
            );
            HttpResponse::json(200, body)
        }
    }
}

/// outcome → (WriteStatus, error)，仅 2xx 类（BlockedByDefense/Error 已在上游短路）。
fn write_status_error(outcome: &PipelineOutcome) -> (WriteStatus, Option<String>) {
    match outcome {
        PipelineOutcome::Created => (WriteStatus::Created, None),
        PipelineOutcome::Filtered => (WriteStatus::Filtered, None),
        PipelineOutcome::RpeFiltered => (WriteStatus::RpeFiltered, None),
        PipelineOutcome::RejectedCredential => (
            WriteStatus::RejectedCredential,
            Some("Content rejected: credential-like pattern detected".to_string()),
        ),
        _ => (WriteStatus::Error, None),
    }
}

/// POST /memories/episodes/batch
pub fn write_batch(req: &HttpRequest, _ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if body.get("episodes").is_none() {
        return unprocessable("episodes field required");
    }
    // 占位：不接真实批量管线，空结果（golden 只锁字段形状）。
    HttpResponse::json(200, "{\"created\":0,\"results\":[],\"errors\":[]}")
}

/// POST /memories/retrieve
pub fn retrieve(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let query = match body.get("query").and_then(|v| v.as_str()) {
        Some(q) => q,
        None => return unprocessable("query field required"),
    };
    let result = ctx.retrieval.retrieve(query);
    let results = serialize_results(&result.results);
    HttpResponse::json(
        200,
        format!(
            "{{\"results\":{},\"degraded\":{},\"strategy\":\"{}\",\"query\":\"{}\"}}",
            results,
            result.degraded,
            json_escape(&result.strategy),
            json_escape(query)
        ),
    )
}

/// POST /search/vector
pub fn search_vector(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let query = match body.get("query").and_then(|v| v.as_str()) {
        Some(q) => q,
        None => return unprocessable("query field required"),
    };
    let limit = body.get("limit").and_then(|v| v.as_u64()).unwrap_or(10) as usize;
    let result = match ctx.retrieval.search_vector(query, limit) {
        Ok(r) => r,
        Err(_) => return unavailable("vector search unavailable"),
    };
    let results = serialize_results(&result.results);
    HttpResponse::json(
        200,
        format!(
            "{{\"results\":{},\"faiss_id\":{}}}",
            results, result.faiss_id
        ),
    )
}

/// GET /health（全部 golden 键，占位值；`status` ∈ {ok,degraded,error}）。
pub fn health(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let now = ctx.now() as f64;
    let body = format!(
        concat!(
            "{{\"status\":\"ok\",\"graph_connected\":true,\"faiss_loaded\":true,",
            "\"dream_scheduler_running\":false,\"timestamp\":{},",
            "\"stats\":{{\"version\":\"0.0.0\",\"version_name\":\"placeholder\",\"uptime_seconds\":0.0,",
            "\"vector_index_size\":0,\"faiss_index_size\":0,\"chain_verified\":true,",
            "\"node_count\":0,\"hyperedge_count\":0,\"last_dream_time\":null,\"dream_run_count\":0,",
            "\"circuit_breaker\":{{\"state\":\"not_configured\"}},",
            "\"memory\":{{\"memory_status\":\"unknown\"}},\"write_queue\":{{}}}},",
            "\"community_metrics\":{{\"total\":0,\"placeholder_summary_ratio\":0.0,\"single_node_ratio\":0.0}}}}"
        ),
        now
    );
    HttpResponse::json(200, body)
}

/// POST /episodes/{episode_id}/restore
pub fn restore(episode_id: &str, ctx: &crate::AppContext) -> HttpResponse {
    if !ctx.store.node_exists(episode_id) {
        return not_found(&format!("Episode {episode_id} not found"));
    }
    let body = format!(
        "{{\"episode_id\":\"{}\",\"status\":\"ok\",\"error\":null}}",
        json_escape(episode_id)
    );
    HttpResponse::json(200, body)
}

/// POST /memories/promote
pub fn promote(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let episode_id = match body.get("episode_id").and_then(|v| v.as_str()) {
        Some(id) => id.to_string(),
        None => return unprocessable("episode_id field required"),
    };
    if !ctx.store.node_exists(&episode_id) {
        return not_found(&format!("Episode {episode_id} not found"));
    }
    let body = format!(
        "{{\"episode_id\":\"{}\",\"status\":\"ok\",\"error\":null}}",
        json_escape(&episode_id)
    );
    HttpResponse::json(200, body)
}

/// GET /memories/audit/{node_id}
pub fn audit(node_id: &str, ctx: &crate::AppContext) -> HttpResponse {
    if !ctx.store.node_exists(node_id) {
        return not_found(&format!("Node {node_id} not found"));
    }
    let body = format!(
        "{{\"node_id\":\"{}\",\"chain\":[],\"blocks\":[]}}",
        json_escape(node_id)
    );
    HttpResponse::json(200, body)
}

/// POST /query
pub fn query(req: &HttpRequest, _ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        // /query 冻结契约无 422（仅 200/400/503）；解析失败按空查询 → 400。
        Err(_) => return not_readonly_blocked(),
    };
    let q = body.get("query").and_then(|v| v.as_str()).unwrap_or("");
    match validate_readonly_query(q) {
        Ok(()) => HttpResponse::json(200, "{\"rows\":[],\"count\":0}"),
        Err(QueryBlock::NotReadOnly) => not_readonly_blocked(),
        Err(QueryBlock::WriteKeyword(kw)) => HttpResponse::json(
            400,
            format!(
                "{{\"detail\":\"Write query blocked: {}\"}}",
                json_escape(&kw)
            ),
        ),
    }
}

fn not_readonly_blocked() -> HttpResponse {
    HttpResponse::json(
        400,
        "{\"detail\":\"Only read-only MATCH queries are allowed\"}",
    )
}

/// POST /memories/dream/trigger
pub fn dream_trigger(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let dream_id = format!("dream_{}", ctx.now());
    let body = format!(
        "{{\"dream_id\":\"{}\",\"status\":\"ok\",\"error\":null}}",
        dream_id
    );
    HttpResponse::json(200, body)
}

/// POST /dream/notify
pub fn dream_notify(req: &HttpRequest, _ctx: &crate::AppContext) -> HttpResponse {
    match parse_json(req) {
        Ok(_) => HttpResponse::json(200, "{\"status\":\"ok\",\"error\":null}"),
        Err(resp) => resp,
    }
}

/// `FusedItem` 列表 → JSON 数组（占位返回恒空；字段形状供 M7/M8 接线）。
fn serialize_results(items: &[FusedItem]) -> String {
    let mut out = String::from("[");
    for (i, it) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            "{{\"node_id\":\"{}\",\"score\":{},\"sources\":{},\"multi\":{}}}",
            json_escape(&it.node_id),
            it.score,
            it.sources,
            it.multi
        ));
    }
    out.push(']');
    out
}
