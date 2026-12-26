//! ACP 3 action handler（纯函数）。
//!
//! ACP 错误体形状 `{"status":"error",...}`（既非 `{"error"}` 也非 `{"detail"}`）；
//! 缺参/失败 HTTP 恒 200，业务错误在 body（D5）。

use serde_json::Value;

use crate::response::{AcpResponse, fmt_f64, json_escape};
use crate::{GatewayBackend, RetrieveInput};

/// `shm:write`：content 缺 → 200 + `Missing required param: content`；异常 → `WRITE_FAILED`。
pub fn write(params: &Value, gw: &dyn GatewayBackend) -> AcpResponse {
    let content = params.get("content").and_then(|v| v.as_str()).unwrap_or("");
    if content.is_empty() {
        return AcpResponse::json(
            200,
            r#"{"status":"error","message":"Missing required param: content"}"#,
        );
    }
    let source = params
        .get("source")
        .and_then(|v| v.as_str())
        .unwrap_or("acp");
    let namespace = params.get("namespace").and_then(|v| v.as_str());
    match gw.write_sensory(content, source, namespace) {
        Ok(r) => AcpResponse::json(
            200,
            format!(
                r#"{{"status":"ok","record_id":"{}","buffer_usage":{}}}"#,
                json_escape(&r.record_id),
                fmt_f64(r.buffer_usage)
            ),
        ),
        Err(e) => AcpResponse::json(
            200,
            format!(
                r#"{{"status":"error","code":"WRITE_FAILED","message":"{}"}}"#,
                json_escape(&e)
            ),
        ),
    }
}

/// `shm:retrieve`：query 缺 → 200 + `Missing required param: query`；异常 → `RETRIEVE_FAILED`。
pub fn retrieve(params: &Value, gw: &dyn GatewayBackend) -> AcpResponse {
    let query = params.get("query").and_then(|v| v.as_str()).unwrap_or("");
    if query.is_empty() {
        return AcpResponse::json(
            200,
            r#"{"status":"error","message":"Missing required param: query"}"#,
        );
    }
    let top_k = params.get("top_k").and_then(|v| v.as_i64()).unwrap_or(20);
    let namespace = params
        .get("namespace")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let session_ts = params.get("session_ts").and_then(|v| v.as_f64());
    let strategy = params
        .get("strategy")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    match gw.retrieve(&RetrieveInput {
        query: query.to_string(),
        top_k,
        namespace,
        session_ts,
        strategy,
    }) {
        Ok(r) => {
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
            AcpResponse::json(
                200,
                format!(
                    r#"{{"status":"ok","query":"{}","results":[{}],"total_found":{},"latency_ms":{},"degraded":{}}}"#,
                    json_escape(&r.query),
                    results.join(","),
                    r.total_found,
                    fmt_f64(r.latency_ms),
                    r.degraded
                ),
            )
        }
        Err(e) => AcpResponse::json(
            200,
            format!(
                r#"{{"status":"error","code":"RETRIEVE_FAILED","message":"{}"}}"#,
                json_escape(&e)
            ),
        ),
    }
}

/// `shm:health`：异常 → `HEALTH_FAILED`。
pub fn health(_params: &Value, gw: &dyn GatewayBackend) -> AcpResponse {
    match gw.health() {
        Ok(h) => AcpResponse::json(
            200,
            format!(
                r#"{{"status":"ok","health_status":"{}","graph_connected":{},"faiss_loaded":{},"dream_scheduler_running":{},"stats":{}}}"#,
                json_escape(&h.health_status),
                h.graph_connected,
                h.faiss_loaded,
                h.dream_scheduler_running,
                h.stats
            ),
        ),
        Err(e) => AcpResponse::json(
            200,
            format!(
                r#"{{"status":"error","code":"HEALTH_FAILED","message":"{}"}}"#,
                json_escape(&e)
            ),
        ),
    }
}
