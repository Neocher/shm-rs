//! 12 个冻结契约端点的 handler（纯函数，占位 backend，字段对齐 golden）。

use serde_json::Value;
use shm_engine::{ErrorBody, PipelineOutcome, TauConfig, WriteResponse, WriteStatus};
use shm_model::{SourceType, resolve_source_type};
use shm_retrieval::FusedItem;

use crate::request::HttpRequest;
use crate::response::{HttpResponse, json_escape};
use crate::version::{VERSION, VERSION_NAME};
use crate::whitelist::{QueryBlock, validate_readonly_query};
use crate::{WriteInput, WriteResult};

/// 批量 episodes 上限（P3：超限 → 422 `too many episodes (max 100)`）。
const BATCH_MAX: usize = 100;

/// 缺省 `source_type`（P5：`declared` 缺省 `"direct"`，对齐 Python `EpisodeCreate`）。
const DEFAULT_SOURCE_TYPE: SourceType = SourceType::Direct;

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

/// 缺省 `tau_decay_seconds`（`TauConfig::default()` / `defaults.yaml` = 1800，修 3600 漂移）。
fn default_tau_decay_seconds() -> f64 {
    TauConfig::default().tau_decay_seconds
}

/// 请求体 `source_type` → `SourceType`（缺省 `direct`；未知值 → `Other`）。
fn declared_source_type(body: &Value) -> SourceType {
    match body.get("source_type").and_then(|v| v.as_str()) {
        Some("direct") => SourceType::Direct,
        Some("tool") => SourceType::Tool,
        Some("inferred") => SourceType::Inferred,
        Some("user") => SourceType::User,
        Some(_) => SourceType::Other,
        None => DEFAULT_SOURCE_TYPE,
    }
}

/// 解析写入请求体 → `WriteInput`；`content` 缺失或非 str → `None`（调用方映射 422）。
///
/// 其它字段缺省：`source="unknown"`、`source_type=direct`、`visibility="private"`、
/// `namespace/metadata=None`、`force_promote=false`（design §2.1）。
fn parse_write_input(body: &Value, now: f64) -> Option<WriteInput> {
    let content = body.get("content").and_then(|v| v.as_str())?.to_string();
    let source = body
        .get("source")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();
    let force_promote = body
        .get("force_promote")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    // P5：`shm-model::resolve_source_type`（不内联）；declared 缺省 direct。
    let source_type = resolve_source_type(declared_source_type(body), &source);
    Some(WriteInput {
        content,
        source,
        force_promote,
        source_type,
        namespace: body
            .get("namespace")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        visibility: body
            .get("visibility")
            .and_then(|v| v.as_str())
            .unwrap_or("private")
            .to_string(),
        metadata: body
            .get("metadata")
            .filter(|v| !v.is_null())
            .map(|v| v.to_string()),
        created_at: now,
    })
}

/// 截断到 `n` 字符（Python 端 content 截断 200 的占位复刻）。
fn truncate(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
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

/// `BlockedByDefense` → 403（`{"error":"blocked_by_defense","reason":...}`）；
/// `Error` → 503（`{"detail":...}`）；其余 `None`（走 200 响应）。
fn blocked_or_unavailable(outcome: &PipelineOutcome) -> Option<HttpResponse> {
    match outcome {
        PipelineOutcome::BlockedByDefense { reason } => Some(HttpResponse::json(
            403,
            ErrorBody::Error {
                value: "blocked_by_defense".to_string(),
                reason: Some(reason.clone()),
            }
            .to_json(),
        )),
        PipelineOutcome::Error(s) => Some(unavailable(s)),
        _ => None,
    }
}

/// `WriteResult` + 输入 → 200 `WriteResponse`（8 字段；`tau_decay_seconds` = 1800）。
fn write_response(result: &WriteResult, input: &WriteInput) -> WriteResponse {
    let (status, error) = write_status_error(&result.outcome);
    WriteResponse {
        episode_id: result.episode_id.clone(),
        content: truncate(&input.content, 200),
        tau_initial: result.tau_initial,
        tau_decay_seconds: default_tau_decay_seconds(),
        created_at: input.created_at,
        source: input.source.clone(),
        status,
        error,
    }
}

/// 写入结果 → HTTP 响应（403 / 503 / 200 WriteResponse）。
fn write_outcome(result: &WriteResult, input: &WriteInput) -> HttpResponse {
    if let Some(resp) = blocked_or_unavailable(&result.outcome) {
        return resp;
    }
    HttpResponse::json(200, write_response(result, input).to_json())
}

/// POST /memories/episodes
pub fn write_episodes(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let input = match parse_write_input(&body, ctx.now() as f64) {
        Some(i) => i,
        None => return unprocessable("content field required"),
    };
    let result = ctx.writer.run_pipeline(&input);
    write_outcome(&result, &input)
}

/// POST /memories/sensory（响应 5 字段：`episode_id/content/source/status/error`，无 tau_*）。
pub fn write_sensory(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let input = match parse_write_input(&body, ctx.now() as f64) {
        Some(i) => i,
        None => return unprocessable("content field required"),
    };
    let result = ctx.writer.run_pipeline(&input);
    if let Some(resp) = blocked_or_unavailable(&result.outcome) {
        return resp;
    }
    let (status, error) = write_status_error(&result.outcome);
    let body = format!(
        "{{\"episode_id\":\"{}\",\"content\":\"{}\",\"source\":\"{}\",\"status\":\"{}\",\"error\":{}}}",
        json_escape(&result.episode_id),
        json_escape(&truncate(&input.content, 200)),
        json_escape(&input.source),
        status.as_str(),
        error
            .as_ref()
            .map(|e| format!("\"{}\"", json_escape(e)))
            .unwrap_or_else(|| "null".to_string())
    );
    HttpResponse::json(200, body)
}

/// batch 单项错误：`{"index":N,"error":<两形状之一>}`（P4）。
fn batch_error(index: usize, body: &ErrorBody) -> String {
    format!("{{\"index\":{},\"error\":{}}}", index, body.to_json())
}

/// POST /memories/episodes/batch
///
/// P3：上限 100（超限 422）；P4：`results` 全 `WriteResponse`、`errors` 每项
/// `{"index":N,"error":{...}}`；部分失败继续（不 fail-fast），整体 200。
pub fn write_batch(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let episodes = match body.get("episodes").and_then(|v| v.as_array()) {
        Some(arr) => arr,
        None => return unprocessable("episodes field required"),
    };
    if episodes.len() > BATCH_MAX {
        return unprocessable(&format!("too many episodes (max {BATCH_MAX})"));
    }
    let now = ctx.now() as f64;
    let mut created = 0usize;
    let mut results: Vec<String> = Vec::new();
    let mut errors: Vec<String> = Vec::new();
    for (index, item) in episodes.iter().enumerate() {
        let input = match parse_write_input(item, now) {
            Some(i) => i,
            None => {
                errors.push(batch_error(
                    index,
                    &ErrorBody::Detail {
                        value: "content field required".to_string(),
                        status: 422,
                    },
                ));
                continue;
            }
        };
        let result = ctx.writer.run_pipeline(&input);
        match &result.outcome {
            PipelineOutcome::BlockedByDefense { reason } => {
                errors.push(batch_error(
                    index,
                    &ErrorBody::Error {
                        value: "blocked_by_defense".to_string(),
                        reason: Some(reason.clone()),
                    },
                ));
            }
            PipelineOutcome::Error(s) => {
                errors.push(batch_error(
                    index,
                    &ErrorBody::Detail {
                        value: s.clone(),
                        status: 503,
                    },
                ));
            }
            other => {
                if matches!(other, PipelineOutcome::Created) {
                    created += 1;
                }
                results.push(write_response(&result, &input).to_json());
            }
        }
    }
    HttpResponse::json(
        200,
        format!(
            "{{\"created\":{},\"results\":[{}],\"errors\":[{}]}}",
            created,
            results.join(","),
            errors.join(",")
        ),
    )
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

/// GET /health（golden 必现 18 键，占位值；`status` ∈ {ok,degraded,error}）。
///
/// `golden/health.json` 的 `record_if_present: ["community_metrics.*"]`：R3 无 community
/// 后端 → 三个 `community_metrics.*` 键按「有值才录」省略（P2=A，与 live 实况一致）。
/// `graph_connected` / `faiss_loaded` 仍为占位 `true`（既有 12 契约类型/live 形状锁定，P3）；
/// 真实值接入归 R4–R7。`stats.version` / `stats.version_name` 取自 [`VERSION`] / [`VERSION_NAME`]。
pub fn health(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let now = ctx.now() as f64;
    let body = format!(
        concat!(
            "{{\"status\":\"ok\",\"graph_connected\":true,\"faiss_loaded\":true,",
            "\"dream_scheduler_running\":false,\"timestamp\":{},",
            "\"stats\":{{\"version\":\"{}\",\"version_name\":\"{}\",\"uptime_seconds\":0.0,",
            "\"vector_index_size\":0,\"faiss_index_size\":0,\"chain_verified\":true,",
            "\"node_count\":0,\"hyperedge_count\":0,\"last_dream_time\":null,\"dream_run_count\":0,",
            "\"circuit_breaker\":{{\"state\":\"not_configured\"}},",
            "\"memory\":{{\"memory_status\":\"unknown\"}},\"write_queue\":{{}}}}}}"
        ),
        now, VERSION, VERSION_NAME
    );
    HttpResponse::json(200, body)
}

/// GET /api/health（轻量探活，恒 200；恰好 3 键）。
///
/// R3 无 graph/faiss 后端 → `graph_connected` / `faiss_loaded` 回退 `false`
/// （忠实 Python「未初始化回退 False」，P3=False）。不因未初始化返 503。
pub fn api_health(_req: &HttpRequest, _ctx: &crate::AppContext) -> HttpResponse {
    HttpResponse::json(
        200,
        "{\"status\":\"ok\",\"graph_connected\":false,\"faiss_loaded\":false}",
    )
}

/// GET /api/version（恰好 2 键；版本取自 [`crate::version`] 单一常量，P4）。
pub fn api_version(_req: &HttpRequest, _ctx: &crate::AppContext) -> HttpResponse {
    HttpResponse::json(
        200,
        format!(
            "{{\"version\":\"{}\",\"version_name\":\"{}\"}}",
            json_escape(VERSION),
            json_escape(VERSION_NAME)
        ),
    )
}

/// `/metrics` 的 `content-type`（逐字节对齐 Python `text/plain; charset=utf-8`）。
const METRICS_CONTENT_TYPE: &str = "text/plain; charset=utf-8";

/// `/metrics` 输出的 7 个 metric family（P5）：`(name, type, help, zero_sample)`。
///
/// 与 Python `observability/metrics.py` 的 7 个 `shm_*` 家族同名同 HELP/TYPE；不输出
/// `process_*` / `python_*` 家族。R3 无累计器 → 全部零值占位（真实累计归 R4–R7）。
const METRICS_FAMILIES: &[(&str, &str, &str, &str)] = &[
    (
        "shm_requests_total",
        "counter",
        "Total number of API requests",
        "shm_requests_total 0",
    ),
    (
        "shm_request_latency_seconds",
        "histogram",
        "Request latency distribution",
        "shm_request_latency_seconds_bucket{le=\"+Inf\"} 0\nshm_request_latency_seconds_sum 0\nshm_request_latency_seconds_count 0",
    ),
    (
        "shm_errors_total",
        "counter",
        "Total number of errors",
        "shm_errors_total 0",
    ),
    (
        "shm_circuit_breaker_state",
        "gauge",
        "Circuit breaker state (0=CLOSED, 1=HALF_OPEN, 2=OPEN)",
        "shm_circuit_breaker_state 0",
    ),
    (
        "shm_dream_cycles_total",
        "counter",
        "Total number of dream cycles",
        "shm_dream_cycles_total 0",
    ),
    (
        "shm_dream_duration_seconds",
        "histogram",
        "Dream cycle duration distribution",
        "shm_dream_duration_seconds_bucket{le=\"+Inf\"} 0\nshm_dream_duration_seconds_sum 0\nshm_dream_duration_seconds_count 0",
    ),
    (
        "shm_index_size",
        "gauge",
        "Number of vectors in FAISS index",
        "shm_index_size 0",
    ),
];

/// 渲染 Prometheus 文本（7 family，每个 `# HELP` + `# TYPE` + 零值样本，末尾换行）。
pub fn render_metrics() -> String {
    let mut out = String::new();
    for (name, kind, help, sample) in METRICS_FAMILIES {
        out.push_str(&format!("# HELP {name} {help}\n"));
        out.push_str(&format!("# TYPE {name} {kind}\n"));
        out.push_str(sample);
        out.push('\n');
    }
    out
}

/// GET /metrics（Prometheus 文本，`text/plain; charset=utf-8`）。
pub fn metrics(_req: &HttpRequest, _ctx: &crate::AppContext) -> HttpResponse {
    HttpResponse::text(200, render_metrics(), METRICS_CONTENT_TYPE)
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
