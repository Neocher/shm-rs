//! 12 个冻结契约端点的 handler（纯函数，占位 backend，字段对齐 golden）。

use serde_json::Value;
use shm_engine::{ErrorBody, PipelineOutcome, TauConfig, WriteResponse, WriteStatus};
use shm_model::{SourceType, resolve_source_type};
use shm_retrieval::FusedItem;

use crate::request::HttpRequest;
use crate::response::{HttpResponse, json_escape};
use crate::version::{VERSION, VERSION_NAME};
use crate::whitelist::{QueryBlock, validate_readonly_query};
use crate::{
    DEFAULT_RETRIEVE_TOP_K, DeleteNamespaceOutcome, EntityRelations, MediaError, MediaKind,
    MultimodalInput, PromoteOutcome, RelNeighbor, RelationItem, RelationsOutcome, RestoreOutcome,
    RetrieveRequest, Strategy, WriteInput, WriteResult,
};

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

/// 400 `{"detail": <msg>}`。
fn bad_request(msg: &str) -> HttpResponse {
    HttpResponse::json(400, format!("{{\"detail\":\"{}\"}}", json_escape(msg)))
}

/// 媒体单条 base64 上限（对齐 Python `len(b64_str) > 10 * 1024 * 1024` → skip）。
const MEDIA_MAX_B64_LEN: usize = 10 * 1024 * 1024;

/// 单字符标准 base64 解码（A-Z / a-z / 0-9 / + / /）。
fn decode_b64_char(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

/// 标准 base64 严格解码（RFC 4648 字母表 + `=` 填充；拒绝非法字符/非法长度/中途填充）。
///
/// 零外部依赖（不引 base64 crate）；`"not-base64"` 等非法输入 → `None`。
fn decode_base64(input: &str) -> Option<Vec<u8>> {
    let bytes = input.as_bytes();
    if bytes.is_empty() {
        return Some(Vec::new());
    }
    if !bytes.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    let (chunks, rest) = bytes.as_chunks::<4>();
    if !rest.is_empty() {
        return None;
    }
    for (ci, chunk) in chunks.iter().enumerate() {
        let is_last = ci + 1 == chunks.len();
        let pad = if chunk[3] == b'=' {
            if chunk[2] == b'=' { 2usize } else { 1usize }
        } else {
            0usize
        };
        // `=` 只允许出现在最后一块
        if pad > 0 && !is_last {
            return None;
        }
        let last = 4 - pad;
        let mut vals = [0u8; 4];
        for (j, &b) in chunk.iter().enumerate().take(last) {
            vals[j] = decode_b64_char(b)?;
        }
        out.push((vals[0] << 2) | (vals[1] >> 4));
        if last > 2 {
            out.push((vals[1] << 4) | (vals[2] >> 2));
        }
        if last > 3 {
            out.push((vals[2] << 6) | vals[3]);
        }
    }
    Some(out)
}

/// 字符串数组 → JSON 数组（`["a","b"]`；逐项 `json_escape`）。
fn json_string_array(items: &[String]) -> String {
    let mut out = String::from("[");
    for (i, s) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!("\"{}\"", json_escape(s)));
    }
    out.push(']');
    out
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

/// JSON 字段 → bool（缺省用 `default`；非 bool → 422 `{"detail":...}`）。
fn parse_bool_field(body: &Value, name: &str, default: bool) -> Result<bool, HttpResponse> {
    match body.get(name) {
        None => Ok(default),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(unprocessable(&format!("{name} must be a boolean"))),
    }
}

/// POST /memories/retrieve
///
/// 全字段解析（8 字段对齐 golden `request_fields`）+ 映射 golden 4 字段响应
/// （`results`/`degraded`/`strategy`/`query`；`total_found`/`latency_ms` 不进响应）。
///
/// 校验：缺/非 str `query` → 422；`top_k` 非整数或 `<1`/`>200` → 422；
/// bool 字段非 bool → 422；`namespace` 非 str → 422；`session_ts` 非 number → 422；
/// `strategy` 未知/空 → `auto`（静默回落，不 422）。
pub fn retrieve(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let query = match body.get("query").and_then(|v| v.as_str()) {
        Some(q) => q,
        None => return unprocessable("query field required"),
    };
    let top_k = match body.get("top_k") {
        None => DEFAULT_RETRIEVE_TOP_K,
        Some(v) => match v.as_u64() {
            Some(n) if (1..=200).contains(&n) => n as usize,
            _ => return unprocessable("top_k must be an integer between 1 and 200"),
        },
    };
    let strategy = Strategy::from_raw(body.get("strategy").and_then(|v| v.as_str()));
    let include_shared = match parse_bool_field(&body, "include_shared", true) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let include_archived = match parse_bool_field(&body, "include_archived", false) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let include_audit = match parse_bool_field(&body, "include_audit", false) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let namespace = match body.get("namespace") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => return unprocessable("namespace must be a string"),
    };
    let session_ts = match body.get("session_ts") {
        None | Some(Value::Null) => None,
        Some(v) => match v.as_f64() {
            Some(f) => Some(f),
            None => return unprocessable("session_ts must be a number"),
        },
    };

    let rreq = RetrieveRequest {
        query: query.to_string(),
        top_k,
        strategy,
        include_shared,
        include_archived,
        namespace,
        session_ts,
        include_audit,
    };
    let result = ctx.retrieval.retrieve(&rreq);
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
    if query.is_empty() {
        return unprocessable("query must not be empty");
    }
    if query.chars().count() > 10000 {
        return unprocessable("query exceeds max length 10000");
    }
    // limit：缺省/null → 10；整数须 1..=200；字符串/浮点/负数/0/>200 → 422 同文案。
    let limit = match body.get("limit") {
        None | Some(Value::Null) => 10,
        Some(v) => match v.as_u64() {
            Some(n) if (1..=200).contains(&n) => n as usize,
            _ => return unprocessable("limit must be an integer between 1 and 200"),
        },
    };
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
///
/// R6：四个 dream 键读共享快照 `ctx.dream`（scheduler 线程写）：`dream_scheduler_running`
/// = `scheduler.is_running`；`last_dream_time` 未跑过 `null` / 跑过数字（f64）；
/// `dream_run_count` u64；`write_queue` 恒 `{}`（无写队列，D4）。
pub fn health(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let now = ctx.now() as f64;
    let snap = ctx.dream.snapshot();
    let last_dream_time = match snap.last_dream_time {
        Some(t) if t.is_finite() => format!("{t}"),
        _ => "null".to_string(),
    };
    let body = format!(
        concat!(
            "{{\"status\":\"ok\",\"graph_connected\":true,\"faiss_loaded\":true,",
            "\"dream_scheduler_running\":{},\"timestamp\":{},",
            "\"stats\":{{\"version\":\"{}\",\"version_name\":\"{}\",\"uptime_seconds\":0.0,",
            "\"vector_index_size\":0,\"faiss_index_size\":0,\"chain_verified\":true,",
            "\"node_count\":0,\"hyperedge_count\":0,\"last_dream_time\":{},\"dream_run_count\":{},",
            "\"circuit_breaker\":{{\"state\":\"not_configured\"}},",
            "\"memory\":{{\"memory_status\":\"unknown\"}},\"write_queue\":{{}}}}}}"
        ),
        snap.running, now, VERSION, VERSION_NAME, last_dream_time, snap.run_count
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
///
/// 真实 unarchive（`archived="false"` 读改写 + flush）；响应口径按 golden
/// `{episode_id,status:"ok",error:null}`；缺记录 → 404 `Episode {id} not found`；
/// store 不可用 → 503 `{"detail"}`。
pub fn restore(episode_id: &str, ctx: &crate::AppContext) -> HttpResponse {
    match ctx.writer.restore(episode_id) {
        RestoreOutcome::Restored => {
            let body = format!(
                "{{\"episode_id\":\"{}\",\"status\":\"ok\",\"error\":null}}",
                json_escape(episode_id)
            );
            HttpResponse::json(200, body)
        }
        RestoreOutcome::NotFound => not_found(&format!("Episode {episode_id} not found")),
        RestoreOutcome::Unavailable { message } => unavailable(&message),
    }
}

/// DELETE /memories/namespace/{namespace}
///
/// 真实 DETACH DELETE（SessionNode + 其 `SESSION_MEMBER` 关联 EpisodeNode）；无 SessionNode
/// → `deleted:0`（无 404）；store 不可用 → 503 `{"detail"}`。
pub fn delete_namespace(namespace: &str, ctx: &crate::AppContext) -> HttpResponse {
    match ctx.writer.delete_namespace(namespace) {
        DeleteNamespaceOutcome::Deleted { count } => HttpResponse::json(
            200,
            format!(
                "{{\"deleted\":{},\"namespace\":\"{}\",\"status\":\"ok\"}}",
                count,
                json_escape(namespace)
            ),
        ),
        DeleteNamespaceOutcome::Unavailable { message } => unavailable(&message),
    }
}

/// `[A-Z][A-Z0-9_]{0,63}` 白名单手写等价（零 regex crate；fullmatch）。
fn valid_edge_type(s: &str) -> bool {
    let mut chars = s.chars();
    match chars.next() {
        Some(c) if c.is_ascii_uppercase() => {}
        _ => return false,
    }
    let rest: Vec<char> = chars.collect();
    if rest.len() > 63 {
        return false;
    }
    rest.iter()
        .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || *c == '_')
}

/// Python `repr()` 近似（400 detail 用：`relations[i].edge_type={value!r}`）。
///
/// 字符串 → 单引号包裹（`\` / `'` / 控制字符转义）；`None` / `True` / `False` / 数字原样；
/// 复合类型回退 JSON 文本。
fn python_repr(v: &Value) -> String {
    match v {
        Value::String(s) => {
            let mut out = String::from("'");
            for c in s.chars() {
                match c {
                    '\\' => out.push_str("\\\\"),
                    '\'' => out.push_str("\\'"),
                    '\n' => out.push_str("\\n"),
                    '\r' => out.push_str("\\r"),
                    '\t' => out.push_str("\\t"),
                    c => out.push(c),
                }
            }
            out.push('\'');
            out
        }
        Value::Null => "None".to_string(),
        Value::Bool(true) => "True".to_string(),
        Value::Bool(false) => "False".to_string(),
        other => other.to_string(),
    }
}

/// POST /batch/relations
///
/// 校验顺序：缺 `relations` 数组 → 422；元素非对象 → 422；`edge_type` 白名单任一非法 →
/// 400 `relations[i].edge_type=... invalid; expected [A-Z][A-Z0-9_]{0,63}`；
/// 逐三元组先 trim 再判空（空 → errors++），否则写建节点 + 边；store 不可用 → 503。
pub fn batch_relations(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let Some(relations) = body.get("relations").and_then(|v| v.as_array()) else {
        return unprocessable("relations field required");
    };
    for (i, item) in relations.iter().enumerate() {
        if !item.is_object() {
            return unprocessable(&format!("relations[{i}] must be an object"));
        }
    }
    let mut edge_types: Vec<String> = Vec::with_capacity(relations.len());
    for (i, item) in relations.iter().enumerate() {
        let obj = item.as_object().expect("checked object above");
        let edge_type = match obj.get("edge_type") {
            None => "RELATES_TO".to_string(),
            Some(value) => match value.as_str() {
                Some(s) if valid_edge_type(s) => s.to_string(),
                _ => {
                    return bad_request(&format!(
                        "relations[{i}].edge_type={} invalid; expected [A-Z][A-Z0-9_]{{0,63}}",
                        python_repr(value)
                    ));
                }
            },
        };
        edge_types.push(edge_type);
    }
    let mut items: Vec<RelationItem> = Vec::with_capacity(relations.len());
    for (item, edge_type) in relations.iter().zip(edge_types) {
        let obj = item.as_object().expect("checked object above");
        let field = |key: &str| {
            obj.get(key)
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string()
        };
        items.push(RelationItem {
            subject: field("subject"),
            relation: field("relation"),
            object: field("object"),
            edge_type,
        });
    }
    match ctx.writer.write_relations(&items) {
        RelationsOutcome::Applied {
            total,
            created,
            errors,
            error_details,
        } => HttpResponse::json(
            200,
            format!(
                "{{\"total\":{},\"created\":{},\"errors\":{},\"error_details\":{}}}",
                total,
                created,
                errors,
                json_string_array(&error_details)
            ),
        ),
        RelationsOutcome::Unavailable { message } => unavailable(&message),
    }
}

/// 工作记忆 `limit` 解析（缺省 20；非整数/负数 → 422；0 合法）。
fn parse_working_memory_limit(req: &HttpRequest) -> Result<usize, HttpResponse> {
    match req.query.get("limit") {
        None => Ok(20),
        Some(raw) => match raw.trim().parse::<i64>() {
            Ok(n) if n >= 0 => Ok(n as usize),
            _ => Err(unprocessable("limit must be a non-negative integer")),
        },
    }
}

/// POST /sessions/{session_id}/working-memory
///
/// `content` 缺失/非 str/空/超 50000 字符 → 422 `{"detail"}`；`metadata` 非对象 → 422；
/// 单 session 上限 100（trim 最旧）；响应 `{id, session_id, status:"created"}`。
pub fn write_working_memory(
    session_id: &str,
    req: &HttpRequest,
    ctx: &crate::AppContext,
) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let content = match body.get("content") {
        Some(Value::String(s)) => s.clone(),
        Some(_) => return unprocessable("content field must be a string"),
        None => return unprocessable("content field required"),
    };
    if content.is_empty() {
        return unprocessable("content must not be empty");
    }
    if content.chars().count() > 50_000 {
        return unprocessable("content exceeds 50000 characters");
    }
    let metadata = match body.get("metadata") {
        None | Some(Value::Null) => serde_json::Map::new(),
        Some(Value::Object(map)) => map.clone(),
        Some(_) => return unprocessable("metadata field must be an object"),
    };
    let item = ctx.working_memory.append(
        session_id,
        content,
        Value::Object(metadata),
        ctx.now() as f64,
    );
    HttpResponse::json(
        200,
        format!(
            "{{\"id\":\"{}\",\"session_id\":\"{}\",\"status\":\"created\"}}",
            json_escape(&item.id),
            json_escape(session_id)
        ),
    )
}

/// GET /sessions/{session_id}/working-memory
///
/// `limit` 缺省 20；非法（非整数/负数）→ 422；`limit=0` → `results:[]` 但 `total` 仍为 len；
/// 否则时间倒序（后写在前）取 `[:limit]` → `{session_id, results[], total}`。
pub fn read_working_memory(
    session_id: &str,
    req: &HttpRequest,
    ctx: &crate::AppContext,
) -> HttpResponse {
    let limit = match parse_working_memory_limit(req) {
        Ok(n) => n,
        Err(resp) => return resp,
    };
    let (items, total) = ctx.working_memory.recent(session_id, limit);
    let mut results = String::from("[");
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            results.push(',');
        }
        let metadata = serde_json::to_string(&item.metadata).unwrap_or_else(|_| "{}".to_string());
        results.push_str(&format!(
            "{{\"id\":\"{}\",\"session_id\":\"{}\",\"content\":\"{}\",\"metadata\":{},\"created_at\":{:.6}}}",
            json_escape(&item.id),
            json_escape(&item.session_id),
            json_escape(&item.content),
            metadata,
            item.created_at
        ));
    }
    results.push(']');
    HttpResponse::json(
        200,
        format!(
            "{{\"session_id\":\"{}\",\"results\":{},\"total\":{}}}",
            json_escape(session_id),
            results,
            total
        ),
    )
}

/// DELETE /sessions/{session_id}/working-memory
///
/// `memory_id`（query 参）存在且非空 → 删单条（不存在该 id 仍 `deleted`）；无 →
/// 清整 session（`cleared`）。
pub fn delete_working_memory(
    session_id: &str,
    req: &HttpRequest,
    ctx: &crate::AppContext,
) -> HttpResponse {
    let memory_id = req
        .query
        .get("memory_id")
        .filter(|id| !id.is_empty())
        .cloned();
    match memory_id {
        Some(id) => {
            ctx.working_memory.delete_one(session_id, &id);
            HttpResponse::json(
                200,
                format!(
                    "{{\"status\":\"deleted\",\"session_id\":\"{}\",\"memory_id\":\"{}\"}}",
                    json_escape(session_id),
                    json_escape(&id)
                ),
            )
        }
        None => {
            ctx.working_memory.clear_session(session_id);
            HttpResponse::json(
                200,
                format!(
                    "{{\"status\":\"cleared\",\"session_id\":\"{}\"}}",
                    json_escape(session_id)
                ),
            )
        }
    }
}

/// POST /memories/promote
///
/// P1/P2（以 golden 为准）：入参 `episode_id`（`force` 接受并忽略，D5）；响应恰好
/// `{episode_id, status:"ok", error:null}`；Layer1 记录缺失 → 404（D3）；命中 → 新建
/// Layer2 `EpisodeNode`（新 id ≠ 输入 id，D4）；store 不可用 → 503（`{"detail"}`）。
pub fn promote(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let episode_id = match body.get("episode_id").and_then(|v| v.as_str()) {
        Some(id) => id.to_string(),
        None => return unprocessable("episode_id field required"),
    };
    match ctx.writer.promote(&episode_id, ctx.now() as f64) {
        PromoteOutcome::Created { episode_id } => {
            let body = format!(
                "{{\"episode_id\":\"{}\",\"status\":\"ok\",\"error\":null}}",
                json_escape(&episode_id)
            );
            HttpResponse::json(200, body)
        }
        PromoteOutcome::NotFound => not_found(&format!("Episode {episode_id} not found")),
        PromoteOutcome::Unavailable { message } => unavailable(&message),
    }
}

/// 收集 multimodal 请求中的媒体 base64 字符串（按 图像 → 音频 → 视频 顺序；跳过空串）。
fn collect_media(body: &Value) -> Vec<(MediaKind, String)> {
    let mut out = Vec::new();
    for (key, kind) in [
        ("images", MediaKind::Image),
        ("audio", MediaKind::Audio),
        ("video", MediaKind::Video),
    ] {
        if let Some(arr) = body.get(key).and_then(|v| v.as_array()) {
            for item in arr {
                if let Some(s) = item.as_str() {
                    out.push((kind, s.to_string()));
                }
            }
        }
    }
    out
}

/// POST /memories/multimodal
///
/// 设计 §2.2（真实写 + 优雅降级）：
/// - 裁定 1：携带非空媒体且 `media_dir` 未配置 → 503 `media store not configured`（fail-closed）；
/// - 坏/超 10MB 媒体 → skip（对齐 Python continue）；
/// - CLIP/Whisper 恒不可用 → 全部已落盘媒体进 `unembedded_paths`、`transcription=null`、
///   `visual_node_id=null`（不删文件）；
/// - `text` 非空 → 落 `EpisodeNode`（落库 content 全文不截断；响应 `text` 截断 200）；空 → 不落库
///   但仍返回非空 `episode_id`。
pub fn write_multimodal(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let now = ctx.now() as f64;
    let raw_text = body.get("text").and_then(|v| v.as_str()).unwrap_or("");
    let source = body
        .get("source")
        .and_then(|v| v.as_str())
        .unwrap_or("user")
        .to_string();
    // 裁定 6：declared 缺省 direct；agent + direct → inferred（复用 -14 的 resolve_source_type）。
    let source_type = resolve_source_type(declared_source_type(&body), &source);

    let items = collect_media(&body);
    if !items.is_empty() && !ctx.writer.media_store_available() {
        return unavailable("media store not configured");
    }
    let mut media_paths: Vec<String> = Vec::new();
    let mut unembedded_paths: Vec<String> = Vec::new();
    for (kind, b64) in items {
        if b64.len() > MEDIA_MAX_B64_LEN {
            continue;
        }
        let Some(bytes) = decode_base64(&b64) else {
            continue;
        };
        match ctx.writer.save_media(kind, &bytes) {
            Ok(path) => {
                media_paths.push(path.clone());
                // CLIP/Whisper 恒不可用 → 已落盘媒体全部记未嵌入（设计 §2.2）。
                unembedded_paths.push(path);
            }
            Err(MediaError::NotConfigured) => {
                return unavailable("media store not configured");
            }
            Err(MediaError::Io(_)) => continue,
        }
    }

    let merged_text = raw_text.to_string();
    let result = ctx.writer.write_multimodal(&MultimodalInput {
        text: merged_text.clone(),
        source,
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
    });
    if let Some(err) = &result.error {
        return unavailable(err);
    }

    let text_json = if merged_text.is_empty() {
        "null".to_string()
    } else {
        format!("\"{}\"", json_escape(&truncate(&merged_text, 200)))
    };
    let body = format!(
        "{{\"episode_id\":\"{}\",\"visual_node_id\":null,\"text\":{},\"media_paths\":{},\"unembedded_paths\":{},\"transcription\":null,\"created_at\":{},\"error\":null}}",
        json_escape(&result.episode_id),
        text_json,
        json_string_array(&media_paths),
        json_string_array(&unembedded_paths),
        now
    );
    HttpResponse::json(200, body)
}

/// POST /memories/visual
///
/// 校验顺序（D9 漂移，孔明已批）：缺字段 400 → 坏 base64 400 → CLIP 不可用 503。
/// 本机无 CLIP（R7/R8 sidecar）→ 恒 503，不写 `VisualNode`、不写文件。
pub fn visual(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let image = body
        .get("image_base64")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let caption = body.get("caption").and_then(|v| v.as_str()).unwrap_or("");
    if image.is_empty() || caption.is_empty() {
        return bad_request("image_base64 and caption required");
    }
    if decode_base64(image).is_none() {
        return bad_request("Invalid base64 image data");
    }
    if !ctx.writer.visual_embed_available() {
        return unavailable("CLIP embedder not available");
    }
    // 真实 CLIP 嵌入器留 R7/R8 sidecar：本任务不伪造 VisualNode，仍诚实 503。
    unavailable("CLIP embedder not available")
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

/// GET /ontology/entity/{entity_id}/relations（R5-03）
///
/// 固化 REL 边子集 `{pred: {dst: {confidence, solidified:true, direction?}}}`（D1：不读侧车）；
/// 后端不支持 → 503 `{"detail":"Not supported by backend"}`；entity 不存在 → `200 {}`（D6，不 404）。
pub fn entity_relations(entity_id: &str, ctx: &crate::AppContext) -> HttpResponse {
    match ctx.store.get_entity_relations(entity_id) {
        None => unavailable("Not supported by backend"),
        Some(rels) => HttpResponse::json(200, render_entity_relations(&rels)),
    }
}

/// GET /ontology/entity/{entity_id}/relations/neighbors（R5-03）
///
/// 只出边；`predicates` 逗号分隔（`"a, b"` → `["a","b"]`；缺参/`""` → 不过滤；`"a,"` →
/// `["a",""]`）；响应 `{"entity_id":..., "neighbors":[{dst_id,predicate,confidence}]}`。
/// 后端不支持 → 503；entity 不存在 → `200 {"entity_id":..., "neighbors":[]}`（不 404，D6）。
pub fn entity_relations_neighbors(
    entity_id: &str,
    req: &HttpRequest,
    ctx: &crate::AppContext,
) -> HttpResponse {
    let predicates = parse_predicates(req);
    match ctx.store.get_rel_neighbors(entity_id, predicates) {
        None => unavailable("Not supported by backend"),
        Some(neighbors) => HttpResponse::json(200, render_rel_neighbors(entity_id, &neighbors)),
    }
}

/// `predicates` 查询参数解析（对齐 Python `ontology.py:709`）：
/// 缺参/`""` → `None`（不过滤）；否则逐段 trim（`"a,"` → `["a",""]`，空串惰性）。
fn parse_predicates(req: &HttpRequest) -> Option<Vec<String>> {
    req.query_param("predicates")
        .filter(|s| !s.is_empty())
        .map(|s| s.split(',').map(|p| p.trim().to_string()).collect())
}

/// `EntityRelations` → JSON（`solidified: true` 恒发；出边槽无 `direction` 键）。
fn render_entity_relations(rels: &EntityRelations) -> String {
    let mut root = serde_json::Map::new();
    for (pred, dsts) in rels {
        let mut dmap = serde_json::Map::new();
        for (dst, slot) in dsts {
            let mut smap = serde_json::Map::new();
            smap.insert("confidence".to_string(), Value::from(slot.confidence));
            smap.insert("solidified".to_string(), Value::Bool(true));
            if let Some(dir) = &slot.direction {
                smap.insert("direction".to_string(), Value::String(dir.clone()));
            }
            dmap.insert(dst.clone(), Value::Object(smap));
        }
        root.insert(pred.clone(), Value::Object(dmap));
    }
    Value::Object(root).to_string()
}

/// neighbor 列表 → JSON（`{"entity_id":..., "neighbors":[{dst_id,predicate,confidence}]}`）。
fn render_rel_neighbors(entity_id: &str, neighbors: &[RelNeighbor]) -> String {
    let arr: Vec<Value> = neighbors
        .iter()
        .map(|n| {
            let mut m = serde_json::Map::new();
            m.insert("dst_id".to_string(), Value::String(n.dst_id.clone()));
            m.insert("predicate".to_string(), Value::String(n.predicate.clone()));
            m.insert("confidence".to_string(), Value::from(n.confidence));
            Value::Object(m)
        })
        .collect();
    let mut root = serde_json::Map::new();
    root.insert(
        "entity_id".to_string(),
        Value::String(entity_id.to_string()),
    );
    root.insert("neighbors".to_string(), Value::Array(arr));
    Value::Object(root).to_string()
}

/// POST /query
pub fn query(req: &HttpRequest, _ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        // /query 冻结契约无 422（仅 200/400/503）；解析失败按空查询 → 400。
        Err(_) => return not_readonly_blocked(),
    };
    // `params` 存在且非对象 → 400（golden 无 422，偏离 Python 422，见 design D5）。
    if let Some(p) = body.get("params")
        && !p.is_object()
    {
        return bad_request("params must be an object");
    }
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
///
/// 三态（golden `{dream_id, status, error}`）：
/// - 已运行 → 200 `status:"running"`，不跑管线、`run_count` 不变；
/// - 未运行 → `trigger_explicit` → 同步跑 8 步 → `Ok` 200 `status:"ok"`（`run_count`+1）/
///   `Err` 200 `status:"error"` + `abort` 释放 `is_running`、不计数；
/// - 调度器不可用 → 503 `{"detail":"Dream scheduler not available"}`。
pub fn dream_trigger(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    if !ctx.dream.is_available() {
        return unavailable("Dream scheduler not available");
    }
    let now_u = ctx.now();
    let now = now_u as f64;
    if ctx.dream.trigger_explicit().is_none() {
        let id = crate::dream_run::dream_id(now_u, ctx.dream.snapshot().run_count);
        return HttpResponse::json(
            200,
            format!("{{\"dream_id\":\"{id}\",\"status\":\"running\",\"error\":null}}"),
        );
    }
    let sink = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let result =
        crate::dream_run::run_dream_pipeline(now, &crate::dream_run::EmptyDreamDataSource, &sink);
    crate::dream_run::finalize_dream_run(result, &ctx.dream, now_u, now, &*ctx.candidates)
}

/// POST /dream/reset
///
/// `force_stop`（只清 `is_running`，D4）→ 重新显式触发 → 同步跑 8 步 → 统一 trigger
/// 形状 `{dream_id, status, error}`（D2）。不可用 → 503。
pub fn dream_reset(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    if !ctx.dream.is_available() {
        return unavailable("Dream scheduler not available");
    }
    let now_u = ctx.now();
    let now = now_u as f64;
    ctx.dream.force_stop();
    // force_stop 之后 `trigger_explicit` 必 `Some(Explicit)`。
    let _ = ctx.dream.trigger_explicit();
    let sink = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let result =
        crate::dream_run::run_dream_pipeline(now, &crate::dream_run::EmptyDreamDataSource, &sink);
    crate::dream_run::finalize_dream_run(result, &ctx.dream, now_u, now, &*ctx.candidates)
}

/// GET /dream/candidates
///
/// 待审查候选（`!applied && !discarded`），`dream_id` 字典序倒序，`list(50)` 截断；
/// `total == candidates.len()`（对齐 Python `total=len(candidates)`）。恒 200（D1）。
pub fn dream_candidates_list(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let list = ctx.candidates.list(50);
    let total = list.len();
    let mut out = String::from("{\"candidates\":[");
    for (i, s) in list.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&crate::dream_candidate::summary_json(s));
    }
    out.push_str(&format!("],\"total\":{total}}}"));
    HttpResponse::json(200, out)
}

/// GET /dream/candidates/{dream_id}
///
/// 命中 → 200 详情（`DreamCandidateDetail` 12 字段）；缺失 → 404
/// `{"detail":"Dream candidate <id> not found"}`。
pub fn dream_candidate_get(dream_id: &str, ctx: &crate::AppContext) -> HttpResponse {
    match ctx.candidates.get(dream_id) {
        Some(rec) => HttpResponse::json(200, crate::dream_candidate::detail_json(&rec)),
        None => not_found(&format!("Dream candidate {dream_id} not found")),
    }
}

/// POST /dream/candidates/{dream_id}/apply
///
/// `apply` 成功 → 200 `{"success":true,...}` `"Dream applied to production"`；
/// 其余（缺失 / 已 applied / 已 discarded）→ 200 `{"success":false,...}`
/// `"Apply failed (see logs)"`（**恒不 404**，P6/D3）。只标 applied，不落库（D3）。
pub fn dream_candidate_apply(dream_id: &str, ctx: &crate::AppContext) -> HttpResponse {
    if ctx.candidates.apply(dream_id) {
        HttpResponse::json(
            200,
            format!(
                "{{\"success\":true,\"dream_id\":\"{}\",\"message\":\"Dream applied to production\"}}",
                json_escape(dream_id)
            ),
        )
    } else {
        HttpResponse::json(
            200,
            format!(
                "{{\"success\":false,\"dream_id\":\"{}\",\"message\":\"Apply failed (see logs)\"}}",
                json_escape(dream_id)
            ),
        )
    }
}

/// POST /dream/candidates/{dream_id}/discard
///
/// `discard` 成功（含二次 discard 幂等，P6/D10）→ 200
/// `{"status":"ok","dream_id":..,"message":"Dream candidate discarded"}`；
/// 缺失 → 404 `{"detail":"Dream candidate <id> not found"}`。
pub fn dream_candidate_discard(dream_id: &str, ctx: &crate::AppContext) -> HttpResponse {
    if ctx.candidates.discard(dream_id) {
        HttpResponse::json(
            200,
            format!(
                "{{\"status\":\"ok\",\"dream_id\":\"{}\",\"message\":\"Dream candidate discarded\"}}",
                json_escape(dream_id)
            ),
        )
    } else {
        not_found(&format!("Dream candidate {dream_id} not found"))
    }
}

/// POST /dream/notify
///
/// 校验 `{node_ids: [..], source?: string}`（非对象 / 缺 `node_ids` / 非数组 / `source`
/// 非字符串 → 422 `{"detail":...}`），成功则 `record_new_nodes(len)` +
/// `record_activity(now)`（激活 accum 触发路径），恒 200 `{"status":"ok","error":null}`
/// （D3）。不判 `available`（fire-and-forget，P5）。
pub fn dream_notify(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if !body.is_object() {
        return unprocessable("body must be an object");
    }
    let ids = match body.get("node_ids") {
        Some(v) if v.is_array() => v.as_array().expect("is_array 已判"),
        _ => return unprocessable("node_ids must be an array"),
    };
    if let Some(src) = body.get("source")
        && !src.is_string()
    {
        return unprocessable("source must be a string");
    }
    ctx.dream.record_new_nodes(ids.len());
    ctx.dream.record_activity(ctx.now() as f64);
    HttpResponse::json(200, "{\"status\":\"ok\",\"error\":null}")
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
