//! 12 个冻结契约端点的 handler（纯函数，占位 backend，字段对齐 golden）。

use serde_json::Value;
use shm_engine::{ErrorBody, PipelineOutcome, TauConfig, WriteResponse, WriteStatus};
use shm_model::{SourceType, resolve_source_type};
use shm_retrieval::FusedItem;

use crate::request::HttpRequest;
use crate::response::{HttpResponse, json_escape};
use crate::version::{VERSION, VERSION_NAME};
use crate::whitelist::{QueryBlock, validate_readonly_query};
use crate::{MediaError, MediaKind, MultimodalInput, PromoteOutcome, WriteInput, WriteResult};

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
