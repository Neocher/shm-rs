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
    RetrieveRequest, Strategy, SupersedeOutcome, WriteInput, WriteResult,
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

/// 解析写入请求体 → `WriteInput`；字段不合法 → `Err(说明)`（调用方映射 422）。
///
/// 其它字段缺省：`source="unknown"`、`source_type=direct`、`visibility="private"`、
/// `namespace/metadata=None`、`force_promote=false`（design §2.1）。
fn parse_write_input(body: &Value, now: f64) -> Result<WriteInput, &'static str> {
    let content = body
        .get("content")
        .and_then(|v| v.as_str())
        .ok_or("content field required")?
        .to_string();
    let supersedes = parse_ids(
        body,
        "supersedes",
        "supersedes must be a node_id or an array of at most 100 node_ids",
    )?;
    let amends = parse_ids(
        body,
        "amends",
        "amends must be a node_id or an array of at most 100 node_ids",
    )?;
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
    Ok(WriteInput {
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
        supersedes,
        amends,
    })
}

/// `key` 字段：一个 node_id，或至多 [`BATCH_MAX`] 个 node_id 的数组；不合法 → `Err(bad)`。
fn parse_ids(body: &Value, key: &str, bad: &'static str) -> Result<Vec<String>, &'static str> {
    let items = match body.get(key) {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::Array(items)) if items.len() <= BATCH_MAX => items.as_slice(),
        Some(one @ Value::String(_)) => std::slice::from_ref(one),
        Some(_) => return Err(bad),
    };
    let id = |v: &Value| v.as_str().filter(|s| !s.is_empty()).map(str::to_string);
    items.iter().map(id).collect::<Option<_>>().ok_or(bad)
}

/// 请求里带了 `supersedes` / `amends` 时，给响应对象追加逐条结果；没带则响应不变。
fn with_marks(mut body: String, result: &WriteResult) -> String {
    for (key, marks) in [
        ("superseded", &result.superseded),
        ("amended", &result.amended),
    ] {
        if marks.is_empty() {
            continue;
        }
        let items: Vec<Value> = marks
            .iter()
            .map(|(id, outcome)| {
                let (status, detail) = match outcome {
                    SupersedeOutcome::Done => (key, None),
                    SupersedeOutcome::NotFound { .. } => ("not_found", None),
                    SupersedeOutcome::Refused { reason } => ("refused", Some(reason)),
                    SupersedeOutcome::Unavailable { message } => ("error", Some(message)),
                };
                serde_json::json!({ "node_id": id, "status": status, "detail": detail })
            })
            .collect();
        body.pop();
        body.push_str(&format!(",\"{key}\":{}}}", Value::from(items)));
    }
    body
}

/// 拒绝疑似凭证内容时的 `error` 文案（与 `shm-engine::response` 一致）。
const CREDENTIAL_REJECTED: &str = "Content rejected: credential-like pattern detected";

/// 任一字段含疑似凭证 → `true`，日志只记规则名、不记内容。
fn has_credentials<'a>(fields: impl IntoIterator<Item = &'a str>) -> bool {
    for field in fields {
        let rules = shm_engine::scan_credentials(field);
        if !rules.is_empty() {
            eprintln!(
                "write rejected: credential-like content ({})",
                rules.join(",")
            );
            return true;
        }
    }
    false
}

/// 写入统一入口：先扫凭证再进管线。命中 → `RejectedCredential`，不落库、不送 embed/LLM。
fn run_write(ctx: &crate::AppContext, input: &WriteInput) -> WriteResult {
    let fields = [
        Some(input.content.as_str()),
        Some(input.source.as_str()),
        input.namespace.as_deref(),
        input.metadata.as_deref(),
    ];
    if has_credentials(fields.into_iter().flatten()) {
        return WriteResult {
            outcome: PipelineOutcome::RejectedCredential,
            episode_id: String::new(),
            tau_initial: 0.0,
            superseded: Vec::new(),
            amended: Vec::new(),
        };
    }
    ctx.writer.run_pipeline(input)
}

/// 响应里回显的字段；被拒的内容不回显，免得密钥再进调用方日志。
fn echo(outcome: &PipelineOutcome, s: &str) -> String {
    match outcome {
        PipelineOutcome::RejectedCredential => String::new(),
        _ => truncate(s, 200),
    }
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
            Some(CREDENTIAL_REJECTED.to_string()),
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
        content: echo(&result.outcome, &input.content),
        tau_initial: result.tau_initial,
        tau_decay_seconds: default_tau_decay_seconds(),
        created_at: input.created_at,
        source: match result.outcome {
            PipelineOutcome::RejectedCredential => String::new(),
            _ => input.source.clone(),
        },
        status,
        error,
    }
}

/// 写入结果 → HTTP 响应（403 / 503 / 200 WriteResponse）。
fn write_outcome(result: &WriteResult, input: &WriteInput) -> HttpResponse {
    if let Some(resp) = blocked_or_unavailable(&result.outcome) {
        return resp;
    }
    let body = write_response(result, input).to_json();
    HttpResponse::json(200, with_marks(body, result))
}

/// POST /memories/episodes
pub fn write_episodes(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let input = match parse_write_input(&body, ctx.now() as f64) {
        Ok(i) => i,
        Err(msg) => return unprocessable(msg),
    };
    let result = run_write(ctx, &input);
    write_outcome(&result, &input)
}

/// POST /memories/sensory（响应 5 字段：`episode_id/content/source/status/error`，无 tau_*）。
pub fn write_sensory(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let input = match parse_write_input(&body, ctx.now() as f64) {
        Ok(i) => i,
        Err(msg) => return unprocessable(msg),
    };
    let result = run_write(ctx, &input);
    if let Some(resp) = blocked_or_unavailable(&result.outcome) {
        return resp;
    }
    let (status, error) = write_status_error(&result.outcome);
    let body = format!(
        "{{\"episode_id\":\"{}\",\"content\":\"{}\",\"source\":\"{}\",\"status\":\"{}\",\"error\":{}}}",
        json_escape(&result.episode_id),
        json_escape(&echo(&result.outcome, &input.content)),
        json_escape(&echo(&result.outcome, &input.source)),
        status.as_str(),
        error
            .as_ref()
            .map(|e| format!("\"{}\"", json_escape(e)))
            .unwrap_or_else(|| "null".to_string())
    );
    HttpResponse::json(200, with_marks(body, &result))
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
            Ok(i) => i,
            Err(msg) => {
                errors.push(batch_error(
                    index,
                    &ErrorBody::Detail {
                        value: msg.to_string(),
                        status: 422,
                    },
                ));
                continue;
            }
        };
        let result = run_write(ctx, &input);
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
                let body = write_response(&result, &input).to_json();
                results.push(with_marks(body, &result));
            }
        }
    }
    // R9-1 P3：batch 末尾 flush 一次（`flush_after_batch=false` 时后端零 flush）。
    ctx.writer.flush_after_batch();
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

/// `/memories/passages` 的 `max_chars` 缺省值。
const DEFAULT_PASSAGE_CHARS: usize = 1000;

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
    let caller = match parse_caller(&body) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    // 尚未实现的参数不影响检索结果：照常返回，但明确告诉调用方它们没有生效。
    let mut ignored = Vec::new();
    if session_ts.is_some() {
        ignored.push("\"session_ts\"");
    }
    if include_audit {
        ignored.push("\"include_audit\"");
    }
    let ignored = if ignored.is_empty() {
        String::new()
    } else {
        format!(",\"ignored_params\":[{}]", ignored.join(","))
    };
    let result = ctx.retrieval.retrieve(&rreq);
    let results = serialize_retrieve_items(&result, ctx.store.as_ref(), ctx.now() as f64);
    let hits = result.results.iter().map(|r| (r.node_id.as_str(), r.score));
    let retrieval_id = record_usage(
        ctx,
        caller,
        "retrieve",
        query,
        rreq.namespace.as_deref(),
        hits.collect(),
        result.degraded,
    )
    .map_or(String::new(), |id| format!(",\"retrieval_id\":\"{id}\""));
    HttpResponse::json(
        200,
        format!(
            "{{\"results\":{},\"degraded\":{},\"strategy\":\"{}\",\"query\":\"{}\"{}{retrieval_id}}}",
            results,
            result.degraded,
            json_escape(&result.strategy),
            json_escape(query),
            ignored
        ),
    )
}

/// POST /memories/passages
///
/// `query` 校验同 `/memories/retrieve`；`max_chars` 为整数 200..=20000（缺省 1000），否则 422。
/// 未注入段落后端 → 503。
pub fn passages(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let Some(query) = body.get("query").and_then(|v| v.as_str()) else {
        return unprocessable("query field required");
    };
    let max_chars = match body.get("max_chars") {
        None => DEFAULT_PASSAGE_CHARS,
        Some(v) => match v.as_u64() {
            Some(n) if (200..=20000).contains(&n) => n as usize,
            _ => return unprocessable("max_chars must be an integer between 200 and 20000"),
        },
    };
    let include_shared = match parse_bool_field(&body, "include_shared", true) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let namespace = match body.get("namespace") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(s.clone()),
        Some(_) => return unprocessable("namespace must be a string"),
    };
    let caller = match parse_caller(&body) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let Some(backend) = ctx.passages.as_ref() else {
        return unavailable("Passage search not available");
    };
    let result = backend.passages(
        &crate::PassageRequest {
            query: query.to_string(),
            max_chars,
            namespace: namespace.clone(),
            include_shared,
        },
        ctx.retrieval.as_ref(),
    );
    let hits = result
        .passages
        .iter()
        .map(|p| (p.node_id.as_str(), p.score));
    let retrieval_id = record_usage(
        ctx,
        caller,
        "passages",
        query,
        namespace.as_deref(),
        hits.collect(),
        result.degraded,
    );
    let passages: Vec<Value> = result
        .passages
        .iter()
        .map(|p| {
            let mut item = serde_json::json!({
                "node_id": p.node_id,
                "text": p.text,
                "score": p.score,
                "source": p.source,
                "created_at": p.created_at,
            });
            if !p.amended_by.is_empty() {
                item["amended_by"] = serde_json::json!(p.amended_by);
            }
            item
        })
        .collect();
    let mut out =
        serde_json::json!({ "passages": passages, "degraded": result.degraded, "query": query });
    if let Some(id) = retrieval_id {
        out["retrieval_id"] = Value::from(id);
    }
    HttpResponse::json(200, out.to_string())
}

/// `caller`：谁在检索；不带（或 null）就不记使用记录。
fn parse_caller(body: &Value) -> Result<Option<&str>, HttpResponse> {
    match body.get("caller") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if (1..=64).contains(&s.len()) => Ok(Some(s)),
        Some(_) => Err(unprocessable("caller must be a string of 1 to 64 bytes")),
    }
}

/// 带 `caller` 的检索记一条使用记录，返回反馈时引用的 id；没记成 → `None`。
fn record_usage(
    ctx: &crate::AppContext,
    caller: Option<&str>,
    kind: &str,
    query: &str,
    namespace: Option<&str>,
    hits: Vec<(&str, f64)>,
    degraded: bool,
) -> Option<String> {
    ctx.usage.as_ref()?.retrieval(&crate::usage::Retrieval {
        kind,
        caller: caller?,
        query,
        namespace,
        hits,
        degraded,
    })
}

/// POST /memories/feedback
///
/// 说明一次检索（`retrieval_id`）的结果有没有用，至少带一项：`useful`（有用的 node_id，空数组 =
/// 都没用）、`missing`（想找但没找到什么）、`overlap`（node_id → 0..1，回答与该记忆的文字重合
/// 度，由客户端自动算，只作参考）。只记录，不改记忆和排序。
pub fn feedback(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let Some(id) = body
        .get("retrieval_id")
        .and_then(|v| v.as_str())
        .filter(|s| (1..=64).contains(&s.len()))
    else {
        return unprocessable("retrieval_id field required");
    };
    let given = |key: &str| body.get(key).filter(|v| !v.is_null());
    let mut fields = serde_json::Map::new();
    if given("useful").is_some() {
        let bad = "useful must be a node_id or an array of at most 100 node_ids";
        match parse_ids(&body, "useful", bad) {
            Ok(ids) => fields.insert("useful".to_string(), ids.into()),
            Err(msg) => return unprocessable(msg),
        };
    }
    if let Some(v) = given("missing") {
        if v.as_str().is_none_or(|s| s.trim().is_empty()) {
            return unprocessable("missing must be a non-empty string");
        }
        fields.insert("missing".to_string(), v.clone());
    }
    if let Some(v) = given("overlap") {
        let ok = v.as_object().is_some_and(|m| {
            m.len() <= BATCH_MAX
                && m.values()
                    .all(|x| x.as_f64().is_some_and(|x| (0.0..=1.0).contains(&x)))
        });
        if !ok {
            return unprocessable("overlap must map at most 100 node_ids to numbers in 0..=1");
        }
        fields.insert("overlap".to_string(), v.clone());
    }
    if fields.is_empty() {
        return unprocessable("one of useful, missing, overlap is required");
    }
    match &ctx.usage {
        Some(log) if log.feedback(id, fields) => {
            HttpResponse::json(200, "{\"status\":\"ok\"}".to_string())
        }
        _ => unavailable("Usage log not available"),
    }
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
    // 非空 namespace → 只返回该命名空间 + shared；缺省/空串 → 不限。归档的都不返回。
    let namespace = match body.get("namespace") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(Value::String(s)) => Some(s.as_str()),
        Some(_) => return unprocessable("namespace must be a string"),
    };
    let searched = match namespace {
        None => ctx.retrieval.search_vector(query, limit),
        Some(ns) => {
            let scope = crate::RetrieveScope::new(Some(ns), true, false);
            ctx.retrieval.search_vector_in(query, limit, &scope)
        }
    };
    let result = match searched {
        Ok(r) => r,
        Err(_) => return unavailable("vector search unavailable"),
    };
    let results = serialize_vector_items(&result.results, ctx.store.as_ref());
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
/// `graph_connected` / `faiss_loaded`：存储读得出统计即 `true`；`chain_verified` 未校验过为 `null`；
/// 真实值接入归 R4–R7。`stats.version` / `stats.version_name` 取自 [`VERSION`] / [`VERSION_NAME`]。
///
/// R6：四个 dream 键读共享快照 `ctx.dream`（scheduler 线程写）：`dream_scheduler_running`
/// = `scheduler.is_running`；`last_dream_time` 未跑过 `null` / 跑过数字（f64）；
/// `dream_run_count` u64；`write_queue` 恒 `{}`（无写队列，D4）。
///
/// R9-11：`uptime_seconds` = `ctx.uptime()`（`{u}.0` 恒浮点串）；`memory` 读
/// `/proc/self/status`（`rss_mb`/`vms_mb`/`memory_status`），读失败只输出
/// `{"memory_status":"unknown"}`（省略 rss_mb/vms_mb，保 golden 必现键）。
pub fn health(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    HttpResponse::json(200, health_body(ctx, crate::procfs::read_mem_info()))
}

/// `/health` 响应体拼装（纯函数；`mem = None` 走读失败分支，供 unit 测 T15）。
fn health_body(ctx: &crate::AppContext, mem: Option<crate::procfs::MemInfo>) -> String {
    let now = ctx.now() as f64;
    let uptime = format!("{}.0", ctx.uptime());
    let snap = ctx.dream.snapshot();
    let last_dream_time = match snap.last_dream_time {
        Some(t) if t.is_finite() => format!("{t}"),
        _ => "null".to_string(),
    };
    // R8W-1：真实后端经 `StoreBackend::health_stats` 提供统计；占位后端 `None` → 保留硬编码 0
    // （既有 in-memory `/health` 测试零回归）。
    let live = ctx.store.health_stats();
    let connected = live.is_some();
    let stats = live.unwrap_or_default();
    // 审计链校验结果：本进程还没校验过 → null，不预报 true。
    let chain_verified = match ctx.store.audit_backend().and_then(|a| a.last_verified()) {
        Some(ok) => ok.to_string(),
        None => "null".to_string(),
    };
    // R9-11：memory 读成功 → {rss_mb,vms_mb,memory_status}；读失败 → 仅 {memory_status:"unknown"}。
    let memory = match mem {
        Some(m) => format!(
            "{{\"rss_mb\":{:.2},\"vms_mb\":{:.2},\"memory_status\":\"{}\"}}",
            m.rss_mb,
            m.vms_mb,
            crate::procfs::memory_status_of(Some(m.rss_mb))
        ),
        None => "{\"memory_status\":\"unknown\"}".to_string(),
    };
    format!(
        concat!(
            "{{\"status\":\"ok\",\"graph_connected\":{},\"faiss_loaded\":{},",
            "\"dream_scheduler_running\":{},\"timestamp\":{},",
            "\"stats\":{{\"version\":\"{}\",\"version_name\":\"{}\",\"uptime_seconds\":{},",
            "\"vector_index_size\":{},\"faiss_index_size\":0,\"chain_verified\":{},",
            "\"node_count\":{},\"hyperedge_count\":{},\"last_dream_time\":{},\"dream_run_count\":{},",
            "\"circuit_breaker\":{{\"state\":\"not_configured\"}},",
            "\"memory\":{},\"write_queue\":{{}}}}}}"
        ),
        connected,
        connected,
        snap.running,
        now,
        VERSION,
        VERSION_NAME,
        uptime,
        stats.vector_index_size,
        chain_verified,
        stats.node_count,
        stats.hyperedge_count,
        last_dream_time,
        snap.run_count,
        memory
    )
}

/// GET /api/health（轻量探活，恒 200；恰好 3 键）。
///
/// `graph_connected` / `faiss_loaded` 与 `/health` 同源：存储读得出统计即 `true`（向量索引在
/// 同一个库里）。
pub fn api_health(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let connected = ctx.store.health_stats().is_some();
    HttpResponse::json(
        200,
        format!(
            "{{\"status\":\"ok\",\"graph_connected\":{connected},\"faiss_loaded\":{connected}}}"
        ),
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

/// `/metrics` 输出的 7 个 metric family：`(name, type, help)`，与 Python
/// `observability/metrics.py` 同名同 HELP/TYPE。
const METRICS_FAMILIES: &[(&str, &str, &str)] = &[
    (
        "shm_requests_total",
        "counter",
        "Total number of API requests",
    ),
    (
        "shm_request_latency_seconds",
        "histogram",
        "Request latency distribution",
    ),
    ("shm_errors_total", "counter", "Total number of errors"),
    (
        "shm_circuit_breaker_state",
        "gauge",
        "Circuit breaker state (0=CLOSED, 1=HALF_OPEN, 2=OPEN)",
    ),
    (
        "shm_dream_cycles_total",
        "counter",
        "Total number of dream cycles",
    ),
    (
        "shm_dream_duration_seconds",
        "histogram",
        "Dream cycle duration distribution",
    ),
    (
        "shm_index_size",
        "gauge",
        "Number of vectors in FAISS index",
    ),
];

/// 渲染 Prometheus 文本。只有 `shm_dream_cycles_total` 有真实计数；其余 family 没有采集，
/// 只输出 HELP/TYPE、不输出样本（缺数据，而不是「值为 0」）。
pub fn render_metrics(dream_cycles: u64) -> String {
    let mut out = String::new();
    for (name, kind, help) in METRICS_FAMILIES {
        out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} {kind}\n"));
        if *name == "shm_dream_cycles_total" {
            out.push_str(&format!("{name} {dream_cycles}\n"));
        }
    }
    out
}

/// GET /metrics（Prometheus 文本，`text/plain; charset=utf-8`）。
pub fn metrics(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    HttpResponse::text(
        200,
        render_metrics(ctx.dream.snapshot().run_count),
        METRICS_CONTENT_TYPE,
    )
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
    let sent = items.len();
    items.retain(|r| !has_credentials([r.subject.as_str(), &r.relation, &r.object]));
    let rejected = sent - items.len();
    match ctx.writer.write_relations(&items) {
        RelationsOutcome::Applied {
            total,
            created,
            existing,
            errors,
            mut error_details,
        } => {
            // 被拒的三元组计入 errors，其余照常写入。
            if rejected > 0 {
                error_details.insert(0, CREDENTIAL_REJECTED.to_string());
                error_details.truncate(3);
            }
            HttpResponse::json(
                200,
                format!(
                    "{{\"total\":{},\"created\":{},\"existing\":{},\"errors\":{},\"error_details\":{}}}",
                    total + rejected,
                    created,
                    existing,
                    errors + rejected,
                    json_string_array(&error_details)
                ),
            )
        }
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

/// POST /memories/supersede
///
/// `{"old": id, "new": id}` 标记已有的两条记忆；`"new": null` 撤销标记。旧记忆不删除。
pub fn supersede(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let Some(old) = body.get("old").and_then(|v| v.as_str()) else {
        return unprocessable("old field required");
    };
    // `new` 必须写明：漏传不能当成撤销。
    let new = match body.get("new") {
        Some(Value::String(s)) => Some(s.as_str()),
        Some(Value::Null) => None,
        _ => return unprocessable("new must be a node_id, or null to clear the mark"),
    };
    match ctx.writer.supersede(old, new, ctx.now() as f64) {
        SupersedeOutcome::Done => HttpResponse::json(
            200,
            serde_json::json!({ "status": "ok", "old": old, "new": new }).to_string(),
        ),
        SupersedeOutcome::NotFound { id } => not_found(&format!("Episode {id} not found")),
        SupersedeOutcome::Refused { reason } => unprocessable(&reason),
        SupersedeOutcome::Unavailable { message } => unavailable(&message),
    }
}

/// POST /memories/amend
///
/// `{"old": id, "new": id}` 标记 `old` 被 `new` 部分更正；加 `"remove": true` 撤销这一对。
pub fn amend(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let id = |key: &str| body.get(key).and_then(|v| v.as_str());
    let (Some(old), Some(new)) = (id("old"), id("new")) else {
        return unprocessable("old and new fields required");
    };
    let remove = match parse_bool_field(&body, "remove", false) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    match ctx.writer.amend(old, new, remove) {
        SupersedeOutcome::Done => HttpResponse::json(
            200,
            serde_json::json!({ "status": "ok", "old": old, "new": new, "removed": remove })
                .to_string(),
        ),
        SupersedeOutcome::NotFound { id } => not_found(&format!("Episode {id} not found")),
        SupersedeOutcome::Refused { reason } => unprocessable(&reason),
        SupersedeOutcome::Unavailable { message } => unavailable(&message),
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

    // 先扫凭证再落媒体文件，被拒的请求不留任何文件。
    let metadata = body
        .get("metadata")
        .filter(|v| !v.is_null())
        .map(|v| v.to_string());
    let namespace = body.get("namespace").and_then(|v| v.as_str());
    let fields = [
        Some(raw_text),
        Some(source.as_str()),
        namespace,
        metadata.as_deref(),
    ];
    if has_credentials(fields.into_iter().flatten()) {
        return HttpResponse::json(
            200,
            format!(
                "{{\"episode_id\":\"\",\"visual_node_id\":null,\"text\":null,\"media_paths\":[],\"unembedded_paths\":[],\"transcription\":null,\"created_at\":{now},\"error\":\"{CREDENTIAL_REJECTED}\"}}"
            ),
        );
    }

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
        namespace: namespace.map(str::to_string),
        visibility: body
            .get("visibility")
            .and_then(|v| v.as_str())
            .unwrap_or("private")
            .to_string(),
        metadata,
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

/// GET /memories/audit/{node_id}（R7-25；Python `api/routes/system.py:154-186`）。
///
/// 溯源链不可用 → 503 `{"detail":"Audit chain not available"}`；可用 → 200
/// `{node_id,operations,chain_verified,total_blocks}`。未知节点 → `operations:[]`
/// （对齐 Python `trace_node`，永不 404，D-audit-404）。
pub fn audit(node_id: &str, ctx: &crate::AppContext) -> HttpResponse {
    match ctx.store.get_audit_trace(node_id) {
        None => unavailable("Audit chain not available"),
        Some(trace) => {
            let operations: Vec<Value> = trace
                .operations
                .into_iter()
                .map(|op| {
                    serde_json::json!({
                        "op_type": op.op_type,
                        "node_id": op.node_id,
                        "old_value": op.old_value,
                        "new_value": op.new_value,
                        "reason": op.reason,
                    })
                })
                .collect();
            HttpResponse::json(
                200,
                serde_json::json!({
                    "node_id": trace.node_id,
                    "operations": operations,
                    "chain_verified": trace.chain_verified,
                    "total_blocks": trace.total_blocks,
                })
                .to_string(),
            )
        }
    }
}

/// 视觉列表默认 limit（对齐 Python `Query(default=50, ge=1, le=500)`）。
const VISUAL_DEFAULT_LIMIT: usize = 50;
/// 视觉列表 limit 上界（对齐 Python `le=500`）。
const VISUAL_MAX_LIMIT: usize = 500;
/// 合成热图说明文案（逐字节对齐 Python `visual.py:203`）。
const HEATMAP_NOTE: &str =
    "Synthetic attention (real VLM attention when vision encoder is available)";

/// 四舍五入到 3 位小数（D-round 漂移：Python `round()` 银行家舍入，测试用非边界值）。
fn round3(x: f64) -> f64 {
    (x * 1000.0).round() / 1000.0
}

/// `GET /memories/visual`（R7-25；Python `api/routes/visual.py:122-136`）。
///
/// 后端不支持 → 503；支持 → 200 `{visuals:[{id,caption,image_path,source,created_at}], total}`。
pub fn visual_list(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let limit = match req.query_param("limit") {
        None => VISUAL_DEFAULT_LIMIT,
        Some(raw) => match raw.parse::<usize>() {
            Ok(n) if (1..=VISUAL_MAX_LIMIT).contains(&n) => n,
            _ => return unprocessable("limit must be an integer in [1, 500]"),
        },
    };
    let mut rows = match ctx.store.get_visual_nodes(limit) {
        Some(rows) => rows,
        None => return unavailable("GraphLite store not available"),
    };
    // 后端若多返，handler 侧兜底截断到 limit；total == 实际返回条数。
    rows.truncate(limit);
    let total = rows.len();
    let visuals: Vec<Value> = rows
        .into_iter()
        .map(|v| {
            serde_json::json!({
                "id": v.id,
                "caption": v.caption,
                "image_path": v.image_path,
                "source": v.source,
                "created_at": v.created_at,
            })
        })
        .collect();
    HttpResponse::json(
        200,
        serde_json::json!({"visuals": visuals, "total": total}).to_string(),
    )
}

/// `GET /memories/visual/{visual_id}`（R7-25；Python `api/routes/visual.py:144-164`）。
///
/// 三态：后端不支持 → 503；缺失 → 404 `Visual node not found`；命中 → 200。
/// D-visual：`image_base64` 恒 `""`（不读磁盘图片文件，视觉文件存取留 R8 sidecar）。
pub fn visual_get(visual_id: &str, ctx: &crate::AppContext) -> HttpResponse {
    match ctx.store.get_visual_node(visual_id) {
        None => unavailable("GraphLite store not available"),
        Some(None) => not_found("Visual node not found"),
        Some(Some(node)) => HttpResponse::json(
            200,
            serde_json::json!({
                "id": node.id,
                "caption": node.caption,
                "image_base64": "",
                "source": node.source,
                "created_at": node.created_at,
            })
            .to_string(),
        ),
    }
}

/// 合成热图区域：`pos = i / max(len(words), 1)`、`weight = 1 - 0.5*|pos-0.5|*2`、round 3。
fn build_heat_regions(caption: &str) -> Vec<Value> {
    let words: Vec<&str> = caption.split_whitespace().collect();
    let total = words.len().max(1) as f64;
    words
        .iter()
        .enumerate()
        .map(|(i, w)| {
            let pos_ratio = i as f64 / total;
            let weight = 1.0 - 0.5 * (pos_ratio - 0.5).abs() * 2.0;
            serde_json::json!({
                "word": w,
                "weight": round3(weight),
                "position": round3(pos_ratio),
            })
        })
        .collect()
}

/// `GET /memories/visual/{visual_id}/heatmap`（R7-25；Python `api/routes/visual.py:172-206`）。
///
/// 响应是 JSON（非图片 bytes）；三态同 [`visual_get`]，200 体 `{visual_id,caption,heat_regions,note}`。
pub fn visual_heatmap(visual_id: &str, ctx: &crate::AppContext) -> HttpResponse {
    match ctx.store.get_visual_node(visual_id) {
        None => unavailable("GraphLite store not available"),
        Some(None) => not_found("Visual node not found"),
        Some(Some(node)) => {
            let heat_regions = build_heat_regions(&node.caption);
            HttpResponse::json(
                200,
                serde_json::json!({
                    "visual_id": visual_id,
                    "caption": node.caption,
                    "heat_regions": heat_regions,
                    "note": HEATMAP_NOTE,
                })
                .to_string(),
            )
        }
    }
}

/// `GET /memories/episodes/{episode_id}`（R7-25；Python `api/routes/write.py:986-1005`）。
///
/// 三态：后端不支持 → 503；缺失 → 404 `Episode {id} not found`；命中 → 200 全 8 字段。
pub fn episode_get(episode_id: &str, ctx: &crate::AppContext) -> HttpResponse {
    match ctx.store.get_episode(episode_id) {
        None => unavailable("GraphLite store not available"),
        Some(None) => not_found(&format!("Episode {episode_id} not found")),
        Some(Some(e)) => HttpResponse::json(
            200,
            serde_json::json!({
                "episode_id": e.episode_id,
                "content": e.content,
                "tau_initial": e.tau_initial,
                "tau_decay_seconds": e.tau_decay_seconds,
                "created_at": e.created_at,
                "source": e.source,
                "status": e.status,
                "error": e.error,
            })
            .to_string(),
        ),
    }
}

/// `GET /memories/history/{node_id}?namespace=&include_shared=`
///
/// 这条记忆的全部版本（含已被取代和已归档的，原文完整），从旧到新；任一版本的 id 都可以查。
pub fn memory_history(node_id: &str, req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let include_shared = match req.query_param("include_shared") {
        None | Some("true") => true,
        Some("false") => false,
        Some(_) => return unprocessable("include_shared must be true or false"),
    };
    let scope = crate::RetrieveScope::new(req.query_param("namespace"), include_shared, true);
    let history = match ctx.store.memory_history(node_id, &scope) {
        None => return unavailable("Memory history not available"),
        Some(None) => return not_found(&format!("Episode {node_id} not found")),
        Some(Some(h)) => h,
    };
    let render = |list: &[crate::MemoryVersion]| -> Vec<Value> {
        let one = |v: &crate::MemoryVersion| {
            serde_json::json!({
                "node_id": v.node_id,
                "content": v.content,
                "source": v.source,
                "created_at": v.created_at,
                "superseded_by": v.superseded_by,
                "superseded_at": v.superseded_at,
                "supersedes": v.supersedes,
                "amended_by": v.amended_by,
                "amends": v.amends,
                "archived": v.archived,
            })
        };
        list.iter().map(one).collect()
    };
    HttpResponse::json(
        200,
        serde_json::json!({
            "node_id": node_id,
            "current": history.current,
            "versions": render(&history.versions),
            "amendments": render(&history.amendments),
            "missing": history.missing,
            "truncated": history.truncated,
        })
        .to_string(),
    )
}

/// GET /ontology/entity/{entity_id}/relations（R5-03）
///
/// 关系边 `{pred: {dst: {confidence, solidified, direction?}}}`（D1：不读侧车）；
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

/// `EntityRelations` → JSON（`solidified` 恒发；出边槽无 `direction` 键）。
fn render_entity_relations(rels: &EntityRelations) -> String {
    let mut root = serde_json::Map::new();
    for (pred, dsts) in rels {
        let mut dmap = serde_json::Map::new();
        for (dst, slot) in dsts {
            let mut smap = serde_json::Map::new();
            smap.insert("confidence".to_string(), Value::from(slot.confidence));
            smap.insert("solidified".to_string(), Value::Bool(slot.solidified));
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
        // 只有校验，没有执行引擎：如实报错，不冒充「查到 0 行」。
        Ok(()) => unavailable("Query execution is not implemented in this server"),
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

/// 后台 dispatch 一个显式 dream 8 步 job（R9-4）：受理即返回、8 步在后台线程跑。
///
/// 闭包含 `catch_unwind`（硬要求 4）：panic → `abort_if_epoch` + `record_error_if_epoch(
/// "panic")` + `eprintln`，`is_running` 不会永久 true。
fn spawn_explicit_dream(
    ctx: &crate::AppContext,
    epoch: u64,
    dream_id: String,
    now_u: u64,
    now: f64,
) {
    let dream = ctx.dream.clone();
    let source = ctx.dream.source();
    let candidates = std::sync::Arc::clone(&ctx.candidates);
    let audit = ctx.store.audit_backend();
    let job: crate::dream_status::DreamJob = Box::new(move || {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let sink = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
            let mut result = crate::dream_run::run_dream_pipeline(now, source.as_ref(), &sink);
            if let (Ok(run), Some(summarizer)) = (&mut result, dream.summarizer()) {
                crate::dream_summary::summarize_communities(run, summarizer.as_ref(), &|| {
                    dream.is_cancelled(epoch)
                });
            }
            crate::dream_run::finalize_dream_run(
                result,
                &dream,
                now_u,
                now,
                candidates.as_ref(),
                audit.as_deref(),
                epoch,
                &dream_id,
            );
        }));
        if outcome.is_err() {
            dream.abort_if_epoch(epoch, now);
            dream.record_error_if_epoch(epoch, "panic");
            eprintln!("dream job panicked (dream_id={dream_id}); aborted");
        }
    });
    ctx.dream.spawn(job);
}

/// 受理成功（`begin_explicit` 返回 epoch）后的统一异步响应：`{dream_id, status:"running",
/// error:null}`（`dream_id = dream_{now_u}_{epoch}`），并派发后台 job。
fn accept_explicit_dream(ctx: &crate::AppContext, now_u: u64, epoch: u64) -> HttpResponse {
    let now = now_u as f64;
    let id = crate::dream_run::dream_id(now_u, epoch);
    spawn_explicit_dream(ctx, epoch, id.clone(), now_u, now);
    HttpResponse::json(
        200,
        format!("{{\"dream_id\":\"{id}\",\"status\":\"running\",\"error\":null}}"),
    )
}

/// 已运行拒绝分支：返回当前 epoch 的 `dream_id`（不 bump epoch、不 spawn）。
fn running_without_spawn(ctx: &crate::AppContext, now_u: u64) -> HttpResponse {
    let id = crate::dream_run::dream_id(now_u, ctx.dream.current_epoch());
    HttpResponse::json(
        200,
        format!("{{\"dream_id\":\"{id}\",\"status\":\"running\",\"error\":null}}"),
    )
}

/// POST /memories/dream/trigger
///
/// R9-4 异步化：受理即回 `200 {dream_id, status:"running", error:null}`（`<10ms`），
/// 8 步在后台线程跑（成功 → 候选落盘 + 审计块；失败 → `last_error` + 日志，不计数）。
/// - 已运行 → 200 `status:"running"`，不 bump epoch、不 spawn、`run_count` 不变；
/// - 调度器不可用 → 503 `{"detail":"Dream scheduler not available"}`。
pub fn dream_trigger(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    if !ctx.dream.is_available() {
        return unavailable("Dream scheduler not available");
    }
    let now_u = ctx.now();
    match ctx.dream.begin_explicit() {
        None => running_without_spawn(ctx, now_u),
        Some(epoch) => accept_explicit_dream(ctx, now_u, epoch),
    }
}

/// POST /dream/reset
///
/// **单锁原子** `begin_reset()`（清 `is_running` + 置位 + `run_epoch += 1` 同一把锁内，
/// 返修 B2：不再 `force_stop()` → `begin_explicit()` 两次加锁，调度线程 `tick_with_epoch`
/// 无窗口可抢 `is_running` 导致 reset 不推进 epoch）→ 立即回
/// `200 {dream_id, status:"running", error:null}` + 派发后台 job（旧 job 收口被 stale 守卫
/// 吞掉，D7）。不可用 → 503。
pub fn dream_reset(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    if !ctx.dream.is_available() {
        return unavailable("Dream scheduler not available");
    }
    let now_u = ctx.now();
    let epoch = ctx.dream.begin_reset();
    accept_explicit_dream(ctx, now_u, epoch)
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
/// R9-10：`candidates.get` → 状态判定（missing / applied / discarded → `success:false`，
/// 恒不 404，P6/D3）→ `writer.apply_dream(ops, dry_run)`（守卫/落库全在 writer 写门内）→
/// 仅 `Applied` 后 `candidates.apply` 原子 check+mark（并发被抢先 → `success:false`）→
/// 写门外经 `store.audit_backend()` append 审计块（失败 fail-open）。
///
/// 响应形状（design §6）：
/// - `Applied` → 200 `success:true`；
/// - `Aborted` → 200 `success:false` + `Apply aborted: ...`（>50% 熔断先于 `dry_run`，
///   干跑同样返回 `Aborted`）；
/// - `Planned` → 200 `{"dry_run":true,...}`；
/// - `Unavailable` → 503 `{"detail":"GraphLite store not available"}`。
///
/// 守卫口径（R5/X4/S5/S6）：`protected`/`quarantine` 命中的 op 在实执行时被整条 skip
/// （不进 `audit_ops`、不改库）；干跑时其 node_id 进 `blocked[]`（去重排序）——
/// `skipped_protected` 不另设字段，由 `blocked` 承载。
pub fn dream_candidate_apply(
    req: &HttpRequest,
    dream_id: &str,
    ctx: &crate::AppContext,
) -> HttpResponse {
    // 查询参数和请求体都认，任一为 true 就只预览：漏看其中一处会把预览变成真执行。
    let in_query = match query_bool(req, "dry_run", false) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let in_body = if req.body.iter().all(u8::is_ascii_whitespace) {
        false
    } else {
        match parse_json(req) {
            Ok(v) => match v.get("dry_run") {
                None => false,
                Some(Value::Bool(b)) => *b,
                Some(_) => return unprocessable("dry_run must be a boolean"),
            },
            Err(resp) => return resp,
        }
    };
    let dry_run = in_query || in_body;
    let failed = || {
        HttpResponse::json(
            200,
            format!(
                "{{\"success\":false,\"dream_id\":\"{}\",\"message\":\"Apply failed (see logs)\"}}",
                json_escape(dream_id)
            ),
        )
    };
    let Some(rec) = ctx.candidates.get(dream_id) else {
        return failed();
    };
    if rec.applied || rec.discarded {
        return failed();
    }
    let ops = crate::DreamApplyOps {
        prune: rec.prune_ops.iter().map(|p| p.node_id.clone()).collect(),
        merge: rec
            .merge_ops
            .iter()
            .map(|m| (m.node_id.clone(), m.target.clone()))
            .collect(),
        communities: rec.community_summaries.clone(),
    };
    // 审计由 writer 在改库之前写入；写不进去就不执行。
    let audit = ctx.store.audit_backend();
    match ctx.writer.apply_dream(&ops, dry_run, audit.as_deref()) {
        crate::DreamApplyOutcome::Applied => {
            if !ctx.candidates.apply(dream_id) {
                // 并发重放：已被其他调用者抢先标记 applied → success:false。
                return failed();
            }
            HttpResponse::json(
                200,
                format!(
                    "{{\"success\":true,\"dream_id\":\"{}\",\"message\":\"Dream applied to production\"}}",
                    json_escape(dream_id)
                ),
            )
        }
        crate::DreamApplyOutcome::AuditFailed { message } => {
            eprintln!("dream apply refused, audit append failed: {message}");
            unavailable("Dream apply refused: audit log is not writable, nothing was changed")
        }
        crate::DreamApplyOutcome::Partial => {
            unavailable("Dream apply interrupted by store error; partial changes were audited")
        }
        crate::DreamApplyOutcome::Disabled => HttpResponse::json(
            200,
            format!(
                "{{\"success\":false,\"dream_id\":\"{}\",\"message\":\"This candidate deletes memories, which is disabled (dream.apply_enabled=false); use dry_run=true to preview\"}}",
                json_escape(dream_id)
            ),
        ),
        crate::DreamApplyOutcome::Aborted { prune, total } => HttpResponse::json(
            200,
            format!(
                "{{\"success\":false,\"dream_id\":\"{}\",\"message\":\"Apply aborted: prune would delete >50% of episodes ({} of {})\"}}",
                json_escape(dream_id),
                prune,
                total
            ),
        ),
        crate::DreamApplyOutcome::Planned {
            would_prune,
            would_merge,
            would_create_communities,
            blocked,
        } => {
            let mut items = String::new();
            for (i, id) in blocked.iter().enumerate() {
                if i > 0 {
                    items.push(',');
                }
                items.push('"');
                items.push_str(&json_escape(id));
                items.push('"');
            }
            HttpResponse::json(
                200,
                format!(
                    "{{\"dry_run\":true,\"dream_id\":\"{}\",\"would_prune\":{},\"would_merge\":{},\"would_create_communities\":{},\"blocked\":[{}]}}",
                    json_escape(dream_id),
                    would_prune,
                    would_merge,
                    would_create_communities,
                    items
                ),
            )
        }
        crate::DreamApplyOutcome::Unavailable => unavailable("GraphLite store not available"),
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

/// 单条 legacy 结果项 JSON（`{node_id,score,sources,multi}`，R8W-4 之前既有形状）。
fn legacy_item_json(it: &FusedItem) -> String {
    format!(
        "{{\"node_id\":\"{}\",\"score\":{},\"sources\":{},\"multi\":{}}}",
        json_escape(&it.node_id),
        it.score,
        it.sources,
        it.multi
    )
}

/// `FusedItem` 列表 → legacy JSON 数组（`{node_id,score,sources,multi}`）。
///
/// 逐字节保留 R8W-4 之前 `serialize_results` 的实现；`summary=None` 单条回退复用
/// [`legacy_item_json`]（既有 golden/单测零回归）。
pub fn serialize_results_legacy(items: &[FusedItem]) -> String {
    let mut out = String::from("[");
    for (i, it) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&legacy_item_json(it));
    }
    out.push(']');
    out
}

/// retrieve 结果项 → enriched 11 字段 JSON 数组（R8W-4）。
///
/// 字段顺序 `node_id,content,score,tau_value,source,hyperedge_id,community_id,
/// created_at,retrieval_level,risk_level,modality`；`node_summary=None` 该项回退 legacy。
///
/// 只有已过时的条目才带 `superseded_by`（取代它的最新 node_id），只有被部分更正过的才带
/// `amended_by`（更正它的 node_id 数组）。
fn serialize_retrieve_items(
    result: &crate::RetrieveResult,
    store: &dyn crate::StoreBackend,
    now: f64,
) -> String {
    let items = &result.results;
    // R9-2：一次批量读全部摘要（与 items 按位置对齐），消除 top_k 次单读 `Query::GetNode`。
    let ids: Vec<String> = items.iter().map(|it| it.node_id.clone()).collect();
    let summaries = store.node_summaries(&ids);
    let mut out = String::from("[");
    for (i, it) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        match summaries.get(i).and_then(|s| s.as_ref()) {
            Some(s) => out.push_str(&format!(
                "{{\"node_id\":\"{}\",\"content\":\"{}\",\"score\":{},\"tau_value\":{},\"source\":\"{}\",\"hyperedge_id\":null,\"community_id\":null,\"created_at\":{},\"retrieval_level\":\"{}\",\"risk_level\":\"none\",\"modality\":null}}",
                json_escape(&it.node_id),
                json_escape(&s.content),
                it.score,
                tau_for_item(now, s.created_at),
                json_escape(&s.source),
                s.created_at,
                retrieval_level_of(it.sources)
            )),
            None => out.push_str(&legacy_item_json(it)),
        }
        if let Some(head) = result.outdated.get(&it.node_id) {
            out.pop();
            out.push_str(&format!(",\"superseded_by\":\"{}\"}}", json_escape(head)));
        }
        if let Some(by) = result.amended.get(&it.node_id) {
            out.pop();
            out.push_str(&format!(",\"amended_by\":{}}}", serde_json::json!(by)));
        }
    }
    out.push(']');
    out
}

/// 单条结果的 τ 值（R9-8）：由 `(now, created_at)` 实时计算（`TauConfig::default()`，
/// `tau_initial=1.0 / decay=1800s / Exp`），不再读节点 `tau_value` prop（该 prop 从未被
/// 写入 → 恒 0.0 的根因）。
///
/// 有限性守卫：任一输入非有限 → `0.0`；结果非有限 → `0.0`（保证 JSON 不含 NaN/Inf）；
/// 有限结果再钳到 `[0, 1]`（默认配置下 τ 恒 ∈ [0, tau_initial]）。
pub fn tau_for_item(now: f64, created_at: f64) -> f64 {
    if !now.is_finite() || !created_at.is_finite() {
        return 0.0;
    }
    let tau = shm_engine::tau_value(now, created_at, &TauConfig::default());
    if tau.is_finite() {
        tau.clamp(0.0, 1.0)
    } else {
        0.0
    }
}

/// `FusedItem.sources` 位掩码 → `retrieval_level`（R9-8，对齐 Python `query_router.py`
/// 的 level 词汇 `l1_faiss` / `bm25` / `entity_match` / `fusion_multi` / `hypergraph`）。
///
/// 只看 4 个已知通道位（先 `& 0b1111` 忽略未知高位 bit）；多位 → `"fusion_multi"`；
/// 0 → `"hypergraph"`（防御）。`SRC_EXPANSION` 单独值映射 `"graph_expansion"`（扩展恒
/// 伴随种子位，实际不可达，防御性保留）。
pub fn retrieval_level_of(sources: u8) -> &'static str {
    let masked = sources & 0b1111;
    match masked {
        0 => "hypergraph",
        shm_retrieval::SRC_VECTOR => "l1_faiss",
        shm_retrieval::SRC_BM25 => "bm25",
        shm_retrieval::SRC_ENTITY => "entity_match",
        shm_retrieval::SRC_EXPANSION => "graph_expansion",
        _ => "fusion_multi",
    }
}

/// search_vector 结果项 → enriched 4 字段 JSON 数组（R8W-4）。
///
/// 键集恰 `{node_id,content,faiss_id,score}`（`faiss_id` 恒 0，D-faiss；无 sources/multi）；
/// `node_summary=None` 该项回退 legacy。
fn serialize_vector_items(items: &[FusedItem], store: &dyn crate::StoreBackend) -> String {
    // R9-2：一次批量读全部摘要（与 items 按位置对齐），消除 limit 次单读 `Query::GetNode`。
    let ids: Vec<String> = items.iter().map(|it| it.node_id.clone()).collect();
    let summaries = store.node_summaries(&ids);
    let mut out = String::from("[");
    for (i, it) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        match summaries.get(i).and_then(|s| s.as_ref()) {
            Some(s) => out.push_str(&format!(
                "{{\"node_id\":\"{}\",\"content\":\"{}\",\"faiss_id\":0,\"score\":{}}}",
                json_escape(&it.node_id),
                json_escape(&s.content),
                it.score
            )),
            None => out.push_str(&legacy_item_json(it)),
        }
    }
    out.push(']');
    out
}

// ══════════════════════════════════════════════════════════════════════════════
// R7 — /ontology/*(16) + /communities(2) + /hyperedges(5) + /conflicts(5)
//
// A 组（9 条）：真实进程内本体注册表（`OntologyRegistry`，对齐 Python `OntologyService`）。
// B 组（18 条）：先参数校验（422/400），后诚实 503（backend 未接线，文案对齐 design §2）。
// B′ 组（1 条）：`GET /conflicts/reconcile/log` 恒 200 空（对齐 Python reconciler 未注入）。
// 错误体一律 `{"detail":...}`（复用 `unprocessable/bad_request/not_found/unavailable`）。
// ══════════════════════════════════════════════════════════════════════════════

use crate::ontology::{EdgeAttributeDef, EdgeTypeDef, EntityTypeDef, normalize_attr_type};

/// 请求体必须为 JSON 对象（解析失败 / 非对象 → 422）。
fn body_object(req: &HttpRequest) -> Result<serde_json::Map<String, Value>, HttpResponse> {
    match parse_json(req)? {
        Value::Object(m) => Ok(m),
        _ => Err(unprocessable("request body must be a JSON object")),
    }
}

/// 必填字符串字段（缺 / 非字符串 → 422）。
fn need_str_field(map: &serde_json::Map<String, Value>, key: &str) -> Result<String, HttpResponse> {
    match map.get(key) {
        Some(Value::String(s)) => Ok(s.clone()),
        _ => Err(unprocessable(&format!(
            "{key} field required and must be a string"
        ))),
    }
}

/// 可选字符串字段（缺 → 默认；显式 null 或类型错 → 422）。
fn opt_str_field(
    map: &serde_json::Map<String, Value>,
    key: &str,
    default: &str,
) -> Result<String, HttpResponse> {
    match map.get(key) {
        None => Ok(default.to_string()),
        Some(Value::String(s)) => Ok(s.clone()),
        _ => Err(unprocessable(&format!("{key} must be a string"))),
    }
}

/// 可空字符串字段（缺/null → None；非字符串 → 422）。
fn opt_nullable_str_field(
    map: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<String>, HttpResponse> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        _ => Err(unprocessable(&format!("{key} must be a string"))),
    }
}

/// 可选布尔字段（缺 → 默认；非布尔 → 422）。
fn opt_bool_field(
    map: &serde_json::Map<String, Value>,
    key: &str,
    default: bool,
) -> Result<bool, HttpResponse> {
    match map.get(key) {
        None => Ok(default),
        Some(Value::Bool(b)) => Ok(*b),
        _ => Err(unprocessable(&format!("{key} must be a boolean"))),
    }
}

/// 可选数组字段（缺 → 空；null/非数组 → 422）。
fn opt_array_field(
    map: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Vec<Value>, HttpResponse> {
    match map.get(key) {
        None => Ok(Vec::new()),
        Some(Value::Array(a)) => Ok(a.clone()),
        _ => Err(unprocessable(&format!("{key} must be an array"))),
    }
}

/// 可选字符串数组字段（缺 → 空；元素非字符串/非数组 → 422）。
fn opt_str_array_field(
    map: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Vec<String>, HttpResponse> {
    match map.get(key) {
        None => Ok(Vec::new()),
        Some(Value::Array(a)) => {
            let mut out = Vec::with_capacity(a.len());
            for item in a {
                match item {
                    Value::String(s) => out.push(s.clone()),
                    _ => {
                        return Err(unprocessable(&format!("{key} items must be strings")));
                    }
                }
            }
            Ok(out)
        }
        _ => Err(unprocessable(&format!("{key} must be an array of strings"))),
    }
}

/// 可空字符串数组字段（缺/null → None；否则数组字符串）。
fn opt_nullable_str_array_field(
    map: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<Vec<String>>, HttpResponse> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(_)) => Ok(Some(opt_str_array_field(map, key)?)),
        _ => Err(unprocessable(&format!("{key} must be an array of strings"))),
    }
}

/// 可空数值字段（缺/null → None；数字 → Some(f64)；其它 → 422）。
fn opt_nullable_f64_field(
    map: &serde_json::Map<String, Value>,
    key: &str,
) -> Result<Option<f64>, HttpResponse> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => Ok(n.as_f64()),
        _ => Err(unprocessable(&format!("{key} must be a number"))),
    }
}

/// 可选整数区间字段（缺 → 默认；非整数/越界 → 422）。
fn opt_int_range_field(
    map: &serde_json::Map<String, Value>,
    key: &str,
    default: i64,
    min: i64,
    max: i64,
) -> Result<i64, HttpResponse> {
    match map.get(key) {
        None => Ok(default),
        Some(Value::Number(n)) => {
            let Some(v) = n.as_i64() else {
                return Err(unprocessable(&format!("{key} must be an integer")));
            };
            if v < min || v > max {
                return Err(unprocessable(&format!(
                    "{key} must be between {min} and {max}"
                )));
            }
            Ok(v)
        }
        _ => Err(unprocessable(&format!("{key} must be an integer"))),
    }
}

/// query 整数参数（缺 → 默认；非整数 → 422）。
fn query_i64(req: &HttpRequest, key: &str, default: i64) -> Result<i64, HttpResponse> {
    match req.query_param(key) {
        None => Ok(default),
        Some(raw) => raw
            .trim()
            .parse::<i64>()
            .map_err(|_| unprocessable(&format!("{key} must be an integer"))),
    }
}

/// query 整数区间参数（默认 + 闭区间；越界 → 422）。
fn query_int_range(
    req: &HttpRequest,
    key: &str,
    default: i64,
    min: i64,
    max: i64,
) -> Result<i64, HttpResponse> {
    let v = query_i64(req, key, default)?;
    if v < min || v > max {
        return Err(unprocessable(&format!(
            "{key} must be between {min} and {max}"
        )));
    }
    Ok(v)
}

/// query 布尔参数（FastAPI/Pydantic 同款字面值；否则 → 422）。
fn query_bool(req: &HttpRequest, key: &str, default: bool) -> Result<bool, HttpResponse> {
    match req.query_param(key) {
        None => Ok(default),
        Some(raw) => match raw.to_ascii_lowercase().as_str() {
            "true" | "1" | "on" | "yes" | "t" | "y" => Ok(true),
            "false" | "0" | "off" | "no" | "f" | "n" => Ok(false),
            _ => Err(unprocessable(&format!("{key} must be a boolean"))),
        },
    }
}

/// Python 真值判定（用于 `node_id and data` / strategy 文案）。
fn python_truthy(v: Option<&Value>) -> bool {
    match v {
        None => false,
        Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_f64().map(|f| f != 0.0).unwrap_or(true),
        Some(Value::String(s)) => !s.is_empty(),
        Some(Value::Array(a)) => !a.is_empty(),
        Some(Value::Object(o)) => !o.is_empty(),
    }
}

/// 请求属性（保留原始 `type` 字符串以回显 register 响应，对齐 Python `req.attributes`）。
struct RequestAttribute {
    name: String,
    raw_type: String,
    required: bool,
    indexed: bool,
    description: String,
    default: Value,
    min_value: Option<f64>,
    max_value: Option<f64>,
    enum_values: Option<Vec<String>>,
}

impl RequestAttribute {
    /// register 响应的回显形状（Pydantic `AttributeDefModel` 全字段）。
    fn to_echo_json(&self) -> Value {
        let mut m = serde_json::Map::new();
        m.insert("name".to_string(), Value::String(self.name.clone()));
        m.insert("type".to_string(), Value::String(self.raw_type.clone()));
        m.insert("required".to_string(), Value::Bool(self.required));
        m.insert("indexed".to_string(), Value::Bool(self.indexed));
        m.insert(
            "description".to_string(),
            Value::String(self.description.clone()),
        );
        m.insert("default".to_string(), self.default.clone());
        m.insert("min_value".to_string(), opt_f64_json(self.min_value));
        m.insert("max_value".to_string(), opt_f64_json(self.max_value));
        m.insert(
            "enum_values".to_string(),
            match &self.enum_values {
                Some(v) => Value::Array(v.iter().cloned().map(Value::String).collect()),
                None => Value::Null,
            },
        );
        Value::Object(m)
    }

    /// 入库形状：`type` 归一（未知枚举值 → `"string"`，对齐 `AttrType(...) else STRING`）。
    fn to_def(&self) -> crate::ontology::AttributeDef {
        crate::ontology::AttributeDef {
            name: self.name.clone(),
            ty: normalize_attr_type(&self.raw_type),
            required: self.required,
            indexed: self.indexed,
            description: self.description.clone(),
            default: self.default.clone(),
            min_value: self.min_value,
            max_value: self.max_value,
            enum_values: self.enum_values.clone(),
        }
    }
}

fn opt_f64_json(v: Option<f64>) -> Value {
    match v {
        Some(x) => serde_json::Number::from_f64(x)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        None => Value::Null,
    }
}

/// 解析单个属性定义（`AttributeDefModel`；缺 `name` / 类型错 → 422）。
fn parse_attribute_req(v: &Value) -> Result<RequestAttribute, HttpResponse> {
    let map = v
        .as_object()
        .ok_or_else(|| unprocessable("attributes items must be objects"))?;
    let name = need_str_field(map, "name")?;
    let raw_type = opt_str_field(map, "type", "string")?;
    let required = opt_bool_field(map, "required", false)?;
    let indexed = opt_bool_field(map, "indexed", false)?;
    let description = opt_str_field(map, "description", "")?;
    let default = map.get("default").cloned().unwrap_or(Value::Null);
    let min_value = opt_nullable_f64_field(map, "min_value")?;
    let max_value = opt_nullable_f64_field(map, "max_value")?;
    let enum_values = opt_nullable_str_array_field(map, "enum_values")?;
    Ok(RequestAttribute {
        name,
        raw_type,
        required,
        indexed,
        description,
        default,
        min_value,
        max_value,
        enum_values,
    })
}

/// `EntityTypeDef` → 响应 JSON（list/get 形状：`type` 为归一后的字符串）。
fn entity_type_item_json(t: &EntityTypeDef) -> Value {
    let attrs: Vec<Value> = t
        .attributes
        .iter()
        .map(|a| {
            let mut m = serde_json::Map::new();
            m.insert("name".to_string(), Value::String(a.name.clone()));
            m.insert("type".to_string(), Value::String(a.ty.clone()));
            m.insert("required".to_string(), Value::Bool(a.required));
            m.insert("indexed".to_string(), Value::Bool(a.indexed));
            m.insert(
                "description".to_string(),
                Value::String(a.description.clone()),
            );
            m.insert("default".to_string(), Value::Null);
            m.insert("min_value".to_string(), Value::Null);
            m.insert("max_value".to_string(), Value::Null);
            m.insert("enum_values".to_string(), Value::Null);
            Value::Object(m)
        })
        .collect();
    let mut m = serde_json::Map::new();
    m.insert("name".to_string(), Value::String(t.name.clone()));
    m.insert(
        "description".to_string(),
        Value::String(t.description.clone()),
    );
    m.insert(
        "parent".to_string(),
        t.parent.clone().map(Value::String).unwrap_or(Value::Null),
    );
    m.insert("attributes".to_string(), Value::Array(attrs));
    Value::Object(m)
}

/// `EdgeTypeDef` → 响应 JSON（对齐 Python `EdgeTypeDefModel`：`attributes` 恒为 `[]`，
/// 不回显请求里的 attributes —— register/list/get 均同，孔明返修裁定 B1）。
fn edge_type_item_json(e: &EdgeTypeDef) -> Value {
    let mut m = serde_json::Map::new();
    m.insert("name".to_string(), Value::String(e.name.clone()));
    m.insert(
        "description".to_string(),
        Value::String(e.description.clone()),
    );
    m.insert(
        "source_types".to_string(),
        Value::Array(e.source_types.iter().cloned().map(Value::String).collect()),
    );
    m.insert(
        "target_types".to_string(),
        Value::Array(e.target_types.iter().cloned().map(Value::String).collect()),
    );
    m.insert("attributes".to_string(), Value::Array(Vec::new()));
    m.insert("symmetry".to_string(), Value::Bool(e.symmetry));
    Value::Object(m)
}

/// `{"deleted":bool,"name":str}`。
fn deleted_json(deleted: bool, name: &str) -> HttpResponse {
    let mut m = serde_json::Map::new();
    m.insert("deleted".to_string(), Value::Bool(deleted));
    m.insert("name".to_string(), Value::String(name.to_string()));
    HttpResponse::json(200, Value::Object(m).to_string())
}

/// POST /ontology/types（A1）
pub fn ontology_register_entity_type(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let map = match body_object(req) {
        Ok(m) => m,
        Err(r) => return r,
    };
    let name = match need_str_field(&map, "name") {
        Ok(v) => v,
        Err(r) => return r,
    };
    let description = match opt_str_field(&map, "description", "") {
        Ok(v) => v,
        Err(r) => return r,
    };
    let parent = match opt_nullable_str_field(&map, "parent") {
        Ok(v) => v,
        Err(r) => return r,
    };
    let attrs_val = match opt_array_field(&map, "attributes") {
        Ok(v) => v,
        Err(r) => return r,
    };
    let mut req_attrs: Vec<RequestAttribute> = Vec::with_capacity(attrs_val.len());
    for v in &attrs_val {
        match parse_attribute_req(v) {
            Ok(a) => req_attrs.push(a),
            Err(r) => return r,
        }
    }
    let def = EntityTypeDef {
        name: name.clone(),
        description: description.clone(),
        parent: parent.clone(),
        attributes: req_attrs.iter().map(RequestAttribute::to_def).collect(),
    };
    match ctx.ontology.register_entity_type(def) {
        Err(msg) => bad_request(&msg),
        Ok(()) => {
            let mut m = serde_json::Map::new();
            m.insert("name".to_string(), Value::String(name));
            m.insert("description".to_string(), Value::String(description));
            m.insert(
                "parent".to_string(),
                parent.map(Value::String).unwrap_or(Value::Null),
            );
            m.insert(
                "attributes".to_string(),
                Value::Array(
                    req_attrs
                        .iter()
                        .map(RequestAttribute::to_echo_json)
                        .collect(),
                ),
            );
            HttpResponse::json(200, Value::Object(m).to_string())
        }
    }
}

/// GET /ontology/types（A2）
pub fn ontology_list_entity_types(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let items: Vec<Value> = ctx
        .ontology
        .list_entity_types()
        .iter()
        .map(entity_type_item_json)
        .collect();
    let total = items.len();
    let mut m = serde_json::Map::new();
    m.insert("entity_types".to_string(), Value::Array(items));
    m.insert("total".to_string(), Value::from(total));
    HttpResponse::json(200, Value::Object(m).to_string())
}

/// GET /ontology/types/{name}（A3）
pub fn ontology_get_entity_type(name: &str, ctx: &crate::AppContext) -> HttpResponse {
    match ctx.ontology.get_entity_type(name) {
        Some(t) => HttpResponse::json(200, entity_type_item_json(&t).to_string()),
        None => not_found(&format!("Entity type '{name}' not found")),
    }
}

/// DELETE /ontology/types/{name}（A4）
pub fn ontology_delete_entity_type(name: &str, ctx: &crate::AppContext) -> HttpResponse {
    match ctx.ontology.delete_entity_type(name) {
        Err(msg) => bad_request(&msg),
        Ok(deleted) => deleted_json(deleted, name),
    }
}

/// POST /ontology/edges（A5）
pub fn ontology_register_edge_type(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let map = match body_object(req) {
        Ok(m) => m,
        Err(r) => return r,
    };
    let name = match need_str_field(&map, "name") {
        Ok(v) => v,
        Err(r) => return r,
    };
    let description = match opt_str_field(&map, "description", "") {
        Ok(v) => v,
        Err(r) => return r,
    };
    let source_types = match opt_str_array_field(&map, "source_types") {
        Ok(v) => v,
        Err(r) => return r,
    };
    let target_types = match opt_str_array_field(&map, "target_types") {
        Ok(v) => v,
        Err(r) => return r,
    };
    let symmetry = match opt_bool_field(&map, "symmetry", false) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let attrs_val = match opt_array_field(&map, "attributes") {
        Ok(v) => v,
        Err(r) => return r,
    };
    let mut attrs: Vec<EdgeAttributeDef> = Vec::with_capacity(attrs_val.len());
    for v in &attrs_val {
        let a = match v.as_object() {
            Some(m) => m,
            None => return unprocessable("attributes items must be objects"),
        };
        let aname = match need_str_field(a, "name") {
            Ok(v) => v,
            Err(r) => return r,
        };
        let atype = match opt_str_field(a, "type", "string") {
            Ok(v) => v,
            Err(r) => return r,
        };
        let arequired = match opt_bool_field(a, "required", false) {
            Ok(v) => v,
            Err(r) => return r,
        };
        let adesc = match opt_str_field(a, "description", "") {
            Ok(v) => v,
            Err(r) => return r,
        };
        attrs.push(EdgeAttributeDef {
            name: aname,
            ty: normalize_attr_type(&atype),
            required: arequired,
            description: adesc,
        });
    }
    let def = EdgeTypeDef {
        name: name.clone(),
        description: description.clone(),
        source_types: source_types.clone(),
        target_types: target_types.clone(),
        attributes: attrs,
        symmetry,
    };
    match ctx.ontology.register_edge_type(def) {
        Err(msg) => bad_request(&msg),
        Ok(()) => HttpResponse::json(
            200,
            edge_type_item_json(&EdgeTypeDef {
                name,
                description,
                source_types,
                target_types,
                attributes: Vec::new(),
                symmetry,
            })
            .to_string(),
        ),
    }
}

/// GET /ontology/edges（A6）
pub fn ontology_list_edge_types(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let items: Vec<Value> = ctx
        .ontology
        .list_edge_types()
        .iter()
        .map(edge_type_item_json)
        .collect();
    let total = items.len();
    let mut m = serde_json::Map::new();
    m.insert("edge_types".to_string(), Value::Array(items));
    m.insert("total".to_string(), Value::from(total));
    HttpResponse::json(200, Value::Object(m).to_string())
}

/// GET /ontology/edges/{name}（A7）
pub fn ontology_get_edge_type(name: &str, ctx: &crate::AppContext) -> HttpResponse {
    match ctx.ontology.get_edge_type(name) {
        Some(e) => HttpResponse::json(200, edge_type_item_json(&e).to_string()),
        None => not_found(&format!("Edge type '{name}' not found")),
    }
}

/// DELETE /ontology/edges/{name}（A8）
pub fn ontology_delete_edge_type(name: &str, ctx: &crate::AppContext) -> HttpResponse {
    deleted_json(ctx.ontology.delete_edge_type(name), name)
}

/// GET /ontology/stats（A9）
pub fn ontology_stats(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let (entity_type_count, edge_type_count) = ctx.ontology.stats();
    HttpResponse::json(
        200,
        format!(
            "{{\"entity_type_count\":{entity_type_count},\"edge_type_count\":{edge_type_count},\"baseline_loaded\":true}}"
        ),
    )
}

/// 扫描用的记忆正文上限（对齐 Python `LIMIT 2000`）。
const DISCOVER_SCAN_LIMIT: usize = 2000;

/// 读现行记忆正文；读库失败 → 503（Python 吞异常返回空扫描，这里如实报错）。
fn discover_contents(ctx: &crate::AppContext) -> Result<Vec<String>, HttpResponse> {
    ctx.store
        .episode_contents(DISCOVER_SCAN_LIMIT)
        .ok_or_else(|| unavailable("Entity discovery not supported by backend"))
}

/// POST /ontology/discover（B1）
pub fn ontology_discover(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let contents = match discover_contents(ctx) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let started = std::time::Instant::now();
    let result = crate::ontology_tools::discovery::scan(&contents, &ctx.ontology, 2, 50);
    let ms = (started.elapsed().as_secs_f64() * 10000.0).round() / 10.0;
    let entities: Vec<_> = result
        .candidates
        .iter()
        .take(20)
        .map(|e| {
            serde_json::json!({
                "name": e.canonical_name,
                "type": e.inferred_type,
                "occurrences": e.occurrences,
                "confidence": (e.confidence * 100.0).round() / 100.0,
                "aliases": e.aliases.iter().take(5).collect::<Vec<_>>(),
            })
        })
        .collect();
    let types: Vec<_> = result
        .proposed_types
        .iter()
        .map(|t| {
            serde_json::json!({
                "name": t.name,
                "description": t.description,
                "entity_count": t.entity_count,
                "sample_entities": t.sample_entities.iter().take(5).collect::<Vec<_>>(),
            })
        })
        .collect();
    HttpResponse::json(
        200,
        serde_json::json!({
            "status": "ok",
            "total_nodes_scanned": result.total_nodes_scanned,
            "candidate_count": result.candidates.len(),
            "proposed_types": types,
            "scan_time_ms": ms,
            "entities": entities,
        })
        .to_string(),
    )
}

/// POST /ontology/discover/apply（B2）：提案类型注册进进程内注册表（重启后丢失，同 Python）。
pub fn ontology_discover_apply(_req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let contents = match discover_contents(ctx) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let result = crate::ontology_tools::discovery::scan(&contents, &ctx.ontology, 2, 50);
    let (registered, skipped) =
        crate::ontology_tools::discovery::apply_to_registry(&result, &ctx.ontology);
    HttpResponse::json(
        200,
        serde_json::json!({
            "status": "ok",
            "types_registered": registered,
            "skipped_existing": skipped,
            "total_candidates": result.candidates.len(),
        })
        .to_string(),
    )
}

/// GET /ontology/export（B3）：`format ∉ {turtle,ttl}` → 400，否则 Turtle 文本。
pub fn ontology_export(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let format = req.query_param("format").unwrap_or("turtle");
    let lower = format.to_ascii_lowercase();
    if lower != "turtle" && lower != "ttl" {
        return bad_request(&format!("Unsupported format '{format}', only turtle"));
    }
    HttpResponse::text(
        200,
        crate::ontology_tools::owl::export_turtle(&ctx.ontology),
        "text/turtle; charset=utf-8",
    )
}

/// 校验 `other_ontology` 的结构（复刻 Python `_ontology_from_dict` 的 KeyError/TypeError/ValueError）。
fn other_ontology_registry(other: &Value) -> Result<crate::ontology::OntologyRegistry, String> {
    let obj = other
        .as_object()
        .ok_or_else(|| "other_ontology must be an object".to_string())?;
    let reg = crate::ontology::OntologyRegistry::default();
    if let Some(et) = obj.get("entity_types") {
        let arr = et
            .as_array()
            .ok_or_else(|| "entity_types must be a list".to_string())?;
        for t in arr {
            let t_obj = t
                .as_object()
                .ok_or_else(|| "entity type must be a mapping".to_string())?;
            let name = t_obj
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| "'name'".to_string())?;
            let description = match t_obj.get("description") {
                None | Some(Value::Null) => String::new(),
                Some(Value::String(s)) => s.clone(),
                Some(_) => return Err("description must be a string".to_string()),
            };
            let parent = match t_obj.get("parent") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.clone()),
                Some(_) => return Err("parent must be a string".to_string()),
            };
            let mut attrs = Vec::new();
            if let Some(a) = t_obj.get("attributes") {
                let a_arr = a
                    .as_array()
                    .ok_or_else(|| "attributes must be a list".to_string())?;
                for item in a_arr {
                    let a_obj = item
                        .as_object()
                        .ok_or_else(|| "attribute must be a mapping".to_string())?;
                    let aname = a_obj
                        .get("name")
                        .and_then(Value::as_str)
                        .ok_or_else(|| "'name'".to_string())?;
                    let atype = match a_obj.get("type") {
                        None | Some(Value::Null) => "string",
                        Some(Value::String(s)) => s.as_str(),
                        Some(_) => return Err("attribute type must be a string".to_string()),
                    };
                    attrs.push(crate::ontology::AttributeDef {
                        name: aname.to_string(),
                        ty: normalize_attr_type(atype),
                        required: false,
                        indexed: false,
                        description: String::new(),
                        default: Value::Null,
                        min_value: None,
                        max_value: None,
                        enum_values: None,
                    });
                }
            }
            reg.register_entity_type(EntityTypeDef {
                name: name.to_string(),
                description,
                parent,
                attributes: attrs,
            })?;
        }
    }
    if let Some(et) = obj.get("edge_types") {
        let arr = et
            .as_array()
            .ok_or_else(|| "edge_types must be a list".to_string())?;
        for e in arr {
            let e_obj = e
                .as_object()
                .ok_or_else(|| "edge type must be a mapping".to_string())?;
            let name = e_obj
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| "'name'".to_string())?;
            let description = match e_obj.get("description") {
                None | Some(Value::Null) => String::new(),
                Some(Value::String(s)) => s.clone(),
                Some(_) => return Err("description must be a string".to_string()),
            };
            let mut source_types = Vec::new();
            if let Some(st) = e_obj.get("source_types") {
                let arr = st
                    .as_array()
                    .ok_or_else(|| "source_types must be a list".to_string())?;
                for item in arr {
                    source_types.push(
                        item.as_str()
                            .ok_or_else(|| "source_types items must be strings".to_string())?
                            .to_string(),
                    );
                }
            }
            let mut target_types = Vec::new();
            if let Some(tt) = e_obj.get("target_types") {
                let arr = tt
                    .as_array()
                    .ok_or_else(|| "target_types must be a list".to_string())?;
                for item in arr {
                    target_types.push(
                        item.as_str()
                            .ok_or_else(|| "target_types items must be strings".to_string())?
                            .to_string(),
                    );
                }
            }
            reg.register_edge_type(EdgeTypeDef {
                name: name.to_string(),
                description,
                source_types,
                target_types,
                attributes: Vec::new(),
                symmetry: false,
            })?;
        }
    }
    Ok(reg)
}

/// POST /ontology/match（B4）：`other_ontology` 坏 → 400；`max_types ∉ 1..=1000` → 422；其余 503。
pub fn ontology_match(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let map = match body_object(req) {
        Ok(m) => m,
        Err(r) => return r,
    };
    let other = match map.get("other_ontology") {
        Some(v) if v.is_object() => v.clone(),
        _ => return unprocessable("other_ontology field required and must be an object"),
    };
    let max_types = match opt_int_range_field(&map, "max_types", 100, 1, 1000) {
        Ok(v) => v as usize,
        Err(r) => return r,
    };
    let other_reg = match other_ontology_registry(&other) {
        Ok(r) => r,
        Err(e) => return bad_request(&format!("Invalid other_ontology: {e}")),
    };
    HttpResponse::json(
        200,
        crate::ontology_tools::matcher::match_report(&ctx.ontology, &other_reg, max_types)
            .to_string(),
    )
}

/// POST /ontology/relations/extract（B5）：`text` 缺/空/非字符串 → 422；纯正则抽取，不调 LLM。
pub fn ontology_relations_extract(req: &HttpRequest, _ctx: &crate::AppContext) -> HttpResponse {
    let map = match body_object(req) {
        Ok(m) => m,
        Err(r) => return r,
    };
    let text = match map.get("text") {
        Some(Value::String(s)) if !s.is_empty() => s,
        _ => return unprocessable("text field required and must be a non-empty string"),
    };
    let triples: Vec<_> = crate::ontology_tools::extract::extract_relations(text)
        .into_iter()
        .map(|t| {
            serde_json::json!({
                "subject": t.subject,
                "relation": t.relation,
                "object": t.object,
                "confidence": t.confidence,
                "attributes": t.attributes,
            })
        })
        .collect();
    HttpResponse::json(
        200,
        serde_json::json!({ "count": triples.len(), "triples": triples }).to_string(),
    )
}

/// POST /ontology/evolve（B6）：属性/关系演化；`dry_run` 只返回统计。先审计后落库，幂等。
pub fn ontology_evolve(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    use crate::ontology_tools::evolve::{EvolveOutcome, EvolveRequest};
    let map = match body_object(req) {
        Ok(m) => m,
        Err(r) => return r,
    };
    let episode_ids = match opt_nullable_str_array_field(&map, "episode_ids") {
        Ok(v) => v,
        Err(r) => return r,
    };
    let entity_ids = match opt_nullable_str_array_field(&map, "entity_ids") {
        Ok(v) => v,
        Err(r) => return r,
    };
    let dry_run = match opt_bool_field(&map, "dry_run", false) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let evolve = EvolveRequest {
        episode_ids,
        entity_ids,
        dry_run,
    };
    let audit = ctx.store.audit_backend();
    match ctx
        .writer
        .evolve(&evolve, audit.as_deref(), ctx.now() as f64)
    {
        EvolveOutcome::Done(stats) => HttpResponse::json(200, stats.to_json().to_string()),
        EvolveOutcome::AuditFailed { message } => {
            eprintln!("ontology evolve refused, audit append failed: {message}");
            unavailable("Schema evolution refused: audit log is not writable, nothing was changed")
        }
        EvolveOutcome::Unavailable { message } => unavailable(&message),
    }
}

/// GET /ontology/entity/{entity_id}/attributes（B7）：`attrs_json` 侧车原样返回；实体不存在或无侧车 → `{}`。
pub fn ontology_entity_attributes(
    entity_id: &str,
    _req: &HttpRequest,
    ctx: &crate::AppContext,
) -> HttpResponse {
    match ctx.store.get_entity_attributes(entity_id) {
        None => unavailable("Not supported by backend"),
        Some(raw) => {
            let body = raw
                .and_then(|s| serde_json::from_str::<Value>(&s).ok())
                .filter(Value::is_object)
                .unwrap_or_else(|| serde_json::json!({}));
            HttpResponse::json(200, body.to_string())
        }
    }
}

/// GET /communities（B8）：`limit 1..=500`（默认 50）、`offset ≥ 0`（默认 0）。
/// 对齐 Python：`total` 是本页条数。
pub fn communities_list(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let limit = match query_int_range(req, "limit", 50, 1, 500) {
        Ok(v) => v as usize,
        Err(r) => return r,
    };
    let offset = match query_int_range(req, "offset", 0, 0, i64::MAX) {
        Ok(v) => v as usize,
        Err(r) => return r,
    };
    let Some(nodes) = ctx.store.list_communities(offset, limit) else {
        return unavailable("GraphLite store not available");
    };
    let page: Vec<_> = nodes.iter().map(community_json).collect();
    let total = page.len();
    HttpResponse::json(
        200,
        serde_json::json!({ "communities": page, "total": total }).to_string(),
    )
}

/// GET /communities/{community_id}（B9）
pub fn community_get(
    community_id: &str,
    _req: &HttpRequest,
    ctx: &crate::AppContext,
) -> HttpResponse {
    match ctx.store.get_community_node(community_id) {
        None => unavailable("GraphLite store not available"),
        Some(None) => HttpResponse::json(
            404,
            serde_json::json!({ "detail": format!("Community {community_id} not found") })
                .to_string(),
        ),
        Some(Some(c)) => HttpResponse::json(200, community_json(&c).to_string()),
    }
}

/// Python `CommunityInfo` 同名字段；Rust 不用 Leiden 聚类，`leiden_score` 恒 0。
fn community_json(c: &crate::CommunityNode) -> serde_json::Value {
    serde_json::json!({
        "id": c.id,
        "name": c.name,
        "summary": c.summary,
        "member_count": c.member_count,
        "keywords": c.keywords,
        "leiden_score": 0.0,
    })
}

/// POST /hyperedges（B10）：`type` 枚举 / `member_ids` ≥ 2 / 可选字段类型校验后 503。
pub fn hyperedges_create(req: &HttpRequest, _ctx: &crate::AppContext) -> HttpResponse {
    let map = match body_object(req) {
        Ok(m) => m,
        Err(r) => return r,
    };
    let ty = match need_str_field(&map, "type") {
        Ok(v) => v,
        Err(r) => return r,
    };
    if !matches!(ty.as_str(), "episode" | "semantic" | "temporal") {
        return unprocessable("type must be one of: episode, semantic, temporal");
    }
    let member_ids = match map.get("member_ids") {
        Some(Value::Array(a)) => {
            let mut out = Vec::with_capacity(a.len());
            for item in a {
                match item {
                    Value::String(s) => out.push(s.clone()),
                    _ => return unprocessable("member_ids items must be strings"),
                }
            }
            out
        }
        _ => return unprocessable("member_ids field required and must be an array"),
    };
    if member_ids.len() < 2 {
        return unprocessable("Hyperedge must have at least 2 member nodes");
    }
    match map.get("metadata") {
        None | Some(Value::Null) | Some(Value::Object(_)) => {}
        _ => return unprocessable("metadata must be an object"),
    }
    if let Err(r) = opt_nullable_str_field(&map, "topic") {
        return r;
    }
    if let Err(r) = opt_nullable_str_field(&map, "conclusion") {
        return r;
    }
    if let Err(r) = opt_nullable_f64_field(&map, "start_time") {
        return r;
    }
    if let Err(r) = opt_nullable_f64_field(&map, "end_time") {
        return r;
    }
    unavailable("Hyperedge manager not available")
}

/// 超边响应 JSON（R9-9；对齐 Python `HyperedgeResponse` 6 字段）。
fn hyperedge_json(v: &crate::HyperedgeView) -> Value {
    serde_json::json!({
        "id": v.id,
        "type": v.hyperedge_type,
        "member_ids": v.member_ids,
        "created_at": v.created_at,
        "gate_value": v.gate_value,
        "metadata": v.metadata,
    })
}

/// 超边列表响应（`{"hyperedges":[...], "total": N}`）。
fn hyperedge_list_response(rows: &[crate::HyperedgeView]) -> HttpResponse {
    let items: Vec<Value> = rows.iter().map(hyperedge_json).collect();
    let total = items.len();
    HttpResponse::json(
        200,
        serde_json::json!({"hyperedges": items, "total": total}).to_string(),
    )
}

/// GET /hyperedges/{hyperedge_id}（B11）：R9-9 接真实 backend。
///
/// 三态：后端不支持 → 503 `Hyperedge manager not available`；缺失 → 404
/// `Hyperedge {id} not found`；命中 → 200 `HyperedgeResponse`。
pub fn hyperedge_get(
    hyperedge_id: &str,
    _req: &HttpRequest,
    ctx: &crate::AppContext,
) -> HttpResponse {
    match ctx.store.get_hyperedge(hyperedge_id) {
        None => unavailable("Hyperedge manager not available"),
        Some(None) => not_found(&format!("Hyperedge {hyperedge_id} not found")),
        Some(Some(view)) => HttpResponse::json(200, hyperedge_json(&view).to_string()),
    }
}

/// GET /hyperedges（B12）：R9-9 接真实 backend。
///
/// `limit` 缺省 50、须 1..=500（非法 → 422 `limit must be an integer between 1 and 500`）；
/// 后端不支持 → 503 `Hyperedge system not available`；200 `{"hyperedges":[...], "total": N}`
/// （`created_at DESC`）。
pub fn hyperedges_list(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let limit = match req.query_param("limit") {
        None => 50usize,
        Some(raw) => match raw.trim().parse::<i64>() {
            Ok(n) if (1..=500).contains(&n) => n as usize,
            _ => return unprocessable("limit must be an integer between 1 and 500"),
        },
    };
    match ctx.store.list_hyperedges(limit) {
        None => unavailable("Hyperedge system not available"),
        Some(rows) => hyperedge_list_response(&rows),
    }
}

/// GET /hyperedges/by-node/{node_id}（B13）：R9-9 接真实 backend（与 B14 同源）。
pub fn hyperedges_by_node(
    node_id: &str,
    _req: &HttpRequest,
    ctx: &crate::AppContext,
) -> HttpResponse {
    match ctx.store.hyperedges_by_node(node_id) {
        None => unavailable("HyperedgeManager not available"),
        Some(rows) => hyperedge_list_response(&rows),
    }
}

/// GET /nodes/{node_id}/hyperedges（B14）：R9-9 接真实 backend（与 B13 同源）。
pub fn node_hyperedges(node_id: &str, _req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    match ctx.store.node_hyperedges(node_id) {
        None => unavailable("Hyperedge manager not available"),
        Some(rows) => hyperedge_list_response(&rows),
    }
}

/// GET /conflicts（B15）：`limit 1..=500`、`include_resolved` bool → 校验后 503。
pub fn conflicts_list(req: &HttpRequest, _ctx: &crate::AppContext) -> HttpResponse {
    if let Err(r) = query_int_range(req, "limit", 50, 1, 500) {
        return r;
    }
    if let Err(r) = query_bool(req, "include_resolved", false) {
        return r;
    }
    unavailable("GraphLite store not available")
}

/// POST /conflicts/{conflict_id}/resolve（B16）
pub fn conflict_resolve(
    _conflict_id: &str,
    _req: &HttpRequest,
    _ctx: &crate::AppContext,
) -> HttpResponse {
    unavailable("GraphLite store not available")
}

/// POST /conflicts/resolve-all（B17）
pub fn conflicts_resolve_all(_req: &HttpRequest, _ctx: &crate::AppContext) -> HttpResponse {
    unavailable("GraphLite store not available")
}

/// POST /conflicts/reconcile（B18）：`node_id`/`data` → 400；`strategy` 枚举 → 400；其余 503。
pub fn conflicts_reconcile(req: &HttpRequest, _ctx: &crate::AppContext) -> HttpResponse {
    let map = match body_object(req) {
        Ok(m) => m,
        Err(r) => return r,
    };
    if !python_truthy(map.get("node_id")) || !python_truthy(map.get("data")) {
        return bad_request("node_id and data are required");
    }
    let default_strategy = Value::String("lww".to_string());
    let strategy_val = map.get("strategy").unwrap_or(&default_strategy);
    let ok = matches!(
        strategy_val,
        Value::String(s) if matches!(s.as_str(), "lww" | "merge" | "additive")
    );
    if !ok {
        let shown = match strategy_val {
            Value::String(s) => s.clone(),
            Value::Null => "None".to_string(),
            Value::Bool(true) => "True".to_string(),
            Value::Bool(false) => "False".to_string(),
            other => other.to_string(),
        };
        return bad_request(&format!(
            "Unknown strategy '{shown}'. Use one of: lww, merge, additive"
        ));
    }
    unavailable("Write reconciler not available")
}

/// GET /conflicts/reconcile/log（B′19）：`limit 1..=1000`（默认 50）→ 200 空五键。
pub fn conflicts_reconcile_log(req: &HttpRequest, _ctx: &crate::AppContext) -> HttpResponse {
    if let Err(r) = query_int_range(req, "limit", 50, 1, 1000) {
        return r;
    }
    HttpResponse::json(
        200,
        "{\"reconciler_log\":[],\"reconciler_stats\":{},\"tx_manager_log\":[],\"total_reconciler\":0,\"total_tx_manager\":0}",
    )
}

#[cfg(test)]
mod health_body_tests {
    use super::health_body;
    use crate::{Clock, FixedClock, test_context};
    use std::sync::Arc;

    /// T15（R9-11）：读 `/proc` 失败（`mem = None`）→ `memory` 只有 `memory_status:"unknown"`，
    /// 无 `rss_mb` / `vms_mb`；其余 golden 必现键仍齐。
    #[test]
    fn t15_health_body_read_failure_omits_rss_and_reports_unknown() {
        let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(0));
        let ctx = test_context(clock);
        let body = health_body(&ctx, None);
        let v: serde_json::Value = serde_json::from_str(&body).expect("health body is JSON");
        assert_eq!(v["status"].as_str(), Some("ok"));
        let mem = v["stats"]["memory"].as_object().expect("memory object");
        assert_eq!(
            mem.get("memory_status").and_then(|x| x.as_str()),
            Some("unknown"),
            "read failure must report unknown: {body}"
        );
        assert!(!mem.contains_key("rss_mb"), "must omit rss_mb: {body}");
        assert!(!mem.contains_key("vms_mb"), "must omit vms_mb: {body}");
        // 必现键（除 memory 两键外）不丢
        for path in [
            "stats.version",
            "stats.uptime_seconds",
            "stats.vector_index_size",
            "stats.node_count",
            "stats.circuit_breaker",
            "stats.write_queue",
        ] {
            let mut cur = &v;
            for seg in path.split('.') {
                cur = cur
                    .get(seg)
                    .unwrap_or_else(|| panic!("missing {path} in read-failure body: {body}"));
            }
        }
    }
}
