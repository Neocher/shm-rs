//! 最小 HTTP/1.1 请求解析 + 响应写（`std::net`，零新依赖）。
//!
//! 收窄（design D1）：不支持 chunked / keep-alive / 管道；响应恒 `Connection: close`。
//! 解析错误经 [`ParseError::response`] 映射 400/413/501，不 panic。

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use shm_http::{
    AppContext, Clock, FlatVectorRetrievalBackend, HttpConfig, HttpRequest, HttpResponse,
    InMemoryStoreBackend, InMemoryWriterBackend, RateLimiter, RetrievalBackend, StoreBackend,
    WriterBackend,
};

/// 读/写超时：防慢连接挂死单线程 accept 循环（也界定 SIGTERM 退出延迟）。
const IO_TIMEOUT: Duration = Duration::from_millis(2000);
/// 请求头最大字节数（防无界内存）。
const MAX_HEAD_BYTES: usize = 64 * 1024;
/// 「带 body 方法」：缺 `Content-Length` → 400（design §4.3）。
const BODY_METHODS: [&str; 3] = ["POST", "PUT", "PATCH"];

/// 解析错误（映射到 HTTP 状态码；不 panic）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    /// 畸形请求行 / 缺头 / 非法或负数 Content-Length / 头过大 / 读失败 → 400。
    BadRequest(String),
    /// `Content-Length > max_body` → 413（**不读 body**，short-circuit）。
    PayloadTooLarge { max_body: usize },
    /// `Transfer-Encoding` 非 identity（如 chunked）→ 501（fail-fast，不静默）。
    NotImplemented(String),
}

impl ParseError {
    /// HTTP 状态码（400 / 413 / 501）。
    pub fn status(&self) -> u16 {
        match self {
            ParseError::BadRequest(_) => 400,
            ParseError::PayloadTooLarge { .. } => 413,
            ParseError::NotImplemented(_) => 501,
        }
    }

    /// 错误响应（体与 shm-http middleware 同形状）。
    pub fn response(&self) -> HttpResponse {
        match self {
            ParseError::BadRequest(detail) => HttpResponse::json(
                400,
                format!(
                    "{{\"error\":\"bad_request\",\"detail\":\"{}\"}}",
                    shm_http::response::json_escape(detail)
                ),
            ),
            ParseError::PayloadTooLarge { max_body } => HttpResponse::json(
                413,
                format!(
                    "{{\"error\":\"request_too_large\",\"detail\":\"Max body size: {} bytes\"}}",
                    max_body
                ),
            ),
            ParseError::NotImplemented(_) => {
                HttpResponse::json(501, "{\"detail\":\"Not Implemented\"}")
            }
        }
    }
}

fn bad(detail: impl Into<String>) -> ParseError {
    ParseError::BadRequest(detail.into())
}

/// 在 `buf` 中找请求头结束标记 `\r\n\r\n`。
fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

/// 读请求头（到 `\r\n\r\n` 为止），返回 `(head 字节, 已读到的 body 前缀)`；**不读多**。
fn read_head(stream: &TcpStream) -> Result<(Vec<u8>, Vec<u8>), ParseError> {
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 4096];
    let mut s = stream;
    loop {
        if let Some(pos) = find_header_end(&buf) {
            let head = buf[..pos].to_vec();
            let rest = buf[pos + 4..].to_vec();
            return Ok((head, rest));
        }
        if buf.len() > MAX_HEAD_BYTES {
            return Err(bad("request headers too large"));
        }
        match s.read(&mut chunk) {
            Ok(0) => return Err(bad("unexpected EOF before end of headers")),
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(e) => return Err(bad(format!("read error: {e}"))),
        }
    }
}

/// 十六进制值（`0-9` / `a-f` / `A-F`）。
fn hex_value(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// 最小 URL 解码：`+` → 空格；合法 `%XX` → 字节；非法 `%` 序列原样保留。
fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                match (hex_value(bytes[i + 1]), hex_value(bytes[i + 2])) {
                    (Some(hi), Some(lo)) => {
                        out.push((hi << 4) | lo);
                        i += 3;
                    }
                    _ => {
                        out.push(b'%');
                        i += 1;
                    }
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// 解析查询串（`a=1&b=2`，`%XX` + `+` 解码；无 `=` 的值按空串；键去重取首个）。
fn parse_query_string(raw: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for pair in raw.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        out.entry(percent_decode(key))
            .or_insert_with(|| percent_decode(value));
    }
    out
}

/// 解析 `METHOD SP TARGET SP HTTP/1.x`（畸形 → 400）；target 的 `?` 段进 query。
fn parse_request_line(
    line: &str,
) -> Result<(String, String, BTreeMap<String, String>), ParseError> {
    let mut parts = line.split(' ');
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let version = parts.next().unwrap_or("");
    if parts.next().is_some() {
        return Err(bad("malformed request line"));
    }
    if method.is_empty() || !method.bytes().all(|b| b.is_ascii_uppercase()) {
        return Err(bad("malformed request method"));
    }
    if target.is_empty() || !target.starts_with('/') {
        return Err(bad("malformed request target"));
    }
    let minor = version.strip_prefix("HTTP/1.").unwrap_or("");
    if minor.len() != 1 || !minor.as_bytes()[0].is_ascii_digit() {
        return Err(bad("unsupported or missing HTTP version"));
    }
    // 查询串进 `req.query`（Router 匹配仍只看不带 query 的 `path`）。
    let (path, query_raw) = match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target, ""),
    };
    let query = parse_query_string(query_raw);
    Ok((method.to_string(), path.to_string(), query))
}

/// 解析请求头行（`Name: value`，名小写归一；畸形 → 400）。
fn parse_header_lines<'a>(
    lines: impl Iterator<Item = &'a str>,
) -> Result<BTreeMap<String, String>, ParseError> {
    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let Some((name, value)) = line.split_once(':') else {
            return Err(bad("malformed header line"));
        };
        let name = name.trim().to_ascii_lowercase();
        if name.is_empty() || name.bytes().any(|b| b == b' ' || b == b'\t') {
            return Err(bad("malformed header name"));
        }
        let value = value.trim().to_string();
        if name == "content-length"
            && let Some(prev) = headers.get(&name)
            && *prev != value
        {
            return Err(bad("conflicting Content-Length"));
        }
        headers.insert(name, value);
    }
    Ok(headers)
}

/// 从 socket 解析一条 HTTP/1.1 请求（`client_ip` 取 `peer_addr`）。
///
/// 顺序：读头 → 请求行 → header（小写归一）→ `Transfer-Encoding` fail-fast（非 identity → 501）
/// → `Content-Length`（非法/负数 → 400；超 `max_body` → 413 **不读 body**；带 body 方法缺头 → 400）
/// → 读 body。
pub fn parse_request(stream: &TcpStream, max_body: usize) -> Result<HttpRequest, ParseError> {
    let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
    let client_ip = stream
        .peer_addr()
        .map(|addr| addr.ip().to_string())
        .unwrap_or_default();

    let (head_bytes, mut body) = read_head(stream)?;
    let head = String::from_utf8(head_bytes).map_err(|_| bad("request head is not valid UTF-8"))?;
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or("");
    let (method, path, query) = parse_request_line(request_line)?;
    let headers = parse_header_lines(lines)?;

    if let Some(te) = headers.get("transfer-encoding")
        && !te.trim().eq_ignore_ascii_case("identity")
    {
        return Err(ParseError::NotImplemented(format!(
            "unsupported Transfer-Encoding: {te}"
        )));
    }

    let content_length = match headers.get("content-length") {
        Some(raw) => {
            let n: i64 = raw
                .trim()
                .parse()
                .map_err(|_| bad("invalid Content-Length"))?;
            if n < 0 {
                return Err(bad("negative Content-Length"));
            }
            let n = usize::try_from(n).unwrap_or(usize::MAX);
            if n > max_body {
                // short-circuit：不读 body。
                return Err(ParseError::PayloadTooLarge { max_body });
            }
            n
        }
        None => {
            if BODY_METHODS.contains(&method.as_str()) {
                return Err(bad("missing Content-Length"));
            }
            0
        }
    };

    if body.len() > content_length {
        body.truncate(content_length);
    }
    let mut chunk = [0u8; 8192];
    let mut s = stream;
    while body.len() < content_length {
        match s.read(&mut chunk) {
            Ok(0) => return Err(bad("unexpected EOF while reading body")),
            Ok(n) => body.extend_from_slice(&chunk[..n]),
            Err(e) => return Err(bad(format!("read error: {e}"))),
        }
    }

    Ok(HttpRequest {
        method,
        path,
        headers,
        body,
        client_ip,
        query,
    })
}

/// 状态码 → reason phrase（最小集合）。
pub fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        413 => "Payload Too Large",
        422 => "Unprocessable Entity",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        _ => "Unknown",
    }
}

/// 写响应：状态行 + headers（小写输出）+ `content-length` + `connection: close` + body 原样。
///
/// 响应恒 `Connection: close`；`HttpResponse.headers` 若已含 `content-length` / `connection`
/// 由本函数统一覆盖（不重复输出）。
pub fn write_response(stream: &TcpStream, resp: &HttpResponse) -> std::io::Result<()> {
    let mut out = Vec::new();
    out.extend_from_slice(
        format!(
            "HTTP/1.1 {} {}\r\n",
            resp.status,
            reason_phrase(resp.status)
        )
        .as_bytes(),
    );
    for (name, value) in &resp.headers {
        let lower = name.to_ascii_lowercase();
        if lower == "content-length" || lower == "connection" {
            continue;
        }
        out.extend_from_slice(format!("{lower}: {value}\r\n").as_bytes());
    }
    out.extend_from_slice(format!("content-length: {}\r\n", resp.body.len()).as_bytes());
    out.extend_from_slice(b"connection: close\r\n\r\n");
    out.extend_from_slice(resp.body.as_bytes());
    let mut s = stream;
    s.write_all(&out)?;
    s.flush()
}

/// 从 env map 构造 `HttpConfig`：裸 `DEV_MODE` → `auth.dev_mode`；`SHM_AUTH_TOKENS` → `auth.tokens`；
/// R9-6 P2：`SHM_API__WORKERS` → `workers`（1..=64，越界回退 4）；`SHM_API__REQUEST_QUEUE` →
/// `request_queue`（0 = auto）。
///
/// 其余沿用 `HttpConfig::default()`（skip_paths / 限流 / 8MB body 限制）。
pub fn build_http_config(env: &BTreeMap<String, String>) -> HttpConfig {
    let mut cfg = HttpConfig::default();
    cfg.auth.dev_mode = crate::config::dev_mode_enabled(env.get("DEV_MODE").map(String::as_str));
    if let Some(raw) = env.get("SHM_AUTH_TOKENS") {
        cfg.auth.tokens = crate::config::parse_auth_tokens(raw);
    }
    cfg.workers = crate::config::parse_workers(env.get("SHM_API__WORKERS").map(String::as_str));
    cfg.request_queue =
        crate::config::parse_request_queue(env.get("SHM_API__REQUEST_QUEUE").map(String::as_str));
    cfg
}

/// 真时钟（秒级 UNIX 时间戳；限流窗口用）。
#[derive(Debug)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0)
    }
}

/// 构造 `AppContext`（占位 backend + 配置限流器 + 真时钟 + 默认 dream 快照）。
pub fn build_context(cfg: &HttpConfig) -> AppContext {
    build_context_with_dream(cfg, shm_http::DreamShared::default())
}

/// 构造 `AppContext` 并注入真实后端（R8W-1，P7：其余字段复用 `build_context_with_dream` 默认装配）。
///
/// `main.rs` 用 OverGraph 三后端（store/writer/retrieval，共享同一 `Rc<RefCell<OverGraphStore>>`）；
/// 既有 `build_context_with_dream` 保持 in-memory 语义不变（T10）。
/// R8W-3（P2）：委托 [`build_context_with_sidecars`]，候选/evidence 用内存/空默认（既有调用方零改动）。
pub fn build_context_with_backends(
    cfg: &HttpConfig,
    store: Box<dyn StoreBackend>,
    writer: Box<dyn WriterBackend>,
    retrieval: Box<dyn RetrievalBackend>,
    dream: shm_http::DreamShared,
) -> AppContext {
    build_context_with_sidecars(
        cfg,
        store,
        writer,
        retrieval,
        dream,
        Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        None,
    )
}

/// 构造 `AppContext` 并注入真实后端 + 文件侧车（R8W-3，P2：新增变体，不改既有签名）。
///
/// `candidates` = `FileDreamCandidateStore`（`{data_dir}/dream_candidates/`）；
/// `evidence` = `EvidenceFile::load()`（`{data_dir}/evidence_tracker.json`，缺/坏 → `None`）。
/// audit 侧车经 `OverGraphStoreBackend::with_audit` 注入（不改 `AppContext` 结构）。
pub fn build_context_with_sidecars(
    cfg: &HttpConfig,
    store: Box<dyn StoreBackend>,
    writer: Box<dyn WriterBackend>,
    retrieval: Box<dyn RetrievalBackend>,
    dream: shm_http::DreamShared,
    candidates: Arc<dyn shm_http::DreamCandidateStore>,
    evidence: Option<shm_http::EvidenceStats>,
) -> AppContext {
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    AppContext {
        store,
        retrieval,
        writer,
        rate_limiter: RateLimiter::new(cfg.rate_limit, clock),
        working_memory: shm_http::WorkingMemory::new(),
        dream,
        candidates,
        ontology: shm_http::OntologyRegistry::default(),
        evidence,
        passages: None,
        usage: None,
    }
}

/// 构造 `AppContext` 并注入共享 dream 快照（R6：与后台调度线程共用同一实例，`/health` 读它）。
pub fn build_context_with_dream(cfg: &HttpConfig, dream: shm_http::DreamShared) -> AppContext {
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(FlatVectorRetrievalBackend::empty(512)),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(cfg.rate_limit, clock),
        working_memory: shm_http::WorkingMemory::new(),
        dream,
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reason_phrases() {
        assert_eq!(reason_phrase(200), "OK");
        assert_eq!(reason_phrase(501), "Not Implemented");
        assert_eq!(reason_phrase(999), "Unknown");
    }

    #[test]
    fn parse_error_status_mapping() {
        assert_eq!(ParseError::BadRequest("x".into()).status(), 400);
        assert_eq!(ParseError::PayloadTooLarge { max_body: 8 }.status(), 413);
        assert_eq!(ParseError::NotImplemented("chunked".into()).status(), 501);
        assert_eq!(
            ParseError::PayloadTooLarge { max_body: 10 }
                .response()
                .status,
            413
        );
    }

    #[test]
    fn request_line_parsing() {
        assert_eq!(
            parse_request_line("GET /health HTTP/1.1").unwrap(),
            ("GET".to_string(), "/health".to_string(), BTreeMap::new())
        );
        let (m, p, q) = parse_request_line("POST /a/b?x=1 HTTP/1.0").unwrap();
        assert_eq!((m.as_str(), p.as_str()), ("POST", "/a/b"));
        assert_eq!(q.get("x").map(String::as_str), Some("1"));
        let (_, p, q) =
            parse_request_line("GET /sessions/s1/working-memory?limit=1&q=a%20b+c HTTP/1.1")
                .unwrap();
        assert_eq!(p, "/sessions/s1/working-memory");
        assert_eq!(q.get("limit").map(String::as_str), Some("1"));
        assert_eq!(q.get("q").map(String::as_str), Some("a b c"));
        for bad_line in [
            "GET /health",
            "GET /health HTTP/2.0",
            "GET /health HTTP/1.11",
            "get /health HTTP/1.1",
            "GET health HTTP/1.1",
            "GET /health HTTP/1.1 extra",
            "",
        ] {
            assert!(
                matches!(parse_request_line(bad_line), Err(ParseError::BadRequest(_))),
                "should reject: {bad_line:?}"
            );
        }
    }
}
