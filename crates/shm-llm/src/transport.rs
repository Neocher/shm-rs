//! `LlmTransport` 抽象 + `RawHttpTransport`（`std::net::TcpStream` 手写最小 HTTP/1.1 POST）
//! + `MockTransport`（测试注入）。
//!
//! 真实 DeepSeek 是 HTTPS 外网，std 无 TLS → 真实 `HttpsTransport` defer 到 R3（P2）；
//! 本模块只支持明文 `http://`（loopback 测试 / 内网 sidecar）。

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::Mutex;
use std::time::Duration;

use crate::error::LlmError;

/// 响应解析上限：header 字节数。
const MAX_HEADER_BYTES: usize = 64 * 1024;
/// 响应解析上限：body 字节数。
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

/// 一条 chat 消息（OpenAI 格式）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub role: String,
    pub content: String,
}

impl Message {
    /// 构造一条消息。
    pub fn new(role: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            role: role.into(),
            content: content.into(),
        }
    }
}

/// `/chat/completions` 请求体（transport 负责序列化）。
#[derive(Debug, Clone, PartialEq)]
pub struct ChatRequest {
    pub model: String,
    pub messages: Vec<Message>,
    pub temperature: f32,
    pub max_tokens: u32,
    pub response_format: Option<String>,
}

/// transport 拿到的原始响应（不做解析/重试）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

/// LLM 传输层抽象：只负责「发一次 `/chat/completions`，拿原始响应」。
pub trait LlmTransport {
    /// 用 transport 自带超时发一次 POST。
    fn post(&self, url: &str, api_key: &str, req: &ChatRequest) -> Result<ChatResponse, LlmError>;

    /// 用显式超时发一次 POST（写路径 8s / summarize 15s）。
    ///
    /// 默认实现忽略 `timeout` 直接转发 `post`（`MockTransport` 用默认实现即可）。
    fn post_with_timeout(
        &self,
        url: &str,
        api_key: &str,
        req: &ChatRequest,
        timeout: Duration,
    ) -> Result<ChatResponse, LlmError> {
        let _ = timeout;
        self.post(url, api_key, req)
    }
}

/// 序列化 `ChatRequest` 为 JSON body（`response_format` 按 JSON 字符串解析，非 JSON 原样字符串）。
fn request_body(req: &ChatRequest) -> serde_json::Value {
    let messages: Vec<serde_json::Value> = req
        .messages
        .iter()
        .map(|m| serde_json::json!({ "role": m.role, "content": m.content }))
        .collect();
    let mut body = serde_json::json!({
        "model": req.model,
        "messages": messages,
        "temperature": req.temperature,
        "max_tokens": req.max_tokens,
    });
    if let Some(rf) = &req.response_format {
        body["response_format"] =
            serde_json::from_str(rf).unwrap_or_else(|_| serde_json::Value::String(rf.clone()));
    }
    body
}

/// 截断字符串（按字符），防错误信息泄出过长内容。
fn truncate(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        s.to_string()
    } else {
        s.chars().take(max_chars).collect()
    }
}

/// 明文 HTTP/1.1 transport（`std::net::TcpStream`，零新依赖，无 TLS/chunked/redirect）。
#[derive(Debug, Clone)]
pub struct RawHttpTransport {
    timeout: Duration,
}

impl RawHttpTransport {
    /// 用给定超时构造。
    pub fn new(timeout: Duration) -> Self {
        Self { timeout }
    }
}

impl Default for RawHttpTransport {
    fn default() -> Self {
        Self::new(Duration::from_secs_f64(crate::DEFAULT_TIMEOUT_SECS))
    }
}

impl LlmTransport for RawHttpTransport {
    fn post(&self, url: &str, api_key: &str, req: &ChatRequest) -> Result<ChatResponse, LlmError> {
        self.post_with_timeout(url, api_key, req, self.timeout)
    }

    fn post_with_timeout(
        &self,
        url: &str,
        api_key: &str,
        req: &ChatRequest,
        timeout: Duration,
    ) -> Result<ChatResponse, LlmError> {
        let secs = timeout.as_secs_f64();
        let (host_header, path, addr) = parse_http_url(url)?;
        let body = request_body(req).to_string();

        let mut stream = TcpStream::connect_timeout(&addr, timeout).map_err(|e| {
            if is_timeout_kind(e.kind()) {
                LlmError::Timeout { secs }
            } else {
                LlmError::Transport(format!("connect {}: {e}", truncate(&addr.to_string(), 80)))
            }
        })?;
        stream
            .set_read_timeout(Some(timeout))
            .map_err(|e| LlmError::Transport(format!("set read timeout: {e}")))?;
        stream
            .set_write_timeout(Some(timeout))
            .map_err(|e| LlmError::Transport(format!("set write timeout: {e}")))?;

        let request = format!(
            "POST {path} HTTP/1.1\r\nHost: {host_header}\r\nAuthorization: Bearer {api_key}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len(),
        );
        stream
            .write_all(request.as_bytes())
            .map_err(|e| classify_io(&e, secs))?;
        stream.flush().map_err(|e| classify_io(&e, secs))?;

        let head = read_head(&mut stream, secs)?;
        if let Some(te) = head
            .headers
            .iter()
            .find(|(k, _)| k == "transfer-encoding")
            .map(|(_, v)| v.to_ascii_lowercase())
            && te.contains("chunked")
        {
            return Err(LlmError::Transport(
                "chunked transfer-encoding not supported".to_string(),
            ));
        }
        if (300..400).contains(&head.status) {
            return Err(LlmError::Transport(format!(
                "HTTP {} redirect not supported",
                head.status
            )));
        }
        let content_length = parse_content_length(&head.headers)?;
        let body = read_body(&mut stream, content_length, head.leftover, secs)?;
        Ok(ChatResponse {
            status: head.status,
            body,
        })
    }
}

/// 测试用 transport：固定返回给定响应 / 错误，并记录每次调用。
#[derive(Debug)]
pub struct MockTransport {
    response: Result<ChatResponse, LlmError>,
    calls: Mutex<Vec<MockCall>>,
}

/// `MockTransport` 记录的一次调用（url / api_key / 请求体）。
#[derive(Debug, Clone)]
pub struct MockCall {
    pub url: String,
    pub api_key: String,
    pub request: ChatRequest,
}

impl MockTransport {
    /// 每次调用都返回 `response`（成功或错误）。
    pub fn new(response: Result<ChatResponse, LlmError>) -> Self {
        Self {
            response,
            calls: Mutex::new(Vec::new()),
        }
    }

    /// 已发生的调用次数。
    pub fn call_count(&self) -> usize {
        self.calls.lock().map(|c| c.len()).unwrap_or(0)
    }

    /// 取调用记录副本。
    pub fn calls(&self) -> Vec<MockCall> {
        self.calls.lock().map(|c| c.clone()).unwrap_or_default()
    }
}

impl LlmTransport for MockTransport {
    fn post(&self, url: &str, api_key: &str, req: &ChatRequest) -> Result<ChatResponse, LlmError> {
        if let Ok(mut calls) = self.calls.lock() {
            calls.push(MockCall {
                url: url.to_string(),
                api_key: api_key.to_string(),
                request: req.clone(),
            });
        }
        self.response.clone()
    }
}

// ------------------------------------------------------------------ HTTP/1.1 helpers

struct ResponseHead {
    status: u16,
    headers: Vec<(String, String)>,
    leftover: Vec<u8>,
}

fn parse_http_url(url: &str) -> Result<(String, String, SocketAddr), LlmError> {
    let Some(rest) = url.strip_prefix("http://") else {
        return Err(LlmError::Transport(format!(
            "only http:// is supported by RawHttpTransport (got {})",
            truncate(url, 80)
        )));
    };
    let (host_port, path) = match rest.split_once('/') {
        Some((hp, p)) => (hp, format!("/{p}")),
        None => (rest, "/".to_string()),
    };
    if host_port.is_empty() {
        return Err(LlmError::Transport("missing host".to_string()));
    }
    let addr = host_port
        .to_socket_addrs()
        .map_err(|e| LlmError::Transport(format!("resolve {host_port}: {e}")))?
        .next()
        .ok_or_else(|| LlmError::Transport(format!("no address for {host_port}")))?;
    Ok((host_port.to_string(), path, addr))
}

fn is_timeout_kind(kind: std::io::ErrorKind) -> bool {
    matches!(
        kind,
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
    )
}

fn classify_io(e: &std::io::Error, secs: f64) -> LlmError {
    if is_timeout_kind(e.kind()) {
        LlmError::Timeout { secs }
    } else {
        LlmError::Transport(truncate(&format!("io: {e}"), 200))
    }
}

fn read_head(stream: &mut TcpStream, secs: f64) -> Result<ResponseHead, LlmError> {
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 4096];
    let head_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() > MAX_HEADER_BYTES {
            return Err(LlmError::Transport(
                "response header exceeds size limit".to_string(),
            ));
        }
        let n = stream.read(&mut tmp).map_err(|e| classify_io(&e, secs))?;
        if n == 0 {
            return Err(LlmError::Transport(
                "connection closed before response headers".to_string(),
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
    };
    let header_text = std::str::from_utf8(&buf[..head_end])
        .map_err(|_| LlmError::Transport("headers are not valid UTF-8".to_string()))?;
    let mut lines = header_text.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let status = parse_status_line(status_line)?;
    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let (k, v) = line.split_once(':').ok_or_else(|| {
            LlmError::Transport(format!("malformed header: {}", truncate(line, 80)))
        })?;
        headers.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
    }
    let leftover = buf[head_end + 4..].to_vec();
    Ok(ResponseHead {
        status,
        headers,
        leftover,
    })
}

fn parse_status_line(line: &str) -> Result<u16, LlmError> {
    let mut parts = line.split_whitespace();
    let version = parts.next().unwrap_or("");
    if !version.starts_with("HTTP/") {
        return Err(LlmError::Transport(format!(
            "malformed status line: {}",
            truncate(line, 80)
        )));
    }
    let code = parts.next().ok_or_else(|| {
        LlmError::Transport(format!("missing status code in {}", truncate(line, 80)))
    })?;
    code.parse::<u16>()
        .map_err(|_| LlmError::Transport(format!("invalid status code: {}", truncate(code, 20))))
}

fn parse_content_length(headers: &[(String, String)]) -> Result<Option<usize>, LlmError> {
    for (k, v) in headers {
        if k == "content-length" {
            return v.parse::<usize>().map(Some).map_err(|_| {
                LlmError::Transport(format!("invalid Content-Length: {}", truncate(v, 40)))
            });
        }
    }
    Ok(None)
}

fn read_body(
    stream: &mut TcpStream,
    content_length: Option<usize>,
    mut leftover: Vec<u8>,
    secs: f64,
) -> Result<Vec<u8>, LlmError> {
    if let Some(len) = content_length {
        if len > MAX_BODY_BYTES {
            return Err(LlmError::Transport(
                "response body exceeds size limit".to_string(),
            ));
        }
        while leftover.len() < len {
            let mut tmp = [0u8; 4096];
            let n = stream.read(&mut tmp).map_err(|e| classify_io(&e, secs))?;
            if n == 0 {
                return Err(LlmError::Transport(format!(
                    "body truncated: got {} of {len} bytes",
                    leftover.len()
                )));
            }
            leftover.extend_from_slice(&tmp[..n]);
        }
        leftover.truncate(len);
        Ok(leftover)
    } else {
        loop {
            if leftover.len() > MAX_BODY_BYTES {
                return Err(LlmError::Transport(
                    "response body exceeds size limit".to_string(),
                ));
            }
            let mut tmp = [0u8; 4096];
            let n = stream.read(&mut tmp).map_err(|e| classify_io(&e, secs))?;
            if n == 0 {
                return Ok(leftover);
            }
            leftover.extend_from_slice(&tmp[..n]);
        }
    }
}
