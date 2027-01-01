//! `LlmTransport` 抽象 + `HttpTransport`（ureq + rustls）+ `MockTransport`（测试注入）。

use std::sync::Mutex;
use std::time::Duration;

use crate::error::LlmError;

/// 响应体字节上限。
const MAX_BODY_BYTES: u64 = 16 * 1024 * 1024;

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
        // DeepSeek 默认先思考，思考也占 `max_tokens`，会把 JSON 截断。
        "thinking": { "type": "disabled" },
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

/// 真实 transport：`http://` 与 `https://` 都支持（rustls + 内置根证书，校验服务器证书）。
///
/// 不跟随重定向，不重试，不读代理环境变量（直连）。
#[derive(Debug, Clone)]
pub struct HttpTransport {
    agent: ureq::Agent,
    timeout: Duration,
}

impl HttpTransport {
    /// 用给定超时构造。
    pub fn new(timeout: Duration) -> Self {
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            .proxy(None)
            .build()
            .into();
        Self { agent, timeout }
    }
}

impl Default for HttpTransport {
    fn default() -> Self {
        Self::new(Duration::from_secs_f64(crate::DEFAULT_TIMEOUT_SECS))
    }
}

impl LlmTransport for HttpTransport {
    fn post(&self, url: &str, api_key: &str, req: &ChatRequest) -> Result<ChatResponse, LlmError> {
        self.post_with_timeout(url, api_key, req, self.timeout)
    }

    /// `timeout` 是整次请求的总时限（解析域名到读完响应体）。
    fn post_with_timeout(
        &self,
        url: &str,
        api_key: &str,
        req: &ChatRequest,
        timeout: Duration,
    ) -> Result<ChatResponse, LlmError> {
        let classify = |e: ureq::Error| classify(e, timeout.as_secs_f64());
        let mut resp = self
            .agent
            .post(url)
            .config()
            .timeout_global(Some(timeout))
            .build()
            .header("Authorization", format!("Bearer {api_key}"))
            .header("Content-Type", "application/json")
            .send(request_body(req).to_string())
            .map_err(classify)?;
        let status = resp.status().as_u16();
        if (300..400).contains(&status) {
            return Err(LlmError::Transport(format!(
                "HTTP {status} redirect not supported"
            )));
        }
        let body = resp
            .body_mut()
            .with_config()
            .limit(MAX_BODY_BYTES)
            .read_to_vec()
            .map_err(classify)?;
        Ok(ChatResponse { status, body })
    }
}

fn classify(e: ureq::Error, secs: f64) -> LlmError {
    match e {
        ureq::Error::Timeout(_) => LlmError::Timeout { secs },
        ureq::Error::Io(io) if io.kind() == std::io::ErrorKind::TimedOut => {
            LlmError::Timeout { secs }
        }
        other => LlmError::Transport(truncate(&other.to_string(), 200)),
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
