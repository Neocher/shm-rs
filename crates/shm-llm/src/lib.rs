//! SHM-RS R2 `shm-llm`：DeepSeek（OpenAI 兼容）LLM 客户端。
//!
//! 同步、零 async runtime、零 TLS 依赖（`std::net::TcpStream` 手写 HTTP/1.1，仅明文 `http://`）。
//! 真实 DeepSeek 是 HTTPS 外网 → 真实 `HttpsTransport` defer 到 R3（P2）。
//!
//! 语义对齐 `/home/user/self-evolving-hypergraph-memory/core/{llm_client,fact_extract,dream_pipeline}.py`：
//! - `chat`：`content` 优先，空则 `reasoning_content`，`strip()` 后返回；空 → `EmptyResponse`；
//!   401/403 单次即返不重试（本实现整体无重试，单端点 P3）。
//! - `extract_facts`：LLM 事实抽取，永不 Err/panic（写路径超时 8s，P4 真值）。
//! - `summarize_community`：社区摘要，永不 Err/panic（dream 超时 15s，模板 fallback）。
//! - `FailFastGate`：3 次连续失败短路的状态机 helper（真正短路逻辑归 dream step，P5）。
//!
//! 防泄：`LlmConfig` / `DeepSeekClient` 的 `Debug` 与所有 `Display` 均不输出 api_key。

pub mod config;
pub mod error;
pub mod fact_extract;
pub mod summarize;
pub mod transport;

use std::fmt;
use std::time::Duration;

pub use config::{KEY_NAMES, LlmConfig, load_env_file, resolve_api_key};
pub use error::LlmError;
pub use fact_extract::{Fact, MAX_FACTS, MIN_CONTENT_CHARS, dedup_facts, parse_facts};
pub use summarize::CommunitySummary;
pub use transport::{
    ChatRequest, ChatResponse, LlmTransport, Message, MockCall, MockTransport, RawHttpTransport,
};

/// 默认模型名（Python `_DEFAULT_MODEL`）。
pub const DEFAULT_MODEL: &str = "deepseek-v4-flash";
/// 默认 base url（Python `_DEFAULT_BASE_URL`）。
pub const DEFAULT_BASE_URL: &str = "https://api.deepseek.com";
/// 默认 client 超时（Python `_DEFAULT_TIMEOUT`）。
pub const DEFAULT_TIMEOUT_SECS: f64 = 30.0;
/// 写路径 `extract_facts` 超时（Python `extract_facts_llm(timeout=8.0)`）。
pub const WRITE_TIMEOUT_SECS: f64 = 8.0;
/// dream `summarize_community` 超时（Python `dream_pipeline.py:894`）。
pub const SUMMARY_TIMEOUT_SECS: f64 = 15.0;
/// dream fail-fast 阈值（Python `_llm_fail_fast_threshold = 3`）。
pub const FAIL_FAST_THRESHOLD: u32 = 3;

/// 底层 chat 能力（`DeepSeekClient` 实现；调用方按 error variant 区分行为）。
pub trait LlmClientCore {
    /// 发一次 `/chat/completions`，返回 `message.content`（空则取 `reasoning_content`，`strip` 后）。
    fn chat(
        &self,
        messages: &[Message],
        temperature: f32,
        max_tokens: u32,
        response_format: Option<&str>,
    ) -> Result<String, LlmError>;
}

/// DeepSeek（OpenAI 兼容）LLM 客户端（泛型于 transport）。
pub struct DeepSeekClient<T: LlmTransport> {
    transport: T,
    api_key: Option<String>,
    model: String,
    base_url: String,
    timeout_secs: f64,
}

impl<T: LlmTransport> fmt::Debug for DeepSeekClient<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeepSeekClient")
            .field("api_key", &self.api_key.as_ref().map(|_| "***"))
            .field("model", &self.model)
            .field("base_url", &self.base_url)
            .field("timeout_secs", &self.timeout_secs)
            .finish()
    }
}

impl<T: LlmTransport> DeepSeekClient<T> {
    /// 用给定 transport 与配置构造（缺 key 不报错，调用时返 `NoApiKey`）。
    pub fn new(transport: T, config: LlmConfig) -> Self {
        Self {
            transport,
            api_key: config.api_key,
            model: config.model,
            base_url: config.base_url,
            timeout_secs: config.timeout_secs,
        }
    }

    /// 是否配置了非空 api key。
    pub fn has_api_key(&self) -> bool {
        self.api_key.as_deref().is_some_and(|k| !k.is_empty())
    }

    /// 带显式超时（秒）的 chat：写路径 8s / summarize 15s。
    pub fn chat_with_timeout(
        &self,
        messages: &[Message],
        temperature: f32,
        max_tokens: u32,
        response_format: Option<&str>,
        timeout_secs: f64,
    ) -> Result<String, LlmError> {
        let Some(key) = self.api_key.as_deref().filter(|k| !k.is_empty()) else {
            return Err(LlmError::NoApiKey);
        };
        let req = ChatRequest {
            model: self.model.clone(),
            messages: messages.to_vec(),
            temperature,
            max_tokens,
            response_format: response_format.map(|s| s.to_string()),
        };
        let url = format!("{}/chat/completions", self.base_url.trim_end_matches('/'));
        let resp = self.transport.post_with_timeout(
            &url,
            key,
            &req,
            Duration::from_secs_f64(timeout_secs.max(0.0)),
        )?;
        if resp.status != 200 {
            return Err(LlmError::Http {
                status: resp.status,
            });
        }
        parse_chat_content(&resp.body)
    }
}

/// 解析 `/chat/completions` 响应体 → `message.content`（空则 `reasoning_content`，`strip`）。
fn parse_chat_content(body: &[u8]) -> Result<String, LlmError> {
    let value: serde_json::Value =
        serde_json::from_slice(body).map_err(|_| LlmError::InvalidJson)?;
    let message = value
        .get("choices")
        .and_then(|choices| choices.get(0))
        .and_then(|choice| choice.get("message"))
        .ok_or(LlmError::InvalidJson)?;
    let content = message
        .get("content")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let text = if content.is_empty() {
        message
            .get("reasoning_content")
            .and_then(|v| v.as_str())
            .unwrap_or("")
    } else {
        content
    };
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(LlmError::EmptyResponse);
    }
    Ok(trimmed.to_string())
}

impl<T: LlmTransport> LlmClientCore for DeepSeekClient<T> {
    fn chat(
        &self,
        messages: &[Message],
        temperature: f32,
        max_tokens: u32,
        response_format: Option<&str>,
    ) -> Result<String, LlmError> {
        self.chat_with_timeout(
            messages,
            temperature,
            max_tokens,
            response_format,
            self.timeout_secs,
        )
    }
}

/// 连续失败短路门（dream 侧「3 次后跳过 LLM 走模板」的状态机 helper，P5）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailFastGate {
    threshold: u32,
    consecutive: u32,
}

impl FailFastGate {
    /// 用给定阈值构造（默认 3）。
    pub fn new(threshold: u32) -> Self {
        Self {
            threshold,
            consecutive: 0,
        }
    }

    /// 记录一次失败（连续失败 +1）。
    pub fn record_failure(&mut self) {
        self.consecutive = self.consecutive.saturating_add(1);
    }

    /// 记录一次成功（连续失败清零）。
    pub fn record_success(&mut self) {
        self.consecutive = 0;
    }

    /// 是否已达阈值（短路 LLM、全部走模板）。
    pub fn is_open(&self) -> bool {
        self.consecutive >= self.threshold
    }

    /// 当前连续失败次数。
    pub fn consecutive(&self) -> u32 {
        self.consecutive
    }

    /// 阈值。
    pub fn threshold(&self) -> u32 {
        self.threshold
    }
}

impl Default for FailFastGate {
    fn default() -> Self {
        Self::new(FAIL_FAST_THRESHOLD)
    }
}
