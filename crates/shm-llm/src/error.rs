//! `LlmError`：LLM 客户端错误分类（调用方按 variant 区分「软降级 / 认证失败 / 硬错误」）。

use std::fmt;

/// LLM 客户端错误。
///
/// - `NoApiKey`：构造 / env / `.env` 均无 key（**不 panic**，调用方按空结果处理）。
/// - `Http { status }`：非 2xx（401/403 单次即返不重试）。
/// - `Timeout { secs }`：外层 deadline 超时（写路径映射为 `[]`，dream 计 fail-fast）。
/// - `Transport(String)`：连接拒绝 / IO 错误 / 不支持的协议（信息截断 ≤200 防泄）。
/// - `InvalidJson`：响应体非 JSON 或形状不符。
/// - `EmptyResponse`：200 但 `content` 与 `reasoning_content` 均空。
#[derive(Debug, Clone, PartialEq)]
pub enum LlmError {
    NoApiKey,
    Http { status: u16 },
    Timeout { secs: f64 },
    Transport(String),
    InvalidJson,
    EmptyResponse,
}

impl fmt::Display for LlmError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LlmError::NoApiKey => write!(f, "no LLM API key configured"),
            LlmError::Http { status } => write!(f, "LLM API returned HTTP {status}"),
            LlmError::Timeout { secs } => write!(f, "LLM request timed out after {secs}s"),
            LlmError::Transport(why) => write!(f, "LLM transport error: {why}"),
            LlmError::InvalidJson => write!(f, "LLM response is not valid JSON"),
            LlmError::EmptyResponse => write!(f, "LLM response content is empty"),
        }
    }
}

impl std::error::Error for LlmError {}
