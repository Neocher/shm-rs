//! API key 解析与客户端配置。
//!
//! 优先级（对齐 Python `LLMClient`）：构造参数 > 环境变量（`DEEPSEEK_API_KEY` 等六名）>
//! `.env` 文件（`~/.hermes/.env`，逐行 `k=v`，`#` 注释跳过）。
//! **缺 key 不 panic**：`chat` 返 `Err(NoApiKey)`，`extract_facts` 返 `[]`，`summarize_community` 走模板。
//!
//! `LlmConfig` 的 `Debug` 手动实现，**绝不输出 api_key**。

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;

use crate::{DEFAULT_BASE_URL, DEFAULT_MODEL, DEFAULT_TIMEOUT_SECS};

/// Python `LLMClient._KEY_NAMES` 的六名（按优先顺序）。
pub const KEY_NAMES: [&str; 6] = [
    "DEEPSEEK_API_KEY",
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "KIMI_API_KEY",
    "OPENROUTER_API_KEY",
    "GEMINI_API_KEY",
];

/// 解析 `.env` 文件（逐行 `k=v`，`#` 注释与空行跳过，只收 `KEY_NAMES` 内的键）。
pub fn load_env_file(path: &Path) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let Ok(text) = std::fs::read_to_string(path) else {
        return out;
    };
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        if KEY_NAMES.contains(&k) {
            out.insert(k.to_string(), v.to_string());
        }
    }
    out
}

/// 按优先级解析 API key：构造参数 > 环境变量 > `.env` 文件。
///
/// `getenv` 注入以保持 hermetic（测试用 fake 闭包，不读真实进程环境）。
pub fn resolve_api_key(
    explicit: Option<String>,
    env_path: Option<&Path>,
    getenv: &dyn Fn(&str) -> Option<String>,
) -> Option<String> {
    if let Some(key) = explicit
        && !key.is_empty()
    {
        return Some(key);
    }
    for name in KEY_NAMES {
        if let Some(v) = getenv(name)
            && !v.is_empty()
        {
            return Some(v);
        }
    }
    if let Some(path) = env_path {
        let map = load_env_file(path);
        for name in KEY_NAMES {
            if let Some(v) = map.get(name)
                && !v.is_empty()
            {
                return Some(v.clone());
            }
        }
    }
    None
}

/// 客户端配置（`api_key` 的 `Debug` 已脱敏）。
#[derive(Clone)]
pub struct LlmConfig {
    pub api_key: Option<String>,
    pub model: String,
    pub base_url: String,
    pub timeout_secs: f64,
}

impl Default for LlmConfig {
    fn default() -> Self {
        Self {
            api_key: None,
            model: DEFAULT_MODEL.to_string(),
            base_url: DEFAULT_BASE_URL.to_string(),
            timeout_secs: DEFAULT_TIMEOUT_SECS,
        }
    }
}

impl LlmConfig {
    /// 用给定 key（`None` = 未配置）和其余默认值构造。
    pub fn new(api_key: Option<String>) -> Self {
        Self {
            api_key,
            ..Self::default()
        }
    }
}

impl fmt::Debug for LlmConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LlmConfig")
            .field("api_key", &self.api_key.as_ref().map(|_| "***"))
            .field("model", &self.model)
            .field("base_url", &self.base_url)
            .field("timeout_secs", &self.timeout_secs)
            .finish()
    }
}
