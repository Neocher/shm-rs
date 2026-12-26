//! SHM_BASE_URL 语义 + HTTP 调用描述符（仅描述，不发 IO）。

use serde_json::Value;

/// SHM HTTP 调用描述符：`method`/`path`/`payload`，纯描述不发真实 IO。
#[derive(Debug, Clone, PartialEq)]
pub struct HttpCall {
    pub method: String,
    pub path: String,
    pub payload: Value,
}

/// MCP 配置：SHM API 地址（默认 `http://127.0.0.1:8000`，对齐 `shm-memory-mcp.py:28`）。
#[derive(Debug, Clone, PartialEq)]
pub struct McpConfig {
    pub shm_base_url: String,
}

impl McpConfig {
    /// 从环境读取 `SHM_BASE_URL`；无 env（或空串）时回落默认值。
    pub fn from_env(env: &dyn Fn(&str) -> Option<String>) -> Self {
        let url = env("SHM_BASE_URL")
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "http://127.0.0.1:8000".to_string());
        McpConfig { shm_base_url: url }
    }
}

impl Default for McpConfig {
    fn default() -> Self {
        McpConfig {
            shm_base_url: "http://127.0.0.1:8000".to_string(),
        }
    }
}
