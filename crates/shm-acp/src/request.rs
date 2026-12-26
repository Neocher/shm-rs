//! ACP 纯函数请求表示（零 socket、零 async、零 IO）。

use serde_json::Value;

/// ACP 入站请求（hermetic 测试直接构造，不起 server）。
#[derive(Debug, Clone, PartialEq)]
pub struct AcpRequest {
    /// action 名（如 `shm:write`），由 `/action/<name>` 路径分发层提取。
    pub action: String,
    /// 已解析的 params 对象；`None` 表示请求体缺 `{"params"}` 包裹（P6）。
    pub params: Option<Value>,
}

impl AcpRequest {
    /// 由 `/action/<name>` 路径 + 原始 JSON 体构造：解析 `{"params": {...}}`。
    ///
    /// 无 `{"params"}` 包裹（或 JSON 非法）→ `params = None`。
    pub fn from_body(action: &str, body: &str) -> Self {
        let params = serde_json::from_str::<Value>(body)
            .ok()
            .and_then(|v| v.get("params").cloned());
        AcpRequest {
            action: action.to_string(),
            params,
        }
    }
}
