//! 纯函数 HTTP 响应表示。

use std::collections::BTreeMap;

/// 出站响应（hermetic，不起 server）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: String,
}

impl HttpResponse {
    /// JSON 响应（`Content-Type: application/json`）。
    pub fn json(status: u16, body: impl Into<String>) -> Self {
        let mut headers = BTreeMap::new();
        headers.insert("content-type".to_string(), "application/json".to_string());
        Self {
            status,
            headers,
            body: body.into(),
        }
    }

    /// 非 JSON 响应（显式 `content-type`，body 原样；如 `/metrics` 的 `text/plain`）。
    pub fn text(status: u16, body: impl Into<String>, content_type: &str) -> Self {
        let mut headers = BTreeMap::new();
        headers.insert("content-type".to_string(), content_type.to_string());
        Self {
            status,
            headers,
            body: body.into(),
        }
    }

    /// 追加 header（如 `Retry-After`）。
    pub fn with_header(mut self, name: &str, value: impl Into<String>) -> Self {
        self.headers.insert(name.to_ascii_lowercase(), value.into());
        self
    }

    /// 序列化为字节（body 原样）。
    pub fn to_bytes(&self) -> Vec<u8> {
        self.body.as_bytes().to_vec()
    }
}

/// 最小 JSON 字符串转义（`"` `\` 与 C0 控制字符）；与 shm-engine `json_escape` 字节一致。
pub fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}
