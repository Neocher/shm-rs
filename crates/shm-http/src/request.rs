//! 纯函数 HTTP 请求表示（不绑 socket、无异步运行时）。

use std::collections::BTreeMap;

/// 入站请求（hermetic 测试直接构造，不起 server）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    /// 键小写归一（header 名大小写不敏感）。
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
    pub client_ip: String,
}

impl HttpRequest {
    pub fn new(method: &str, path: &str) -> Self {
        Self {
            method: method.to_string(),
            path: path.to_string(),
            headers: BTreeMap::new(),
            body: Vec::new(),
            client_ip: "127.0.0.1".to_string(),
        }
    }

    /// 设置 header（键归一为小写）。
    pub fn header(mut self, name: &str, value: impl Into<String>) -> Self {
        self.headers.insert(name.to_ascii_lowercase(), value.into());
        self
    }

    /// 设置 JSON 字符串 body。
    pub fn json(mut self, body: &str) -> Self {
        self.body = body.as_bytes().to_vec();
        self
    }

    /// 大小写不敏感 header 查询。
    pub fn get_header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(|s| s.as_str())
    }
}
