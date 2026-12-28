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
    /// 查询串参数（已解码；不含 `?` 前缀；`Router` 匹配仍只看 `path`）。
    pub query: BTreeMap<String, String>,
}

impl HttpRequest {
    pub fn new(method: &str, path: &str) -> Self {
        Self {
            method: method.to_string(),
            path: path.to_string(),
            headers: BTreeMap::new(),
            body: Vec::new(),
            client_ip: "127.0.0.1".to_string(),
            query: BTreeMap::new(),
        }
    }

    /// 设置一个 query 参数（builder；测试直接构造带 query 的请求用）。
    pub fn with_query(mut self, key: &str, value: impl Into<String>) -> Self {
        self.query.insert(key.to_string(), value.into());
        self
    }

    /// 查询 query 参数（不存在 → `None`）。
    pub fn query_param(&self, key: &str) -> Option<&str> {
        self.query.get(key).map(String::as_str)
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
