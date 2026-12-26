//! A2A 纯函数请求表示（零 socket、零 async、零 IO）。

use std::collections::BTreeMap;

/// A2A 入站请求（hermetic 测试直接构造，不起 server）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct A2aRequest {
    pub method: String,
    pub path: String,
    /// 键小写归一（header 名大小写不敏感）。
    pub headers: BTreeMap<String, String>,
    /// JSON 请求体（GET 路由为空串）。
    pub body: String,
}

impl A2aRequest {
    pub fn new(method: &str, path: &str) -> Self {
        Self {
            method: method.to_string(),
            path: path.to_string(),
            headers: BTreeMap::new(),
            body: String::new(),
        }
    }

    /// 设置 header（键归一为小写）。
    pub fn header(mut self, name: &str, value: impl Into<String>) -> Self {
        self.headers.insert(name.to_ascii_lowercase(), value.into());
        self
    }

    /// 设置 JSON 字符串 body。
    pub fn json(mut self, body: &str) -> Self {
        self.body = body.to_string();
        self
    }

    /// 大小写不敏感 header 查询。
    pub fn get_header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(|s| s.as_str())
    }
}
