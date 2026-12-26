//! 后端占位：`CliBackend` trait + `EchoBackend`（返回固定 JSON，满足渲染路径）。

use serde_json::{Value, json};

use crate::dispatch::CliRequest;

/// 执行一次 CLI 请求并返回响应 JSON（真实 HTTP 传输留接线，本层只透传）。
pub trait CliBackend {
    fn call(&self, req: &CliRequest) -> Value;
}

/// 占位后端：按 method/path 返回固定 JSON（不接真实管线/HTTP）。
#[derive(Debug, Clone, Default)]
pub struct EchoBackend;

impl EchoBackend {
    pub fn new() -> Self {
        EchoBackend
    }
}

impl CliBackend for EchoBackend {
    fn call(&self, req: &CliRequest) -> Value {
        match req.method {
            crate::dispatch::Method::Get => match req.path.split('?').next().unwrap_or("") {
                "/health" => json!({"status": "ok", "stats": {}}),
                _ => json!({}),
            },
            crate::dispatch::Method::Post => json!({}),
        }
    }
}
