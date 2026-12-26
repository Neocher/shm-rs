//! 工具执行后端（占位）。真实 HTTP 走此 trait，留 M7/M8 接线。

use serde_json::Value;

/// 工具执行后端：给定工具名与参数，返回 `str` 结果（占位只锁「str 类型」，不锁内容）。
pub trait ToolBackend {
    fn call(&self, tool: &str, args: &Value) -> String;
}

/// 回显后端（占位）：v1/v2 返回格式化文本，本机返回 JSON 对象串 `"{}"`。
pub struct EchoBackend {
    kind: BackendKind,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BackendKind {
    V1,
    V2,
    Local,
}

impl EchoBackend {
    pub fn v1() -> Self {
        EchoBackend {
            kind: BackendKind::V1,
        }
    }

    pub fn v2() -> Self {
        EchoBackend {
            kind: BackendKind::V2,
        }
    }

    pub fn local() -> Self {
        EchoBackend {
            kind: BackendKind::Local,
        }
    }
}

impl ToolBackend for EchoBackend {
    fn call(&self, tool: &str, args: &Value) -> String {
        match self.kind {
            BackendKind::Local => "{}".to_string(),
            BackendKind::V1 | BackendKind::V2 => format!("[{tool}] {args}"),
        }
    }
}
