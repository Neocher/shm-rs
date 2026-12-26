//! SHM-RS M7 MCP v1+v2 兼容层。
//!
//! 纯函数、零 socket、零 async、零 IO：JSON-RPC 2.0 调度层（`initialize`/`tools/list`/
//! `tools/call`/通知）+ 三套工具注册表（v1 gateway 4 / v2 6 / 本机 4）。
//! 工具执行走 `ToolBackend` trait 占位（`EchoBackend`），真实 stdio/HTTP 传输留 M7/M8 接线。

pub mod protocol;
pub mod tools;

mod backend;
mod config;

pub use backend::{EchoBackend, ToolBackend};
pub use config::{HttpCall, McpConfig};
pub use protocol::{RpcError, RpcRequest, RpcResponse, handle, handle_json};
pub use tools::local::describe_http_call;

use tools::{ToolSpec, local, v1, v2};

/// MCP 服务实例：工具注册表 + 后端 + 配置。
pub struct McpServer {
    pub name: String,
    pub version: String,
    pub tools: Vec<ToolSpec>,
    pub backend: Box<dyn ToolBackend>,
    pub config: McpConfig,
}

impl McpServer {
    /// 由调用方组装（测试可注入自定义 backend）。
    pub fn new(
        name: &str,
        tools: Vec<ToolSpec>,
        backend: Box<dyn ToolBackend>,
        config: McpConfig,
    ) -> Self {
        McpServer {
            name: name.to_string(),
            version: "0.1.0".to_string(),
            tools,
            backend,
            config,
        }
    }

    /// v1 gateway（`gateway/mcp_server.py`）：serverInfo.name = `SHM MCP Gateway`。
    pub fn v1(config: McpConfig) -> Self {
        Self::new(
            "SHM MCP Gateway",
            v1::tools(),
            Box::new(EchoBackend::v1()),
            config,
        )
    }

    /// v2（`shm/mcp_server_v2.py`）：serverInfo.name = `shm-mcp-v2`。
    pub fn v2(config: McpConfig) -> Self {
        Self::new(
            "shm-mcp-v2",
            v2::tools(),
            Box::new(EchoBackend::v2()),
            config,
        )
    }

    /// 本机（`/home/user/shm-memory-mcp.py`）：serverInfo.name = `shm-memory`。
    pub fn local(config: McpConfig) -> Self {
        Self::new(
            "shm-memory",
            local::tools(),
            Box::new(EchoBackend::local()),
            config,
        )
    }
}
