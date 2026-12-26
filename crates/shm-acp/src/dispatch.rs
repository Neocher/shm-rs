//! ACP `/action/<name>` 路径分发（纯函数）。

use serde_json::Value;

use crate::GatewayBackend;
use crate::handlers;
use crate::response::{AcpResponse, json_escape};

/// 3 action 集合 —— 与 golden/acp.json 一一对应，无缺无多。
pub const ACTIONS: [&str; 3] = ["shm:write", "shm:retrieve", "shm:health"];

/// 由 action 名分发到对应 handler；未知 action → 404（D7 规格性新增）。
pub fn dispatch(action: &str, params: &Value, gw: &dyn GatewayBackend) -> AcpResponse {
    match action {
        "shm:write" => handlers::write(params, gw),
        "shm:retrieve" => handlers::retrieve(params, gw),
        "shm:health" => handlers::health(params, gw),
        other => AcpResponse::json(
            404,
            format!(
                r#"{{"status":"error","message":"Unknown action: {}"}}"#,
                json_escape(other)
            ),
        ),
    }
}
