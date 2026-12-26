//! v1 gateway（`gateway/mcp_server.py`）4 工具，serverInfo.name = `SHM MCP Gateway`。

use super::{ParamType, ToolSpec, param};

/// v1 四工具：`shm_health` / `pipeline_dispatch(agent*,prompt*)` /
/// `pipeline_trio(prompt*)` / `pipeline_status`。
pub fn tools() -> Vec<ToolSpec> {
    vec![
        ToolSpec {
            name: "shm_health",
            description: "查看 SHM 系统健康状态。",
            params: vec![],
        },
        ToolSpec {
            name: "pipeline_dispatch",
            description: "按 agent 派发 pipeline。",
            params: vec![
                param("agent", ParamType::Str),
                param("prompt", ParamType::Str),
            ],
        },
        ToolSpec {
            name: "pipeline_trio",
            description: "三路 pipeline。",
            params: vec![param("prompt", ParamType::Str)],
        },
        ToolSpec {
            name: "pipeline_status",
            description: "查看 pipeline 状态。",
            params: vec![],
        },
    ]
}
