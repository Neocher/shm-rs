//! v2（`shm/mcp_server_v2.py`）6 工具，serverInfo.name = `shm-mcp-v2`。

use serde_json::{Value, json};

use super::{ParamType, ToolSpec, param, param_def};

/// v2 六工具：`shm_add_memory` / `shm_search_memory` / `shm_get_stats` /
/// `shm_trigger_dream` / `shm_list_ontology` / `shm_audit_node`。
pub fn tools() -> Vec<ToolSpec> {
    vec![
        ToolSpec {
            name: "shm_add_memory",
            description: "写入一条记忆（content 必填）。",
            params: vec![
                param("content", ParamType::Str),
                param_def("source", ParamType::Str, json!("mcp-client")),
                param_def("namespace", ParamType::Str, json!("")),
                param_def("visibility", ParamType::Str, json!("private")),
            ],
        },
        ToolSpec {
            name: "shm_search_memory",
            description: "检索记忆（query 必填）。",
            params: vec![
                param("query", ParamType::Str),
                param_def("top_k", ParamType::Int, json!(10)),
                param_def("namespace", ParamType::Str, json!("")),
                param_def("include_shared", ParamType::Bool, json!(true)),
                param_def("session_ts", ParamType::Null, Value::Null),
            ],
        },
        ToolSpec {
            name: "shm_get_stats",
            description: "获取系统统计。",
            params: vec![],
        },
        ToolSpec {
            name: "shm_trigger_dream",
            description: "触发 dream。",
            params: vec![],
        },
        ToolSpec {
            name: "shm_list_ontology",
            description: "列出本体。",
            params: vec![],
        },
        ToolSpec {
            name: "shm_audit_node",
            description: "审计指定节点。",
            params: vec![param("node_id", ParamType::Str)],
        },
    ]
}
