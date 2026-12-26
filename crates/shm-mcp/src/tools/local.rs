//! 本机（`/home/user/shm-memory-mcp.py`）4 工具 + SHM HTTP 调用描述符。
//!
//! 注：本机 4 工具「未冻结，后续补 golden 任务」（孔明 P5）；契约取自 Python 源码，
//! `returns` 全 `str`（内容为 JSON 对象串）。

use serde_json::{Value, json};

use super::{ParamType, ToolSpec, param, param_def};
use crate::config::HttpCall;

/// 本机四工具：`shm_write` / `shm_retrieve` / `shm_stats` / `shm_dream`。
pub fn tools() -> Vec<ToolSpec> {
    vec![
        ToolSpec {
            name: "shm_write",
            description: "写入一条记忆（content 必填）。",
            params: vec![
                param("content", ParamType::Str),
                param_def("source", ParamType::Str, json!("user")),
                param_def("metadata", ParamType::Null, Value::Null),
                param_def("force_promote", ParamType::Bool, json!(false)),
            ],
        },
        ToolSpec {
            name: "shm_retrieve",
            description: "检索记忆（query 必填）。",
            params: vec![
                param("query", ParamType::Str),
                param_def("top_k", ParamType::Int, json!(10)),
            ],
        },
        ToolSpec {
            name: "shm_stats",
            description: "获取系统统计。",
            params: vec![],
        },
        ToolSpec {
            name: "shm_dream",
            description: "触发 dream。",
            params: vec![],
        },
    ]
}

/// 工具执行描述符（仅描述，不发 IO）：对齐 `shm-memory-mcp.py` 的 `_api` 调用点。
/// `shm_retrieve` 的 `top_k` 在此 clamp 到 `1..=50`。
pub fn describe_http_call(tool: &str, args: &Value) -> HttpCall {
    match tool {
        "shm_write" => HttpCall {
            method: "POST".to_string(),
            path: "/memories/episodes".to_string(),
            payload: args.clone(),
        },
        "shm_stats" => HttpCall {
            method: "GET".to_string(),
            path: "/health".to_string(),
            payload: Value::Null,
        },
        "shm_dream" => HttpCall {
            method: "POST".to_string(),
            path: "/memories/dream/trigger".to_string(),
            payload: Value::Null,
        },
        "shm_retrieve" => {
            let mut payload = args.clone();
            if let Some(obj) = payload.as_object_mut()
                && let Some(tk) = obj.get("top_k").and_then(|v| v.as_i64())
            {
                obj.insert("top_k".to_string(), json!(tk.clamp(1, 50)));
            }
            HttpCall {
                method: "POST".to_string(),
                path: "/memories/retrieve".to_string(),
                payload,
            }
        }
        _ => HttpCall {
            method: "GET".to_string(),
            path: "/".to_string(),
            payload: Value::Null,
        },
    }
}
