//! JSON-RPC 2.0 纯函数调度层（零 socket、零 async、零 IO）。
//!
//! 入口 `handle_json`：解析请求 → 校验 → 通知（无 `id`）不产生响应 →
//! 按 `method` 派发 `initialize` / `tools/list` / `tools/call`。
//! 错误码对齐 JSON-RPC 2.0 标准（-32700/-32600/-32601/-32602/-32603）。

use serde_json::{Map, Value, json};

use crate::McpServer;
use crate::tools::{ParamType, ToolSpec};

/// JSON-RPC 2.0 请求。
#[derive(Debug, Clone)]
pub struct RpcRequest {
    pub jsonrpc: String,
    pub id: Option<Value>,
    pub method: String,
    pub params: Option<Value>,
}

/// JSON-RPC 2.0 错误。
#[derive(Debug, Clone, PartialEq)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
}

impl RpcError {
    pub const PARSE_ERROR: i64 = -32700;
    pub const INVALID_REQUEST: i64 = -32600;
    pub const METHOD_NOT_FOUND: i64 = -32601;
    pub const INVALID_PARAMS: i64 = -32602;
    pub const INTERNAL_ERROR: i64 = -32603;

    fn new(code: i64, message: impl Into<String>) -> Self {
        RpcError {
            code,
            message: message.into(),
        }
    }
}

/// JSON-RPC 2.0 响应（`result`/`error` 二选一，序列化时跳过 `None`）。
#[derive(Debug, Clone, PartialEq)]
pub struct RpcResponse {
    pub jsonrpc: String,
    pub id: Option<Value>,
    pub result: Option<Value>,
    pub error: Option<RpcError>,
}

impl RpcResponse {
    fn result(id: Option<Value>, value: Value) -> Self {
        RpcResponse {
            jsonrpc: "2.0".to_string(),
            id,
            result: Some(value),
            error: None,
        }
    }

    fn error(id: Option<Value>, error: RpcError) -> Self {
        RpcResponse {
            jsonrpc: "2.0".to_string(),
            id,
            result: None,
            error: Some(error),
        }
    }

    /// 转 `serde_json::Value`（手动构建，避免依赖 `serde` derive）。
    pub fn to_value(&self) -> Value {
        let mut obj = Map::new();
        obj.insert("jsonrpc".to_string(), json!(self.jsonrpc));
        if let Some(id) = &self.id {
            obj.insert("id".to_string(), id.clone());
        }
        if let Some(result) = &self.result {
            obj.insert("result".to_string(), result.clone());
        }
        if let Some(error) = &self.error {
            obj.insert(
                "error".to_string(),
                json!({ "code": error.code, "message": error.message }),
            );
        }
        Value::Object(obj)
    }

    /// 序列化为 JSON 字符串。
    pub fn to_json_string(&self) -> String {
        serde_json::to_string(&self.to_value()).expect("Value 序列化不会失败")
    }
}

/// 入口：解析 JSON 请求体，返回序列化后的响应；通知（无 `id`）返回 `None`。
///
/// - 非法 JSON → `-32700`（`id` 取 `null`）。
/// - 缺 `method`/`jsonrpc` → `-32600`。
/// - 通知（无 `id`）→ `None`（不产生响应，不 panic）。
pub fn handle_json(input: &str, server: &McpServer) -> Option<String> {
    let value: Value = match serde_json::from_str(input) {
        Ok(v) => v,
        Err(_) => {
            let resp =
                RpcResponse::error(None, RpcError::new(RpcError::PARSE_ERROR, "Parse error"));
            return Some(resp.to_json_string());
        }
    };

    let obj = value.as_object();
    let id = obj.and_then(|o| o.get("id")).cloned();
    let method = obj.and_then(|o| o.get("method")).and_then(|m| m.as_str());
    let jsonrpc = obj.and_then(|o| o.get("jsonrpc")).and_then(|m| m.as_str());
    let params = obj.and_then(|o| o.get("params")).cloned();

    // 缺 method / jsonrpc → Invalid Request。
    if method.is_none() || jsonrpc.is_none() {
        let resp = RpcResponse::error(
            id,
            RpcError::new(RpcError::INVALID_REQUEST, "Invalid Request"),
        );
        return Some(resp.to_json_string());
    }

    // 通知（无 id）→ 不产生响应。
    id.as_ref()?;

    let req = RpcRequest {
        jsonrpc: jsonrpc.unwrap_or("").to_string(),
        id,
        method: method.unwrap_or("").to_string(),
        params,
    };
    let resp = handle(req, server);
    Some(resp.to_json_string())
}

/// 纯函数调度：按 `method` 派发（通知已在 `handle_json` 前置过滤）。
pub fn handle(req: RpcRequest, server: &McpServer) -> RpcResponse {
    match req.method.as_str() {
        "initialize" => {
            let result = initialize(&req, server);
            RpcResponse::result(req.id, result)
        }
        "tools/list" => RpcResponse::result(req.id, list_tools(server)),
        "tools/call" => match call_tool(server, &req.params) {
            Ok(v) => RpcResponse::result(req.id, v),
            Err(e) => RpcResponse::error(req.id, e),
        },
        _ => RpcResponse::error(
            req.id,
            RpcError::new(RpcError::METHOD_NOT_FOUND, "Method not found"),
        ),
    }
}

/// `initialize`：回显客户端 `protocolVersion`（若提供），否则固定 `"2025-06-18"`。
fn initialize(req: &RpcRequest, server: &McpServer) -> Value {
    let protocol_version = req
        .params
        .as_ref()
        .and_then(|p| p.get("protocolVersion"))
        .and_then(|v| v.as_str())
        .unwrap_or("2025-06-18")
        .to_string();
    json!({
        "protocolVersion": protocol_version,
        "capabilities": {},
        "serverInfo": { "name": server.name, "version": server.version },
    })
}

/// `tools/list`：返回 `{"tools":[{name,description,inputSchema}...]}`。
fn list_tools(server: &McpServer) -> Value {
    let tools: Vec<Value> = server.tools.iter().map(|t| t.to_list_entry()).collect();
    json!({ "tools": tools })
}

/// `tools/call`：`params = {"name", "arguments"}`；结果包装为 MCP `content`。
fn call_tool(server: &McpServer, params: &Option<Value>) -> Result<Value, RpcError> {
    let obj = params.as_ref().and_then(|p| p.as_object());
    let name = obj.and_then(|o| o.get("name")).and_then(|v| v.as_str());
    let arguments = obj
        .and_then(|o| o.get("arguments"))
        .cloned()
        .unwrap_or(Value::Object(Map::new()));

    let name = name
        .ok_or_else(|| {
            RpcError::new(
                RpcError::INVALID_PARAMS,
                "Invalid params: missing tool name",
            )
        })?
        .to_string();

    let tool = match server.tools.iter().find(|t| t.name == name) {
        Some(t) => t,
        None => {
            return Err(RpcError::new(
                RpcError::INVALID_PARAMS,
                format!("Unknown tool: {name}"),
            ));
        }
    };

    validate_args(tool, &arguments)?;

    let text = server.backend.call(&name, &arguments);
    Ok(json!({
        "content": [{ "type": "text", "text": text }],
    }))
}

/// 参数校验：缺 required → `-32602`；类型不符 → `-32602`。
fn validate_args(tool: &ToolSpec, args: &Value) -> Result<(), RpcError> {
    let obj = match args.as_object() {
        Some(o) => o,
        None => {
            return Err(RpcError::new(
                RpcError::INVALID_PARAMS,
                "Invalid params: arguments must be an object",
            ));
        }
    };
    for p in &tool.params {
        if p.default.is_none() && !obj.contains_key(p.name) {
            return Err(RpcError::new(
                RpcError::INVALID_PARAMS,
                format!("Missing required parameter: {}", p.name),
            ));
        }
        if let Some(v) = obj.get(p.name)
            && !type_matches(p.ty, v)
        {
            return Err(RpcError::new(
                RpcError::INVALID_PARAMS,
                format!("Invalid type for parameter: {}", p.name),
            ));
        }
    }
    Ok(())
}

fn type_matches(t: ParamType, v: &Value) -> bool {
    match t {
        ParamType::Str => v.is_string(),
        ParamType::Int => v.is_i64() || v.is_u64(),
        ParamType::Bool => v.is_boolean(),
        ParamType::Num => v.is_number(),
        ParamType::Object => v.is_object(),
        ParamType::Null => v.is_null(),
    }
}
