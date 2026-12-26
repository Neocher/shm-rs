//! MCP v1+v2 golden 驱动测试 + 协议层 TDD 断言（hermetic，无网络/端口）。

use serde_json::{Value, json};
use shm_mcp::{McpConfig, McpServer, describe_http_call, handle_json};

fn load_golden(name: &str) -> Value {
    let path = format!("{}/../../golden/{name}", env!("CARGO_MANIFEST_DIR"));
    let s = std::fs::read_to_string(&path).expect("golden 文件存在");
    serde_json::from_str(&s).expect("golden 是合法 JSON")
}

fn server_v1() -> McpServer {
    McpServer::v1(McpConfig::default())
}

fn server_v2() -> McpServer {
    McpServer::v2(McpConfig::default())
}

fn server_local() -> McpServer {
    McpServer::local(McpConfig::default())
}

/// 构造带 `id:1` 的请求并直调 `handle_json`，返回解析后的响应对象。
fn call(server: &McpServer, method: &str, params: Option<Value>) -> Value {
    let params = match params {
        Some(p) => format!(",\"params\":{}", serde_json::to_string(&p).unwrap()),
        None => String::new(),
    };
    let req = format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{method}"{params}}}"#);
    let out = handle_json(&req, server).expect("非通知请求应产生响应");
    serde_json::from_str(&out).expect("响应是合法 JSON")
}

fn call_tool(server: &McpServer, name: &str, args: Value) -> Value {
    call(
        server,
        "tools/call",
        Some(json!({"name": name, "arguments": args})),
    )
}

fn golden_param_names(tool: &Value) -> Vec<String> {
    tool["parameters"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p.as_str().unwrap().to_string())
        .collect()
}

fn tool_param_names(tools: &[shm_mcp::tools::ToolSpec], name: &str) -> Vec<String> {
    tools
        .iter()
        .find(|t| t.name == name)
        .unwrap()
        .params
        .iter()
        .map(|p| p.name.to_string())
        .collect()
}

// ---------- A. golden 驱动 ----------

#[test]
fn v1_tool_names_match_golden() {
    let g = load_golden("mcp_v1.json");
    let s = server_v1();
    let got: Vec<String> = s.tools.iter().map(|t| t.name.to_string()).collect();
    let exp: Vec<String> = g
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(got, exp);
}

#[test]
fn v1_params_and_returns_match_golden() {
    let g = load_golden("mcp_v1.json");
    let s = server_v1();
    for tool in g.as_array().unwrap() {
        let name = tool["name"].as_str().unwrap();
        assert_eq!(tool["returns"].as_str().unwrap(), "str");
        let exp = golden_param_names(tool);
        let got = tool_param_names(&s.tools, name);
        assert_eq!(got, exp, "参数顺序/集合不一致: {name}");
    }
}

#[test]
fn v2_tool_names_match_golden() {
    let g = load_golden("mcp_v2.json");
    let s = server_v2();
    let got: Vec<String> = s.tools.iter().map(|t| t.name.to_string()).collect();
    let exp: Vec<String> = g
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(got, exp);
}

#[test]
fn v2_params_and_returns_match_golden() {
    let g = load_golden("mcp_v2.json");
    let s = server_v2();
    for tool in g.as_array().unwrap() {
        let name = tool["name"].as_str().unwrap();
        assert_eq!(tool["returns"].as_str().unwrap(), "str");
        let exp = golden_param_names(tool);
        let got = tool_param_names(&s.tools, name);
        assert_eq!(got, exp, "参数顺序/集合不一致: {name}");
    }
}

// ---------- B. serverInfo + tools/list ----------

#[test]
fn initialize_server_info_names() {
    let cases = [
        (server_v1(), "SHM MCP Gateway"),
        (server_v2(), "shm-mcp-v2"),
        (server_local(), "shm-memory"),
    ];
    for (s, name) in cases {
        let r = call(&s, "initialize", None);
        assert_eq!(r["result"]["serverInfo"]["name"], name);
        assert_eq!(r["result"]["serverInfo"]["version"], "0.1.0");
    }
}

#[test]
fn tools_list_counts_and_required() {
    let v1 = call(&server_v1(), "tools/list", None);
    assert_eq!(v1["result"]["tools"].as_array().unwrap().len(), 4);
    let v2 = call(&server_v2(), "tools/list", None);
    assert_eq!(v2["result"]["tools"].as_array().unwrap().len(), 6);
    let lo = call(&server_local(), "tools/list", None);
    assert_eq!(lo["result"]["tools"].as_array().unwrap().len(), 4);

    // 每条含 name/description/inputSchema；v2 shm_add_memory required == ["content"]。
    let add = v2["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "shm_add_memory")
        .unwrap();
    assert!(add["description"].is_string());
    assert_eq!(
        add["inputSchema"]["required"].as_array().unwrap(),
        &[json!("content")]
    );
}

// ---------- C. 协议层 ----------

#[test]
fn call_tool_valid_wraps_text() {
    let s = server_v2();
    let r = call_tool(&s, "shm_add_memory", json!({"content": "hi"}));
    assert_eq!(r["result"]["content"][0]["type"], "text");
    assert!(r["result"]["content"][0]["text"].is_string());
}

#[test]
fn call_tool_missing_required_returns_invalid_params() {
    let s = server_v2();
    let r = call_tool(&s, "shm_add_memory", json!({}));
    assert_eq!(r["error"]["code"], -32602);
}

#[test]
fn call_tool_unknown_tool_returns_invalid_params() {
    let s = server_v2();
    let r = call_tool(&s, "no_such_tool", json!({}));
    assert_eq!(r["error"]["code"], -32602);
    assert!(
        r["error"]["message"]
            .as_str()
            .unwrap()
            .contains("no_such_tool")
    );
}

#[test]
fn unknown_method_returns_method_not_found() {
    let s = server_v1();
    let r = call(&s, "tools/nonexistent", None);
    assert_eq!(r["error"]["code"], -32601);
}

#[test]
fn invalid_json_returns_parse_error() {
    let s = server_v1();
    let out = handle_json("{not json", &s).unwrap();
    let r: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(r["error"]["code"], -32700);
}

#[test]
fn missing_method_or_jsonrpc_returns_invalid_request() {
    let s = server_v1();
    let r1: Value =
        serde_json::from_str(&handle_json(r#"{"jsonrpc":"2.0","id":1}"#, &s).unwrap()).unwrap();
    assert_eq!(r1["error"]["code"], -32600);
    let r2: Value =
        serde_json::from_str(&handle_json(r#"{"id":1,"method":"initialize"}"#, &s).unwrap())
            .unwrap();
    assert_eq!(r2["error"]["code"], -32600);
}

#[test]
fn notification_without_id_produces_no_response() {
    let s = server_v1();
    assert!(
        handle_json(
            r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
            &s
        )
        .is_none()
    );
    assert!(
        handle_json(
            r#"{"jsonrpc":"2.0","method":"notifications/cancelled"}"#,
            &s
        )
        .is_none()
    );
}

// ---------- D. 三套工具集默认值 ----------

#[test]
fn v2_search_memory_defaults() {
    let v2 = call(&server_v2(), "tools/list", None);
    let t = v2["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "shm_search_memory")
        .unwrap();
    let props = &t["inputSchema"]["properties"];
    assert_eq!(props["top_k"]["default"], 10);
    assert_eq!(props["include_shared"]["default"], true);
    assert_eq!(props["session_ts"]["default"], Value::Null);
}

#[test]
fn v2_add_memory_defaults() {
    let v2 = call(&server_v2(), "tools/list", None);
    let t = v2["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "shm_add_memory")
        .unwrap();
    let props = &t["inputSchema"]["properties"];
    assert_eq!(props["source"]["default"], "mcp-client");
    assert_eq!(props["namespace"]["default"], "");
    assert_eq!(props["visibility"]["default"], "private");
}

#[test]
fn local_write_defaults() {
    let lo = call(&server_local(), "tools/list", None);
    let t = lo["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "shm_write")
        .unwrap();
    let props = &t["inputSchema"]["properties"];
    assert_eq!(props["source"]["default"], "user");
    assert_eq!(props["metadata"]["default"], Value::Null);
    assert_eq!(props["force_promote"]["default"], false);
}

// ---------- E. SHM_BASE_URL + 描述符 ----------

#[test]
fn mcp_config_from_env() {
    let empty = McpConfig::from_env(&|_| None);
    assert_eq!(empty.shm_base_url, "http://127.0.0.1:8000");
    let injected =
        McpConfig::from_env(&|k| (k == "SHM_BASE_URL").then(|| "http://x:9000".to_string()));
    assert_eq!(injected.shm_base_url, "http://x:9000");
}

#[test]
fn describe_http_call_paths() {
    let w = describe_http_call("shm_write", &json!({"content": "hi"}));
    assert_eq!(w.method, "POST");
    assert_eq!(w.path, "/memories/episodes");
    assert!(w.payload["content"].is_string());

    let s = describe_http_call("shm_stats", &json!({}));
    assert_eq!((s.method.as_str(), s.path.as_str()), ("GET", "/health"));

    let d = describe_http_call("shm_dream", &json!({}));
    assert_eq!(
        (d.method.as_str(), d.path.as_str()),
        ("POST", "/memories/dream/trigger")
    );

    let r = describe_http_call("shm_retrieve", &json!({"query": "x", "top_k": 100}));
    assert_eq!(
        (r.method.as_str(), r.path.as_str()),
        ("POST", "/memories/retrieve")
    );
    assert_eq!(r.payload["top_k"], 50);
}

// ---------- F. 确定性 ----------

#[test]
fn handle_deterministic() {
    let s = server_v2();
    let req = r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#;
    let a = handle_json(req, &s).unwrap();
    let b = handle_json(req, &s).unwrap();
    assert_eq!(a, b);
}

// ---------- 孔明额外要求 ----------

#[test]
fn initialize_echoes_protocol_version() {
    let s = server_v1();
    let r = call(
        &s,
        "initialize",
        Some(json!({"protocolVersion": "2024-11-05"})),
    );
    assert_eq!(r["result"]["protocolVersion"], "2024-11-05");
}

#[test]
fn initialize_default_protocol_version() {
    let s = server_v1();
    let r = call(&s, "initialize", None);
    assert_eq!(r["result"]["protocolVersion"], "2025-06-18");
}

// ---------- drift-08 内容层 documented-only ----------

#[test]
fn echo_v1_v2_same_placeholder() {
    // drift-08：v1/v2 返回 JSON 键不一致的「内容层」未实现（documented-only）。
    // 真调 ToolBackend::call 锁现状：EchoBackend v1/v2 返回同一占位 `[{tool}] {args}`。
    use shm_mcp::{EchoBackend, ToolBackend};
    let args = json!({"query": "q"});
    let v1 = EchoBackend::v1().call("pipeline_retrieve", &args);
    let v2 = EchoBackend::v2().call("pipeline_retrieve", &args);
    assert_eq!(v1, v2, "v1/v2 内容层未区分（documented-only）");
    assert_eq!(v1, "[pipeline_retrieve] {\"query\":\"q\"}");
}
