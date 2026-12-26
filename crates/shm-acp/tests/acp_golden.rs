//! ACP golden 测试（hermetic：真读 golden/acp.json，不起 server/socket）。

use std::collections::BTreeSet;

use serde_json::Value;
use shm_acp::{ACTIONS, AcpRequest, EchoBackend, handle};

const ACP_GOLDEN: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../golden/acp.json"
));

// ── 12. golden action 集合 ───────────────────────────────────────────

#[test]
fn golden_actions_match() {
    let golden: Value = serde_json::from_str(ACP_GOLDEN).expect("golden/acp.json 可解析");
    let arr = golden.as_array().expect("golden 是数组");
    assert_eq!(arr.len(), 3, "golden 应恰 3 条 action");

    let mut golden_set = BTreeSet::new();
    for e in arr {
        let action = e["action"].as_str().unwrap();
        let method = e["method"].as_str().unwrap();
        let path = e["path"].as_str().unwrap();
        assert_eq!(method, "POST");
        assert_eq!(path, format!("/action/{action}"));
        golden_set.insert(action.to_string());
    }

    let code_set: BTreeSet<String> = ACTIONS.iter().map(|s| s.to_string()).collect();
    assert_eq!(
        golden_set, code_set,
        "golden 3 action == ACTIONS（无缺无多）"
    );
}

// ── 13-17. action 三分支（成功 / 缺参 / 异常；D5 恒 200） ─────────────

#[test]
fn write_missing_content() {
    let r = handle(
        AcpRequest::from_body("shm:write", r#"{"params":{}}"#),
        &EchoBackend::new(),
    );
    assert_eq!(r.status, 200, "D5: 缺参不返 422，HTTP 恒 200");
    assert_eq!(
        r.body,
        r#"{"status":"error","message":"Missing required param: content"}"#
    );
}

#[test]
fn write_success() {
    let r = handle(
        AcpRequest::from_body("shm:write", r#"{"params":{"content":"hi"}}"#),
        &EchoBackend::new(),
    );
    assert_eq!(r.status, 200);
    assert_eq!(
        r.body,
        r#"{"status":"ok","record_id":"rec-acp","buffer_usage":0.42}"#
    );
}

#[test]
fn retrieve_missing_query() {
    let r = handle(
        AcpRequest::from_body("shm:retrieve", r#"{"params":{}}"#),
        &EchoBackend::new(),
    );
    assert_eq!(r.status, 200);
    assert_eq!(
        r.body,
        r#"{"status":"error","message":"Missing required param: query"}"#
    );
}

#[test]
fn retrieve_success() {
    let r = handle(
        AcpRequest::from_body("shm:retrieve", r#"{"params":{"query":"hi"}}"#),
        &EchoBackend::new(),
    );
    assert_eq!(r.status, 200);
    assert_eq!(
        r.body,
        r#"{"status":"ok","query":"hi","results":[{"node_id":"n1","content":"hello","score":0.9,"retrieval_level":"semantic"}],"total_found":1,"latency_ms":9.99,"degraded":false}"#
    );
}

#[test]
fn health_success() {
    let r = handle(
        AcpRequest::from_body("shm:health", r#"{"params":{}}"#),
        &EchoBackend::new(),
    );
    assert_eq!(r.status, 200);
    assert_eq!(
        r.body,
        r#"{"status":"ok","health_status":"ok","graph_connected":true,"faiss_loaded":true,"dream_scheduler_running":true,"stats":{}}"#
    );
}

// ── 后端异常三分支（WRITE_FAILED / RETRIEVE_FAILED / HEALTH_FAILED） ──

#[test]
fn write_backend_failure() {
    let r = handle(
        AcpRequest::from_body("shm:write", r#"{"params":{"content":"hi"}}"#),
        &EchoBackend::new().fail("shm:write"),
    );
    assert_eq!(r.status, 200);
    assert_eq!(
        r.body,
        r#"{"status":"error","code":"WRITE_FAILED","message":"boom"}"#
    );
}

#[test]
fn retrieve_backend_failure() {
    let r = handle(
        AcpRequest::from_body("shm:retrieve", r#"{"params":{"query":"hi"}}"#),
        &EchoBackend::new().fail("shm:retrieve"),
    );
    assert_eq!(r.status, 200);
    assert_eq!(
        r.body,
        r#"{"status":"error","code":"RETRIEVE_FAILED","message":"boom"}"#
    );
}

#[test]
fn health_backend_failure() {
    let r = handle(
        AcpRequest::from_body("shm:health", r#"{"params":{}}"#),
        &EchoBackend::new().fail("shm:health"),
    );
    assert_eq!(r.status, 200);
    assert_eq!(
        r.body,
        r#"{"status":"error","code":"HEALTH_FAILED","message":"boom"}"#
    );
}

// ── 18. 未知 action（D7） ────────────────────────────────────────────

#[test]
fn unknown_action() {
    let r = handle(
        AcpRequest::from_body("shm:nope", r#"{"params":{}}"#),
        &EchoBackend::new(),
    );
    assert_eq!(r.status, 404);
    assert_eq!(
        r.body,
        r#"{"status":"error","message":"Unknown action: shm:nope"}"#
    );
}

// ── 19. 缺 {"params"} 包裹（P6） ────────────────────────────────────

#[test]
fn missing_params() {
    let r = handle(
        AcpRequest {
            action: "shm:write".to_string(),
            params: None,
        },
        &EchoBackend::new(),
    );
    assert_eq!(r.status, 400);
    assert_eq!(r.body, r#"{"status":"error","message":"Missing params"}"#);
}

// ── 20. 确定性 ───────────────────────────────────────────────────────

#[test]
fn determinism() {
    let a = AcpRequest::from_body("shm:retrieve", r#"{"params":{"query":"hi"}}"#);
    let b = AcpRequest::from_body("shm:retrieve", r#"{"params":{"query":"hi"}}"#);
    let r1 = handle(a, &EchoBackend::new());
    let r2 = handle(b, &EchoBackend::new());
    assert_eq!(r1, r2, "同 action 同 params → byte 级一致");
}
