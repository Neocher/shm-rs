//! M0 契约 golden 冻结测试骨架。
//!
//! 从 `golden/*.json` 读取冻结契约数据，做覆盖与结构断言（不对 Rust 实现做契约
//! 匹配——那属 M7 接口层落地后的 diff）。作用：让「契约条目是否覆盖核心端点与
//! /health 键」成为 `./verify.sh all`（cargo test）可执行、可绿的一条检查。
//!
//! 定位：`verify.sh all` 的 `cargo test` 只跑 workspace 成员 `crates/shm-core`，
//! 仓根 `tests/` 不被发现；故本骨架放在 crate 内 `tests/`，经 cargo 自动发现。
//! golden 数据在仓根，用 `CARGO_MANIFEST_DIR/../../golden` 定位。

// Verus trust gate 会 `cargo verus verify --test golden_contract` 本测试目标；
// verus_builtin 必须被 import（即便本文件无 verus! 证明代码）。普通 cargo test
// 下该 prelude 未使用，故 allow。
use serde_json::Value;
use std::fs;
use std::path::PathBuf;
#[allow(unused_imports)]
use vstd::prelude::*;

fn golden_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("golden")
}

fn load(name: &str) -> Value {
    let path = golden_dir().join(name);
    let text = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read golden/{name}: {e}"));
    serde_json::from_str::<Value>(&text).unwrap_or_else(|e| panic!("parse golden/{name}: {e}"))
}

fn as_array(v: Value, name: &str) -> Vec<Value> {
    match v {
        Value::Array(arr) => arr,
        _ => panic!("golden/{name} 顶层非数组"),
    }
}

/// (method, path) 组成的核心端点集合（SDD 3.1）。
const CORE_ENDPOINTS: &[(&str, &str)] = &[
    ("POST", "/memories/episodes"),
    ("POST", "/memories/retrieve"),
    ("POST", "/search/vector"),
    ("GET", "/health"),
    ("POST", "/memories/sensory"),
    ("POST", "/memories/episodes/batch"),
    ("POST", "/episodes/{episode_id}/restore"),
    ("POST", "/memories/promote"),
    ("GET", "/memories/audit/{node_id}"),
    ("POST", "/query"),
    ("POST", "/memories/dream/trigger"),
    ("POST", "/dream/notify"),
    ("GET", "/communities"),
    ("GET", "/hyperedges"),
    ("GET", "/ontology/types"),
    ("GET", "/sessions/{session_id}/working-memory"),
    ("DELETE", "/memories/namespace/{namespace}"),
    ("GET", "/metrics"),
];

const HEALTH_REQUIRED: &[&str] = &[
    "status",
    "graph_connected",
    "faiss_loaded",
    "stats.vector_index_size",
    "stats.faiss_index_size",
    "stats.chain_verified",
    "stats.write_queue",
    "stats.circuit_breaker",
    "stats.memory.memory_status",
];

#[test]
fn golden_files_parse_and_nonempty() {
    for name in [
        "manifest.json",
        "schema.json",
        "http_routes.json",
        "http_contracts.json",
        "mcp_v1.json",
        "mcp_v2.json",
        "a2a.json",
        "acp.json",
        "cli.json",
        "sdk.json",
        "health.json",
        "drift.json",
    ] {
        let v = load(name);
        assert!(!v.is_null(), "golden/{name} 应为合法 JSON");
    }
}

#[test]
fn core_endpoints_covered() {
    let routes = as_array(load("http_routes.json"), "http_routes.json");
    let have: Vec<(String, String)> = routes
        .iter()
        .filter_map(|r| {
            let m = r.get("method")?.as_str()?.to_string();
            let p = r.get("path")?.as_str()?.to_string();
            Some((m, p))
        })
        .collect();
    for (method, path) in CORE_ENDPOINTS {
        assert!(
            have.iter().any(|(m, p)| m == method && p == path),
            "缺失核心端点 {method} {path}"
        );
    }
}

#[test]
fn error_contract_covered() {
    let contracts = as_array(load("http_contracts.json"), "http_contracts.json");
    let mut statuses: Vec<u64> = Vec::new();
    let mut bodies: Vec<String> = Vec::new();
    for c in contracts {
        if let Some(arr) = c.get("status_codes").and_then(Value::as_array) {
            for s in arr {
                if let Some(n) = s.as_u64() {
                    statuses.push(n);
                }
            }
        }
        if let Some(arr) = c.get("error_bodies").and_then(Value::as_array) {
            for b in arr {
                if let Some(s) = b.as_str() {
                    bodies.push(s.to_string());
                }
            }
        }
    }
    for need in [401, 429, 413, 400, 503, 422] {
        assert!(statuses.contains(&need), "错误状态码 {need} 无样本");
    }
    assert!(
        bodies.iter().any(|b| b.contains("error")),
        "错误体形状 {{\"error\"}} 无样本"
    );
    assert!(
        bodies.iter().any(|b| b.contains("detail")),
        "错误体形状 {{\"detail\"}} 无样本"
    );
}

#[test]
fn health_keys_covered() {
    let health = load("health.json");
    let keys: Vec<&str> = health
        .get("keys")
        .and_then(Value::as_array)
        .unwrap_or_else(|| panic!("health.json 缺 keys"))
        .iter()
        .filter_map(Value::as_str)
        .collect();
    for need in HEALTH_REQUIRED {
        assert!(keys.contains(need), "/health 缺失键 {need}");
    }
    let record_if = health
        .get("record_if_present")
        .and_then(Value::as_array)
        .unwrap_or_else(|| panic!("health.json 缺 record_if_present"));
    assert!(
        record_if
            .iter()
            .any(|k| k.as_str() == Some("community_metrics.*")),
        "community_metrics.* 未标 record-if-present"
    );
}

#[test]
fn surface_entry_counts() {
    let mcp_v1 = as_array(load("mcp_v1.json"), "mcp_v1.json");
    assert_eq!(mcp_v1.len(), 4, "mcp_v1 工具数应 == 4");

    let mcp_v2 = as_array(load("mcp_v2.json"), "mcp_v2.json");
    assert_eq!(mcp_v2.len(), 6, "mcp_v2 工具数应 == 6");

    let acp = as_array(load("acp.json"), "acp.json");
    let acp_names: Vec<&str> = acp
        .iter()
        .filter_map(|a| a.get("action").and_then(Value::as_str))
        .collect();
    for need in ["shm:write", "shm:retrieve", "shm:health"] {
        assert!(acp_names.contains(&need), "ACP 缺 action {need}");
    }

    let a2a = as_array(load("a2a.json"), "a2a.json");
    assert!(
        a2a.iter().any(|e| {
            e.get("path")
                .and_then(Value::as_str)
                .is_some_and(|p| p.starts_with("/memory/"))
        }),
        "A2A 缺 /memory/* 端点"
    );

    let cli = as_array(load("cli.json"), "cli.json");
    assert_eq!(cli.len(), 9, "cli 子命令数应 == 9");

    let sdk = as_array(load("sdk.json"), "sdk.json");
    let sdk_names: Vec<&str> = sdk
        .iter()
        .filter_map(|m| m.get("method").and_then(Value::as_str))
        .collect();
    for need in [
        "search_vector",
        "query_cypher",
        "add_episode",
        "add_sensory",
        "health",
        "stats",
        "trigger_dream",
        "rebuild_index",
    ] {
        assert!(sdk_names.contains(&need), "SDK 缺方法 {need}");
    }
}

#[test]
fn drift_frozen() {
    // 升级为强断言：防静默删/重命名/解冻/改 surface/清空 desc。
    let drift = as_array(load("drift.json"), "drift.json");

    // §4 #1：条目数恰为 10。
    assert_eq!(drift.len(), 10, "drift.json 条目数必须为 10");

    // §4 #2：ID 集合与顺序 drift-01..10。
    let ids: Vec<&str> = drift
        .iter()
        .map(|d| d["id"].as_str().unwrap_or_else(|| panic!("drift 缺 id")))
        .collect();
    let expected: Vec<String> = (1..=10).map(|i| format!("drift-{i:02}")).collect();
    let expected_refs: Vec<&str> = expected.iter().map(|s| s.as_str()).collect();
    assert_eq!(ids, expected_refs, "drift ID 集合/顺序被改");

    for d in &drift {
        let id = d["id"].as_str().unwrap_or("<no-id>");
        // §4 #3：frozen==true。
        assert_eq!(d["frozen"].as_bool(), Some(true), "drift 条目未冻结: {id}");
        // §4 #4：surface ∈ {sdk,cli,a2a,mcp_v1}。
        let surface = d["surface"]
            .as_str()
            .unwrap_or_else(|| panic!("drift 缺 surface: {id}"));
        assert!(
            ["sdk", "cli", "a2a", "mcp_v1"].contains(&surface),
            "{id} 未知 surface: {surface}"
        );
        // §4 #5：desc 非空。
        assert!(
            !d["desc"].as_str().unwrap_or("").is_empty(),
            "{id} desc 为空"
        );
    }
}

#[test]
fn drift_hyperedges_not_in_contracts() {
    // drift-03 documented-only：API /hyperedges 要 member_ids(min2)+type，
    // 不在 12 契约实现范围。可证伪：若有人把 /hyperedges 加进契约实现即红。
    let contracts = as_array(load("http_contracts.json"), "http_contracts.json");
    let paths: Vec<&str> = contracts
        .iter()
        .map(|c| c["path"].as_str().unwrap_or_else(|| panic!("契约缺 path")))
        .collect();
    assert!(
        !paths.contains(&"/hyperedges"),
        "12 契约里不应有 /hyperedges（drift-03 API 侧不在实现范围）"
    );
}

#[test]
fn drift_stats_not_in_contracts() {
    // drift-10 documented-only：API 无独立 /stats 端点。
    // 可证伪：若有人把 /stats 加进 12 契约实现即红。
    let contracts = as_array(load("http_contracts.json"), "http_contracts.json");
    let paths: Vec<&str> = contracts
        .iter()
        .map(|c| c["path"].as_str().unwrap_or_else(|| panic!("契约缺 path")))
        .collect();
    assert!(
        !paths.contains(&"/stats"),
        "12 契约里不应有 /stats（drift-10 API 侧不在实现范围）"
    );
}
