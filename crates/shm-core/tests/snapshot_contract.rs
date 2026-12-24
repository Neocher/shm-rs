//! M0 数据快照契约测试骨架（TASK-20261224-02）。
//!
//! 从 `snapshots/*.json` 读取快照，做纯数据字段断言（不调 python3 / blake3 /
//! overgraph → cargo test 内 hermetic）。深度对拍现有 data/ 由
//! `scripts/verify_snapshot.py --live` 承担，不进 cargo test。
//!
//! 定位：复用 01 的落点 `crates/shm-core/tests/`（verify.sh all 的 cargo test 只
//! 发现 workspace 成员内测试）。复用 01 已加的 serde_json dev-dep（零新依赖）。
//! 顶部 `use vstd::prelude::*;` 是为通过 Verus trust gate（对 test target 跑 Verus）。

use serde_json::Value;
use std::fs;
use std::path::PathBuf;

#[allow(unused_imports)]
use vstd::prelude::*;

fn snapshots_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("snapshots")
}

fn load(name: &str) -> Value {
    let path = snapshots_dir().join(name);
    let text = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read snapshots/{name}: {e}"));
    serde_json::from_str::<Value>(&text).unwrap_or_else(|e| panic!("parse snapshots/{name}: {e}"))
}

fn as_array(v: Value, name: &str) -> Vec<Value> {
    match v {
        Value::Array(arr) => arr,
        _ => panic!("snapshots/{name} 顶层非数组"),
    }
}

/// SDD 2.1 节点 label 全集（13 类）。
const SDD_NODE_LABELS: &[&str] = &[
    "EpisodeNode",
    "HyperedgeNode",
    "SessionNode",
    "VisualNode",
    "PropertyVerNode",
    "CommunityNode",
    "SystemNode",
    "ConflictNode",
    "EntityNode",
    "AtomicFactNode",
    "OntologyType",
    "OntologyEntity",
    "Conceptual",
];

fn is_hex64(s: &str) -> bool {
    s.len() == 64 && s.chars().all(|c| c.is_ascii_hexdigit())
}

#[test]
fn snapshot_files_parse_and_nonempty() {
    for name in [
        "manifest.json",
        "schema.json",
        "label_counts.json",
        "audit_chain_summary.json",
        "community_index_summary.json",
        "vector_topk.json",
        "sample_fixtures.json",
    ] {
        let v = load(name);
        assert!(!v.is_null(), "snapshots/{name} 应为合法 JSON");
    }
}

#[test]
fn label_counts_cover_13_node_labels_and_sum_to_total() {
    let lc = load("label_counts.json");
    let nl = lc
        .get("node_labels")
        .and_then(Value::as_object)
        .unwrap_or_else(|| panic!("label_counts 缺 node_labels"));
    for label in SDD_NODE_LABELS {
        assert!(nl.contains_key(*label), "node_labels 缺 SDD label {label}");
    }
    let sum: i64 = nl
        .values()
        .map(|v| v.as_i64().unwrap_or_else(|| panic!("node_labels 值非 int")))
        .sum();
    let node_total = lc
        .get("node_total")
        .and_then(Value::as_i64)
        .unwrap_or_else(|| panic!("label_counts 缺 node_total"));
    assert_eq!(sum, node_total, "node_total != Σ node_labels");
    let edges = lc
        .get("edge_labels")
        .and_then(Value::as_object)
        .unwrap_or_else(|| panic!("label_counts 缺 edge_labels"));
    assert!(!edges.is_empty(), "edge_labels 为空");
}

#[test]
fn node_total_matches_manifest_runtime_ref() {
    let lc = load("label_counts.json");
    let manifest = load("manifest.json");
    let node_total = lc
        .get("node_total")
        .and_then(Value::as_i64)
        .unwrap_or_else(|| panic!("label_counts 缺 node_total"));
    let ref_count = manifest
        .get("runtime_ref")
        .and_then(|r| r.get("node_count"))
        .and_then(Value::as_i64)
        .unwrap_or_else(|| panic!("manifest.runtime_ref 缺 node_count"));
    assert_eq!(
        node_total, ref_count,
        "node_total != runtime_ref.node_count"
    );
}

#[test]
fn audit_chain_summary_valid() {
    let a = load("audit_chain_summary.json");
    let block_count = a
        .get("block_count")
        .and_then(Value::as_i64)
        .unwrap_or_else(|| panic!("audit_chain_summary 缺 block_count"));
    assert!(block_count > 0, "block_count <= 0");
    for k in ["first_hash", "last_hash"] {
        let h = a
            .get(k)
            .and_then(Value::as_str)
            .unwrap_or_else(|| panic!("audit_chain_summary 缺 {k}"));
        assert!(is_hex64(h), "{k} 非 64-hex: {h}");
    }
    assert_eq!(
        a.get("hash_algorithm").and_then(Value::as_str),
        Some("blake3"),
        "hash_algorithm != blake3"
    );
    let formula = a
        .get("hash_formula")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("audit_chain_summary 缺 hash_formula"));
    assert!(!formula.is_empty(), "hash_formula 为空");
}

#[test]
fn community_index_summary_valid() {
    let c = load("community_index_summary.json");
    let meta = c
        .get("_meta")
        .unwrap_or_else(|| panic!("community_index_summary 缺 _meta"));
    let ct = meta
        .get("community_total")
        .and_then(Value::as_i64)
        .unwrap_or_else(|| panic!("_meta 缺 community_total"));
    let et = meta
        .get("edge_total")
        .and_then(Value::as_i64)
        .unwrap_or_else(|| panic!("_meta 缺 edge_total"));
    assert!(ct > 0, "community_total <= 0");
    assert!(et > 0, "edge_total <= 0");
    let sample = as_array(
        c.get("sample").cloned().unwrap_or(Value::Null),
        "community_index_summary.sample",
    );
    assert!(!sample.is_empty(), "sample 为空");
    for (i, s) in sample.iter().enumerate() {
        let mc = s
            .get("member_count")
            .and_then(Value::as_i64)
            .unwrap_or_else(|| panic!("sample[{i}] 缺 member_count"));
        assert!(mc >= 0, "sample[{i}] member_count < 0");
        assert!(
            s.get("cid").and_then(Value::as_str).is_some(),
            "sample[{i}] 缺 cid"
        );
    }
}

#[test]
fn vector_topk_valid() {
    let v = load("vector_topk.json");
    assert_eq!(
        v.get("dim").and_then(Value::as_i64),
        Some(512),
        "vector_topk.dim != 512"
    );
    let queries = as_array(
        v.get("queries").cloned().unwrap_or(Value::Null),
        "vector_topk.queries",
    );
    assert!(!queries.is_empty(), "queries 为空");
    for q in &queries {
        assert_eq!(
            q.get("dim").and_then(Value::as_i64),
            Some(512),
            "query.dim != 512"
        );
        let results = as_array(
            q.get("results").cloned().unwrap_or(Value::Null),
            "query.results",
        );
        let top_k = q
            .get("top_k")
            .and_then(Value::as_i64)
            .unwrap_or_else(|| panic!("query 缺 top_k"));
        assert_eq!(results.len() as i64, top_k, "results 长度 != top_k");
        for r in results {
            let arr = as_array(r, "result 条目");
            assert_eq!(arr.len(), 2, "result 条目形状非法");
            let ep_id = arr[0].as_str().unwrap_or_else(|| panic!("ep_id 非 str"));
            assert!(!ep_id.is_empty(), "ep_id 为空");
            let score = arr[1].as_f64().unwrap_or_else(|| panic!("score 非 float"));
            assert!((-1.0..=1.0).contains(&score), "score 越界 [-1,1]: {score}");
        }
    }
}

#[test]
fn sample_fixtures_valid() {
    let s = load("sample_fixtures.json");
    let nodes = as_array(
        s.get("node_samples").cloned().unwrap_or(Value::Null),
        "sample_fixtures.node_samples",
    );
    assert!(!nodes.is_empty(), "node_samples 为空");
    for (i, n) in nodes.iter().enumerate() {
        assert!(
            n.get("label").and_then(Value::as_str).is_some(),
            "node_samples[{i}] 缺 label"
        );
        assert!(
            n.get("key").and_then(Value::as_str).is_some(),
            "node_samples[{i}] 缺 key"
        );
        assert!(
            n.get("content_len").and_then(Value::as_i64).is_some(),
            "node_samples[{i}] 缺 content_len"
        );
        assert!(
            n.get("has_summary").and_then(Value::as_bool).is_some(),
            "node_samples[{i}] 缺 has_summary"
        );
    }
}

#[test]
fn manifest_complete() {
    let m = load("manifest.json");
    assert_eq!(
        m.get("schema_version").and_then(Value::as_i64),
        Some(1),
        "schema_version != 1"
    );
    let src = m
        .get("source")
        .unwrap_or_else(|| panic!("manifest 缺 source"));
    for k in ["repo", "git_commit", "captured_at"] {
        assert!(
            src.get(k).and_then(Value::as_str).is_some(),
            "source 缺 {k}"
        );
    }
    let dfs = as_array(
        m.get("data_files").cloned().unwrap_or(Value::Null),
        "manifest.data_files",
    );
    assert!(!dfs.is_empty(), "data_files 为空");
    let names: Vec<&str> = dfs
        .iter()
        .filter_map(|d| d.get("name").and_then(Value::as_str))
        .collect();
    for need in [
        "audit_chain.json",
        "community_members_index.json",
        "shm_overgraph_db",
    ] {
        assert!(names.contains(&need), "data_files 缺 {need}");
    }
    let fx = m
        .get("fixtures")
        .unwrap_or_else(|| panic!("manifest 缺 fixtures"));
    for k in [
        "label_counts",
        "audit_chain",
        "community_index",
        "vector_topk",
        "sample_fixtures",
    ] {
        assert!(
            fx.get(k).and_then(Value::as_str).is_some(),
            "fixtures 缺 {k}"
        );
    }
}
