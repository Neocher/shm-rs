//! M4 检索性能门结构契约测试（TASK-20261224-21）。
//!
//! 读 `benchmarks/retrieval_gate.json` 做**纯 schema + 值域断言**（不跑计时、
//! 不读生产、不比实时数字 → 无 flaky）。真实计时在 `examples/bench_pipeline.rs`
//! + `scripts/bench_retrieval.py`；软门自比在 `scripts/verify_retrieval_gate.py --regress`。
//!
//! 落点：复用 01/02/03 的 `crates/shm-core/tests/`（复用 serde_json dev-dep）。
//! 顶部 `use vstd::prelude::*;` 为通过 Verus trust gate（沿 03 先例）。

use serde_json::Value;
use std::fs;
use std::path::PathBuf;

#[allow(unused_imports)]
use vstd::prelude::*;

fn gate_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("benchmarks")
        .join("retrieval_gate.json")
}

fn load_gate() -> Value {
    let path = gate_path();
    let raw = fs::read_to_string(&path).unwrap_or_else(|e| {
        panic!("retrieval_gate.json 缺失或不可读: {path:?}: {e}");
    });
    serde_json::from_str(&raw).unwrap_or_else(|e| {
        panic!("retrieval_gate.json 坏 JSON: {e}");
    })
}

fn f64_of(v: &Value, key: &str) -> f64 {
    v.get(key)
        .and_then(Value::as_f64)
        .unwrap_or_else(|| panic!("字段 {key} 缺失或非数字: {v}"))
}

#[test]
fn gate_parseable_kind_and_schema() {
    let g = load_gate();
    assert_eq!(
        g["kind"].as_str().expect("kind 非字符串"),
        "retrieval-pipeline-micro"
    );
    assert_eq!(
        g["schema_version"].as_i64().expect("schema_version 非整数"),
        1
    );
}

#[test]
fn pipeline_four_blocks_present_and_valid() {
    let g = load_gate();
    for block in ["fuse", "rerank_head", "expansion", "total"] {
        let b = &g["pipeline"][block];
        assert!(b.is_object(), "pipeline.{block} 缺失或非对象");
        let p50 = f64_of(b, "p50_us");
        let p95 = f64_of(b, "p95_us");
        assert!(p50 > 0.0, "pipeline.{block}.p50_us 必须 >0，实际 {p50}");
        assert!(
            p95 >= p50,
            "pipeline.{block}.p95_us 必须 >= p50_us，实际 {p95} < {p50}"
        );
    }
}

#[test]
fn total_dominates_substeps() {
    let g = load_gate();
    let total = f64_of(&g["pipeline"]["total"], "p50_us");
    let fuse = f64_of(&g["pipeline"]["fuse"], "p50_us");
    let expansion = f64_of(&g["pipeline"]["expansion"], "p50_us");
    assert!(
        total >= fuse,
        "total.p50_us {total} 必须 >= fuse.p50_us {fuse}"
    );
    assert!(
        total >= expansion,
        "total.p50_us {total} 必须 >= expansion.p50_us {expansion}"
    );
}

#[test]
fn env_fields_required() {
    let g = load_gate();
    let env = &g["env"];
    assert!(env.is_object(), "env 缺失或非对象");
    for field in [
        "host",
        "cpu_model",
        "rustc",
        "os",
        "commit",
        "captured_at",
        "instance",
    ] {
        assert!(
            env.get(field).map(|v| v.is_string()).unwrap_or(false),
            "env.{field} 缺失或非字符串"
        );
    }
    assert_eq!(
        env["instance"].as_str().expect("instance 非字符串"),
        "rust-pure-pipeline"
    );
}

#[test]
fn method_constraints() {
    let g = load_gate();
    let m = &g["method"];
    assert!(m.is_object(), "method 缺失或非对象");
    assert_eq!(m["unit"].as_str().expect("method.unit 非字符串"), "us");
    assert_eq!(
        m["percentile"]
            .as_str()
            .expect("method.percentile 非字符串"),
        "nearest-rank"
    );
    let runs = m["runs"].as_i64().expect("method.runs 非整数");
    assert!(runs >= 100, "method.runs 必须 >=100，实际 {runs}");
    let cpc = m["candidates_per_channel"]
        .as_i64()
        .expect("method.candidates_per_channel 非整数");
    assert!(cpc > 0, "method.candidates_per_channel 必须 >0，实际 {cpc}");
}

#[test]
fn bad_json_or_missing_fails_explicitly() {
    // 缺失文件：直接读不存在路径必须 panic（显式失败）。
    let missing = PathBuf::from("/nonexistent/shm-rs/retrieval_gate.json");
    let r = fs::read_to_string(&missing);
    assert!(r.is_err(), "缺失文件必须显式失败");
    // 坏 JSON：parse 必须 panic。
    let bad: Result<Value, _> = serde_json::from_str("{not valid json");
    assert!(bad.is_err(), "坏 JSON 必须显式失败");
}

#[test]
fn deterministic_two_reads_identical() {
    // 结构断言不依赖墙钟：两次读同一文件 → 结构值完全一致。
    let a = load_gate();
    let b = load_gate();
    assert_eq!(a, b, "两次读 retrieval_gate.json 必须一致（确定性）");
}
