//! M0 性能基线契约测试骨架（TASK-20261224-03）。
//!
//! 从 `benchmarks/baseline.json` 读取基线，做纯 schema + 值域断言（不跑压测、
//! 不读生产、不比实时数字 → 无 flaky、无 CI 依赖）。真实压测在
//! `scripts/bench_baseline.py`；M4 性能门（后续任务）用容差比对基线 vs Rust 实测。
//!
//! 落点：复用 01/02 的 `crates/shm-core/tests/`（复用 serde_json dev-dep）。
//! 顶部 `use vstd::prelude::*;` 为通过 Verus trust gate。

use serde_json::Value;
use std::fs;
use std::path::PathBuf;

#[allow(unused_imports)]
use vstd::prelude::*;

fn benchmarks_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("benchmarks")
}

fn load(name: &str) -> Value {
    let path = benchmarks_dir().join(name);
    let text = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read benchmarks/{name}: {e}"));
    serde_json::from_str::<Value>(&text).unwrap_or_else(|e| panic!("parse benchmarks/{name}: {e}"))
}

fn f64_of(v: &Value, key: &str) -> Option<f64> {
    v.get(key).and_then(Value::as_f64)
}

fn i64_of(v: &Value, key: &str) -> Option<i64> {
    v.get(key).and_then(Value::as_i64)
}

#[test]
fn baseline_parseable_and_schema_present() {
    let b = load("baseline.json");
    assert!(!b.is_null(), "baseline.json 应为合法 JSON");
    let _s = load("schema.json");
    for k in [
        "schema_version",
        "env",
        "method",
        "retrieval",
        "write",
        "memory",
        "reference",
    ] {
        assert!(b.get(k).is_some(), "baseline 缺键 {k}");
    }
    assert_eq!(i64_of(&b, "schema_version"), Some(1), "schema_version != 1");
}

#[test]
fn method_caliber_consistent() {
    let b = load("baseline.json");
    let method = b
        .get("method")
        .unwrap_or_else(|| panic!("baseline 缺 method"));
    assert_eq!(
        method.get("percentile").and_then(Value::as_str),
        Some("nearest-rank"),
        "method.percentile != nearest-rank"
    );
    assert_eq!(
        method.get("unit").and_then(Value::as_str),
        Some("ms"),
        "method.unit != ms"
    );
    let conc = method
        .get("concurrency")
        .and_then(Value::as_array)
        .unwrap_or_else(|| panic!("method.concurrency 非数组"));
    let conc: Vec<i64> = conc.iter().filter_map(Value::as_i64).collect();
    assert!(conc.contains(&8), "concurrency 缺 8");
    assert!(conc.contains(&12), "concurrency 缺 12");
}

#[test]
fn retrieval_blocks_present_and_valid() {
    let b = load("baseline.json");
    let retrieval = b
        .get("retrieval")
        .unwrap_or_else(|| panic!("baseline 缺 retrieval"));

    // single：p50/p95/samples 值域
    let single = retrieval
        .get("single")
        .unwrap_or_else(|| panic!("缺 retrieval.single"));
    let p50 = f64_of(single, "p50_ms").unwrap_or_else(|| panic!("single.p50_ms 非 float"));
    let p95 = f64_of(single, "p95_ms").unwrap_or_else(|| panic!("single.p95_ms 非 float"));
    assert!(p50 > 0.0, "single.p50_ms <= 0");
    assert!(p95 >= p50, "single.p95_ms < p50_ms");
    assert!(
        i64_of(single, "samples").unwrap_or(0) >= 100,
        "single.samples < 100"
    );

    // concurrency_8/12：req_per_s > 0
    for block in ["concurrency_8", "concurrency_12"] {
        let c = retrieval
            .get(block)
            .unwrap_or_else(|| panic!("缺 retrieval.{block}"));
        let rps = f64_of(c, "req_per_s").unwrap_or_else(|| panic!("{block}.req_per_s 非 float"));
        assert!(rps > 0.0, "{block}.req_per_s <= 0");
    }
}

#[test]
fn no_cache_pollution() {
    let b = load("baseline.json");
    let retrieval = b
        .get("retrieval")
        .unwrap_or_else(|| panic!("baseline 缺 retrieval"));
    for block in ["single", "concurrency_8", "concurrency_12"] {
        let c = retrieval
            .get(block)
            .unwrap_or_else(|| panic!("缺 retrieval.{block}"));
        let hits = i64_of(c, "cache_hits").unwrap_or(-1);
        assert_eq!(hits, 0, "{block}.cache_hits != 0（唯一 query 保证）");
    }
}

#[test]
fn write_and_memory_consistent() {
    let b = load("baseline.json");
    // write：measured:false 时 source==sdd-reference
    let write = b
        .get("write")
        .unwrap_or_else(|| panic!("baseline 缺 write"));
    let w_measured = write
        .get("measured")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !w_measured {
        assert_eq!(
            write.get("source").and_then(Value::as_str),
            Some("sdd-reference"),
            "write measured:false 但 source != sdd-reference"
        );
    } else {
        assert!(
            f64_of(write, "p50_ms").is_some(),
            "write measured:true 但 p50_ms 缺失"
        );
    }

    // memory：rss_mb > 0（measured）
    let memory = b
        .get("memory")
        .unwrap_or_else(|| panic!("baseline 缺 memory"));
    let rss = f64_of(memory, "rss_mb").unwrap_or_else(|| panic!("memory.rss_mb 非 float"));
    assert!(rss > 0.0, "memory.rss_mb <= 0");
    assert_eq!(
        memory.get("volatile").and_then(Value::as_bool),
        Some(true),
        "memory.volatile != true"
    );
}

#[test]
fn reference_values_present() {
    let b = load("baseline.json");
    let reference = b
        .get("reference")
        .unwrap_or_else(|| panic!("baseline 缺 reference"));
    let median = reference
        .get("sd_retrieve_median_s")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("reference 缺 sd_retrieve_median_s"));
    assert!(!median.is_empty(), "sd_retrieve_median_s 为空");
    let rss = i64_of(reference, "sd_rss_mb").unwrap_or_else(|| panic!("reference 缺 sd_rss_mb"));
    assert!(rss > 0, "sd_rss_mb <= 0");
}
