//! TASK-20261229-18 — R9-11 `/health` memory / uptime 真值（T1–T14）。
//!
//! hermetic：`procfs` 纯函数注入假 `/proc/self/status` 文本；uptime 用 `FixedClock`；
//! 不联网、不碰 data/、不启停服务。

use std::sync::Arc;

use serde_json::Value;
use shm_http::procfs::{
    MEMORY_CRITICAL_MB, MEMORY_WARNING_MB, MemInfo, memory_status_of, parse_proc_status,
    read_mem_info, read_rss_mb,
};
use shm_http::{AppContext, Clock, FixedClock, HttpConfig, HttpRequest, handle, test_context};

fn ctx_with(c: Arc<FixedClock>) -> AppContext {
    let d: Arc<dyn Clock> = c.clone();
    test_context(d)
}

fn health_json(ctx: &AppContext) -> (String, Value) {
    let cfg = HttpConfig::default();
    let resp = handle(HttpRequest::new("GET", "/health"), &cfg, ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).expect("health body is JSON");
    (resp.body, v)
}

fn golden_keys() -> Vec<String> {
    let g: Value = serde_json::from_str(include_str!("../../../golden/health.json"))
        .expect("golden/health.json");
    g["keys"]
        .as_array()
        .expect("keys")
        .iter()
        .map(|k| k.as_str().unwrap().to_string())
        .collect()
}

// ── T1–T6：memory_status_of 边界（strict `>`） ──────────────────────────────

#[test]
fn t1_none_is_unknown() {
    assert_eq!(memory_status_of(None), "unknown");
}

#[test]
fn t2_critical_above_8192() {
    assert_eq!(memory_status_of(Some(9000.0)), "critical");
    assert_eq!(MEMORY_CRITICAL_MB, 8192.0);
    assert_eq!(MEMORY_WARNING_MB, 6144.0);
}

#[test]
fn t3_warning_between_thresholds() {
    assert_eq!(memory_status_of(Some(7000.0)), "warning");
}

#[test]
fn t4_equal_critical_is_warning_strict_gt() {
    // 8192.0 不 > 8192 → warning（抓 `>=` vs `>`）
    assert_eq!(memory_status_of(Some(8192.0)), "warning");
    assert_eq!(memory_status_of(Some(8192.01)), "critical");
}

#[test]
fn t5_equal_warning_is_ok_strict_gt() {
    // 6144.0 不 > 6144 → ok（抓 `>=` vs `>`）
    assert_eq!(memory_status_of(Some(6144.0)), "ok");
    assert_eq!(memory_status_of(Some(6144.01)), "warning");
}

#[test]
fn t6_small_is_ok() {
    assert_eq!(memory_status_of(Some(100.0)), "ok");
}

// ── parse_proc_status：注入假 /proc 文本（hermetic） ────────────────────────

#[test]
fn parse_proc_status_reads_vmrss_and_vmsize_round2() {
    let text = "Name:\tshm-server\n\
VmPeak:\t  100000 kB\n\
VmSize:\t   50000 kB\n\
VmRSS:\t   12345 kB\n\
RssAnon:\t    1000 kB\n";
    let m = parse_proc_status(text).expect("both VmRSS and VmSize present");
    // 12345/1024 = 12.055664… → 12.06；50000/1024 = 48.828125 → 48.83
    assert_eq!(
        m,
        MemInfo {
            rss_mb: 12.06,
            vms_mb: 48.83,
        }
    );
}

#[test]
fn parse_proc_status_missing_or_bad_lines_give_none() {
    // 缺 VmRSS
    assert_eq!(parse_proc_status("VmSize:\t 50000 kB\n"), None);
    // 缺 VmSize
    assert_eq!(parse_proc_status("VmRSS:\t 12345 kB\n"), None);
    // 非整数 / 负数
    assert_eq!(parse_proc_status("VmRSS: -5 kB\nVmSize: 50000 kB\n"), None);
    assert_eq!(parse_proc_status("VmRSS: abc kB\nVmSize: 50000 kB\n"), None);
    // 完全无关文本
    assert_eq!(parse_proc_status(""), None);
    assert_eq!(parse_proc_status("garbage without colon\n"), None);
}

// ── T7：真读 /proc/self/status（本进程，hermetic） ──────────────────────────

#[test]
fn t7_read_proc_self_status_positive() {
    let rss = read_rss_mb().expect("Linux /proc/self/status has VmRSS");
    assert!(rss > 0.0, "rss_mb must be > 0, got {rss}");
    let info = read_mem_info().expect("Linux /proc/self/status has VmRSS+VmSize");
    assert!(info.rss_mb > 0.0, "rss_mb: {}", info.rss_mb);
    assert!(info.vms_mb > 0.0, "vms_mb: {}", info.vms_mb);
}

// ── T8–T10：uptime 注入 FixedClock ──────────────────────────────────────────

#[test]
fn t8_uptime_zero_clock_is_zero_dot_zero() {
    let c = Arc::new(FixedClock::new(0));
    let ctx = ctx_with(c);
    let (body, v) = health_json(&ctx);
    assert_eq!(v["stats"]["uptime_seconds"].as_f64(), Some(0.0));
    assert!(
        body.contains("\"uptime_seconds\":0.0,"),
        "uptime must be formatted as {{u}}.0: {body}"
    );
}

#[test]
fn t9_uptime_advances_with_clock() {
    let c = Arc::new(FixedClock::new(0));
    let ctx = ctx_with(c.clone());
    c.advance(5);
    let (body, v) = health_json(&ctx);
    assert_eq!(v["stats"]["uptime_seconds"].as_f64(), Some(5.0));
    assert!(
        body.contains("\"uptime_seconds\":5.0,"),
        "uptime must be formatted as {{u}}.0: {body}"
    );
}

#[test]
fn t10_started_at_is_construction_time() {
    let c = Arc::new(FixedClock::new(100));
    let ctx = ctx_with(c.clone());
    c.advance(3);
    let (body, v) = health_json(&ctx);
    assert_eq!(v["stats"]["uptime_seconds"].as_f64(), Some(3.0));
    assert!(
        body.contains("\"uptime_seconds\":3.0,"),
        "started_at must be the construction-time clock value: {body}"
    );
}

#[test]
fn uptime_clamps_zero_on_clock_rollback() {
    // 时钟回退（now < started_at）→ saturating_sub 钳 0（抓「直接相减 → 下溢 panic/回绕」）
    let c = Arc::new(FixedClock::new(100)); // started_at = 100
    let ctx = ctx_with(c.clone());
    c.advance(5); // 105 → uptime 5
    let (_, v) = health_json(&ctx);
    assert_eq!(v["stats"]["uptime_seconds"].as_f64(), Some(5.0));
    c.set(2); // 2 < 100 → 回退 → 钳 0
    let (_, v) = health_json(&ctx);
    assert_eq!(
        v["stats"]["uptime_seconds"].as_f64(),
        Some(0.0),
        "clock rollback must clamp uptime to 0"
    );
}

// ── T11–T14：handler 集成（走 handle()） ────────────────────────────────────

#[test]
fn t11_health_memory_truth_on_linux() {
    let c = Arc::new(FixedClock::new(0));
    let ctx = ctx_with(c);
    let (_, v) = health_json(&ctx);
    let mem = &v["stats"]["memory"];
    let rss = mem["rss_mb"].as_f64().expect("rss_mb must be a number");
    let vms = mem["vms_mb"].as_f64().expect("vms_mb must be a number");
    assert!(rss > 0.0, "rss_mb must be > 0: {mem}");
    assert!(vms > 0.0, "vms_mb must be > 0: {mem}");
    // 测试进程 RSS ≪ 6144MB → "ok"
    assert_eq!(mem["memory_status"].as_str(), Some("ok"));
}

#[test]
fn t12_health_required_keys_present_and_no_community_metrics() {
    let c = Arc::new(FixedClock::new(0));
    let ctx = ctx_with(c);
    let (_, v) = health_json(&ctx);
    // 顶层 6 键
    let top: std::collections::BTreeSet<&str> = v
        .as_object()
        .expect("object")
        .keys()
        .map(String::as_str)
        .collect();
    let expected_top: std::collections::BTreeSet<&str> = [
        "status",
        "graph_connected",
        "faiss_loaded",
        "dream_scheduler_running",
        "timestamp",
        "stats",
    ]
    .into_iter()
    .collect();
    assert_eq!(top, expected_top, "top-level key set drift");
    // golden 全部 18 必现键在（community_metrics.* 三个可选键不在）
    for path in golden_keys() {
        let mut cur = &v;
        let mut found = true;
        for seg in path.split('.') {
            match cur.get(seg) {
                Some(next) => cur = next,
                None => {
                    found = false;
                    break;
                }
            }
        }
        if path.starts_with("community_metrics.") {
            assert!(!found, "community_metrics must be omitted: {path}");
        } else {
            assert!(found, "missing required health key: {path}");
        }
    }
}

#[test]
fn t13_uptime_is_float_number() {
    let c = Arc::new(FixedClock::new(0));
    let ctx = ctx_with(c);
    let (_, v) = health_json(&ctx);
    assert!(
        v["stats"]["uptime_seconds"].is_number(),
        "uptime_seconds must be JSON number (float contract)"
    );
    assert!(v["timestamp"].is_number(), "timestamp must be JSON number");
}

#[test]
fn t14_placeholders_not_fabricated() {
    let c = Arc::new(FixedClock::new(0));
    let ctx = ctx_with(c);
    let (_, v) = health_json(&ctx);
    assert_eq!(
        v["stats"]["circuit_breaker"],
        serde_json::json!({"state": "not_configured"})
    );
    assert_eq!(v["stats"]["write_queue"], serde_json::json!({}));
    // 占位 store 没有统计、没有审计 → 不得报「已连接 / 已校验」。
    assert_eq!(v["graph_connected"].as_bool(), Some(false));
    assert_eq!(v["faiss_loaded"].as_bool(), Some(false));
    assert!(v["stats"]["chain_verified"].is_null());
}
