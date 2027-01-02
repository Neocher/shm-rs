//! TASK-20261224-35 — M8 一致率门框架 + 阴影双读比较器（hermetic）。
//!
//! 交付的是「一致率门框架 + 可判定比较器 + `--live` 对拍入口」，不是真实双读
//! 一致率数字（M8 前置：Rust 只读服务 + 真实向量后端未就绪）。
//!
//! - A 组：比较器 5 维正反例（喂 `fixtures/comparator_cases.json` recorded 对）。
//! - B 组：达标门边界 + 契约形状面（真调 `shm_http::handle` + golden 真值）。
//! - 无「把快照 results 塞回再断言相等」的自比断言。

use std::collections::BTreeSet;
use std::sync::Arc;

use serde_json::Value;
use shm_http::{
    AppContext, AuditOperation, AuditTrace, Clock, FixedClock, HttpConfig, HttpRequest,
    HttpResponse, InMemoryRetrievalBackend, InMemoryStoreBackend, InMemoryWriterBackend,
    RateLimitConfig, RateLimiter, StoreBackend, TokenInfo, handle,
};

mod common;
use common::{ComparableResponse, CompareConfig, compare, compare_dimension, parse_dim, passes};

/// 一致率汇总报告。
#[derive(Debug)]
struct ConsistencyReport {
    matched: usize,
    total: usize,
    rate: Option<f64>,
    threshold: f64,
    passed: bool,
    reason: Option<String>,
}

/// 分母 = 参与对拍数；`total == 0` → rate `None` + `no comparable requests`。
fn summarize(results: &[bool], threshold: f64) -> ConsistencyReport {
    let total = results.len();
    let matched = results.iter().filter(|m| **m).count();
    if total == 0 {
        ConsistencyReport {
            matched: 0,
            total: 0,
            rate: None,
            threshold,
            passed: false,
            reason: Some("no comparable requests".to_string()),
        }
    } else {
        let rate = matched as f64 / total as f64;
        ConsistencyReport {
            matched,
            total,
            rate: Some(rate),
            threshold,
            passed: rate >= threshold,
            reason: None,
        }
    }
}

const DIFF_SAMPLE_LIMIT: usize = 20;

/// 逐条 diff 样本（低于阈值时输出），上限 20 条，超出截断 + 计数。
#[derive(Debug, Clone)]
struct DiffSample {
    request: String,
    dimension: String,
    expected: String,
    actual: String,
}

#[derive(Debug)]
struct FailureReport {
    samples: Vec<DiffSample>,
    total_mismatches: usize,
}

fn build_failure_report(mismatches: &[DiffSample]) -> FailureReport {
    let total = mismatches.len();
    let samples = mismatches.iter().take(DIFF_SAMPLE_LIMIT).cloned().collect();
    FailureReport {
        samples,
        total_mismatches: total,
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// 测试辅助（复用 30 的注入构造）
// ─────────────────────────────────────────────────────────────────────────────

fn admin_cfg() -> HttpConfig {
    let mut cfg = HttpConfig::default();
    cfg.auth.tokens.insert(
        "secret".to_string(),
        TokenInfo {
            scope: "admin".to_string(),
        },
    );
    cfg
}

fn make_ctx(clock: Arc<dyn Clock>, rl: RateLimitConfig) -> AppContext {
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(rl, clock),
        working_memory: shm_http::WorkingMemory::new(),
        dream: shm_http::DreamShared::default().with_spawner(shm_http::sync_spawner()),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}

fn default_clock() -> (Arc<FixedClock>, Arc<dyn Clock>) {
    let c = Arc::new(FixedClock::new(0));
    let d: Arc<dyn Clock> = c.clone();
    (c, d)
}

fn default_rl() -> RateLimitConfig {
    RateLimitConfig {
        window: 60,
        max: 100,
        retry_after: 60,
    }
}

fn parse_response(v: &Value) -> ComparableResponse {
    ComparableResponse {
        status: v["status"].as_u64().unwrap_or(0) as u16,
        body: v.get("body").cloned().unwrap_or(Value::Null),
    }
}

fn has_dot_path(v: &Value, path: &str) -> bool {
    let mut cur = v;
    for seg in path.split('.') {
        match cur.get(seg) {
            Some(next) => cur = next,
            None => return false,
        }
    }
    true
}

// ═════════════════════════════════════════════════════════════════════════════
// A 组 — 比较器 5 维正反例（fixture recorded 对）
// ═════════════════════════════════════════════════════════════════════════════

#[test]
fn comparator_cases_from_fixture() {
    let raw = include_str!("fixtures/comparator_cases.json");
    let cases: Value = serde_json::from_str(raw).expect("fixture 应为合法 JSON");
    let cfg = CompareConfig::default();
    let mut count = 0usize;
    for case in cases.as_array().expect("fixture 顶层应为数组") {
        let name = case["name"].as_str().expect("name");
        let dim = parse_dim(case["dimension"].as_str().expect("dimension"));
        let expected = parse_response(&case["expected"]);
        let actual = parse_response(&case["actual"]);
        let expect_match = case["expect_match"].as_bool().expect("expect_match");
        let got = compare_dimension(&dim, &expected, &actual, &cfg);
        assert_eq!(got, expect_match, "case `{name}` ({dim:?}) 判反了");
        count += 1;
    }
    // fixture 必须非空（防「恒真跳过」）。
    assert!(count >= 10, "fixture 用例过少: {count}");
}

#[test]
fn full_match_reports_consistent_rate_1() {
    // §6 #8：全匹配对 → 一致率 1.0 → 门 PASS。
    let expected = ComparableResponse {
        status: 200,
        body: serde_json::json!({"results": [{"node_id":"a","score":0.9}]}),
    };
    let actual = expected.clone();
    let cfg = CompareConfig::default();
    let (matched, dims) = compare(&expected, &actual, &cfg);
    assert!(matched, "全匹配对不应判不一致: {dims:?}");
    let report = summarize(&[matched], 0.98);
    assert_eq!(report.rate, Some(1.0));
    assert_eq!(report.matched, 1);
    assert_eq!(report.total, 1);
    assert_eq!(report.threshold, 0.98);
    assert!(report.passed);
    assert!(report.reason.is_none());
}

// ═════════════════════════════════════════════════════════════════════════════
// B 组 — 达标门边界 + 契约形状面（真实 handler + golden 真值）
// ═════════════════════════════════════════════════════════════════════════════

#[test]
fn threshold_boundary_inclusive() {
    // §6 #9/#10：阈值判定纯函数，`>=` 而非 `>`。
    assert!(passes(0.98, 0.98), "rate==threshold 应判 PASS");
    assert!(!passes(0.9799, 0.98), "低于阈值应判 FAIL");
}

#[test]
fn zero_denominator_reports_no_comparable() {
    // §6 #11：分母 0 → rate None（不报 100%）、门 FAIL、reason 明确。
    let report = summarize(&[], 0.98);
    assert_eq!(report.total, 0);
    assert_eq!(report.matched, 0);
    assert_eq!(report.threshold, 0.98);
    assert!(report.rate.is_none(), "分母 0 不得报 100%");
    assert!(!report.passed);
    assert_eq!(report.reason.as_deref(), Some("no comparable requests"));
}

#[test]
fn failure_report_truncates_at_20() {
    // §2.3：diff 样本上限 20 条，超出截断 + 计数。
    let mut mismatches = Vec::new();
    for i in 0..25 {
        mismatches.push(DiffSample {
            request: format!("req-{i}"),
            dimension: "score".to_string(),
            expected: "0.9".to_string(),
            actual: "0.90001".to_string(),
        });
    }
    let report = build_failure_report(&mismatches);
    assert_eq!(report.samples.len(), 20, "diff 样本应截断到 20");
    assert_eq!(report.total_mismatches, 25, "截断但保留总数");
    // 样本内容可读（防 dead-code）：头/尾样本齐全，第 25 条被截断。
    assert_eq!(report.samples[0].request, "req-0");
    assert_eq!(report.samples[0].dimension, "score");
    assert_eq!(report.samples[0].expected, "0.9");
    assert_eq!(report.samples[0].actual, "0.90001");
    assert_eq!(report.samples[19].request, "req-19");
    assert!(
        report.samples.iter().all(|s| s.request != "req-24"),
        "第 25 条（req-24）应被截断"
    );
}

#[test]
fn health_matches_frozen_keys() {
    // §6 #12：GET /health 状态码 200 + health.json 全部冻结键（点路径）存在。
    let (_c, clock) = default_clock();
    let cfg = HttpConfig::default();
    let ctx = make_ctx(clock, default_rl());
    let resp = handle(HttpRequest::new("GET", "/health"), &cfg, &ctx);
    assert_eq!(resp.status, 200);
    let body: Value = serde_json::from_str(&resp.body).expect("health body 应为合法 JSON");
    let health: Value =
        serde_json::from_str(include_str!("../../../golden/health.json")).expect("health.json");
    let required = health["keys"].as_array().expect("health.json keys");
    assert!(!required.is_empty());
    // `record_if_present` 键（`community_metrics.*`）「有值才录，可缺省」（R3-13 P2=A）。
    let optional: Vec<&str> = health["record_if_present"]
        .as_array()
        .map(|a| a.iter().filter_map(|x| x.as_str()).collect())
        .unwrap_or_default();
    for k in required {
        let path = k.as_str().expect("key 应为字符串");
        let is_optional = optional.iter().any(|pat| match pat.strip_suffix(".*") {
            Some(prefix) => path
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with('.') && rest.len() > 1),
            None => *pat == path,
        });
        if is_optional {
            continue;
        }
        assert!(has_dot_path(&body, path), "health 缺冻结键 {path}");
    }
    // status ∈ {ok,degraded,error}
    let status = body["status"].as_str().expect("status");
    assert!(matches!(status, "ok" | "degraded" | "error"));
}

#[test]
fn error_body_shape_stays_in_contract() {
    // §6 #13：非法输入（缺 query / 超长 body）错误体形状 ∈ {"error","detail"} 键集。
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock, default_rl());

    // 缺 query → 422 {"detail":...}
    let r422 = handle(
        HttpRequest::new("POST", "/memories/retrieve")
            .json("{}")
            .header("Authorization", "Bearer secret"),
        &cfg,
        &ctx,
    );
    assert_eq!(r422.status, 422);
    let b422: Value = serde_json::from_str(&r422.body).expect("422 body");
    let keys422: BTreeSet<String> = b422
        .as_object()
        .expect("422 body 应为对象")
        .keys()
        .cloned()
        .collect();
    assert_eq!(keys422, BTreeSet::from(["detail".to_string()]));

    // 超长 body → 413 {"error":...,"detail":...}
    let mut cfg413 = admin_cfg();
    cfg413.body_size = shm_http::BodySizeLimit { max_body: 1024 };
    let r413 = handle(
        HttpRequest::new("POST", "/memories/episodes")
            .json("{}")
            .header("Content-Length", "2048")
            .header("Authorization", "Bearer secret"),
        &cfg413,
        &ctx,
    );
    assert_eq!(r413.status, 413);
    let b413: Value = serde_json::from_str(&r413.body).expect("413 body");
    let keys413: BTreeSet<String> = b413
        .as_object()
        .expect("413 body 应为对象")
        .keys()
        .cloned()
        .collect();
    // 键集必须 ⊆ {"error","detail"}（不允许漂移到 message/results 等意外键）。
    assert!(keys413.is_subset(&BTreeSet::from(["error".to_string(), "detail".to_string()])));
    assert!(!keys413.is_empty());
}

/// 按契约 path 构造合法请求 → 直调 handle，返回响应（episode_id/node_id 用 known-1）。
fn invoke_contract(method: &str, path: &str, cfg: &HttpConfig, ctx: &AppContext) -> HttpResponse {
    let actual_path = path
        .replace("{episode_id}", "known-1")
        .replace("{node_id}", "known-1");
    let mut req = HttpRequest::new(method, &actual_path).header("Authorization", "Bearer secret");
    match path {
        "/memories/episodes" => {
            req = req.json("{\"content\":\"x\",\"force_promote\":true}");
        }
        "/memories/retrieve" => {
            req = req.json("{\"query\":\"q\"}");
        }
        "/search/vector" => {
            req = req.json("{\"query\":\"q\",\"limit\":5}");
        }
        "/memories/sensory" => {
            req = req.json("{\"content\":\"x\"}");
        }
        "/memories/episodes/batch" => {
            req = req.json("{\"episodes\":[]}");
        }
        "/memories/promote" => {
            req = req.json("{\"episode_id\":\"known-1\"}");
        }
        "/query" => {
            req = req.json("{\"query\":\"MATCH (n) RETURN n\"}");
        }
        "/memories/dream/trigger" => {
            req = req.json("{}");
        }
        "/dream/notify" => {
            req = req.json("{\"node_ids\":[],\"source\":\"x\"}");
        }
        // /health、/episodes/{id}/restore、/memories/audit/{id} 无需 body
        _ => {}
    }
    handle(req, cfg, ctx)
}

#[test]
fn contract_success_field_sets_present() {
    // §6 #14：12 契约逐一真调 handle，200 响应的顶层字段集 ⊇ 冻结 response_fields。
    // 注：/health 实际响应含 community_metrics（06 合入，但 http_contracts.json
    // response_fields 未收录），故用「⊇（全部冻结字段必须存在）」而非精确 ==，
    // 避免在本任务（禁改 golden）触发已知漂移假红。
    // audit-capable fake：node_exists 命中 known-1，get_audit_trace 恒 Some
    // （R7-25 audit 真实语义；golden response_fields 已按 Python AuditTrace 修正，仍逐条严格校验）。
    struct AuditCapableStore;
    impl StoreBackend for AuditCapableStore {
        fn node_exists(&self, id: &str) -> bool {
            id == "known-1"
        }
        fn get_audit_trace(&self, node_id: &str) -> Option<AuditTrace> {
            Some(AuditTrace {
                node_id: node_id.to_string(),
                operations: vec![AuditOperation {
                    op_type: "create".to_string(),
                    node_id: node_id.to_string(),
                    old_value: None,
                    new_value: None,
                    reason: "explicit".to_string(),
                }],
                chain_verified: true,
                total_blocks: 1,
            })
        }
    }
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let mut ctx = make_ctx(clock, default_rl());
    ctx.store = Box::new(AuditCapableStore);

    let contracts: Value =
        serde_json::from_str(include_str!("../../../golden/http_contracts.json"))
            .expect("http_contracts.json");
    let arr = contracts
        .as_array()
        .expect("http_contracts.json 顶层应为数组");
    assert_eq!(arr.len(), 12, "契约数应为 12");
    for contract in arr {
        let path = contract["path"].as_str().expect("path");
        let method = contract["method"].as_str().expect("method");
        let resp = invoke_contract(method, path, &cfg, &ctx);
        if path == "/query" {
            // 没有查询执行引擎：如实 503，不返回空结果冒充成功。
            assert_eq!(resp.status, 503, "{}", resp.body);
            continue;
        }
        assert_eq!(
            resp.status, 200,
            "contract {path} 应返回 200，实际 {}",
            resp.status
        );
        let body: Value = serde_json::from_str(&resp.body).unwrap_or_else(|e| {
            panic!(
                "contract {path} 200 body 应为合法 JSON: {e} — {}",
                resp.body
            )
        });
        let actual_keys: BTreeSet<String> = body
            .as_object()
            .unwrap_or_else(|| panic!("contract {path} body 应为对象"))
            .keys()
            .cloned()
            .collect();
        for f in contract["response_fields"]
            .as_array()
            .expect("response_fields")
        {
            let field = f.as_str().expect("field");
            assert!(
                actual_keys.contains(field),
                "contract {path} 200 响应缺冻结字段 {field}（实际键: {actual_keys:?}）"
            );
        }
    }
}
