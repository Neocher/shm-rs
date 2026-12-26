//! TASK-20261224-35 — M8 一致率门框架 + 阴影双读比较器（hermetic）。
//!
//! 交付的是「一致率门框架 + 可判定比较器 + `--live` 对拍入口」，不是真实双读
//! 一致率数字（M8 前置：Rust 只读服务 + 真实向量后端未就绪）。
//!
//! - A 组：比较器 5 维正反例（喂 `fixtures/comparator_cases.json` recorded 对）。
//! - B 组：达标门边界 + 契约形状面（真调 `shm_http::handle` + golden 真值）。
//! - 无「把快照 results 塞回再断言相等」的自比断言。

use std::collections::BTreeSet;
use std::rc::Rc;

use serde_json::Value;
use shm_http::{
    AppContext, Clock, FixedClock, HttpConfig, HttpRequest, HttpResponse, InMemoryRetrievalBackend,
    InMemoryStoreBackend, InMemoryWriterBackend, RateLimitConfig, RateLimiter, TokenInfo, handle,
};

// ─────────────────────────────────────────────────────────────────────────────
// 比较器纯函数（§2.1）
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Dim {
    Status,
    ErrorShape,
    FieldSet,
    TopKIds,
    Score,
}

fn parse_dim(s: &str) -> Dim {
    match s {
        "status" => Dim::Status,
        "error_shape" => Dim::ErrorShape,
        "field_set" => Dim::FieldSet,
        "topk_ids" => Dim::TopKIds,
        "score" => Dim::Score,
        other => panic!("unknown dimension: {other}"),
    }
}

/// 比较配置：score 容差 + 排除字段（§2.2 易变字段）。
#[derive(Debug, Clone)]
struct CompareConfig {
    tolerance: f64,
    exclude_fields: BTreeSet<String>,
}

impl Default for CompareConfig {
    fn default() -> Self {
        Self {
            tolerance: 1e-6,
            exclude_fields: ["latency_ms", "created_at", "episode_id", "session_id"]
                .iter()
                .map(|s| s.to_string())
                .collect(),
        }
    }
}

/// 可比较响应：状态码 + JSON body。
#[derive(Debug, Clone)]
struct ComparableResponse {
    status: u16,
    body: Value,
}

fn top_level_keys(body: &Value) -> BTreeSet<String> {
    body.as_object()
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default()
}

/// `body.results` → `(node_id, score)` 列表（缺字段/非数组 → 空）。
fn result_items(body: &Value) -> Vec<(String, f64)> {
    body.get("results")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .map(|it| {
                    let id = it
                        .get("node_id")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let score = it.get("score").and_then(|v| v.as_f64()).unwrap_or(0.0);
                    (id, score)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// 并列 score 连续分组内按 node_id 字典序重排（tie-break），返回规范化顺序。
/// 不重排不同 score 之间的顺序（顺序敏感）。
fn canonical_items(body: &Value) -> Vec<(String, f64)> {
    let items = result_items(body);
    let mut out: Vec<(String, f64)> = Vec::new();
    let mut i = 0;
    while i < items.len() {
        let s = items[i].1;
        let mut j = i;
        let mut group: Vec<(String, f64)> = Vec::new();
        while j < items.len() && (items[j].1 - s).abs() < 1e-12 {
            group.push(items[j].clone());
            j += 1;
        }
        group.sort_by(|a, b| a.0.cmp(&b.0));
        out.extend(group);
        i = j;
    }
    out
}

fn compare_dimension(
    dim: &Dim,
    expected: &ComparableResponse,
    actual: &ComparableResponse,
    cfg: &CompareConfig,
) -> bool {
    match dim {
        // 状态码：精确。
        Dim::Status => expected.status == actual.status,
        // 错误体形状：只比键名集合（不比 message 全文）。
        Dim::ErrorShape => top_level_keys(&expected.body) == top_level_keys(&actual.body),
        // 成功字段集：顶层键集合相等，扣除 exclude_fields。
        Dim::FieldSet => {
            let mut ek = top_level_keys(&expected.body);
            let mut ak = top_level_keys(&actual.body);
            for f in &cfg.exclude_fields {
                ek.remove(f);
                ak.remove(f);
            }
            ek == ak
        }
        // top-k id 序列：规范化后顺序相等。
        Dim::TopKIds => {
            let e = canonical_items(&expected.body);
            let a = canonical_items(&actual.body);
            e.len() == a.len()
                && e.iter()
                    .zip(a.iter())
                    .all(|((eid, _), (aid, _))| eid == aid)
        }
        // score：规范化顺序逐项容差比较。
        Dim::Score => {
            let e = canonical_items(&expected.body);
            let a = canonical_items(&actual.body);
            e.len() == a.len()
                && e.iter()
                    .zip(a.iter())
                    .all(|((_, es), (_, as_))| (es - as_).abs() <= cfg.tolerance)
        }
    }
}

/// 全维度比较：返回 (全匹配, 逐维度结果)。
fn compare(
    expected: &ComparableResponse,
    actual: &ComparableResponse,
    cfg: &CompareConfig,
) -> (bool, Vec<(Dim, bool)>) {
    let dims = [
        Dim::Status,
        Dim::ErrorShape,
        Dim::FieldSet,
        Dim::TopKIds,
        Dim::Score,
    ];
    let results: Vec<(Dim, bool)> = dims
        .iter()
        .map(|d| (d.clone(), compare_dimension(d, expected, actual, cfg)))
        .collect();
    let matched = results.iter().all(|(_, m)| *m);
    (matched, results)
}

// ─────────────────────────────────────────────────────────────────────────────
// 一致率 + 达标门 + 失败报告（§2.3）
// ─────────────────────────────────────────────────────────────────────────────

/// 阈值判定纯函数：`rate >= threshold`。
fn passes(rate: f64, threshold: f64) -> bool {
    rate >= threshold
}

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

fn make_ctx(clock: Rc<dyn Clock>, rl: RateLimitConfig) -> AppContext {
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(rl, clock),
    }
}

fn default_clock() -> (Rc<FixedClock>, Rc<dyn Clock>) {
    let c = Rc::new(FixedClock::new(0));
    let d: Rc<dyn Clock> = c.clone();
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
    for k in required {
        let path = k.as_str().expect("key 应为字符串");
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
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let mut ctx = make_ctx(clock, default_rl());
    let mut store = InMemoryStoreBackend::default();
    store.known.insert("known-1".to_string());
    ctx.store = Box::new(store);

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
