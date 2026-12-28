//! TASK-20261228-21 — R6 `/memories/dream/trigger` + `/dream/reset` + `/dream/notify`
//! （design §4 断言 1–12 + C 的 dream_id 唯一断言）。
//!
//! hermetic：`FixedClock` 驱动、无真 sleep、不读 `$HOME`、不写 `data/`、不联网。

use std::rc::Rc;
use std::sync::{Arc, Mutex};

use serde_json::Value;
use shm_engine::dream::DREAM_ORDER;
use shm_engine::{DreamError, DreamStep};
use shm_http::router::{ROUTES, RouteTarget};
use shm_http::{
    AppContext, Clock, DreamShared, EmptyDreamDataSource, FixedClock, HttpConfig, HttpRequest,
    InMemoryRetrievalBackend, InMemoryStoreBackend, InMemoryWriterBackend, RateLimitConfig,
    RateLimiter, TokenInfo, finalize_dream_run, handle, run_dream_pipeline,
};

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

fn make_ctx(clock: Rc<dyn Clock>, dream: DreamShared) -> AppContext {
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(
            RateLimitConfig {
                window: 60,
                max: 100,
                retry_after: 60,
            },
            clock,
        ),
        working_memory: shm_http::WorkingMemory::new(),
        dream,
    }
}

fn clock_at(t: u64) -> (Rc<FixedClock>, Rc<dyn Clock>) {
    let c = Rc::new(FixedClock::new(t));
    let d: Rc<dyn Clock> = c.clone();
    (c, d)
}

fn post(path: &str, body: &str) -> HttpRequest {
    HttpRequest::new("POST", path)
        .header("Authorization", "Bearer secret")
        .header("Content-Length", body.len().to_string())
        .json(body)
}

fn detail_only(body: &str) -> bool {
    let v: Value = serde_json::from_str(body).expect("422 body JSON");
    let keys: Vec<&String> = v.as_object().expect("object").keys().collect();
    keys.len() == 1 && keys[0] == "detail"
}

// ───────────────────────── #1 trigger 成功 ─────────────────────────

#[test]
fn trigger_runs_eight_steps_and_records_run() {
    let (_c, clock) = clock_at(0);
    let ctx = make_ctx(clock, DreamShared::new(0.0));
    let resp = handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        resp.body,
        "{\"dream_id\":\"dream_0_1\",\"status\":\"ok\",\"error\":null}"
    );
    let snap = ctx.dream.snapshot();
    assert_eq!(snap.run_count, 1, "complete 必须计数 +1");
    assert_eq!(snap.last_dream_time, Some(0.0), "last_run_time=now");
    assert!(!snap.running, "完成后 is_running 必须释放");
}

// ───────────────────────── #2 已运行 → running（不跑管线、不计数）──

#[test]
fn trigger_while_running_returns_running_without_increment() {
    let (_c, clock) = clock_at(0);
    let ctx = make_ctx(clock, DreamShared::new(0.0));
    assert!(ctx.dream.trigger_explicit().is_some(), "预置 running");
    let resp = handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        resp.body,
        "{\"dream_id\":\"dream_0_0\",\"status\":\"running\",\"error\":null}"
    );
    let st = ctx.dream.state();
    assert_eq!(st.run_count, 0, "拒绝分支不得计数");
    assert!(st.scheduler.is_running, "预置 is_running 保持 true");
}

// ───────────────────────── #3 trigger 503 ─────────────────────────

#[test]
fn trigger_unavailable_returns_503() {
    let (_c, clock) = clock_at(0);
    let ctx = make_ctx(clock, DreamShared::unavailable());
    let resp = handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(resp.body, "{\"detail\":\"Dream scheduler not available\"}");
    assert_eq!(ctx.dream.snapshot().run_count, 0);
}

// ───────────────────────── #4 8 步全序（DREAM_ORDER） ─────────────

#[test]
fn pipeline_executes_all_eight_steps_in_dream_order() {
    let sink: Arc<Mutex<Vec<_>>> = Arc::new(Mutex::new(Vec::new()));
    let report = run_dream_pipeline(0.0, &EmptyDreamDataSource, &sink).expect("8 步必须成功");
    assert_eq!(
        report.executed,
        DREAM_ORDER.to_vec(),
        "executed 必须是 DREAM_ORDER 全序 8 步"
    );
    assert_eq!(report.executed.len(), 8);
    // 诚实边界（D8）：空节点集上 `cluster` 仍按 `<2 节点 → 单社区` 基线产出空社区 `c0`，
    // Persist 步 stage 2 个节点（CommunityNode c0 + HyperedgeNode he_c0），0 条成员边。
    assert_eq!(report.created, 1, "空集单社区 c0");
    let staged = sink.lock().expect("sink");
    assert_eq!(staged.len(), 2, "CommunityNode + HyperedgeNode");
    assert!(
        staged
            .iter()
            .all(|q| !matches!(q, shm_store::Query::UpsertEdge { .. })),
        "空成员 → 无 HyperedgeMember 边"
    );
}

// ───────────────────────── #5 reset 清 running + 重新触发 ─────────

#[test]
fn reset_clears_running_and_retriggers() {
    let (_c, clock) = clock_at(0);
    let ctx = make_ctx(clock, DreamShared::new(0.0));
    assert!(ctx.dream.trigger_explicit().is_some(), "预置 running");
    assert!(ctx.dream.is_running());
    let resp = handle(post("/dream/reset", "{}"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        resp.body,
        "{\"dream_id\":\"dream_0_1\",\"status\":\"ok\",\"error\":null}"
    );
    let st = ctx.dream.state();
    assert_eq!(st.run_count, 1, "reset 必须重新触发并 complete 计数 +1");
    assert!(!st.scheduler.is_running, "reset 完成后释放 is_running");
}

// ───────────────────────── #6 reset 503 ─────────────────────────

#[test]
fn reset_unavailable_returns_503() {
    let (_c, clock) = clock_at(0);
    let ctx = make_ctx(clock, DreamShared::unavailable());
    let resp = handle(post("/dream/reset", "{}"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(resp.body, "{\"detail\":\"Dream scheduler not available\"}");
}

// ───────────────────────── #7 notify 累计 + 刷新活动时间 ───────────

#[test]
fn notify_accumulates_new_nodes_and_refreshes_activity() {
    let (c, clock) = clock_at(0);
    let ctx = make_ctx(clock, DreamShared::new(0.0));
    assert_eq!(ctx.dream.state().scheduler.new_node_count, 0);
    assert_eq!(ctx.dream.state().scheduler.last_activity_time, 0.0);

    c.set(50);
    let resp = handle(
        post(
            "/dream/notify",
            "{\"node_ids\":[\"a\",\"b\"],\"source\":\"x\"}",
        ),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(resp.body, "{\"status\":\"ok\",\"error\":null}");
    let st = ctx.dream.state();
    assert_eq!(st.scheduler.new_node_count, 2, "record_new_nodes(len)");
    assert_eq!(
        st.scheduler.last_activity_time, 50.0,
        "record_activity(now)"
    );

    // source 可选：缺省亦 200 且继续累计
    let resp = handle(
        post("/dream/notify", "{\"node_ids\":[\"c\"]}"),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(ctx.dream.state().scheduler.new_node_count, 3);
}

// ───────────────────────── #8 notify 非对象 / 缺 node_ids → 422 ───

#[test]
fn notify_rejects_non_object_and_missing_node_ids_422() {
    let (_c, clock) = clock_at(0);
    let ctx = make_ctx(clock, DreamShared::new(0.0));
    for body in ["[]", "{}", "{\"source\":\"x\"}"] {
        let resp = handle(post("/dream/notify", body), &admin_cfg(), &ctx);
        assert_eq!(resp.status, 422, "body {body}: {}", resp.body);
        assert!(detail_only(&resp.body), "body {body}: {}", resp.body);
    }
    assert_eq!(
        ctx.dream.state().scheduler.new_node_count,
        0,
        "422 不得累计节点"
    );
}

// ───────────────────────── #9 notify node_ids 非数组 / source 非串 → 422

#[test]
fn notify_rejects_non_array_node_ids_and_non_string_source_422() {
    let (_c, clock) = clock_at(0);
    let ctx = make_ctx(clock, DreamShared::new(0.0));
    for body in [
        "{\"node_ids\":\"abc\"}",
        "{\"node_ids\":1}",
        "{\"node_ids\":null}",
        "{\"node_ids\":[],\"source\":123}",
    ] {
        let resp = handle(post("/dream/notify", body), &admin_cfg(), &ctx);
        assert_eq!(resp.status, 422, "body {body}: {}", resp.body);
        assert!(detail_only(&resp.body), "body {body}: {}", resp.body);
    }
}

// ───────────────────────── #10 /dream/reset 已实现（非 501） ──────

#[test]
fn reset_route_is_implemented_not_placeholder() {
    let (_c, clock) = clock_at(0);
    let ctx = make_ctx(clock, DreamShared::new(0.0));
    let resp = handle(post("/dream/reset", "{}"), &admin_cfg(), &ctx);
    assert_ne!(
        resp.status, 501,
        "reset 不得再是 Placeholder: {}",
        resp.body
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert!(resp.body.contains("\"dream_id\""), "{}", resp.body);

    // 路由表侧：/dream/reset 为 Implemented，ROUTES 仍 67 条
    assert_eq!(ROUTES.len(), 67);
    let reset = ROUTES
        .iter()
        .find(|r| r.method == "POST" && r.template == "/dream/reset")
        .expect("/dream/reset 必须在 ROUTES");
    assert!(matches!(reset.target, RouteTarget::Implemented(_)));
}

// ───────────────────────── #11 golden 67 set-equal 不放宽 ─────────

#[test]
fn golden_route_count_remains_67_set_equal() {
    let text = include_str!("../../../golden/http_routes.json");
    let golden: Value = serde_json::from_str(text).expect("golden JSON");
    let list = golden.as_array().expect("array");
    assert_eq!(list.len(), 67, "golden 67 条不放宽");
    let ours: std::collections::BTreeSet<(String, String)> = ROUTES
        .iter()
        .map(|r| (r.method.to_string(), r.template.to_string()))
        .collect();
    let theirs: std::collections::BTreeSet<(String, String)> = list
        .iter()
        .map(|e| {
            (
                e["method"].as_str().expect("method").to_string(),
                e["path"].as_str().expect("path").to_string(),
            )
        })
        .collect();
    assert_eq!(ours, theirs, "ROUTES 与 golden 67 条必须 set-equal");
}

// ───────────────────────── #12 hermetic（FixedClock） ─────────────

#[test]
fn fixed_clock_drives_everything_without_sleep() {
    // 同一 FixedClock 秒内：两次 trigger（先 complete）→ dream_id 互异（P6/C）。
    let (_c, clock) = clock_at(0);
    let ctx = make_ctx(clock, DreamShared::new(0.0));
    let cfg = admin_cfg();

    let r1 = handle(post("/memories/dream/trigger", "{}"), &cfg, &ctx);
    assert_eq!(r1.status, 200, "{}", r1.body);
    let b1: Value = serde_json::from_str(&r1.body).expect("json");
    assert_eq!(b1["dream_id"], "dream_0_1");

    let r2 = handle(post("/memories/dream/trigger", "{}"), &cfg, &ctx);
    assert_eq!(r2.status, 200, "{}", r2.body);
    let b2: Value = serde_json::from_str(&r2.body).expect("json");
    assert_eq!(b2["dream_id"], "dream_0_2");
    assert_ne!(
        b1["dream_id"], b2["dream_id"],
        "同秒两次 trigger 的 dream_id 必须互异"
    );
    assert_eq!(ctx.dream.snapshot().run_count, 2);
}

// ───────────────────────── #13 管线 Err → error + abort 不计数 ────

#[test]
fn pipeline_error_aborts_without_counting() {
    let (_c, clock) = clock_at(0);
    let ctx = make_ctx(clock, DreamShared::new(0.0));
    assert!(ctx.dream.trigger_explicit().is_some(), "预置 running");

    let resp = finalize_dream_run(
        Err(DreamError::StepFailed(DreamStep::Persist)),
        &ctx.dream,
        0,
        0.0,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        resp.body,
        "{\"dream_id\":\"dream_0_0\",\"status\":\"error\",\"error\":\"pipeline_failed\"}"
    );
    let snap = ctx.dream.snapshot();
    assert!(!snap.running, "abort 必须释放 is_running");
    assert_eq!(snap.run_count, 0, "失败不得计数");
    assert_eq!(snap.last_dream_time, None, "失败不得算作已跑过");
}
