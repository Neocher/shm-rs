//! TASK-20261228-21 — R6 `/memories/dream/trigger` + `/dream/reset` + `/dream/notify`
//! （design §4 断言 1–12 + C 的 dream_id 唯一断言）。
//!
//! hermetic：`FixedClock` 驱动、无真 sleep、不读 `$HOME`、不写 `data/`、不联网。

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use serde_json::Value;
use shm_engine::dream::DREAM_ORDER;
use shm_engine::{DreamError, DreamStep, MemberNode};
use shm_http::router::{ROUTES, RouteTarget};
use shm_http::{
    AppContext, Clock, DreamDataSource, DreamJob, DreamShared, DreamSpawner, EmptyDreamDataSource,
    FixedClock, HttpConfig, HttpRequest, InMemoryRetrievalBackend, InMemoryStoreBackend,
    InMemoryWriterBackend, RateLimitConfig, RateLimiter, TokenInfo, finalize_dream_run, handle,
    run_dream_pipeline, sync_spawner,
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

fn make_ctx(clock: Arc<dyn Clock>, dream: DreamShared) -> AppContext {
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
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}

/// 捕获 spawner：把派发的 job 存起来不执行（确定性「非阻塞」证明，零 sleep/零真线程）。
fn capture_shared() -> (DreamShared, Arc<Mutex<Vec<DreamJob>>>) {
    let jobs: Arc<Mutex<Vec<DreamJob>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&jobs);
    let spawner: DreamSpawner = Arc::new(move |job| {
        sink.lock().unwrap_or_else(|e| e.into_inner()).push(job);
    });
    (DreamShared::new(0.0).with_spawner(spawner), jobs)
}

/// 手动执行已捕获的全部后台 job。
fn drain_jobs(jobs: &Arc<Mutex<Vec<DreamJob>>>) {
    let taken: Vec<DreamJob> = std::mem::take(&mut *jobs.lock().unwrap_or_else(|e| e.into_inner()));
    for job in taken {
        job();
    }
}

fn clock_at(t: u64) -> (Arc<FixedClock>, Arc<dyn Clock>) {
    let c = Arc::new(FixedClock::new(t));
    let d: Arc<dyn Clock> = c.clone();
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
    // R9-4：#1 受理即回 running（8 步不在请求路径上同步执行）；手动 drain 后收口。
    let (_c, clock) = clock_at(0);
    let (dream, jobs) = capture_shared();
    let ctx = make_ctx(clock, dream);
    let resp = handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        resp.body,
        "{\"dream_id\":\"dream_0_1\",\"status\":\"running\",\"error\":null}"
    );
    let snap = ctx.dream.snapshot();
    assert_eq!(snap.run_count, 0, "受理即回：8 步尚未跑，不得计数");
    assert!(snap.running, "后台 job 未收口前 is_running=true");
    assert_eq!(
        jobs.lock().unwrap_or_else(|e| e.into_inner()).len(),
        1,
        "必须派发 1 个后台 job"
    );
    assert_eq!(ctx.candidates.list(10).len(), 0, "后台未跑：无候选");

    // 手动执行捕获 job → 后台收口（count+1 + 候选落盘 + 释放 is_running）。
    drain_jobs(&jobs);
    let snap = ctx.dream.snapshot();
    assert_eq!(snap.run_count, 1, "后台 complete 必须计数 +1");
    assert_eq!(snap.last_dream_time, Some(0.0), "last_run_time=now");
    assert!(!snap.running, "完成后 is_running 必须释放");
    let cands = ctx.candidates.list(10);
    assert_eq!(cands.len(), 1, "后台收口必须落 1 条候选");
    assert_eq!(cands[0].dream_id, "dream_0_1", "候选 id == 响应 id");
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
    let run = run_dream_pipeline(0.0, &EmptyDreamDataSource, &sink).expect("8 步必须成功");
    let report = &run.report;
    assert_eq!(
        report.executed,
        DREAM_ORDER.to_vec(),
        "executed 必须是 DREAM_ORDER 全序 8 步"
    );
    assert_eq!(report.executed.len(), 8);
    // 空节点集：没有社区，Persist 不写任何节点。
    assert_eq!(report.created, 0);
    let staged = sink.lock().expect("sink");
    assert!(staged.is_empty());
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
    // R9-4：reset 清 running + 新 epoch 受理（dream_0_1）→ 异步 running；drain 后计数 +1。
    let (_c, clock) = clock_at(0);
    let (dream, jobs) = capture_shared();
    let ctx = make_ctx(clock, dream);
    assert!(ctx.dream.trigger_explicit().is_some(), "预置 running");
    assert!(ctx.dream.is_running());
    let resp = handle(post("/dream/reset", "{}"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        resp.body,
        "{\"dream_id\":\"dream_0_1\",\"status\":\"running\",\"error\":null}"
    );
    let st = ctx.dream.state();
    assert_eq!(st.run_count, 0, "受理即回：drain 前不计数");
    assert!(st.scheduler.is_running, "新 job 受理后 is_running=true");
    assert_eq!(
        jobs.lock().unwrap_or_else(|e| e.into_inner()).len(),
        1,
        "reset 必须派发新 job"
    );

    drain_jobs(&jobs);
    let st = ctx.dream.state();
    assert_eq!(st.run_count, 1, "reset 后台 complete 计数 +1");
    assert!(!st.scheduler.is_running, "reset 收口后释放 is_running");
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
    let ctx = make_ctx(clock, DreamShared::new(0.0).with_spawner(sync_spawner()));
    let resp = handle(post("/dream/reset", "{}"), &admin_cfg(), &ctx);
    assert_ne!(
        resp.status, 501,
        "reset 不得再是 Placeholder: {}",
        resp.body
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert!(resp.body.contains("\"dream_id\""), "{}", resp.body);

    // 路由表侧：/dream/reset 为 Implemented，ROUTES 仍 72 条
    assert_eq!(ROUTES.len(), 72);
    let reset = ROUTES
        .iter()
        .find(|r| r.method == "POST" && r.template == "/dream/reset")
        .expect("/dream/reset 必须在 ROUTES");
    assert!(matches!(reset.target, RouteTarget::Implemented(_)));
}

// ───────────────────────── #11 golden 72 set-equal 不放宽 ─────────

#[test]
fn golden_route_count_remains_68_set_equal() {
    let text = include_str!("../../../golden/http_routes.json");
    let golden: Value = serde_json::from_str(text).expect("golden JSON");
    let list = golden.as_array().expect("array");
    assert_eq!(list.len(), 72, "golden 72 条不放宽");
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
    assert_eq!(ours, theirs, "ROUTES 与 golden 72 条必须 set-equal");
}

// ───────────────────────── #12 hermetic（FixedClock） ─────────────

#[test]
fn fixed_clock_drives_everything_without_sleep() {
    // 同一 FixedClock 秒内：两次受理（同步 spawner 内联收口）→ dream_id 互异（P3 epoch 唯一）。
    let (_c, clock) = clock_at(0);
    let ctx = make_ctx(clock, DreamShared::new(0.0).with_spawner(sync_spawner()));
    let cfg = admin_cfg();

    let r1 = handle(post("/memories/dream/trigger", "{}"), &cfg, &ctx);
    assert_eq!(r1.status, 200, "{}", r1.body);
    let b1: Value = serde_json::from_str(&r1.body).expect("json");
    assert_eq!(b1["dream_id"], "dream_0_1");
    assert_eq!(b1["status"], "running", "受理响应恒 running");

    let r2 = handle(post("/memories/dream/trigger", "{}"), &cfg, &ctx);
    assert_eq!(r2.status, 200, "{}", r2.body);
    let b2: Value = serde_json::from_str(&r2.body).expect("json");
    assert_eq!(b2["dream_id"], "dream_0_2");
    assert_eq!(b2["status"], "running", "受理响应恒 running");
    assert_ne!(
        b1["dream_id"], b2["dream_id"],
        "同秒两次受理的 dream_id 必须互异"
    );
    assert_eq!(ctx.dream.snapshot().run_count, 2);
}

// ───────────────────────── #13 管线 Err → error + abort 不计数 ────

#[test]
fn pipeline_error_aborts_without_counting() {
    let (_c, clock) = clock_at(0);
    let ctx = make_ctx(clock, DreamShared::new(0.0));
    let epoch = ctx.dream.begin_explicit().expect("受理");

    let resp = finalize_dream_run(
        Err(DreamError::StepFailed(DreamStep::Persist)),
        &ctx.dream,
        0,
        0.0,
        &*ctx.candidates,
        None,
        epoch,
        "dream_0_1",
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        resp.body,
        "{\"dream_id\":\"dream_0_1\",\"status\":\"error\",\"error\":\"pipeline_failed\"}"
    );
    let snap = ctx.dream.snapshot();
    assert!(!snap.running, "abort 必须释放 is_running");
    assert_eq!(snap.run_count, 0, "失败不得计数");
    assert_eq!(snap.last_dream_time, None, "失败不得算作已跑过");
    assert_eq!(
        ctx.dream.last_error().as_deref(),
        Some("pipeline_failed"),
        "失败必须记录 last_error"
    );
    assert_eq!(ctx.candidates.list(10).len(), 0, "失败不得落候选");
}

// ───────────────────────── #14 假源空 → 仍 Ok（run.report.created==0）────
struct EmptyFakeSource;

impl DreamDataSource for EmptyFakeSource {
    fn load_nodes(&self) -> Vec<MemberNode> {
        Vec::new()
    }
}

#[test]
fn empty_fake_source_yields_ok_without_communities() {
    let sink: Arc<Mutex<Vec<_>>> = Arc::new(Mutex::new(Vec::new()));
    let run = run_dream_pipeline(0.0, &EmptyFakeSource, &sink).expect("空源必须 Ok");
    assert_eq!(run.report.created, 0, "空集没有社区");
    assert_eq!(run.report.executed, DREAM_ORDER.to_vec());
}

// ───────────────────────── #12 GATHER τ 衰减真实生效 ──────────────────
struct TwoOldNodesSource {
    now: f64,
}

impl DreamDataSource for TwoOldNodesSource {
    fn load_nodes(&self) -> Vec<MemberNode> {
        // 2 节点、距 now 15 天（tau = exp(-0.5) ≈ 0.6065；protected）。
        let created_at = self.now - 15.0 * 86_400.0;
        vec![
            MemberNode {
                id: "n1".to_string(),
                content: "alpha".to_string(),
                created_at,
                tau_value: 1.0,
                protected: true,
                quarantine: false,
                superseded: false,
                scope: String::new(),
                embedding: None,
            },
            MemberNode {
                id: "n2".to_string(),
                content: "beta".to_string(),
                created_at,
                tau_value: 1.0,
                protected: true,
                quarantine: false,
                superseded: false,
                scope: String::new(),
                embedding: None,
            },
        ]
    }
}

#[test]
fn gather_applies_tau_decay_from_source_nodes() {
    let now = 10_000.0;
    let sink: Arc<Mutex<Vec<_>>> = Arc::new(Mutex::new(Vec::new()));
    let run = run_dream_pipeline(now, &TwoOldNodesSource { now }, &sink).expect("8 步成功");
    assert_eq!(run.ctx.nodes.len(), 2, "受保护节点保留在终态 ctx");
    let expected = (-0.5_f64).exp();
    for n in &run.ctx.nodes {
        assert!(
            n.tau_value < 1.0,
            "GATHER 必须用 tau_value(now, created_at) 覆盖初始 τ: {}",
            n.tau_value
        );
        assert!(
            (n.tau_value - expected).abs() < 1e-9,
            "tau={} expected={expected}",
            n.tau_value
        );
    }
}

// ───────────────────────── #13 PRUNE Hebbian/tau 衰减真实接线 ──────────
struct LowTauConnectionSource {
    now: f64,
}

impl DreamDataSource for LowTauConnectionSource {
    fn load_nodes(&self) -> Vec<MemberNode> {
        // a：极老（tau≈0，<0.1，靠 protected 保留）；b：新（tau=1.0）。
        vec![
            MemberNode {
                id: "a".to_string(),
                content: "old".to_string(),
                created_at: self.now - 10_000_000.0,
                tau_value: 1.0,
                protected: true,
                quarantine: false,
                superseded: false,
                scope: String::new(),
                embedding: None,
            },
            MemberNode {
                id: "b".to_string(),
                content: "new".to_string(),
                created_at: self.now,
                tau_value: 1.0,
                protected: true,
                quarantine: false,
                superseded: false,
                scope: String::new(),
                embedding: None,
            },
        ]
    }

    fn load_connections(&self) -> BTreeMap<String, BTreeMap<String, f64>> {
        let mut map: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
        let mut a_conns: BTreeMap<String, f64> = BTreeMap::new();
        a_conns.insert("b".to_string(), 0.5);
        map.insert("a".to_string(), a_conns);
        map
    }
}

#[test]
fn prune_applies_hebbian_tau_decay_to_connections() {
    let now = 10_000.0;
    let sink: Arc<Mutex<Vec<_>>> = Arc::new(Mutex::new(Vec::new()));
    let run = run_dream_pipeline(now, &LowTauConnectionSource { now }, &sink).expect("8 步成功");
    let w = run
        .ctx
        .connections
        .get("a")
        .and_then(|c| c.get("b"))
        .copied()
        .expect("a→b 连接在 PRUNE 后仍存在");
    assert!(
        w < 0.5 && w > 0.0,
        "低 τ 节点连接必须被 tau_decay_connections 衰减（weight={w}，原 0.5）"
    );
    // 衰减因子 = tau_a / 0.1（tau_a = exp(-10000000/2592000) ≈ 0.02）。
    let tau_a = (-10_000_000.0_f64 / (30.0 * 86_400.0)).exp();
    assert!((w - 0.5 * tau_a / 0.1).abs() < 1e-12, "weight={w}");
}

// ───────────────────────── #15 finalize Ok → 候选落库 id 一致 ─────────
#[test]
fn finalize_ok_saves_candidate_with_matching_dream_id() {
    let (_c, clock) = clock_at(0);
    let ctx = make_ctx(clock, DreamShared::new(0.0));
    let epoch = ctx.dream.begin_explicit().expect("受理（finalize 只收口）");
    let sink: Arc<Mutex<Vec<_>>> = Arc::new(Mutex::new(Vec::new()));
    let run = run_dream_pipeline(0.0, &EmptyDreamDataSource, &sink).expect("8 步成功");
    let resp = finalize_dream_run(
        Ok(run),
        &ctx.dream,
        0,
        0.0,
        &*ctx.candidates,
        None,
        epoch,
        "dream_0_1",
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let body: Value = serde_json::from_str(&resp.body).expect("json");
    let id = body["dream_id"].as_str().expect("dream_id");
    assert_eq!(id, "dream_0_1");
    let list = ctx.candidates.list(10);
    assert_eq!(list.len(), 1, "finalize Ok 必须落 1 条候选");
    assert_eq!(list[0].dream_id, id, "候选 dream_id == 响应 id");
    let rec = ctx.candidates.get(id).expect("候选可 get");
    assert!(!rec.applied && !rec.discarded);
    assert_eq!(rec.trigger_mode, "explicit");
    assert_eq!(rec.stats.get("created").copied(), Some(0));
    assert_eq!(ctx.dream.snapshot().run_count, 1);
}
