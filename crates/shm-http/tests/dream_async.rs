//! TASK-20261229-11 — R9-4 dream trigger/reset 后台化（硬要求 1–4 可证伪断言）。
//!
//! hermetic：FixedClock + 捕获/同步 spawner；不读 `$HOME`、不写 `data/`、不联网。

use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::Value;
use shm_engine::dream::{DreamSchedulerConfig, TriggerMode};
use shm_engine::{DreamError, DreamStep, MemberNode};
use shm_governance::audit::{AuditOperation, AuditTrace, BlockStats};
use shm_http::{
    AppContext, AuditBackend, Clock, DreamDataSource, DreamJob, DreamShared, DreamSpawner,
    FixedClock, HttpConfig, HttpRequest, InMemoryDreamCandidateStore, InMemoryRetrievalBackend,
    InMemoryWriterBackend, RateLimitConfig, RateLimiter, StoreBackend, TokenInfo,
    finalize_dream_run, handle, sync_spawner,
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

fn post(path: &str, body: &str) -> HttpRequest {
    HttpRequest::new("POST", path)
        .header("Authorization", "Bearer secret")
        .header("Content-Length", body.len().to_string())
        .json(body)
}

fn make_ctx(clock: Rc<dyn Clock>, dream: DreamShared, store: Box<dyn StoreBackend>) -> AppContext {
    AppContext {
        store,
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
        candidates: Arc::new(InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
    }
}

fn fixed_clock(t: u64) -> Rc<dyn Clock> {
    Rc::new(FixedClock::new(t))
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

fn take_job(jobs: &Arc<Mutex<Vec<DreamJob>>>) -> DreamJob {
    let mut g = jobs.lock().unwrap_or_else(|e| e.into_inner());
    assert!(!g.is_empty(), "期望已捕获后台 job");
    g.remove(0)
}

fn jobs_len(jobs: &Arc<Mutex<Vec<DreamJob>>>) -> usize {
    jobs.lock().unwrap_or_else(|e| e.into_inner()).len()
}

/// 计数假 audit（验证后台成功路径追加审计、stale 路径不追加）。
struct CountingAudit {
    appends: AtomicUsize,
}

impl AuditBackend for CountingAudit {
    fn trace(&self, _node_id: &str) -> Option<AuditTrace> {
        None
    }

    fn append(
        &self,
        _ops: &[AuditOperation],
        _stats: &BlockStats,
    ) -> Result<String, shm_http::SidecarError> {
        self.appends.fetch_add(1, Ordering::SeqCst);
        Ok("h".to_string())
    }
}

/// 仅暴露 `audit_backend` 的假 store（覆盖 `StoreBackend::audit_backend`）。
struct AuditStore {
    audit: Arc<dyn AuditBackend>,
}

impl StoreBackend for AuditStore {
    fn node_exists(&self, _id: &str) -> bool {
        false
    }

    fn audit_backend(&self) -> Option<Arc<dyn AuditBackend>> {
        Some(Arc::clone(&self.audit))
    }
}

/// 在 `load_nodes` panic 的数据源（硬要求 4：panic → abort_if_epoch + record_error("panic")）。
struct PanicSource;

impl DreamDataSource for PanicSource {
    fn load_nodes(&self) -> Vec<MemberNode> {
        panic!("injected dream source panic");
    }
}

fn default_scheduler_cfg() -> DreamSchedulerConfig {
    DreamSchedulerConfig {
        idle_timeout_seconds: 300.0,
        accum_threshold: 200,
        min_interval_seconds: 600.0,
    }
}

// ── #1 受理即回（非阻塞）+ drain 后收口（候选 + audit） ───────────────────
#[test]
fn trigger_accepts_immediately_and_drains_to_candidate_and_audit() {
    let audit = Arc::new(CountingAudit {
        appends: AtomicUsize::new(0),
    });
    let audit_dyn: Arc<dyn AuditBackend> = audit.clone();
    let (dream, jobs) = capture_shared();
    let ctx = make_ctx(
        fixed_clock(0),
        dream,
        Box::new(AuditStore { audit: audit_dyn }),
    );

    let resp = handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        resp.body,
        "{\"dream_id\":\"dream_0_1\",\"status\":\"running\",\"error\":null}"
    );
    // 捕获 spawner：job 尚未执行 → 8 步绝不能已在请求路径同步跑过。
    let snap = ctx.dream.snapshot();
    assert_eq!(snap.run_count, 0, "受理即回：8 步未跑，不得计数");
    assert!(snap.running, "后台 job 未收口前 is_running=true");
    assert_eq!(ctx.candidates.list(10).len(), 0, "后台未跑：无候选");
    assert_eq!(
        audit.appends.load(Ordering::SeqCst),
        0,
        "后台未跑：无审计块"
    );
    assert_eq!(jobs_len(&jobs), 1, "必须派发 1 个后台 job");

    // 手动执行捕获 job → 后台收口（count+1 + 候选落盘 + 审计 + 释放 is_running）。
    take_job(&jobs)();
    let snap = ctx.dream.snapshot();
    assert_eq!(snap.run_count, 1, "后台 complete 必须计数 +1");
    assert!(!snap.running, "完成后 is_running 必须释放");
    assert_eq!(snap.last_dream_time, Some(0.0));
    assert_eq!(ctx.dream.last_error(), None, "成功路径清 last_error");
    let cands = ctx.candidates.list(10);
    assert_eq!(cands.len(), 1, "后台收口必须落 1 条候选");
    assert_eq!(cands[0].dream_id, "dream_0_1", "候选 id == 响应 id");
    assert_eq!(
        audit.appends.load(Ordering::SeqCst),
        1,
        "后台成功必须追加 1 审计块"
    );
}

// ── #2 已运行再 trigger：返回当前 epoch id，不 bump、不 spawn ──────────────
#[test]
fn trigger_while_running_returns_current_epoch_without_spawn() {
    let (dream, jobs) = capture_shared();
    let ctx = make_ctx(
        fixed_clock(7),
        dream,
        Box::new(AuditStore {
            audit: Arc::new(CountingAudit {
                appends: AtomicUsize::new(0),
            }),
        }),
    );

    let r1 = handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    assert_eq!(
        r1.body,
        "{\"dream_id\":\"dream_7_1\",\"status\":\"running\",\"error\":null}"
    );
    assert_eq!(jobs_len(&jobs), 1);

    let r2 = handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    assert_eq!(r2.status, 200, "{}", r2.body);
    assert_eq!(
        r2.body, "{\"dream_id\":\"dream_7_1\",\"status\":\"running\",\"error\":null}",
        "已运行：返回当前 epoch（不 bump）、不 spawn"
    );
    assert_eq!(jobs_len(&jobs), 1, "拒绝分支不得派发新 job");
    assert_eq!(ctx.dream.snapshot().run_count, 0, "拒绝分支不得计数");
    assert_eq!(ctx.dream.current_epoch(), 1, "拒绝分支不得 bump epoch");
}

// ── #3 reset 竞态：旧 job 收口被 epoch 守卫整体吞掉（不 double-complete）───
#[test]
fn reset_in_flight_makes_old_job_finalize_stale_noop() {
    let audit = Arc::new(CountingAudit {
        appends: AtomicUsize::new(0),
    });
    let audit_dyn: Arc<dyn AuditBackend> = audit.clone();
    let (dream, jobs) = capture_shared();
    let ctx = make_ctx(
        fixed_clock(0),
        dream,
        Box::new(AuditStore { audit: audit_dyn }),
    );

    // 受理 1：epoch=1 → job1。
    let r1 = handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    assert_eq!(
        r1.body,
        "{\"dream_id\":\"dream_0_1\",\"status\":\"running\",\"error\":null}"
    );
    // reset：force_stop + 新 epoch=2 → job2。
    let r2 = handle(post("/dream/reset", "{}"), &admin_cfg(), &ctx);
    assert_eq!(r2.status, 200, "{}", r2.body);
    assert_eq!(
        r2.body,
        "{\"dream_id\":\"dream_0_2\",\"status\":\"running\",\"error\":null}"
    );
    assert_eq!(jobs_len(&jobs), 2, "两次受理各派发 1 个 job");
    assert_eq!(ctx.dream.current_epoch(), 2);

    // 旧 job1 先收口：stale → 零副作用（不计数、不落候选、不追加 audit、不清新 job 的 is_running）。
    take_job(&jobs)();
    let st = ctx.dream.state();
    assert_eq!(st.run_count, 0, "旧 job 收口不得误 +1");
    assert!(
        st.scheduler.is_running,
        "旧 job 收口不得误清新 job 的 is_running"
    );
    assert_eq!(ctx.candidates.list(10).len(), 0, "旧 job 不得落候选");
    assert_eq!(
        audit.appends.load(Ordering::SeqCst),
        0,
        "stale job 不追加 audit"
    );

    // 新 job2 收口：正常计数 + 候选 + audit。
    take_job(&jobs)();
    let st = ctx.dream.state();
    assert_eq!(st.run_count, 1, "只允许新 job 计数 +1");
    assert!(!st.scheduler.is_running);
    let cands = ctx.candidates.list(10);
    assert_eq!(cands.len(), 1);
    assert_eq!(cands[0].dream_id, "dream_0_2", "只认新 epoch 候选");
    assert_eq!(audit.appends.load(Ordering::SeqCst), 1);
}

// ── #4 后台 panic → abort_if_epoch + record_error("panic") + 不卡 is_running ─
#[test]
fn panic_in_background_job_aborts_and_records_error() {
    let dream = DreamShared::new(0.0)
        .with_source(Arc::new(PanicSource))
        .with_spawner(sync_spawner());
    let ctx = make_ctx(
        fixed_clock(0),
        dream,
        Box::new(AuditStore {
            audit: Arc::new(CountingAudit {
                appends: AtomicUsize::new(0),
            }),
        }),
    );

    let resp = handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        resp.body,
        "{\"dream_id\":\"dream_0_1\",\"status\":\"running\",\"error\":null}"
    );
    let st = ctx.dream.state();
    assert!(
        !st.scheduler.is_running,
        "panic 后 is_running 不得永久 true"
    );
    assert_eq!(st.run_count, 0, "panic 不得计数");
    assert_eq!(
        ctx.dream.last_error().as_deref(),
        Some("panic"),
        "panic 必须记 last_error"
    );
    assert_eq!(ctx.candidates.list(10).len(), 0, "panic 不得落候选");
}

// ── #5 stale Err：旧 epoch 的 abort/record_error 不得影响新 epoch ─────────
#[test]
fn stale_err_finalize_is_noop_and_new_epoch_err_records_error() {
    let ctx = make_ctx(
        fixed_clock(0),
        DreamShared::new(0.0),
        Box::new(AuditStore {
            audit: Arc::new(CountingAudit {
                appends: AtomicUsize::new(0),
            }),
        }),
    );
    let epoch1 = ctx.dream.begin_explicit().expect("受理 1");
    ctx.dream.force_stop();
    let epoch2 = ctx.dream.begin_explicit().expect("受理 2");
    assert_eq!((epoch1, epoch2), (1, 2));
    ctx.dream.record_error_if_epoch(epoch2, "keep-me");

    // 旧 epoch 的 Err 收口：stale → 不 abort 新 job、不覆盖 last_error、不计数。
    let resp = finalize_dream_run(
        Err(DreamError::StepFailed(DreamStep::Persist)),
        &ctx.dream,
        0,
        0.0,
        &*ctx.candidates,
        None,
        epoch1,
        "dream_0_1",
    );
    assert_eq!(resp.status, 200);
    let body: Value = serde_json::from_str(&resp.body).expect("json");
    assert_eq!(body["status"], "running", "stale 收口返回占位 running");
    assert!(
        ctx.dream.is_running(),
        "旧 epoch abort 不得清新 job 的 is_running"
    );
    assert_eq!(ctx.dream.snapshot().run_count, 0);
    assert_eq!(
        ctx.dream.last_error().as_deref(),
        Some("keep-me"),
        "旧 epoch 不得覆盖新 epoch 的 last_error"
    );

    // 新 epoch 的 Err：正常 abort + record_error("pipeline_failed") + 不计数。
    let resp2 = finalize_dream_run(
        Err(DreamError::StepFailed(DreamStep::Persist)),
        &ctx.dream,
        0,
        0.0,
        &*ctx.candidates,
        None,
        epoch2,
        "dream_0_2",
    );
    let body2: Value = serde_json::from_str(&resp2.body).expect("json");
    assert_eq!(body2["status"], "error");
    assert_eq!(body2["error"], "pipeline_failed");
    assert!(!ctx.dream.is_running());
    assert_eq!(ctx.dream.snapshot().run_count, 0);
    assert_eq!(ctx.dream.last_error().as_deref(), Some("pipeline_failed"));
}

// ── #6 调度线程 idle dream 也受 epoch 守卫（硬要求 3） ─────────────────────
#[test]
fn scheduler_idle_dream_completion_is_epoch_guarded() {
    let shared = DreamShared::new(1000.0);
    let cfg = default_scheduler_cfg();
    let now = 1000.0 + 600.0 + 1e-6;
    let (mode, epoch) = shared
        .tick_with_epoch(now, &cfg)
        .expect("推进 min_interval 后 idle 触发");
    assert_eq!(mode, TriggerMode::Idle);
    assert_eq!(epoch, 0, "调度线程 idle dream 未受理过 explicit → epoch=0");

    // 运行中 reset：force_stop + begin_explicit → epoch=1（新 job）。
    shared.force_stop();
    let new_epoch = shared.begin_explicit().expect("新 epoch 受理");
    assert_eq!(new_epoch, 1);
    assert!(shared.record_error_if_epoch(new_epoch, "keep-me"));

    // 旧 idle dream（epoch=0）完成：必须被 stale 守卫吞掉。
    assert!(
        !shared.complete_if_epoch(epoch, now),
        "旧 idle dream 收口必须返回 false"
    );
    let st = shared.state();
    assert!(
        st.scheduler.is_running,
        "旧 idle dream 不得误清新 job 的 is_running"
    );
    assert_eq!(st.run_count, 0, "旧 idle dream 不得误 +1");
    assert_eq!(
        st.last_error.as_deref(),
        Some("keep-me"),
        "旧 idle dream 不得误清 last_error"
    );
    // 旧 idle dream 的 abort 同样被守卫。
    assert!(!shared.abort_if_epoch(epoch, now));
    assert!(shared.is_running());

    // 新 epoch 正常收口：计数 +1、清 last_error。
    assert!(shared.complete_if_epoch(new_epoch, now));
    let st = shared.state();
    assert_eq!(st.run_count, 1);
    assert!(!st.scheduler.is_running);
    assert_eq!(st.last_error, None, "complete 清 last_error");
}

// ── #7 tick_with_epoch 与 tick 同语义（同一把锁内拿 epoch） ───────────────
#[test]
fn tick_with_epoch_matches_tick_semantics() {
    let cfg = default_scheduler_cfg();
    let shared = DreamShared::new(1000.0);
    // 启动首 tick（now=启动时刻）→ None。
    assert_eq!(shared.tick_with_epoch(1000.0, &cfg), None);
    // t+599 仍 None（min_interval 门限）。
    assert_eq!(shared.tick_with_epoch(1000.0 + 599.0, &cfg), None);
    // 推进 min_interval+ε → Some((Idle, 0))。
    let now = 1000.0 + 600.0 + 1e-6;
    assert_eq!(
        shared.tick_with_epoch(now, &cfg),
        Some((TriggerMode::Idle, 0))
    );
    // is_running=true 时再 tick → None。
    assert_eq!(shared.tick_with_epoch(9999.0, &cfg), None);
    assert!(shared.is_running());
}

// ── #8 后台 8 步真实成功：候选 stats 与显式路径一致（无回归） ────────────
#[test]
fn background_success_matches_inline_candidate_shape() {
    let dream = DreamShared::new(0.0).with_spawner(sync_spawner());
    let ctx = make_ctx(
        fixed_clock(0),
        dream,
        Box::new(AuditStore {
            audit: Arc::new(CountingAudit {
                appends: AtomicUsize::new(0),
            }),
        }),
    );
    let resp = handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let list = ctx.candidates.list(10);
    assert_eq!(list.len(), 1);
    let rec = ctx.candidates.get("dream_0_1").expect("候选可读");
    assert_eq!(rec.trigger_mode, "explicit");
    assert_eq!(rec.stats.get("created").copied(), Some(1));
    assert_eq!(
        rec.community_summaries.len(),
        rec.community_count,
        "候选摘要字段一致"
    );
    // 空源 → 1 社区（既有口径），BTreeMap stats 键齐全。
    let expected: BTreeMap<String, i64> = [
        ("created".to_string(), 1i64),
        ("updated".to_string(), 0),
        ("deleted".to_string(), 0),
    ]
    .into_iter()
    .collect();
    assert_eq!(rec.stats, expected);
}
