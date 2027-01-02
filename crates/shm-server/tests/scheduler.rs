//! TASK-20261228-20 — R6 后台调度线程 + `/health` dream 键（design §4 断言 1–12）。
//!
//! hermetic：全程 `ManualClock`（`AtomicU64` 存 `f64::to_bits`，无 Cell）驱动，不真
//! sleep 300/600；线程测试 tick = 2ms 且断言 `stop_and_join` 有界（< 1s）。

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use shm_engine::MemberNode;
use shm_engine::dream::{DREAM_ORDER, DreamSchedulerConfig, TriggerMode};
use shm_http::{
    AppContext, Clock, DreamDataSource, DreamShared, FixedClock, HttpConfig, HttpRequest,
    InMemoryRetrievalBackend, InMemoryStoreBackend, InMemoryWriterBackend, RateLimitConfig,
    RateLimiter, WorkingMemory, handle, test_context,
};
use shm_server::scheduler::{
    self, DreamRunner, NoopDreamRunner, NowFn, PipelineDreamRunner, spawn_scheduler,
};

fn default_cfg() -> DreamSchedulerConfig {
    DreamSchedulerConfig::default()
}

/// ManualClock：`AtomicU64` 存 `f64::to_bits`（跨线程安全，不用 `Cell`）。
#[derive(Clone)]
struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
    fn new(start: f64) -> Self {
        Self(Arc::new(AtomicU64::new(start.to_bits())))
    }

    fn set(&self, t: f64) {
        self.0.store(t.to_bits(), Ordering::SeqCst);
    }

    fn get(&self) -> f64 {
        f64::from_bits(self.0.load(Ordering::SeqCst))
    }

    fn now_fn(&self) -> NowFn {
        let clock = self.clone();
        Arc::new(move || clock.get())
    }
}

fn ctx_with_dream(dream: DreamShared) -> AppContext {
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(1000));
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
        working_memory: WorkingMemory::new(),
        dream,
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}

/// 带上限的轮询等待（线程测试用；不依赖 sleep 长值）。
fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    cond()
}

// ── #1 初始 health() 默认值 ────────────────────────────────────────────────
#[test]
fn initial_health_shows_defaults() {
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(1000));
    let ctx = test_context(clock);
    let resp = handle(
        HttpRequest::new("GET", "/health"),
        &HttpConfig::default(),
        &ctx,
    );
    assert_eq!(resp.status, 200);
    assert!(
        resp.body.contains("\"dream_scheduler_running\":false"),
        "body={}",
        resp.body
    );
    assert!(
        resp.body.contains("\"last_dream_time\":null"),
        "body={}",
        resp.body
    );
    assert!(
        resp.body.contains("\"dream_run_count\":0"),
        "body={}",
        resp.body
    );
    assert!(
        resp.body.contains("\"write_queue\":{}"),
        "body={}",
        resp.body
    );
}

// ── #2 启动首 tick（now=启动时刻）→ None（抓「启动即触发」）─────────────────
#[test]
fn first_tick_at_start_is_none() {
    let cfg = default_cfg();
    let shared = DreamShared::new(1000.0);
    assert_eq!(shared.tick(1000.0, &cfg), None);
    assert!(!shared.is_running());
    // 首轮受 min_interval（600s）门限：t+599 仍 None（A2/D6）。
    assert_eq!(shared.tick(1000.0 + 599.0, &cfg), None);
}

// ── #3 推进 min_interval+ε → Some(Idle) 且 is_running=true ─────────────────
#[test]
fn tick_after_min_interval_triggers_idle() {
    let cfg = default_cfg();
    let shared = DreamShared::new(1000.0);
    let now = 1000.0 + 600.0 + 1e-6;
    assert_eq!(shared.tick(now, &cfg), Some(TriggerMode::Idle));
    assert!(shared.is_running());
    assert!(shared.state().scheduler.is_running);
    assert!(shared.snapshot().running);
}

// ── #4 is_running=true 时再 tick → None（无并发重叠）───────────────────────
#[test]
fn tick_while_running_is_none() {
    let cfg = default_cfg();
    let shared = DreamShared::new(1000.0);
    assert_eq!(shared.tick(1600.01, &cfg), Some(TriggerMode::Idle));
    assert_eq!(shared.tick(9999.0, &cfg), None);
    assert!(shared.is_running());
}

// ── #5 complete / finish 语义 + 计数（抓 finally 语义 / 计数未增）───────────
#[test]
fn complete_sets_finally_semantics_and_counts() {
    let cfg = default_cfg();
    let shared = DreamShared::new(1000.0);
    shared.record_new_nodes(7);
    let now = 1600.25;
    assert_eq!(shared.tick(now, &cfg), Some(TriggerMode::Idle));
    shared.complete(now);
    let st = shared.state();
    assert!(!st.scheduler.is_running);
    assert_eq!(st.scheduler.last_run_time, now);
    assert_eq!(st.scheduler.new_node_count, 0);
    assert!(st.has_run);
    assert_eq!(st.run_count, 1);
    let snap = shared.snapshot();
    assert!(!snap.running);
    assert_eq!(snap.last_dream_time, Some(now));
    assert_eq!(snap.run_count, 1);
}

// ── #6 record_new_nodes(200) → Some(Accum)（accum 阈值 >=）─────────────────
#[test]
fn accum_threshold_200_triggers_accum() {
    let cfg = default_cfg();
    let shared = DreamShared::new(1000.0);
    // 最近活动（写路径语义）：idle 未超时不抢在 accum 之前。
    shared.record_activity(1400.0);
    shared.record_new_nodes(200);
    assert_eq!(shared.tick(1600.01, &cfg), Some(TriggerMode::Accum));
}

// ── #7 record_new_nodes(199) → None（阈值边界 < 200 严格）──────────────────
#[test]
fn accum_199_does_not_trigger() {
    let cfg = default_cfg();
    let shared = DreamShared::new(1000.0);
    shared.record_activity(1400.0);
    shared.record_new_nodes(199);
    assert_eq!(shared.tick(1600.01, &cfg), None);
    assert!(!shared.is_running());
}

// ── #8 min_interval 内 tick（即使 idle 已超时）→ None（严格 <）─────────────
#[test]
fn within_min_interval_is_none_even_if_idle() {
    let cfg = default_cfg();
    let shared = DreamShared::new(1000.0);
    // idle_time = 310 > 300，但间隔 310 < 600 → 拒绝。
    assert_eq!(shared.tick(1000.0 + 310.0, &cfg), None);
    assert!(!shared.is_running());
    assert_eq!(shared.tick(1000.0 + 600.0 - 1e-9, &cfg), None);
}

// ── #9 经 shm_http::handle 端到端：running=true + 18 必现键齐全 ────────────
#[test]
fn health_end_to_end_running_true_and_all_18_keys() {
    let cfg = default_cfg();
    let shared = DreamShared::new(1000.0);
    assert_eq!(shared.tick(1600.01, &cfg), Some(TriggerMode::Idle));
    assert!(shared.is_running());
    let ctx = ctx_with_dream(shared);
    let resp = handle(
        HttpRequest::new("GET", "/health"),
        &HttpConfig::default(),
        &ctx,
    );
    assert_eq!(resp.status, 200);
    assert!(
        resp.body.contains("\"dream_scheduler_running\":true"),
        "body={}",
        resp.body
    );
    const REQUIRED: [&str; 18] = [
        "status",
        "graph_connected",
        "faiss_loaded",
        "dream_scheduler_running",
        "timestamp",
        "version",
        "version_name",
        "uptime_seconds",
        "vector_index_size",
        "faiss_index_size",
        "chain_verified",
        "node_count",
        "hyperedge_count",
        "last_dream_time",
        "dream_run_count",
        "circuit_breaker",
        "memory_status",
        "write_queue",
    ];
    for key in REQUIRED {
        let needle = format!("\"{key}\":");
        assert!(
            resp.body.contains(&needle),
            "missing health key {key}: {}",
            resp.body
        );
    }
}

// ── #10 线程 spawn + stop_and_join：join 有界、run_count 停止增长 ───────────
#[test]
fn thread_spawn_and_stop_and_join_is_bounded_and_counts_stop() {
    let cfg = default_cfg();
    let clock = ManualClock::new(0.0);
    let shared = DreamShared::new(0.0);
    clock.set(600.0);
    let handle = spawn_scheduler(
        shared.clone(),
        cfg,
        Duration::from_millis(2),
        clock.now_fn(),
        Box::new(NoopDreamRunner),
    );
    assert!(
        wait_until(Duration::from_secs(2), || shared.snapshot().run_count >= 1),
        "scheduler thread never completed a run"
    );
    let started = Instant::now();
    handle.stop_and_join();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(1),
        "stop_and_join took {elapsed:?} (must be bounded)"
    );
    let snap = shared.snapshot();
    assert_eq!(snap.run_count, 1);
    assert_eq!(snap.last_dream_time, Some(600.0));
    assert!(!snap.running);
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(
        shared.snapshot().run_count,
        1,
        "run_count must stop growing after stop_and_join"
    );
}

// ── #11 runner panic → 线程不退出、后续 tick 仍触发（抓 panic 静默死亡）──────
struct PanicOnceRunner {
    calls: Arc<AtomicUsize>,
}

impl DreamRunner for PanicOnceRunner {
    fn run(&mut self, _mode: TriggerMode, _now: f64) {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            panic!("injected runner panic");
        }
    }
}

/// 计数数据源（#16/#17）：记录 `load_nodes` 调用次数，返回 1 个受保护节点。
struct CountingSource {
    loads: Arc<AtomicUsize>,
    now: f64,
}

impl DreamDataSource for CountingSource {
    fn load_nodes(&self) -> Vec<MemberNode> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        vec![MemberNode {
            id: "n1".to_string(),
            content: "alpha".to_string(),
            created_at: self.now,
            tau_value: 1.0,
            protected: true,
            quarantine: false,
            superseded: false,
            scope: String::new(),
            embedding: None,
        }]
    }
}

// ── #16 PipelineDreamRunner::run → 真跑 8 步 + last_report Some + load_nodes 被调 ──
#[test]
fn pipeline_runner_runs_eight_steps_and_records_last_report() {
    let loads = Arc::new(AtomicUsize::new(0));
    let mut runner = PipelineDreamRunner::new(Box::new(CountingSource {
        loads: loads.clone(),
        now: 600.0,
    }));
    let handle = runner.last_report_handle();
    assert!(
        handle.lock().expect("lock").is_none(),
        "初始 last_report 必须为 None"
    );
    let after = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&after);
    runner = runner.with_after_run(Box::new(move || {
        seen.fetch_add(1, Ordering::SeqCst);
    }));
    runner.run(TriggerMode::Idle, 600.0);
    assert_eq!(after.load(Ordering::SeqCst), 1, "每轮跑完执行一次收尾");
    assert_eq!(
        loads.load(Ordering::SeqCst),
        1,
        "PipelineDreamRunner::run 必须调 load_nodes"
    );
    let slot = handle.lock().expect("lock");
    let run = slot.as_ref().expect("Ok 后 last_report 必须 Some");
    assert_eq!(run.report.executed, DREAM_ORDER.to_vec(), "8 步全序");
    assert_eq!(run.ctx.nodes.len(), 1, "数据源节点进入 ctx");
}

// ── #17 idle 触发 → tick→run→complete → run_count+1 + last_dream_time Some ──
#[test]
fn scheduler_thread_with_pipeline_runner_counts_and_records_time() {
    let cfg = default_cfg();
    let clock = ManualClock::new(0.0);
    let shared = DreamShared::new(0.0);
    let loads = Arc::new(AtomicUsize::new(0));
    clock.set(600.0);
    let runner = PipelineDreamRunner::new(Box::new(CountingSource {
        loads: loads.clone(),
        now: 0.0,
    }));
    let handle = spawn_scheduler(
        shared.clone(),
        cfg,
        Duration::from_millis(2),
        clock.now_fn(),
        Box::new(runner),
    );
    assert!(
        wait_until(Duration::from_secs(2), || shared.snapshot().run_count >= 1),
        "scheduler thread never completed a pipeline run"
    );
    let started = Instant::now();
    handle.stop_and_join();
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "stop_and_join must be bounded"
    );
    let snap = shared.snapshot();
    assert!(
        loads.load(Ordering::SeqCst) >= 1,
        "load_nodes 必须被调度线程调用"
    );
    assert!(snap.run_count >= 1, "idle 触发后 run_count 自增");
    assert_eq!(snap.last_dream_time, Some(600.0), "last_dream_time 变 Some");
}

#[test]
fn runner_panic_does_not_kill_thread_and_later_tick_triggers() {
    let cfg = default_cfg();
    let clock = ManualClock::new(0.0);
    let shared = DreamShared::new(0.0);
    let calls = Arc::new(AtomicUsize::new(0));
    clock.set(600.0);
    let handle = spawn_scheduler(
        shared.clone(),
        cfg,
        Duration::from_millis(2),
        clock.now_fn(),
        Box::new(PanicOnceRunner {
            calls: calls.clone(),
        }),
    );
    // 第一次触发 → runner panic；等到 abort 已释放 is_running。
    assert!(
        wait_until(Duration::from_secs(2), || {
            calls.load(Ordering::SeqCst) >= 1 && !shared.is_running()
        }),
        "first tick never triggered / panic never aborted"
    );
    assert_eq!(
        shared.snapshot().run_count,
        0,
        "panicked run must not be counted"
    );
    // 线程仍活着：推进 min_interval 后后续 tick 再次触发并成功完成。
    clock.set(1200.0);
    assert!(
        wait_until(Duration::from_secs(2), || {
            calls.load(Ordering::SeqCst) >= 2
        }),
        "thread died after panic: calls={}",
        calls.load(Ordering::SeqCst)
    );
    let started = Instant::now();
    handle.stop_and_join();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(1),
        "stop_and_join took {elapsed:?}"
    );
    let snap = shared.snapshot();
    assert_eq!(snap.run_count, 1);
    assert_eq!(snap.last_dream_time, Some(1200.0));
}

// ── #12 全程 ManualClock 驱动、无真 sleep（大时间跳跃 100 轮 < 500ms）────────
#[test]
fn manual_clock_drives_ticks_without_real_sleep() {
    let cfg = default_cfg();
    let clock = ManualClock::new(0.0);
    let shared = DreamShared::new(0.0);
    let started = Instant::now();
    let mut runs = 0usize;
    for i in 1..=100u32 {
        clock.set(f64::from(i) * 600.0);
        let now = clock.get();
        if shared.tick(now, &cfg).is_some() {
            shared.complete(now);
            runs += 1;
        }
    }
    assert_eq!(runs, 100, "every 600s step must trigger once");
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "manual clock must not sleep: {elapsed:?}"
    );
}

// ── 附：#13 main 用的 dream 配置读取（缺省 300/200/600；P5 只读记录）────────
#[test]
fn dream_config_read_from_config_and_defaults() {
    use shm_server::config::Config;

    let dir = std::env::temp_dir();
    let path = dir.join(format!("shm-dream-cfg-{}.yaml", std::process::id()));
    std::fs::write(
        &path,
        "dream:\n  idle_timeout_seconds: 11\n  accum_threshold: 22\n  min_interval_seconds: 33\n  max_dream_duration_seconds: 44\n  cpu_affinity_low_priority: false\n  memory_limit_mb: 55\n",
    )
    .expect("write tmp config");
    let cfg = Config::load(&path, &std::collections::BTreeMap::new()).expect("load tmp config");
    let _ = std::fs::remove_file(&path);

    let dc = scheduler::dream_config_from(&cfg);
    assert_eq!(dc.idle_timeout_seconds, 11.0);
    assert_eq!(dc.accum_threshold, 22);
    assert_eq!(dc.min_interval_seconds, 33.0);
    assert_eq!(
        scheduler::recorded_only(&cfg),
        (Some(44.0), Some(false), Some(55))
    );

    let empty_path = dir.join(format!("shm-dream-empty-{}.yaml", std::process::id()));
    std::fs::write(&empty_path, "").expect("write empty config");
    let empty =
        Config::load(&empty_path, &std::collections::BTreeMap::new()).expect("load empty config");
    let _ = std::fs::remove_file(&empty_path);
    let d2 = scheduler::dream_config_from(&empty);
    assert_eq!(d2, DreamSchedulerConfig::default());
    assert_eq!(
        (
            d2.idle_timeout_seconds,
            d2.accum_threshold,
            d2.min_interval_seconds
        ),
        (300.0, 200, 600.0)
    );
    assert_eq!(scheduler::recorded_only(&empty), (None, None, None));
}
