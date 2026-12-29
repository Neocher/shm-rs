//! TASK-20261229-11 — R9-4 shutdown 顺序（硬要求 2）与调度线程 epoch 守卫（硬要求 3）。
//!
//! hermetic：只写 `temp_dir()` 唯一 DB 目录；不碰生产 data/；不启真实 HTTP 服务。

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use shm_engine::dream::{DreamSchedulerConfig, TriggerMode};
use shm_http::{DreamBackground, DreamShared};
use shm_server::flush::{FlushCounters, FlushSchedulerConfig, spawn_flush_scheduler};
use shm_server::scheduler::{
    DreamRunner, NoopDreamRunner, NowFn, SchedulerHandle, shutdown_after_serve, spawn_scheduler,
};
use shm_store_overgraph::OverGraphStore;

/// 全局串行化 DB open/close（overgraph 全局参与者池竞争，同其他 sidecar 测试口径）。
static DB_SERIAL: Mutex<()> = Mutex::new(());
static SEQ: AtomicUsize = AtomicUsize::new(0);

fn db_guard() -> std::sync::MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

fn fresh_dir(name: &str) -> PathBuf {
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "shm_r9_4_dream_async_{}_{}_{}",
        std::process::id(),
        name,
        n
    ));
    let _ = std::fs::create_dir_all(&dir);
    dir
}

fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if cond() {
            return true;
        }
        thread::sleep(Duration::from_millis(5));
    }
    cond()
}

fn default_cfg() -> DreamSchedulerConfig {
    DreamSchedulerConfig {
        idle_timeout_seconds: 300.0,
        accum_threshold: 200,
        min_interval_seconds: 600.0,
    }
}

/// 可注入时钟（f64 bits，跨线程安全）。
#[derive(Clone)]
struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
    fn new(start: f64) -> Self {
        Self(Arc::new(AtomicU64::new(start.to_bits())))
    }

    fn set(&self, t: f64) {
        self.0.store(t.to_bits(), Ordering::SeqCst);
    }

    fn now_fn(&self) -> NowFn {
        let clock = self.clone();
        Arc::new(move || f64::from_bits(clock.0.load(Ordering::SeqCst)))
    }
}

fn temp_store(dir: &std::path::Path) -> OverGraphStore {
    OverGraphStore::open(dir.join("db")).expect("open temp overgraph store")
}

// ── 硬要求 2：后台 dream job 未结束前 close() 不得被调用 ──────────────────
#[test]
fn shutdown_waits_for_background_dream_job_before_close() {
    let _g = db_guard();
    let dir = fresh_dir("bg_job");
    let store = temp_store(&dir);
    let now_fn: NowFn = Arc::new(|| 100.0_f64);
    let background = DreamBackground::new();
    let shared = DreamShared::new(100.0).with_spawner(background.spawner());

    let job_done = Arc::new(AtomicBool::new(false));
    let job_flag = Arc::clone(&job_done);
    shared.spawn(Box::new(move || {
        thread::sleep(Duration::from_millis(150));
        job_flag.store(true, Ordering::SeqCst);
    }));
    assert!(!job_done.load(Ordering::SeqCst), "job 尚未结束（前置）");

    let scheduler: SchedulerHandle = spawn_scheduler(
        DreamShared::new(100.0),
        default_cfg(),
        Duration::from_millis(5),
        Arc::clone(&now_fn),
        Box::new(NoopDreamRunner),
    );
    let flush = spawn_flush_scheduler(
        store,
        FlushCounters::new(),
        FlushSchedulerConfig::default(),
        Duration::from_millis(5),
        now_fn,
    );

    let close_saw_job_done = Arc::new(AtomicBool::new(false));
    let close_flag = Arc::clone(&close_saw_job_done);
    let flag_for_close = Arc::clone(&job_done);
    shutdown_after_serve(scheduler, &background, flush, || {
        // 若 close 早于 background.join_all() 被调用，此时 job 仍在 sleep → false。
        close_flag.store(flag_for_close.load(Ordering::SeqCst), Ordering::SeqCst);
    });
    assert!(
        close_saw_job_done.load(Ordering::SeqCst),
        "close() 必须在后台 dream job 结束之后被调用"
    );
    assert!(job_done.load(Ordering::SeqCst));
    assert_eq!(background.pending(), 0, "join 后 pending 归零");
    let _ = std::fs::remove_dir_all(&dir);
}

// ── 硬要求 2：调度线程 idle dream 在跑也不得提前 close ────────────────────
#[test]
fn shutdown_waits_for_running_scheduler_dream_before_close() {
    struct SlowRunner {
        started: Arc<AtomicBool>,
        finished: Arc<AtomicBool>,
    }

    impl DreamRunner for SlowRunner {
        fn run(&mut self, _mode: TriggerMode, _now: f64) {
            self.started.store(true, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(150));
            self.finished.store(true, Ordering::SeqCst);
        }
    }

    let _g = db_guard();
    let dir = fresh_dir("sched_dream");
    let store = temp_store(&dir);
    let clock = ManualClock::new(1000.0);
    let now_fn = clock.now_fn();
    let shared = DreamShared::new(1000.0);

    let started = Arc::new(AtomicBool::new(false));
    let finished = Arc::new(AtomicBool::new(false));
    let scheduler = spawn_scheduler(
        shared,
        default_cfg(),
        Duration::from_millis(5),
        Arc::clone(&now_fn),
        Box::new(SlowRunner {
            started: Arc::clone(&started),
            finished: Arc::clone(&finished),
        }),
    );
    // 推进时钟越过 min_interval 门限 → 调度线程跑 idle dream（150ms）。
    clock.set(1000.0 + 600.0 + 1e-6);
    assert!(
        wait_until(Duration::from_secs(2), || started.load(Ordering::SeqCst)),
        "idle dream 必须在 2s 内启动"
    );

    let flush = spawn_flush_scheduler(
        store,
        FlushCounters::new(),
        FlushSchedulerConfig::default(),
        Duration::from_millis(5),
        now_fn,
    );
    let background = DreamBackground::new();
    let close_saw_finished = Arc::new(AtomicBool::new(false));
    let close_flag = Arc::clone(&close_saw_finished);
    let finished_for_close = Arc::clone(&finished);
    shutdown_after_serve(scheduler, &background, flush, || {
        close_flag.store(finished_for_close.load(Ordering::SeqCst), Ordering::SeqCst);
    });
    assert!(
        close_saw_finished.load(Ordering::SeqCst),
        "close() 必须在调度线程 idle dream 结束之后被调用"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

// ── 硬要求 3：调度线程完成路径捕获 epoch 并走 complete_if_epoch ────────────
#[test]
fn scheduler_idle_dream_completion_does_not_clear_new_epoch_job() {
    struct ResetDuringRunRunner {
        shared: DreamShared,
        new_epoch: Arc<AtomicU64>,
        ran: Arc<AtomicBool>,
    }

    impl DreamRunner for ResetDuringRunRunner {
        fn run(&mut self, _mode: TriggerMode, _now: f64) {
            // 模拟 idle dream 运行期间被 reset：清 is_running + 新 epoch 受理。
            self.shared.force_stop();
            let epoch = self.shared.begin_explicit().expect("新 epoch 受理");
            self.new_epoch.store(epoch, Ordering::SeqCst);
            self.ran.store(true, Ordering::SeqCst);
        }
    }

    let clock = ManualClock::new(1000.0);
    let now_fn = clock.now_fn();
    let shared = DreamShared::new(1000.0);
    let new_epoch = Arc::new(AtomicU64::new(0));
    let ran = Arc::new(AtomicBool::new(false));
    let scheduler = spawn_scheduler(
        shared.clone(),
        default_cfg(),
        Duration::from_millis(5),
        Arc::clone(&now_fn),
        Box::new(ResetDuringRunRunner {
            shared: shared.clone(),
            new_epoch: Arc::clone(&new_epoch),
            ran: Arc::clone(&ran),
        }),
    );
    clock.set(1000.0 + 600.0 + 1e-6);
    assert!(
        wait_until(Duration::from_secs(2), || ran.load(Ordering::SeqCst)),
        "idle dream 必须在 2s 内触发"
    );
    // 给调度线程几轮 tick 完成 old epoch（0）的 complete_if_epoch。
    thread::sleep(Duration::from_millis(40));
    assert_eq!(new_epoch.load(Ordering::SeqCst), 1);
    assert!(
        shared.is_running(),
        "旧 idle dream 收口不得误清新 job 的 is_running"
    );
    assert_eq!(shared.snapshot().run_count, 0, "旧 idle dream 不得误 +1");
    assert!(shared.complete_if_epoch(new_epoch.load(Ordering::SeqCst), 1600.0));
    assert_eq!(shared.snapshot().run_count, 1);
    scheduler.stop_and_join();
}
