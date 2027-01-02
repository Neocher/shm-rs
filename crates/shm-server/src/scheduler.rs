//! R6 — 后台 dream 调度线程（薄循环 + 生命周期管理）。
//!
//! 复用 `shm_engine::dream` 纯函数与 `shm_http::dream_status::DreamShared`：
//! 循环只做「取 now → `shared.tick` → `runner.run` → `shared.complete`」，线程自身
//! 负责 `catch_unwind`（panic 不静默死，释放 `is_running` 后继续）与 `stop_and_join`
//! （停旗分片检查，join 有界）。本任务 `runner` 默认 [`NoopDreamRunner`]（无 8 步业务，D3）。

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use shm_http::dream_status::{DreamShared, DreamSnapshot, DreamState};

use shm_engine::dream::{DreamSchedulerConfig, TriggerMode};

/// 可注入时钟（f64 秒，Unix epoch）。测试注入 `ManualClock`（零真 sleep）。
pub type NowFn = Arc<dyn Fn() -> f64 + Send + Sync>;

/// 墙钟（默认 `NowFn`）。
pub fn system_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// 触发后执行体（`now` 由调度线程注入，P3）。
pub trait DreamRunner: Send + Sync {
    fn run(&mut self, mode: TriggerMode, now: f64);
}

/// 默认执行体：只打日志，不执行业务。
pub struct NoopDreamRunner;

impl DreamRunner for NoopDreamRunner {
    fn run(&mut self, mode: TriggerMode, _now: f64) {
        eprintln!("dream: trigger mode={mode:?} (noop runner; pipeline not wired yet)");
    }
}

/// 真实执行体（P5）：跑 8 步管线（τ 衰减 GATHER + Hebbian PRUNE），只记录 `last_report`，
/// **不产候选**（D4：后台 idle/accum 不写 `/dream/candidates`）。
pub struct PipelineDreamRunner {
    source: Box<dyn shm_http::DreamDataSource>,
    last_report: Arc<std::sync::Mutex<Option<shm_http::DreamRun>>>,
    after_run: Option<Box<dyn Fn() + Send + Sync>>,
}

impl PipelineDreamRunner {
    /// 用数据源构造；`last_report` 初始 `None`。
    pub fn new(source: Box<dyn shm_http::DreamDataSource>) -> Self {
        Self {
            source,
            last_report: Arc::new(std::sync::Mutex::new(None)),
            after_run: None,
        }
    }

    /// 每轮跑完后执行（自动归档重复记忆）。
    pub fn with_after_run(mut self, after_run: Box<dyn Fn() + Send + Sync>) -> Self {
        self.after_run = Some(after_run);
        self
    }

    /// 最近一次运行的 `DreamRun`（`Some` = 上次 `Ok`；`None` = 未跑 / 上次 `Err`）。
    pub fn last_report_handle(&self) -> Arc<std::sync::Mutex<Option<shm_http::DreamRun>>> {
        Arc::clone(&self.last_report)
    }
}

impl DreamRunner for PipelineDreamRunner {
    fn run(&mut self, _mode: TriggerMode, now: f64) {
        let result = shm_http::run_dream_pipeline_default(now, self.source.as_ref());
        let mut slot = self.last_report.lock().unwrap_or_else(|e| e.into_inner());
        *slot = result.ok();
        drop(slot);
        if let Some(after_run) = &self.after_run {
            after_run();
        }
    }
}

/// 调度线程句柄：`stop_and_join` 置停旗并 join（join 有界）。
pub struct SchedulerHandle {
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
}

impl SchedulerHandle {
    /// 置停旗并 join：线程在下一个检查点退出（最多等待一个 `SLEEP_SLICE`）。
    pub fn stop_and_join(mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

impl Drop for SchedulerHandle {
    fn drop(&mut self) {
        // 未显式 stop_and_join 时也要让线程最终退出（不在 Drop 里阻塞 join）。
        self.stop.store(true, Ordering::SeqCst);
    }
}

/// 休眠分片：停旗置位后线程至多再等一个分片即退出（长 tick 不阻塞 join，硬要求 3）。
const SLEEP_SLICE: Duration = Duration::from_millis(5);

fn sleep_interruptible(stop: &AtomicBool, tick: Duration) {
    let mut remaining = tick;
    while !stop.load(Ordering::SeqCst) && !remaining.is_zero() {
        let chunk = remaining.min(SLEEP_SLICE);
        thread::sleep(chunk);
        remaining -= chunk;
    }
}

/// 启动后台调度线程。
///
/// 同步 tick：`now → shared.tick → runner.run → shared.complete`；任意 panic 由
/// `catch_unwind(AssertUnwindSafe(..))` 接住 → `shared.abort(now)` 释放 `is_running`
/// （间隔门保留）→ `eprintln` 留痕 → 继续下一 tick（线程不退出）。
pub fn spawn_scheduler(
    shared: DreamShared,
    cfg: DreamSchedulerConfig,
    tick: Duration,
    now_fn: NowFn,
    mut runner: Box<dyn DreamRunner>,
) -> SchedulerHandle {
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);
    let join = thread::spawn(move || {
        while !stop_flag.load(Ordering::SeqCst) {
            let now = now_fn();
            // R9-4 硬要求 3：同一把锁内取触发判定 + 当前 epoch；完成/失败都走 epoch 守卫
            // （reset 取代旧 idle dream 时 `complete_if_epoch` 返回 false → 零副作用）。
            let epoch_slot = std::cell::Cell::new(None::<u64>);
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if let Some((mode, epoch)) = shared.tick_with_epoch(now, &cfg) {
                    epoch_slot.set(Some(epoch));
                    runner.run(mode, now);
                    shared.complete_if_epoch(epoch, now);
                }
            }));
            if result.is_err() {
                if let Some(epoch) = epoch_slot.get() {
                    shared.abort_if_epoch(epoch, now);
                }
                eprintln!("scheduler: tick panicked; run aborted, thread continues");
            }
            sleep_interruptible(&stop_flag, tick);
        }
    });
    SchedulerHandle {
        stop,
        join: Some(join),
    }
}

/// 收尾顺序（R9-4 硬要求 2）：serve 退出后、`close()` 之前依次：
/// ① 停 dream 调度线程并 join（它持 `store.clone()`，idle dream 可能在跑）
/// ② join 显式 dream 后台 jobs（有界；SIGTERM 时 dream 在跑最多延后 ~22s，
///    systemd `TimeoutStopSec` 90s 足够）
/// ③ 停 flush 线程并 join
/// ④ 调用方收尾（`store.flush()` + `store.close()`）。
///
/// 顺序保证：任何后台线程都可能在共享 `DatabaseEngine` 句柄上读/写，必须全部 join
/// 后才可 close。`close` 以闭包注入，便于断言「后台 job 未结束前 close() 不被调用」。
pub fn shutdown_after_serve<F: FnOnce()>(
    scheduler: SchedulerHandle,
    background: &shm_http::DreamBackground,
    flush: crate::flush::FlushHandle,
    close: F,
) {
    scheduler.stop_and_join();
    background.join_all();
    flush.stop_and_join();
    close();
}

/// 从 `config` 的 `dream` 段读三阈值（缺省 300 / 200 / 600）。非法类型/负数按缺省回退。
pub fn dream_config_from(config: &crate::config::Config) -> DreamSchedulerConfig {
    let idle_timeout_seconds = config
        .get("dream", "idle_timeout_seconds")
        .and_then(|v| v.as_f64())
        .unwrap_or(300.0);
    let accum_threshold = config
        .get("dream", "accum_threshold")
        .and_then(|v| v.as_i64())
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(200);
    let min_interval_seconds = config
        .get("dream", "min_interval_seconds")
        .and_then(|v| v.as_f64())
        .unwrap_or(600.0);
    DreamSchedulerConfig {
        idle_timeout_seconds,
        accum_threshold,
        min_interval_seconds,
    }
}

/// `dream.apply_enabled`：是否允许 `/dream/candidates/{id}/apply` 删除记忆（缺省/非 bool → `false`；
/// env `SHM_DREAM__APPLY_ENABLED`）。
pub fn dream_apply_enabled_from(config: &crate::config::Config) -> bool {
    config
        .get("dream", "apply_enabled")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
}

/// `dream.auto_dedupe`：后台 dream 后是否自动归档内容逐字相同的重复记忆（缺省/非 bool → `true`；
/// 可用 restore 恢复；env `SHM_DREAM__AUTO_DEDUPE`）。
pub fn dream_auto_dedupe_from(config: &crate::config::Config) -> bool {
    config
        .get("dream", "auto_dedupe")
        .and_then(|v| v.as_bool())
        .unwrap_or(true)
}

/// `dream.llm_summary`：手动触发的 dream 是否用 LLM 写分组摘要（缺省/非 bool → `false`；
/// env `SHM_DREAM__LLM_SUMMARY`）。
pub fn dream_llm_summary_from(config: &crate::config::Config) -> bool {
    config
        .get("dream", "llm_summary")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
}

/// P5：三项覆盖参数只读记录（不实现，D2）——`(max_dream_duration_seconds,
/// cpu_affinity_low_priority, memory_limit_mb)`。
pub fn recorded_only(config: &crate::config::Config) -> (Option<f64>, Option<bool>, Option<i64>) {
    (
        config
            .get("dream", "max_dream_duration_seconds")
            .and_then(|v| v.as_f64()),
        config
            .get("dream", "cpu_affinity_low_priority")
            .and_then(|v| v.as_bool()),
        config
            .get("dream", "memory_limit_mb")
            .and_then(|v| v.as_i64()),
    )
}
