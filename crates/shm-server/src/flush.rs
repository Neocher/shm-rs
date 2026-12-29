//! R9-1（TASK-20261229-08）— 后台周期 flush 线程（写路径去逐写 flush 后的统一落盘）。
//!
//! 触发条件四者 OR（P1）：
//! 1) quiet：`writes > 0` 且 `now - last_write >= flush_quiet_seconds`（默认 2.0s；0=禁用）
//! 2) interval：`writes > 0` 且 `now - last_flush >= flush_interval_seconds`（默认 30s；0=禁用）
//! 3) writes：`writes >= flush_max_writes`（默认 1000；0=禁用）
//! 4) 引擎 memtable 背压（引擎内置，不在此线程）
//!
//! 线程模型：后台线程持 `store.clone()`（共享 `DatabaseEngine` 句柄）每 tick 检查；
//! 成功 flush 后 `writes=0`、`last_flush=now`；失败保留计数、下一 tick 重试、不 panic
//! （`catch_unwind` + 停旗 tick，镜像 `scheduler.rs`）。`stop_and_join` 后不再触碰 store，
//! 保证退出钩子 `flush_close` 的 flush+close 恰一次且不与后台线程并发。

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use shm_store_overgraph::OverGraphStore;

/// 可注入时钟（f64 秒，Unix epoch；与 `scheduler::NowFn` 同签名，测试注入 ManualClock）。
pub type NowFn = Arc<dyn Fn() -> f64 + Send + Sync>;

/// 周期 flush 配置（`write:` 段四键；0 = 对应触发禁用，见 P1/P4）。
#[derive(Debug, Clone, PartialEq)]
pub struct FlushSchedulerConfig {
    /// 周期 flush 间隔（秒）；0 = 禁用 interval 触发。
    pub flush_interval_seconds: f64,
    /// 写计数阈值；0 = 禁用 writes 触发。
    pub flush_max_writes: usize,
    /// 稀疏写静默触发（秒）；0 = 禁用 quiet 触发。
    pub flush_quiet_seconds: f64,
    /// batch 末尾额外 flush 一次（P3；默认 true）。
    pub flush_after_batch: bool,
}

impl Default for FlushSchedulerConfig {
    fn default() -> Self {
        Self {
            flush_interval_seconds: 30.0,
            flush_max_writes: 1000,
            flush_quiet_seconds: 2.0,
            flush_after_batch: true,
        }
    }
}

/// 共享写计数 + 最近一次写时间（跨线程：`on_write` 回调写，flush 线程读/清零）。
///
/// `last_write` 用 `AtomicU64` 存 `f64::to_bits()`（无锁、无 `Cell`）。
#[derive(Debug, Clone, Default)]
pub struct FlushCounters {
    writes: Arc<AtomicUsize>,
    last_write_bits: Arc<AtomicU64>,
}

impl FlushCounters {
    /// 全零初始状态（无条件分支，clippy 友好）。
    pub fn new() -> Self {
        Self {
            writes: Arc::new(AtomicUsize::new(0)),
            last_write_bits: Arc::new(AtomicU64::new(0.0f64.to_bits())),
        }
    }

    /// 记录一次成功写（`now` = 当前注入时钟秒）。
    pub fn record_write(&self, now: f64) {
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.last_write_bits.store(now.to_bits(), Ordering::SeqCst);
    }

    /// 自上次成功 flush 以来的写计数。
    pub fn writes(&self) -> usize {
        self.writes.load(Ordering::SeqCst)
    }

    /// 最近一次写时间（秒）。
    pub fn last_write(&self) -> f64 {
        f64::from_bits(self.last_write_bits.load(Ordering::SeqCst))
    }

    /// 成功 flush 后清零写计数（`last_write` 保留）。
    pub fn reset_writes(&self) {
        self.writes.store(0, Ordering::SeqCst);
    }
}

/// 当前 tick 是否应触发 flush（四触发 OR；`writes == 0` 恒 false，不 flush 空 memtable）。
///
/// 纯函数（确定性、可注入 `now`；`0` 禁用对应触发）。
pub fn should_flush(
    now: f64,
    writes: usize,
    last_write: f64,
    last_flush: f64,
    cfg: &FlushSchedulerConfig,
) -> bool {
    if writes == 0 {
        return false;
    }
    let quiet = cfg.flush_quiet_seconds > 0.0 && now - last_write >= cfg.flush_quiet_seconds;
    let interval =
        cfg.flush_interval_seconds > 0.0 && now - last_flush >= cfg.flush_interval_seconds;
    let max_writes = cfg.flush_max_writes > 0 && writes >= cfg.flush_max_writes;
    quiet || interval || max_writes
}

/// 一次 flush tick：按 [`should_flush`] 决策，需要时调用 `flush`。
///
/// - 未触发 / `writes == 0` → 不调用 `flush`，返回 `false`（§2.1/§2.5：空 memtable 不 flush）。
/// - `flush` 成功 → `counters.reset_writes()` + `last_flush = now`，返回 `true`。
/// - `flush` 失败 → 计数保留、`last_flush` 不变（下一 tick 重试）、`eprintln` 留痕、不 panic。
///
/// 线程 loop 每 tick 调本函数；测试可直调（零真 sleep、确定性）。
pub fn flush_tick(
    cfg: &FlushSchedulerConfig,
    counters: &FlushCounters,
    last_flush: &mut f64,
    now: f64,
    flush: &mut dyn FnMut() -> Result<(), String>,
) -> bool {
    if !should_flush(
        now,
        counters.writes(),
        counters.last_write(),
        *last_flush,
        cfg,
    ) {
        return false;
    }
    match flush() {
        Ok(()) => {
            counters.reset_writes();
            *last_flush = now;
            true
        }
        Err(e) => {
            eprintln!("flush scheduler: flush failed; retry next tick: {e}");
            false
        }
    }
}

/// flush 线程句柄：`stop_and_join` 置停旗并 join（join 有界）。
pub struct FlushHandle {
    stop: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
}

impl FlushHandle {
    /// 置停旗并 join：线程在下一个检查点退出（最多等待一个 `SLEEP_SLICE`）。
    pub fn stop_and_join(mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

impl Drop for FlushHandle {
    fn drop(&mut self) {
        // 未显式 stop_and_join 时也要让线程最终退出（不在 Drop 里阻塞 join）。
        self.stop.store(true, Ordering::SeqCst);
    }
}

/// 休眠分片：停旗置位后线程至多再等一个分片即退出（镜像 scheduler.rs）。
const SLEEP_SLICE: Duration = Duration::from_millis(5);

fn sleep_interruptible(stop: &AtomicBool, tick: Duration) {
    let mut remaining = tick;
    while !stop.load(Ordering::SeqCst) && !remaining.is_zero() {
        let chunk = remaining.min(SLEEP_SLICE);
        thread::sleep(chunk);
        remaining -= chunk;
    }
}

/// 启动后台 flush 线程。
///
/// 线程持 `store.clone()`（共享引擎句柄）；每 tick 用注入 `now_fn` 调 [`flush_tick`]，
/// 任意 panic 由 `catch_unwind(AssertUnwindSafe(..))` 接住 → `eprintln` 留痕 → 继续下一 tick
/// （线程不退出）。`last_flush` 初始 = 线程启动时刻的 `now_fn()`。
pub fn spawn_flush_scheduler(
    store: OverGraphStore,
    counters: FlushCounters,
    cfg: FlushSchedulerConfig,
    tick: Duration,
    now_fn: NowFn,
) -> FlushHandle {
    spawn_flush_scheduler_with_gate(store, counters, cfg, tick, now_fn, None)
}

/// 启动后台 flush 线程（R9-6 P4：注入写单通道门）。
///
/// `write_gate: Some(gate)` 时每次 `store.flush()` 前后取写门（与 worker 写、dream persist
/// 互斥；修正 7：R9-1 quiet flush 与 flush 线程持写门）；`None` = 不加锁（既有行为零回归）。
pub fn spawn_flush_scheduler_with_gate(
    mut store: OverGraphStore,
    counters: FlushCounters,
    cfg: FlushSchedulerConfig,
    tick: Duration,
    now_fn: NowFn,
    write_gate: Option<Arc<Mutex<()>>>,
) -> FlushHandle {
    let stop = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);
    let join = thread::spawn(move || {
        let mut last_flush = now_fn();
        while !stop_flag.load(Ordering::SeqCst) {
            let now = now_fn();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                flush_tick(&cfg, &counters, &mut last_flush, now, &mut || {
                    let _guard = write_gate
                        .as_ref()
                        .map(|gate| gate.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
                    store.flush().map(|_| ()).map_err(|e| e.to_string())
                });
            }));
            if result.is_err() {
                eprintln!("flush scheduler: tick panicked; thread continues");
            }
            sleep_interruptible(&stop_flag, tick);
        }
    });
    FlushHandle {
        stop,
        join: Some(join),
    }
}
