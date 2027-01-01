//! 后台线程：补录缺失向量（[`shm_http::VectorBackfill`]）与同步段落索引（[`shm_http::PassageSync`]）。

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle, Thread};
use std::time::Duration;

use shm_http::{PassageSync, VectorBackfill};

/// 正常检查间隔；没补完时逐次翻倍，直到 [`MAX_INTERVAL`]。
pub const INTERVAL: Duration = Duration::from_secs(60);
pub const MAX_INTERVAL: Duration = Duration::from_secs(600);

/// 线程句柄。线程持有 store 克隆，必须在 `store.close()` 之前 [`Self::stop_and_join`]。
pub struct LoopHandle {
    stop: Arc<AtomicBool>,
    join: JoinHandle<()>,
}

impl LoopHandle {
    /// 最多等一次 embed 调用（读超时 5s）。
    pub fn stop_and_join(self) {
        self.stop.store(true, Ordering::SeqCst);
        self.join.thread().unpark();
        let _ = self.join.join();
    }

    /// 后台线程本身；`unpark` 可让它立即开始下一轮。
    pub fn thread(&self) -> &Thread {
        self.join.thread()
    }
}

/// 启动即跑第一轮（处理历史遗留），之后按间隔检查。`pass` 返回本轮是否已做完：没做完则
/// 间隔逐次翻倍到 `max`；panic 时先调 `on_panic` 再继续。
pub fn spawn_loop(
    interval: Duration,
    max: Duration,
    on_panic: impl Fn() + Send + 'static,
    mut pass: impl FnMut(&AtomicBool) -> bool + Send + 'static,
) -> LoopHandle {
    let stop = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    let join = thread::spawn(move || {
        let mut wait = interval;
        while !flag.load(Ordering::SeqCst) {
            let done = catch_unwind(AssertUnwindSafe(|| pass(&flag))).unwrap_or_else(|_| {
                eprintln!("background pass panicked; thread continues");
                on_panic();
                false
            });
            wait = if done { interval } else { (wait * 2).min(max) };
            if !flag.load(Ordering::SeqCst) {
                thread::park_timeout(wait);
            }
        }
    });
    LoopHandle { stop, join }
}

/// 补录缺失向量。
pub fn spawn_backfill(job: VectorBackfill, interval: Duration, max: Duration) -> LoopHandle {
    let pending = Arc::clone(&job.pending);
    spawn_loop(
        interval,
        max,
        move || pending.store(true, Ordering::SeqCst),
        move |stop| match job.run_once(stop) {
            Ok(None) => true,
            Ok(Some(r)) => {
                if r.missing > 0 {
                    eprintln!(
                        "vector backfill: missing={} filled={} remaining={}",
                        r.missing, r.filled, r.remaining
                    );
                }
                r.remaining == 0
            }
            Err(e) => {
                eprintln!("vector backfill: store error: {e}");
                false
            }
        },
    )
}

/// 段落索引同步：启动即跑，之后每个间隔一次；有写入时由调用方唤醒线程。
pub fn spawn_passages(job: PassageSync, interval: Duration, max: Duration) -> LoopHandle {
    let mut logged = false;
    spawn_loop(
        interval,
        max,
        || {},
        move |stop| match job.run_once(stop) {
            Ok(r) => {
                if r.complete && (r.changed || !logged) {
                    eprintln!(
                        "passages: {} passages from {} memories",
                        r.passages, r.memories
                    );
                    logged = true;
                }
                r.complete
            }
            Err(e) => {
                eprintln!("passages: store error: {e}");
                false
            }
        },
    )
}
