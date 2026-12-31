//! 后台补录缺失向量的线程（补录逻辑见 [`shm_http::VectorBackfill`]）。

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use shm_http::VectorBackfill;

/// 正常检查间隔；没补完时逐次翻倍，直到 [`MAX_INTERVAL`]。
pub const INTERVAL: Duration = Duration::from_secs(60);
pub const MAX_INTERVAL: Duration = Duration::from_secs(600);

/// 线程句柄。它持有 store 克隆，必须在 `store.close()` 之前 [`Self::stop_and_join`]。
pub struct BackfillHandle {
    stop: Arc<AtomicBool>,
    join: JoinHandle<()>,
}

impl BackfillHandle {
    /// 最多等一次 embed 调用（读超时 5s）。
    pub fn stop_and_join(self) {
        self.stop.store(true, Ordering::SeqCst);
        self.join.thread().unpark();
        let _ = self.join.join();
    }
}

/// 启动即跑第一轮（处理历史遗留），之后按间隔检查。
pub fn spawn_backfill(job: VectorBackfill, interval: Duration, max: Duration) -> BackfillHandle {
    let stop = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    let join = thread::spawn(move || {
        let mut wait = interval;
        while !flag.load(Ordering::SeqCst) {
            let done = match catch_unwind(AssertUnwindSafe(|| job.run_once(&flag))) {
                Ok(Ok(None)) => true,
                Ok(Ok(Some(r))) => {
                    if r.missing > 0 {
                        eprintln!(
                            "vector backfill: missing={} filled={} remaining={}",
                            r.missing, r.filled, r.remaining
                        );
                    }
                    r.remaining == 0
                }
                Ok(Err(e)) => {
                    eprintln!("vector backfill: store error: {e}");
                    false
                }
                Err(_) => {
                    eprintln!("vector backfill: pass panicked; thread continues");
                    job.pending.store(true, Ordering::SeqCst);
                    false
                }
            };
            wait = if done { interval } else { (wait * 2).min(max) };
            if !flag.load(Ordering::SeqCst) {
                thread::park_timeout(wait);
            }
        }
    });
    BackfillHandle { stop, join }
}
