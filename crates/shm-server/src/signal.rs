//! 最小信号处理：SIGTERM / SIGINT → 置位 `static AtomicBool`（async-signal-safe）。
//!
//! 不在 handler 里做任何分配/锁/IO；只 `store(SeqCst)`。`serve` 循环轮询该位后退出关闭监听。
//! flush DB 归 R3-13（本任务无 DB）。

use std::sync::atomic::{AtomicBool, Ordering};

static SHUTDOWN: AtomicBool = AtomicBool::new(false);

/// handler 置位标志（async-signal-safe）。
extern "C" fn handle_signal(_sig: libc::c_int) {
    SHUTDOWN.store(true, Ordering::SeqCst);
}

/// 安装 SIGTERM / SIGINT handler（只置位）。返回是否安装成功（stdio 错误不致命）。
pub fn install() -> bool {
    // SAFETY: `handle_signal` 只做 atomic store，满足 async-signal-safe 约束。
    unsafe {
        libc::signal(
            libc::SIGTERM,
            handle_signal as *const () as libc::sighandler_t,
        );
        libc::signal(
            libc::SIGINT,
            handle_signal as *const () as libc::sighandler_t,
        );
    }
    true
}

/// 是否已请求关闭（signal handler 已置位）。
pub fn shutdown_requested() -> bool {
    SHUTDOWN.load(Ordering::SeqCst)
}

/// 置位关闭标志（等价于收到信号；测试用）。
pub fn request_shutdown() {
    SHUTDOWN.store(true, Ordering::SeqCst);
}

/// 复位关闭标志（测试用）。
pub fn reset_shutdown() {
    SHUTDOWN.store(false, Ordering::SeqCst);
}
