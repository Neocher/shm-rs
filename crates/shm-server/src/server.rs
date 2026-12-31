//! 最小监听闭环：`std::net::TcpListener`（零 HTTP-server 依赖）。
//!
//! R3-12：连入连接走 `parse_request → shm_http::handle → write_response`（中间件链复用
//! `shm_http::handle`：BodySize → Auth → RateLimit → 68 路由表）；解析错误回 400/413/501 后关连接。
//! 响应恒 `Connection: close`。`/health` 真实内容与 flush DB 归 13。
//!
//! R9-6（TASK-20261229-13）：并发化——accept 线程（阻塞 `libc::poll` + 200ms 超时 + shutdown 双检，
//! 无 10ms 轮询）→ 有界队列 → `api.workers` 个 worker 线程；队列满在 accept 线程直写
//! `503 {"detail":"server busy"}`（`Connection: close`）；每请求 `catch_unwind` 隔离 panic
//! （→ `500 {"detail":"internal error"}`，worker 不死）。退出顺序：accept 退出 → drop sender →
//! worker drain 队列后 join → 调用 flush 钩子（恰一次）。

use std::io::Read;
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use shm_http::{AppContext, HttpConfig, HttpResponse};

/// accept 的 `poll` 超时（R9-6 修正 3：≤1s 关停退出；无 10ms 轮询地板）。
const ACCEPT_POLL_TIMEOUT_MS: i32 = 200;
/// 单连接写超时（界定 flush/关停延迟）。
const WRITE_TIMEOUT: Duration = Duration::from_millis(1000);
/// 自动队列容量系数（`request_queue == 0` → `workers * 256`）。
const AUTO_QUEUE_PER_WORKER: usize = 256;

/// 监听服务器（最小闭环）。
#[derive(Debug)]
pub struct Server {
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
    /// accept 唤醒计数（每轮 `poll` 返回后 +1；R9-6 W7 分辨力断言：200ms poll ≈1–2 次，
    /// 回退 10ms 轮询 ≈35 次/350ms）。
    accept_wakeups: Arc<AtomicU64>,
}

impl Server {
    /// 绑定 `host:port`；`port == 0` 让 OS 分配随机端口（通过 [`Server::local_addr`] 读回）。
    ///
    /// 端口占用 / 地址非法 → `Err(io::Error)`（调用方 `main` 非零退出，不 panic）。
    pub fn bind(host: &str, port: u16) -> std::io::Result<Server> {
        let listener = TcpListener::bind((host, port))?;
        // 非阻塞 + `libc::poll(POLLIN, 200ms)`：有连接就 accept，超时检查 shutdown（无轮询地板）。
        listener.set_nonblocking(true)?;
        Ok(Server {
            listener,
            shutdown: Arc::new(AtomicBool::new(false)),
            accept_wakeups: Arc::new(AtomicU64::new(0)),
        })
    }

    /// 实际绑定的地址（`port == 0` 时为随机端口）。
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// 外部关闭句柄（测试 / 程序内触发；信号走 [`crate::signal::shutdown_requested`]）。
    pub fn shutdown_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shutdown)
    }

    /// accept 唤醒计数（每轮 `poll` 返回后 +1；W7 用它在 `Server` 移入线程后仍可观测）。
    pub fn accept_wakeups(&self) -> u64 {
        self.accept_wakeups.load(Ordering::SeqCst)
    }

    /// accept 唤醒计数的共享句柄（`Server` 移入线程后测试读取用）。
    pub fn accept_wakeups_handle(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.accept_wakeups)
    }

    /// 请求关闭（置位本地 flag）。
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    fn is_shutting_down(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst) || crate::signal::shutdown_requested()
    }

    /// 接受循环（env 配置）：`DEV_MODE` / `SHM_AUTH_TOKENS` / `SHM_API__WORKERS` 经
    /// [`crate::http::build_http_config`] 注入。
    ///
    /// `flush`：退出前钩子（P6；R3 无 DB → 传 `None` 为 no-op；R4 接 OverGraph `flush()/sync()`）。
    /// 直到本地 flag 或 signal flag 置位后返回 `Ok(())`（listener 随 `Server` 释放关闭）。
    pub fn serve(&self, flush: Option<Box<dyn FnOnce()>>) -> std::io::Result<()> {
        let env = crate::config::process_env_with_dev_mode();
        self.serve_with(crate::http::build_http_config(&env), flush)
    }

    /// 接受循环（注入配置，测试 hermetic 用）：worker 池并发处理（`api.workers`，默认 4）。
    ///
    /// `flush` 在 accept 线程退出且全部 worker join 之后、本函数返回前调用**恰好一次**
    /// （正常退出与 accept 出错两条路径都调用）。
    pub fn serve_with(
        &self,
        cfg: HttpConfig,
        flush: Option<Box<dyn FnOnce()>>,
    ) -> std::io::Result<()> {
        let ctx = crate::http::build_context(&cfg);
        self.serve_loop(cfg, ctx, flush)
    }

    /// 接受循环（注入配置 + 注入 `AppContext`）：R6 `main` 用它与后台调度线程共享
    /// `DreamShared`（真实 `/health` 读实时 dream 值）。`serve_with` 等价于此函数的
    /// 「默认上下文」版本（既有测试不改）。
    pub fn serve_with_context(
        &self,
        cfg: HttpConfig,
        ctx: AppContext,
        flush: Option<Box<dyn FnOnce()>>,
    ) -> std::io::Result<()> {
        self.serve_loop(cfg, ctx, flush)
    }

    fn serve_loop(
        &self,
        cfg: HttpConfig,
        ctx: AppContext,
        flush: Option<Box<dyn FnOnce()>>,
    ) -> std::io::Result<()> {
        let workers = cfg.workers.clamp(1, 64);
        let queue_cap = if cfg.request_queue == 0 {
            workers * AUTO_QUEUE_PER_WORKER
        } else {
            cfg.request_queue.max(1)
        };
        let cfg = Arc::new(cfg);
        let ctx = Arc::new(ctx);
        let (tx, rx) = mpsc::sync_channel::<TcpStream>(queue_cap);
        let rx = Arc::new(Mutex::new(rx));

        // 起 worker 线程（每 worker 持 Arc<HttpConfig> + Arc<AppContext>，共享有界队列）。
        let mut worker_joins: Vec<JoinHandle<()>> = Vec::with_capacity(workers);
        for _ in 0..workers {
            let rx = Arc::clone(&rx);
            let cfg_w = Arc::clone(&cfg);
            let ctx_w = Arc::clone(&ctx);
            worker_joins.push(std::thread::spawn(move || {
                loop {
                    let stream = {
                        let guard = rx.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                        match guard.recv() {
                            Ok(s) => s,
                            Err(_) => break, // sender 全 drop 且队列清空 → 退出
                        }
                    };
                    handle_connection(stream, &cfg_w, &ctx_w);
                }
            }));
        }

        // accept 线程（本线程）：poll(200ms) → shutdown 双检 → accept → try_send 有界队列。
        let result = self.accept_loop(&tx);

        // 关停顺序（§4）：drop sender → worker drain 队列 → join 全部 worker → flush 钩子恰一次。
        drop(tx);
        for join in worker_joins {
            let _ = join.join();
        }
        if let Some(hook) = flush {
            hook();
        }
        result
    }

    fn accept_loop(&self, tx: &SyncSender<TcpStream>) -> std::io::Result<()> {
        loop {
            if self.is_shutting_down() {
                return Ok(());
            }
            // 阻塞 poll（非 10ms 轮询）：有连接即刻返回，超时（200ms）回到 shutdown 双检。
            let mut pfd = libc::pollfd {
                fd: self.listener.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            let n = unsafe { libc::poll(&mut pfd, 1, ACCEPT_POLL_TIMEOUT_MS) };
            // 每轮 poll 返回（含 200ms 超时）计数 +1：W7 断言空闲 350ms 内 ≤3 次（无忙轮询）。
            self.accept_wakeups.fetch_add(1, Ordering::SeqCst);
            if self.is_shutting_down() {
                return Ok(());
            }
            if n < 0 {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                return Err(err);
            }
            if n == 0 {
                continue;
            }
            if (pfd.revents & libc::POLLIN) == 0 {
                if (pfd.revents & (libc::POLLERR | libc::POLLNVAL)) != 0 {
                    return Err(std::io::Error::other("listener poll error"));
                }
                continue;
            }
            match self.listener.accept() {
                Ok((stream, _peer)) => {
                    match tx.try_send(stream) {
                        Ok(()) => {}
                        Err(TrySendError::Full(stream)) => {
                            // 队列满 → accept 线程直写 503 + Connection: close（不占 worker）。
                            write_busy(stream);
                        }
                        Err(TrySendError::Disconnected(_)) => return Ok(()),
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    }
}

/// 队列满时直写的 503（`{"detail":"server busy"}` + `Connection: close`，不占 worker）。
///
/// 写完响应后 `shutdown(Write)` 并短暂排空未读请求字节：直接 close 带未读数据的 socket 会发
/// RST，可能让客户端读不到 503（只看到 Connection reset）。
fn write_busy(mut stream: TcpStream) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_write_timeout(Some(WRITE_TIMEOUT));
    let resp = HttpResponse::json(503, "{\"detail\":\"server busy\"}");
    let _ = crate::http::write_response(&stream, &resp);
    let _ = stream.shutdown(Shutdown::Write);
    let _ = stream.set_read_timeout(Some(Duration::from_millis(100)));
    let mut drained = 0usize;
    let mut buf = [0u8; 1024];
    while drained < 64 * 1024 {
        match stream.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => drained += n,
        }
    }
}

/// 单连接处理：解析失败 → 400/413/501 响应；成功 → `shm_http::handle`（中间件链 + 路由表）。
///
/// R9-6 修正 4：handler panic 被 `catch_unwind` 接住 → `eprintln` + `500 {"detail":"internal error"}`，
/// worker 线程不死（后续请求继续正常处理）。
fn handle_connection(stream: TcpStream, cfg: &HttpConfig, ctx: &AppContext) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_write_timeout(Some(WRITE_TIMEOUT));
    let resp =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || match crate::http::parse_request(&stream, cfg.body_size.max_body) {
                Ok(req) => shm_http::handle(req, cfg, ctx),
                Err(err) => err.response(),
            },
        ));
    let resp = match resp {
        Ok(resp) => resp,
        Err(_) => {
            eprintln!("worker: handler panicked; returning 500 internal error");
            HttpResponse::json(500, "{\"detail\":\"internal error\"}")
        }
    };
    let _ = crate::http::write_response(&stream, &resp);
}
