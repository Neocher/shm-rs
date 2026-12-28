//! 最小监听闭环：`std::net::TcpListener`（零 HTTP-server 依赖）。
//!
//! R3-12：连入连接走 `parse_request → shm_http::handle → write_response`（中间件链复用
//! `shm_http::handle`：BodySize → Auth → RateLimit → 67 路由表）；解析错误回 400/413/501 后关连接。
//! 响应恒 `Connection: close`。`/health` 真实内容与 flush DB 归 13。

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use shm_http::{AppContext, HttpConfig};

/// 轮询间隔（非阻塞 accept + sleep）。
const ACCEPT_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// 监听服务器（最小闭环）。
#[derive(Debug)]
pub struct Server {
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
}

impl Server {
    /// 绑定 `host:port`；`port == 0` 让 OS 分配随机端口（通过 [`Server::local_addr`] 读回）。
    ///
    /// 端口占用 / 地址非法 → `Err(io::Error)`（调用方 `main` 非零退出，不 panic）。
    pub fn bind(host: &str, port: u16) -> std::io::Result<Server> {
        let listener = TcpListener::bind((host, port))?;
        listener.set_nonblocking(true)?;
        Ok(Server {
            listener,
            shutdown: Arc::new(AtomicBool::new(false)),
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

    /// 请求关闭（置位本地 flag）。
    pub fn shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    fn is_shutting_down(&self) -> bool {
        self.shutdown.load(Ordering::SeqCst) || crate::signal::shutdown_requested()
    }

    /// 接受循环（env 配置）：`DEV_MODE` / `SHM_AUTH_TOKENS` 经 [`crate::http::build_http_config`] 注入。
    ///
    /// `flush`：退出前钩子（P6；R3 无 DB → 传 `None` 为 no-op；R4 接 OverGraph `flush()/sync()`）。
    /// 直到本地 flag 或 signal flag 置位后返回 `Ok(())`（listener 随 `Server` 释放关闭）。
    pub fn serve(&self, flush: Option<Box<dyn FnOnce()>>) -> std::io::Result<()> {
        let env = crate::config::process_env_with_dev_mode();
        self.serve_with(crate::http::build_http_config(&env), flush)
    }

    /// 接受循环（注入配置，测试 hermetic 用）：`parse → handle → write`，单线程顺序处理。
    ///
    /// `flush` 在 accept 循环结束后、本函数返回前调用**恰好一次**（正常退出与 accept 出错
    /// 两条路径都调用）。
    pub fn serve_with(
        &self,
        cfg: HttpConfig,
        flush: Option<Box<dyn FnOnce()>>,
    ) -> std::io::Result<()> {
        let ctx = crate::http::build_context(&cfg);
        self.serve_loop(&cfg, &ctx, flush)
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
        self.serve_loop(&cfg, &ctx, flush)
    }

    fn serve_loop(
        &self,
        cfg: &HttpConfig,
        ctx: &AppContext,
        flush: Option<Box<dyn FnOnce()>>,
    ) -> std::io::Result<()> {
        let result = loop {
            if self.is_shutting_down() {
                break Ok(());
            }
            match self.listener.accept() {
                Ok((stream, _peer)) => {
                    handle_connection(stream, cfg, ctx);
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(ACCEPT_POLL_INTERVAL);
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => break Err(e),
            }
        };
        if let Some(hook) = flush {
            hook();
        }
        result
    }
}

/// 单连接处理：解析失败 → 400/413/501 响应；成功 → `shm_http::handle`（中间件链 + 路由表）。
fn handle_connection(stream: TcpStream, cfg: &HttpConfig, ctx: &AppContext) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_write_timeout(Some(Duration::from_millis(1000)));
    let resp = match crate::http::parse_request(&stream, cfg.body_size.max_body) {
        Ok(req) => shm_http::handle(req, cfg, ctx),
        Err(err) => err.response(),
    };
    let _ = crate::http::write_response(&stream, &resp);
}
