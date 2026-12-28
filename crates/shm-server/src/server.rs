//! 最小监听闭环：`std::net::TcpListener`（零 HTTP-server 依赖）。
//!
//! R3-11 只做「bind → accept 循环 → 信号/flag 退出」；`/health`、路由分发与 flush DB 归 12/13。
//! 连入连接在 11 阶段直接 503 + 关闭（不落空壳路由）。

use std::io::Write;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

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

    /// 接受循环：直到本地 flag 或 signal flag 置位后返回 `Ok(())`（listener 随 `Server` 释放关闭）。
    pub fn serve(&self) -> std::io::Result<()> {
        while !self.is_shutting_down() {
            match self.listener.accept() {
                Ok((stream, _peer)) => {
                    answer_unavailable(stream);
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(ACCEPT_POLL_INTERVAL);
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

/// R3-11 占位应答：一律 503（路由归 12）。
fn answer_unavailable(mut stream: TcpStream) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_write_timeout(Some(Duration::from_millis(100)));
    let _ = stream.write_all(
        b"HTTP/1.1 503 Service Unavailable\r\nContent-Type: text/plain\r\nContent-Length: 23\r\nConnection: close\r\n\r\n503 Service Unavailable",
    );
    let _ = stream.flush();
}
