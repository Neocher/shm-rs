//! TASK-20261228-13 — 优雅退出断言（design §6 #9–#11；孔明 P6 flush 钩子）。
//!
//! hermetic：`bind("127.0.0.1", 0)` 随机端口（不占 8000）、不读 `$HOME`、不起子进程、不联网。
//! `signal` 的全局 shutdown flag 会跨线程可见 → 本文件所有测试用全局 Mutex 串行，并在
//! 进出时 `reset_shutdown()`。

use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use shm_http::HttpConfig;
use shm_server::{Server, signal};

static SERIAL: Mutex<()> = Mutex::new(());

/// 获取串行锁并复位全局 signal flag（测试进出都调）。
fn serial() -> MutexGuard<'static, ()> {
    let guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    signal::reset_shutdown();
    guard
}

// ------------------------------------------------------------------ 断言 #10

#[test]
fn bind_zero_picks_random_port_and_local_addr_readable() {
    let _g = serial();
    let server = Server::bind("127.0.0.1", 0).expect("bind port 0");
    let addr = server.local_addr().expect("local_addr readable");
    assert_ne!(addr.port(), 0, "port 0 must resolve to a real random port");
    assert_eq!(addr.ip().to_string(), "127.0.0.1");
    drop(server);
}

// ------------------------------------------------------------------ 断言 #9

#[test]
fn request_shutdown_ends_serve_with_ok_and_releases_port() {
    let _g = serial();
    let server = Server::bind("127.0.0.1", 0).expect("bind");
    let addr = server.local_addr().expect("addr");

    let join = thread::spawn(move || {
        let res = server.serve_with(HttpConfig::default(), None);
        (res, server)
    });
    thread::sleep(Duration::from_millis(50));

    // 循环运行期间可连入
    assert!(TcpStream::connect_timeout(&addr, Duration::from_millis(200)).is_ok());

    let start = Instant::now();
    signal::request_shutdown(); // 全局 flag（等价 SIGTERM）；不真发信号、不起子进程
    let (result, server) = join.join().expect("serve thread joins");
    assert!(
        result.is_ok(),
        "serve_with must return Ok(()), got {result:?}"
    );
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "shutdown took too long: {:?}",
        start.elapsed()
    );

    // listener 已随 Server 释放：原端口可重新绑定
    drop(server);
    let rebound = TcpListener::bind(addr).expect("port must be released after shutdown");
    drop(rebound);
    signal::reset_shutdown();
}

// ------------------------------------------------------------------ 断言 #11

#[test]
fn flush_hook_called_exactly_once_after_loop_before_return() {
    let _g = serial();
    let server = Server::bind("127.0.0.1", 0).expect("bind");
    let flag = server.shutdown_handle();
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_for_hook = Arc::clone(&calls);

    let join = thread::spawn(move || {
        server.serve_with(
            HttpConfig::default(),
            Some(Box::new(move || {
                calls_for_hook.fetch_add(1, Ordering::SeqCst);
            })),
        )
    });
    thread::sleep(Duration::from_millis(50));

    // 循环仍在跑时 flush 尚未被调用（抓「提前调用」）
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "flush must not run before the accept loop exits"
    );

    flag.store(true, Ordering::SeqCst);
    let result = join.join().expect("serve thread joins");
    assert!(result.is_ok(), "got {result:?}");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "flush hook must be called exactly once on exit"
    );
}
