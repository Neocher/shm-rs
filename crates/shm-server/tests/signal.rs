//! 信号处理契约测试（单独测试二进制：全局 `SHUTDOWN` 标志只在本文档内使用，测试串行）。

use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use shm_server::Server;
use shm_server::signal;

#[test]
fn sigterm_and_sigint_set_flag_and_stop_serve() {
    // 干净起点
    signal::reset_shutdown();
    assert!(!signal::shutdown_requested());

    // 安装 handler 不 panic
    assert!(signal::install());

    // 发真实 SIGTERM：handler 置位（async-signal-safe static AtomicBool）
    unsafe {
        libc::raise(libc::SIGTERM);
    }
    assert!(
        signal::shutdown_requested(),
        "SIGTERM handler must set flag"
    );

    // 置位后 serve 循环退出、listener 关闭（端口可重绑）
    let server = Server::bind("127.0.0.1", 0).expect("bind");
    let addr = server.local_addr().expect("addr");
    let start = std::time::Instant::now();
    server.serve(None).expect("serve exits on signal flag");
    assert!(start.elapsed() < Duration::from_secs(1));
    drop(server);
    // listener 已关闭：后续连接失败（不再 accept），端口可重绑
    let mut refused = false;
    for _ in 0..50 {
        if TcpStream::connect_timeout(&addr, Duration::from_millis(50)).is_err() {
            refused = true;
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert!(refused, "listener must be closed after serve returns");
    let _rebound = TcpListener::bind(addr).expect("listener closed after signal shutdown");

    // SIGINT 同样置位
    signal::reset_shutdown();
    unsafe {
        libc::raise(libc::SIGINT);
    }
    assert!(signal::shutdown_requested(), "SIGINT handler must set flag");

    // 复位供后续（如 cargo test 进程内其它用例）干净退出
    signal::reset_shutdown();
    assert!(!signal::shutdown_requested());
    thread::sleep(Duration::from_millis(10));
}
