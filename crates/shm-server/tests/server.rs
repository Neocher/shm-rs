//! 监听闭环契约测试（port 0 随机端口，不占 8000；hermetic）。

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use shm_http::HttpConfig;
use shm_server::Server;

// ------------------------------------------------------------------ 断言 #10

#[test]
fn bind_zero_picks_random_port() {
    let server = Server::bind("127.0.0.1", 0).expect("bind port 0");
    let addr = server.local_addr().expect("local_addr");
    assert_ne!(addr.port(), 0, "port 0 must resolve to a real random port");
    assert_eq!(addr.ip().to_string(), "127.0.0.1");
}

// ------------------------------------------------------------------ 断言 #11

#[test]
fn bind_occupied_port_errors_without_panic() {
    let occupied = TcpListener::bind("127.0.0.1:0").expect("bind occupied listener");
    let addr = occupied.local_addr().expect("addr");
    let err = Server::bind("127.0.0.1", addr.port()).expect_err("occupied port must error");
    assert!(
        matches!(err.kind(), std::io::ErrorKind::AddrInUse) || err.raw_os_error().is_some(),
        "unexpected error: {err}"
    );
    drop(occupied);
}

// ------------------------------------------------------------------ 断言 #12（R3-12：真 HTTP 应答，非 503 占位）

#[test]
fn serve_answers_http_and_shutdown_closes_listener() {
    let server = Server::bind("127.0.0.1", 0).expect("bind");
    let addr = server.local_addr().expect("addr");
    let handle = server.shutdown_handle();

    let t = thread::spawn(move || {
        server
            .serve_with(HttpConfig::default(), None)
            .expect("serve_with returns Ok")
    });
    thread::sleep(Duration::from_millis(50));

    // 连入并发一条真实请求：走 parse → handle → write（/health 是 skip_paths → 200）
    let mut stream = TcpStream::connect(addr).expect("connect");
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .expect("write request");
    let mut buf = String::new();
    let _ = stream.read_to_string(&mut buf);
    assert!(
        buf.starts_with("HTTP/1.1 200 OK"),
        "expected real /health response, got {buf:?}"
    );
    assert!(buf.contains("\"status\":\"ok\""), "got {buf:?}");
    assert!(
        buf.to_ascii_lowercase().contains("connection: close"),
        "got {buf:?}"
    );

    // 无 token 打非 skip 路由 → 401（中间件链已接线）
    let mut stream = TcpStream::connect(addr).expect("connect");
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    stream
        .write_all(b"GET /communities HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .expect("write request");
    let mut buf = String::new();
    let _ = stream.read_to_string(&mut buf);
    assert!(
        buf.starts_with("HTTP/1.1 401 Unauthorized"),
        "expected 401, got {buf:?}"
    );

    handle.store(true, Ordering::SeqCst);
    t.join().expect("serve thread joins");

    // listener 已随 Server 释放：原端口可重新绑定（后续 accept 不再属于它）
    let rebound = TcpListener::bind(addr).expect("port must be released after shutdown");
    drop(rebound);
}

#[test]
fn shutdown_before_serve_exits_immediately() {
    let server = Server::bind("127.0.0.1", 0).expect("bind");
    server.shutdown();
    let start = std::time::Instant::now();
    server.serve(None).expect("serve returns Ok");
    assert!(start.elapsed() < Duration::from_secs(1));
}
