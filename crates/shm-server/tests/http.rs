//! TASK-20261228-12 — raw HTTP 读写 + 全链路 handle 断言（design §5 断言 #6、#14、#15、#16 + 413 不读 body）。
//!
//! hermetic：`TcpListener` port 0 回环，不占 8000、不读 `$HOME`、不写生产 data/、不联网。

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use shm_http::HttpResponse;
use shm_server::Server;
use shm_server::config::{dev_mode_enabled, parse_auth_tokens};
use shm_server::http::{
    ParseError, build_context, build_http_config, parse_request, write_response,
};

const MAX_BODY: usize = 8 * 1024 * 1024;

// ------------------------------------------------------------------ helpers

/// 回环 socket 对：`(client, server)`（port 0；client 写、server 侧解析）。
fn socket_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let addr = listener.local_addr().expect("addr");
    let client = TcpStream::connect(addr).expect("connect");
    let (server, _) = listener.accept().expect("accept");
    client
        .set_read_timeout(Some(Duration::from_secs(3)))
        .expect("set read timeout");
    (client, server)
}

/// 起 port 0 服务器（注入配置），返回 `(addr, shutdown_flag, join_handle)`。
fn spawn_server(
    cfg: shm_http::HttpConfig,
) -> (
    std::net::SocketAddr,
    std::sync::Arc<std::sync::atomic::AtomicBool>,
    thread::JoinHandle<()>,
) {
    let server = Server::bind("127.0.0.1", 0).expect("bind port 0");
    let addr = server.local_addr().expect("local_addr");
    let flag = server.shutdown_handle();
    let join = thread::spawn(move || server.serve_with(cfg, None).expect("serve_with returns Ok"));
    thread::sleep(Duration::from_millis(30));
    (addr, flag, join)
}

/// 发一条原始请求并读完整个响应（服务端 `Connection: close` 后 EOF）。
fn roundtrip(addr: std::net::SocketAddr, raw: &str) -> String {
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .expect("read timeout");
    stream.write_all(raw.as_bytes()).expect("write request");
    let mut out = String::new();
    stream.read_to_string(&mut out).expect("read response");
    out
}

fn env_of(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

// ------------------------------------------------------------------ #6 DEV_MODE 逐字解析 + token 注入

#[test]
fn dev_mode_env_parsing_matches_python() {
    for (raw, expected) in [
        (Some("true"), true),
        (Some("TRUE"), true),
        (Some("True"), true),
        (Some(" true "), true),
        (Some("false"), false),
        (Some("FALSE"), false),
        (Some("1"), false),
        (Some("yes"), false),
        (Some("on"), false),
        (Some(""), false),
        (Some("tru"), false),
        (None, false),
    ] {
        let mut env = BTreeMap::new();
        if let Some(value) = raw {
            env.insert("DEV_MODE".to_string(), value.to_string());
        }
        let cfg = build_http_config(&env);
        assert_eq!(cfg.auth.dev_mode, expected, "DEV_MODE={raw:?}");
        assert_eq!(dev_mode_enabled(raw), expected, "dev_mode_enabled({raw:?})");
    }
}

#[test]
fn auth_tokens_env_injection() {
    let cfg = build_http_config(&env_of(&[(
        "SHM_AUTH_TOKENS",
        "tok=admin, tok2=readonly,,badentry",
    )]));
    assert_eq!(cfg.auth.tokens.len(), 2, "bad entries must be skipped");
    assert_eq!(cfg.auth.tokens["tok"].scope, "admin");
    assert_eq!(cfg.auth.tokens["tok2"].scope, "readonly");
    assert_eq!(parse_auth_tokens("a=admin").len(), 1);
    assert!(parse_auth_tokens("").is_empty());

    // 缺省：空 token 表、dev_mode=false、skip_paths 保留（绝不读 $HOME）
    let cfg = build_http_config(&BTreeMap::new());
    assert!(cfg.auth.tokens.is_empty());
    assert!(!cfg.auth.dev_mode);
    assert!(cfg.auth.skip_paths.contains(&"/health".to_string()));
    assert_eq!(cfg.body_size.max_body, 8 * 1024 * 1024);
}

#[test]
fn dev_mode_env_bypasses_auth_in_handle() {
    // DEV_MODE=TRUE → 无 token 直达 Router（R7-25 起无占位：episodes/{id} 已实现，默认 store → 503 而非 401）
    let cfg = build_http_config(&env_of(&[("DEV_MODE", "TRUE")]));
    let ctx = build_context(&cfg);
    let resp = shm_http::handle(
        shm_http::HttpRequest::new("GET", "/memories/episodes/ep_x"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 503, "dev_mode must bypass auth: {}", resp.body);
    assert_eq!(resp.body, "{\"detail\":\"GraphLite store not available\"}");

    // 无 DEV_MODE → 401
    let cfg = build_http_config(&BTreeMap::new());
    let ctx = build_context(&cfg);
    let resp = shm_http::handle(
        shm_http::HttpRequest::new("GET", "/memories/episodes/ep_x"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 401);
    assert_eq!(resp.body, "{\"error\":\"unauthorized\"}");
}

// ------------------------------------------------------------------ #14 畸形请求行 / 缺头 / 负 CL → 400 不 panic

#[test]
fn malformed_requests_are_rejected_with_400() {
    let cases: &[&[u8]] = &[
        b"GET /health\r\n\r\n",          // 缺 HTTP 版本
        b"GET /health HTTP/2.0\r\n\r\n", // 非 HTTP/1.x
        b"GARBAGE\r\n\r\n",              // 非请求行
        b"POST /memories/episodes HTTP/1.1\r\nContent-Length: -1\r\n\r\n", // 负数 CL
        b"POST /memories/episodes HTTP/1.1\r\nContent-Length: abc\r\n\r\n", // 非数字 CL
        b"POST /memories/episodes HTTP/1.1\r\n\r\n", // 带 body 方法缺 CL
        b"GET /health HTTP/1.1\r\nNoColonHere\r\n\r\n", // 畸形 header
        b"GET /health HTTP/1.1\r\nContent-Length: 0\r\nContent-Length: 5\r\n\r\n", // 冲突 CL
        b"\r\n\r\n",                     // 空请求头
    ];
    for raw in cases {
        let (mut client, server) = socket_pair();
        client.write_all(raw).expect("write malformed");
        let err = parse_request(&server, MAX_BODY).expect_err("must reject malformed request");
        assert!(
            matches!(err, ParseError::BadRequest(_)),
            "expected BadRequest for {:?}, got {err:?}",
            String::from_utf8_lossy(raw)
        );
        assert_eq!(err.status(), 400);
        assert_eq!(err.response().status, 400);
        assert!(err.response().body.contains("\"error\":\"bad_request\""));
    }

    // Transfer-Encoding 非 identity → fail-fast 501（不静默/不挂起）
    for raw in [
        &b"POST /memories/episodes HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"[..],
        &b"GET /health HTTP/1.1\r\nTransfer-Encoding: gzip\r\n\r\n"[..],
    ] {
        let (mut client, server) = socket_pair();
        client.write_all(raw).expect("write chunked");
        let err = parse_request(&server, MAX_BODY).expect_err("chunked must fail fast");
        assert!(
            matches!(err, ParseError::NotImplemented(_)),
            "expected NotImplemented, got {err:?}"
        );
        assert_eq!(err.status(), 501);
        assert_eq!(err.response().body, "{\"detail\":\"Not Implemented\"}");
    }

    // Transfer-Encoding: identity → 视为无编码，正常解析
    let (mut client, server) = socket_pair();
    client
        .write_all(b"GET /health HTTP/1.1\r\nTransfer-Encoding: identity\r\n\r\n")
        .expect("write identity");
    let req = parse_request(&server, MAX_BODY).expect("identity allowed");
    assert_eq!(req.method, "GET");
    assert_eq!(req.path, "/health");
}

/// 硬要求 2：Content-Length > max_body → 先 413 且**不读 body**（客户端只发头、不发 body，
/// 若实现读 body 会阻塞到读超时（2s））。
#[test]
fn oversized_content_length_413_without_reading_body() {
    let (mut client, server) = socket_pair();
    client
        .write_all(
            b"POST /memories/episodes HTTP/1.1\r\nHost: localhost\r\nContent-Length: 99999999\r\n\r\n",
        )
        .expect("write headers only (no body)");
    let start = Instant::now();
    let err = parse_request(&server, MAX_BODY).expect_err("must 413");
    let elapsed = start.elapsed();
    assert_eq!(err, ParseError::PayloadTooLarge { max_body: MAX_BODY });
    assert_eq!(err.status(), 413);
    assert!(
        elapsed < Duration::from_millis(500),
        "must short-circuit 413 without waiting for body, took {elapsed:?}"
    );
    let body = err.response().body;
    assert!(
        body.contains("\"error\":\"request_too_large\"")
            && body.contains("Max body size: 8388608 bytes"),
        "{body}"
    );
}

// ------------------------------------------------------------------ #15 raw parse 往返

#[test]
fn parse_request_roundtrip_fields() {
    let body = "{\"content\":\"line1\r\nline2\"}";
    let raw = format!(
        "POST /memories/episodes HTTP/1.1\r\n\
         Host: example.test\r\n\
         Authorization: Bearer tok\r\n\
         Content-Type: application/json\r\n\
         X-Custom-Header: Foo\r\n\
         Content-Length: {}\r\n\
         \r\n\
         {body}",
        body.len()
    );
    let (mut client, server) = socket_pair();
    client.write_all(raw.as_bytes()).expect("write request");
    let req = parse_request(&server, MAX_BODY).expect("parse valid request");

    assert_eq!(req.method, "POST");
    assert_eq!(req.path, "/memories/episodes");
    // header 名小写归一、值保留
    assert_eq!(req.get_header("x-custom-header"), Some("Foo"));
    assert_eq!(req.get_header("authorization"), Some("Bearer tok"));
    assert_eq!(req.get_header("content-type"), Some("application/json"));
    assert_eq!(
        req.get_header("content-length"),
        Some(body.len().to_string().as_str())
    );
    for name in req.headers.keys() {
        assert_eq!(
            name.to_ascii_lowercase(),
            *name,
            "header name must be lowercased"
        );
    }
    // body 原样（含内嵌 CRLF）
    assert_eq!(req.body, body.as_bytes());
    // client_ip 取 peer_addr
    assert_eq!(req.client_ip, "127.0.0.1");

    // GET 无 Content-Length → 允许（空 body）
    let (mut client, server) = socket_pair();
    client
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .expect("write GET");
    let req = parse_request(&server, MAX_BODY).expect("parse GET");
    assert_eq!(req.method, "GET");
    assert_eq!(req.path, "/health");
    assert!(req.body.is_empty());
    assert_eq!(req.client_ip, "127.0.0.1");
}

// ------------------------------------------------------------------ #16 write_response

#[test]
fn write_response_emits_status_length_connection_and_body() {
    let (mut client, server) = socket_pair();
    let resp = HttpResponse::json(200, "{\"ok\":true}")
        .with_header("X-Thing", "v")
        // 故意预置 content-length / connection：必须被统一覆盖、不得重复
        .with_header("Content-Length", "999")
        .with_header("Connection", "keep-alive");
    write_response(&server, &resp).expect("write_response");
    drop(server);

    let mut text = String::new();
    client.read_to_string(&mut text).expect("read response");
    assert!(text.starts_with("HTTP/1.1 200 OK\r\n"), "{text:?}");
    let (head, body) = text.split_once("\r\n\r\n").expect("header/body split");
    assert_eq!(body, "{\"ok\":true}", "body must be byte-exact");
    let lower = head.to_ascii_lowercase();
    assert!(
        lower.contains("\r\ncontent-length: 11\r\n"),
        "Content-Length must equal body byte length: {head:?}"
    );
    assert!(
        lower.contains("\r\nconnection: close"),
        "response must always be Connection: close: {head:?}"
    );
    assert_eq!(
        lower.matches("content-length:").count(),
        1,
        "no duplicate CL"
    );
    assert_eq!(
        lower.matches("connection:").count(),
        1,
        "no duplicate connection"
    );
    assert!(head.contains("x-thing: v"), "custom header kept: {head:?}");

    // 非 200 状态行 reason phrase 正确
    let (mut client, server) = socket_pair();
    write_response(
        &server,
        &HttpResponse::json(404, "{\"detail\":\"Not Found\"}"),
    )
    .expect("write 404");
    drop(server);
    let mut text = String::new();
    client.read_to_string(&mut text).expect("read 404");
    assert!(text.starts_with("HTTP/1.1 404 Not Found\r\n"), "{text:?}");
}

// ------------------------------------------------------------------ 全链路（port 0 回环：parse → handle → write）

#[test]
fn full_chain_over_port_zero_loopback() {
    let cfg = build_http_config(&env_of(&[("SHM_AUTH_TOKENS", "tok=admin,ro=readonly")]));
    let (addr, flag, join) = spawn_server(cfg);

    // 1) 无 token 打占位路由 → 401 + Connection: close
    let resp = roundtrip(addr, "GET /communities HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(
        resp.starts_with("HTTP/1.1 401 Unauthorized\r\n"),
        "{resp:?}"
    );
    assert!(resp.contains("{\"error\":\"unauthorized\"}"), "{resp:?}");
    assert!(
        resp.to_ascii_lowercase().contains("connection: close"),
        "{resp:?}"
    );

    // 2) /health 无 token（skip_paths）→ 200
    let resp = roundtrip(addr, "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{resp:?}");
    assert!(resp.contains("\"status\":\"ok\""), "{resp:?}");
    let (head, body) = resp.split_once("\r\n\r\n").expect("split");
    assert!(
        head.to_ascii_lowercase()
            .contains(&format!("\r\ncontent-length: {}\r\n", body.len())),
        "content-length must match body: {head:?}"
    );

    // 3) admin token + 已实现路由（R7-25 起无占位：episodes/{id} → 默认 store 503，证明 token 过 auth 进 Router）
    let resp = roundtrip(
        addr,
        "GET /memories/episodes/ep_x HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer tok\r\n\r\n",
    );
    assert!(
        resp.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
        "{resp:?}"
    );
    assert!(
        resp.contains("{\"detail\":\"GraphLite store not available\"}"),
        "{resp:?}"
    );

    // 4) readonly token + POST 写 → 403 insufficient_scope
    let resp = roundtrip(
        addr,
        "POST /memories/episodes HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer ro\r\nContent-Length: 2\r\n\r\n{}",
    );
    assert!(resp.starts_with("HTTP/1.1 403 Forbidden\r\n"), "{resp:?}");
    assert!(resp.contains("insufficient_scope"), "{resp:?}");

    // 5) admin token + POST 写（带 body）→ 200
    let body = "{\"content\":\"hi\"}";
    let raw = format!(
        "POST /memories/episodes HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer tok\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let resp = roundtrip(addr, &raw);
    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{resp:?}");
    assert!(resp.contains("\"status\":\"filtered\""), "{resp:?}");

    // 6) 畸形请求 → 400（不 panic），且服务仍存活
    let resp = roundtrip(addr, "GARBAGE\r\n\r\n");
    assert!(resp.starts_with("HTTP/1.1 400 Bad Request\r\n"), "{resp:?}");
    assert!(resp.contains("\"error\":\"bad_request\""), "{resp:?}");

    // 7) 超大 Content-Length（只发头）→ 413，不阻塞等 body
    let start = Instant::now();
    let resp = roundtrip(
        addr,
        "POST /memories/episodes HTTP/1.1\r\nHost: localhost\r\nContent-Length: 99999999\r\n\r\n",
    );
    assert!(
        resp.starts_with("HTTP/1.1 413 Payload Too Large\r\n"),
        "{resp:?}"
    );
    assert!(
        start.elapsed() < Duration::from_millis(1000),
        "413 must short-circuit without reading body"
    );

    // 8) 服务仍存活：再来一条正常请求 → 200
    let resp = roundtrip(addr, "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{resp:?}");

    flag.store(true, Ordering::SeqCst);
    join.join().expect("server thread joins");
}

// ------------------------------------------------------------------ #22 query 参通道（design §4.0）

/// `parse_request` 解 `?query`：path 剥离 query（Router 按 path 匹配）、`%XX`/`+` 解码。
#[test]
fn parse_request_extracts_query_and_strips_path() {
    let (mut client, server) = socket_pair();
    client
        .write_all(b"GET /sessions/s1/working-memory?limit=1&q=a%20b+c HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .expect("write request");
    let req = parse_request(&server, MAX_BODY).expect("parse_request");
    assert_eq!(req.method, "GET");
    assert_eq!(
        req.path, "/sessions/s1/working-memory",
        "path must not include query string"
    );
    assert_eq!(req.query.get("limit").map(String::as_str), Some("1"));
    assert_eq!(
        req.query.get("q").map(String::as_str),
        Some("a b c"),
        "%20 and + must decode to space"
    );
}

/// 全链路：`GET /sessions/s1/working-memory?limit=1` 经 parse→handle 到达 handler（query 生效）。
#[test]
fn query_flows_end_to_end_to_working_memory_handler() {
    let mut cfg = shm_http::HttpConfig::default();
    cfg.auth.dev_mode = true; // 免 token（本测试只验 query 通道）
    let (addr, flag, join) = spawn_server(cfg);

    // 写两条 → GET limit=1 只回 1 条（total 仍 2）。
    for content in ["q1", "q2"] {
        let body = format!("{{\"content\":\"{content}\"}}");
        let raw = format!(
            "POST /sessions/qs/working-memory HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let resp = roundtrip(addr, &raw);
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{resp:?}");
    }
    let resp = roundtrip(
        addr,
        "GET /sessions/qs/working-memory?limit=1 HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{resp:?}");
    assert!(resp.contains("\"total\":2"), "{resp:?}");
    let body = resp.split("\r\n\r\n").nth(1).unwrap_or("");
    assert!(
        body.contains("\"content\":\"q2\"") && !body.contains("\"content\":\"q1\""),
        "limit=1 via query string must return the newest item only: {body}"
    );

    flag.store(true, Ordering::SeqCst);
    join.join().expect("server thread joins");
}

/// R7-23 全链路：4 类 query 参数（`limit`/`offset`/`format`/`include_resolved`）经
/// `parse_request` → `handle` 到达新 handler（422 域校验 / 400 格式校验 / 503 诚实占位）。
#[test]
fn r7_query_params_flow_end_to_end() {
    let mut cfg = shm_http::HttpConfig::default();
    cfg.auth.dev_mode = true; // 免 token（本测试只验 query 通道）
    let (addr, flag, join) = spawn_server(cfg);

    let cases = [
        ("GET /communities?limit=0 HTTP/1.1", "HTTP/1.1 422"),
        ("GET /communities?offset=-1 HTTP/1.1", "HTTP/1.1 422"),
        (
            "GET /communities?limit=50&offset=0 HTTP/1.1",
            "HTTP/1.1 503",
        ),
        (
            "GET /conflicts?include_resolved=notabool HTTP/1.1",
            "HTTP/1.1 422",
        ),
        (
            "GET /conflicts?include_resolved=true HTTP/1.1",
            "HTTP/1.1 503",
        ),
        ("GET /ontology/export?format=owl HTTP/1.1", "HTTP/1.1 400"),
        (
            "GET /ontology/export?format=turtle HTTP/1.1",
            "HTTP/1.1 503",
        ),
        (
            "GET /conflicts/reconcile/log?limit=1001 HTTP/1.1",
            "HTTP/1.1 422",
        ),
        (
            "GET /conflicts/reconcile/log?limit=50 HTTP/1.1",
            "HTTP/1.1 503",
        ),
    ];
    for (line, want) in cases {
        let raw = format!("{line}\r\nHost: localhost\r\n\r\n");
        let resp = roundtrip(addr, &raw);
        assert!(resp.starts_with(want), "{line}: want {want}, got {resp:?}");
    }

    flag.store(true, Ordering::SeqCst);
    join.join().expect("server thread joins");
}
