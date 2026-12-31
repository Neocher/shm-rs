//! `HttpEmbed` 契约测试（进程内 mock `TcpListener`，不联网 / 不依赖真实 sidecar 与模型）。
//!
//! 覆盖 design.md §5 的 12 条断言 + 请求形状断言（mock 实际收到的请求）。

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

use shm_http::{EMBED_DIM, Embed, EmbedError, HttpEmbed};

/// mock 收到的请求（头部文本 + body 字节）。
#[derive(Debug, Clone)]
struct CapturedRequest {
    head: String,
    body: Vec<u8>,
}

impl CapturedRequest {
    fn header(&self, name: &str) -> Option<String> {
        self.head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(k, _)| k.trim().eq_ignore_ascii_case(name))
            .map(|(_, v)| v.trim().to_string())
    }

    fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| {
            panic!(
                "mock request body not JSON: {e}: {:?}",
                String::from_utf8_lossy(&self.body)
            )
        })
    }
}

fn read_request(stream: &mut TcpStream) -> CapturedRequest {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 4096];
    let head_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        let n = stream.read(&mut tmp).unwrap_or(0);
        if n == 0 {
            break buf.len();
        }
        buf.extend_from_slice(&tmp[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let mut body = buf
        .get(head_end + 4..)
        .map(|b| b.to_vec())
        .unwrap_or_default();
    let content_length = head
        .lines()
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.trim().eq_ignore_ascii_case("content-length"))
        .and_then(|(_, v)| v.trim().parse::<usize>().ok())
        .unwrap_or(0);
    while body.len() < content_length {
        let n = stream.read(&mut tmp).unwrap_or(0);
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_length);
    CapturedRequest { head, body }
}

/// 起一个单连接 mock（返回 endpoint 字符串与收到的请求通道）。
fn spawn_mock<F>(handler: F) -> (String, Receiver<CapturedRequest>)
where
    F: FnOnce(CapturedRequest, &mut TcpStream) + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock");
    let addr: SocketAddr = listener.local_addr().expect("mock addr");
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let req = read_request(&mut stream);
            let _ = tx.send(req.clone());
            handler(req, &mut stream);
            let _ = stream.flush();
        }
    });
    (addr.to_string(), rx)
}

fn respond(stream: &mut TcpStream, raw: &[u8]) {
    let _ = stream.write_all(raw);
}

fn http_response(status: u16, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn vectors_body(n: usize, dim: usize, value: f32) -> String {
    let one = serde_json::to_string(&vec![value; dim]).unwrap();
    let items = vec![one; n].join(",");
    format!("{{\"vectors\":[{items}]}}")
}

fn spawn_ok_mock(body: String) -> (String, Receiver<CapturedRequest>) {
    spawn_mock(move |_req, stream| respond(stream, &http_response(200, &body)))
}

// ---------------------------------------------------------------- 断言 #1 / #2

#[test]
fn batch_returns_vectors_in_order() {
    // 断言 #1：200 + 合法 {vectors:[[512d]×N]} → 返回 N 条 512d、顺序保持。
    let body = format!(
        "{{\"vectors\":[{},{}]}}",
        serde_json::to_string(&vec![1.0f32; 512]).unwrap(),
        serde_json::to_string(&vec![-2.0f32; 512]).unwrap()
    );
    let (endpoint, rx) = spawn_ok_mock(body);
    let embed = HttpEmbed::new(endpoint);
    let texts = vec!["hello".to_string(), "world".to_string()];
    let out = embed.embed_batch(&texts).expect("batch ok");
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].len(), EMBED_DIM);
    assert_eq!(out[1].len(), EMBED_DIM);
    assert_eq!(out[0][0], 1.0);
    assert_eq!(out[1][0], -2.0);
    let req = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("mock got request");
    let json = req.json();
    assert_eq!(json["texts"], serde_json::json!(["hello", "world"]));
}

#[test]
fn single_embed_goes_through_batch() {
    // 断言 #2：embed("k") → 发 texts=["k"]、返回 vectors[0]。
    let (endpoint, rx) = spawn_ok_mock(vectors_body(1, EMBED_DIM, 3.5));
    let embed = HttpEmbed::new(endpoint);
    let v = embed.embed("k").expect("single ok");
    assert_eq!(v.len(), EMBED_DIM);
    assert_eq!(v[0], 3.5);
    let req = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("mock got request");
    assert_eq!(req.json()["texts"], serde_json::json!(["k"]));
}

// ---------------------------------------------------------------- 断言 #3

#[test]
fn empty_texts_short_circuits_without_http() {
    // 断言 #3：空 texts → Ok([]) 且不发 HTTP。
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    listener.set_nonblocking(true).expect("nonblocking");
    let (tx, rx) = mpsc::channel::<()>();
    thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_millis(500);
        while Instant::now() < deadline {
            if listener.accept().is_ok() {
                let _ = tx.send(());
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
    });
    let embed = HttpEmbed::new(addr.to_string());
    let out = embed.embed_batch(&[]).expect("empty ok");
    assert!(out.is_empty());
    match rx.recv_timeout(Duration::from_millis(300)) {
        Err(RecvTimeoutError::Timeout) => {}
        other => panic!("empty texts must not open a connection, got {other:?}"),
    }
}

// ---------------------------------------------------------------- 断言 #4 / #5 / #6

#[test]
fn connection_refused_is_unavailable() {
    // 断言 #4：连接拒绝 → Unavailable。
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    drop(listener); // 端口释放，无人监听
    let embed = HttpEmbed::new(addr.to_string());
    let err = embed
        .embed_batch(&["x".to_string()])
        .expect_err("must fail");
    assert!(matches!(err, EmbedError::Unavailable(_)), "got {err:?}");
}

#[test]
fn connect_timeout_is_unavailable() {
    // 硬要求 1：连接超时归 Unavailable（非路由地址 + 短 connect 超时）。
    let embed = HttpEmbed::new("10.255.255.1:9").with_connect_timeout(Duration::from_millis(150));
    let start = Instant::now();
    let err = embed
        .embed_batch(&["x".to_string()])
        .expect_err("must fail");
    assert!(matches!(err, EmbedError::Unavailable(_)), "got {err:?}");
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "connect timeout must be bounded"
    );
}

#[test]
fn read_timeout_is_unavailable() {
    // 断言 #5：mock 睡眠 > read 超时 → Unavailable。
    let (endpoint, _rx) = spawn_mock(move |_req, stream| {
        thread::sleep(Duration::from_millis(800));
        respond(
            stream,
            &http_response(200, &vectors_body(1, EMBED_DIM, 1.0)),
        );
    });
    let embed = HttpEmbed::new(endpoint).with_read_timeout(Duration::from_millis(150));
    let err = embed
        .embed_batch(&["x".to_string()])
        .expect_err("must fail");
    assert!(matches!(err, EmbedError::Unavailable(_)), "got {err:?}");
}

#[test]
fn http_503_is_unavailable() {
    // 断言 #6：HTTP 503 → Unavailable。
    let (endpoint, _rx) = spawn_mock(move |_req, stream| {
        respond(
            stream,
            &http_response(503, "{\"detail\":\"embedding tier unavailable\"}"),
        );
    });
    let embed = HttpEmbed::new(endpoint);
    let err = embed
        .embed_batch(&["x".to_string()])
        .expect_err("must fail");
    assert!(matches!(err, EmbedError::Unavailable(_)), "got {err:?}");
}

// ---------------------------------------------------------------- 断言 #7 / #8 / #9 / #10

#[test]
fn non_200_statuses_are_invalid_response() {
    // 断言 #7：HTTP 500 / 400 / 404 / 405 / 413 → InvalidResponse。
    for status in [500u16, 400, 404, 405, 413] {
        let (endpoint, _rx) = spawn_mock(move |_req, stream| {
            respond(stream, &http_response(status, "{\"detail\":\"nope\"}"));
        });
        let embed = HttpEmbed::new(endpoint);
        let err = embed
            .embed_batch(&["x".to_string()])
            .expect_err("must fail");
        assert!(
            matches!(err, EmbedError::InvalidResponse(_)),
            "status {status} → got {err:?}"
        );
    }
}

#[test]
fn non_json_body_is_invalid_response() {
    // 断言 #8：非 JSON body → InvalidResponse。
    let (endpoint, _rx) = spawn_ok_mock("not json at all".to_string());
    let embed = HttpEmbed::new(endpoint);
    let err = embed
        .embed_batch(&["x".to_string()])
        .expect_err("must fail");
    assert!(matches!(err, EmbedError::InvalidResponse(_)), "got {err:?}");
}

#[test]
fn missing_vectors_is_invalid_response() {
    // 断言 #9：JSON 缺 vectors → InvalidResponse。
    let (endpoint, _rx) = spawn_ok_mock("{\"ok\":true}".to_string());
    let embed = HttpEmbed::new(endpoint);
    let err = embed
        .embed_batch(&["x".to_string()])
        .expect_err("must fail");
    assert!(matches!(err, EmbedError::InvalidResponse(_)), "got {err:?}");
}

#[test]
fn vectors_length_mismatch_is_invalid_response() {
    // 断言 #10：vectors 长度 ≠ texts 长度 → InvalidResponse。
    let (endpoint, _rx) = spawn_ok_mock(vectors_body(2, EMBED_DIM, 1.0));
    let embed = HttpEmbed::new(endpoint);
    let err = embed
        .embed_batch(&["only-one".to_string()])
        .expect_err("must fail");
    assert!(matches!(err, EmbedError::InvalidResponse(_)), "got {err:?}");
}

// ---------------------------------------------------------------- 断言 #11 / #12

#[test]
fn wrong_dimension_is_invalid_vector() {
    // 断言 #11：dim ≠ 512 → InvalidVector。
    let (endpoint, _rx) = spawn_ok_mock(vectors_body(1, EMBED_DIM - 1, 1.0));
    let embed = HttpEmbed::new(endpoint);
    let err = embed
        .embed_batch(&["x".to_string()])
        .expect_err("must fail");
    assert!(matches!(err, EmbedError::InvalidVector(_)), "got {err:?}");
}

#[test]
fn non_finite_value_is_invalid_vector() {
    // 断言 #12：含非有限值（1e39 在 f32 溢出为 inf）→ InvalidVector。
    let mut arr = vec!["1.0".to_string(); EMBED_DIM];
    arr[7] = "1e39".to_string();
    let body = format!("{{\"vectors\":[[{}]]}}", arr.join(","));
    let (endpoint, _rx) = spawn_ok_mock(body);
    let embed = HttpEmbed::new(endpoint);
    let err = embed
        .embed_batch(&["x".to_string()])
        .expect_err("must fail");
    assert!(matches!(err, EmbedError::InvalidVector(_)), "got {err:?}");
}

// ---------------------------------------------------------------- 硬要求 3：请求形状

#[test]
fn request_shape_is_sent_on_wire() {
    // 硬要求 3：mock 实际收到 POST /embed、Content-Type、Content-Length 与 texts 一致。
    let (endpoint, rx) = spawn_ok_mock(vectors_body(2, EMBED_DIM, 0.25));
    let embed = HttpEmbed::new(endpoint.clone());
    let texts = vec!["甲".to_string(), "乙".to_string()];
    let out = embed.embed_batch(&texts).expect("ok");
    assert_eq!(out.len(), 2);

    let req = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("mock got request");
    let first_line = req.head.lines().next().unwrap_or("");
    assert!(
        first_line.starts_with("POST /embed HTTP/1.1"),
        "got {first_line:?}"
    );
    assert_eq!(
        req.header("content-type").as_deref(),
        Some("application/json")
    );
    let content_length: usize = req
        .header("content-length")
        .expect("Content-Length header")
        .parse()
        .expect("numeric Content-Length");
    assert_eq!(content_length, req.body.len());
    assert_eq!(req.json()["texts"], serde_json::json!(["甲", "乙"]));
    // 非 ASCII 文本在 Content-Length 上是 UTF-8 字节数，不是字符数。
    assert!(req.body.len() > "{\"texts\":[\"甲\",\"乙\"]}".chars().count());
}

// ---------------------------------------------------------------- 解析健壮性（硬要求 2）

#[test]
fn lowercase_content_length_is_parsed() {
    // 硬要求 2：header 键大小写不敏感。
    let body = vectors_body(1, EMBED_DIM, 2.0);
    let raw = format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\ncontent-type: application/json\r\n\r\n{}",
        body.len(),
        body
    );
    let (endpoint, _rx) = spawn_mock(move |_req, stream| respond(stream, raw.as_bytes()));
    let embed = HttpEmbed::new(endpoint);
    let out = embed.embed_batch(&["x".to_string()]).expect("ok");
    assert_eq!(out[0][0], 2.0);
}

#[test]
fn missing_content_length_reads_until_eof() {
    // 硬要求 2：无 Content-Length 时读到 EOF。
    let body = vectors_body(1, EMBED_DIM, 4.0);
    let raw = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{}",
        body
    );
    let (endpoint, _rx) = spawn_mock(move |_req, stream| respond(stream, raw.as_bytes()));
    let embed = HttpEmbed::new(endpoint);
    let out = embed.embed_batch(&["x".to_string()]).expect("ok");
    assert_eq!(out[0][0], 4.0);
}

#[test]
fn truncated_body_is_invalid_response() {
    // 硬要求 2：body 比 Content-Length 短（提前 EOF）→ InvalidResponse，不 panic。
    let (endpoint, _rx) = spawn_mock(move |_req, stream| {
        respond(
            stream,
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 999\r\n\r\n{\"vectors\":",
        );
    });
    let embed = HttpEmbed::new(endpoint);
    let err = embed
        .embed_batch(&["x".to_string()])
        .expect_err("must fail");
    assert!(matches!(err, EmbedError::InvalidResponse(_)), "got {err:?}");
}

#[test]
fn garbage_status_line_is_invalid_response() {
    // 硬要求 2：畸形响应 → InvalidResponse，不 panic。
    let (endpoint, _rx) = spawn_mock(move |_req, stream| {
        respond(stream, b"NOT-HTTP\r\n\r\n");
    });
    let embed = HttpEmbed::new(endpoint);
    let err = embed
        .embed_batch(&["x".to_string()])
        .expect_err("must fail");
    assert!(matches!(err, EmbedError::InvalidResponse(_)), "got {err:?}");
}

#[test]
fn fixed_embedder_contract_unchanged() {
    // 回归：EmbedError::UnknownKey 与 FixedEmbedder 语义不变。
    let fixed = shm_http::FixedEmbedder::from_pairs(Default::default());
    let err = fixed.embed("q0").expect_err("unknown key");
    assert_eq!(err, EmbedError::UnknownKey("q0".to_string()));
}

/// 超长文本按字符截断后再发（sidecar 对超过 8192 字符的单条返回 413）。
#[test]
fn overlong_text_is_truncated_by_chars() {
    let (endpoint, rx) = spawn_ok_mock(vectors_body(1, 512, 1.0));
    let text = "记".repeat(shm_http::embed::MAX_TEXT_CHARS + 5);
    HttpEmbed::new(endpoint).embed(&text).expect("embed ok");
    let req = rx.recv_timeout(Duration::from_secs(2)).expect("request");
    let sent = req.json()["texts"][0].as_str().unwrap().chars().count();
    assert_eq!(sent, 8192);
}
