//! `shm-llm` 契约测试（进程内 `TcpListener` mock / `MockTransport`，hermetic：不联网、不读真实
//! `~/.hermes/.env`、不写生产 `data/`）。

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use shm_llm::{
    ChatRequest, ChatResponse, CommunitySummary, DeepSeekClient, FAIL_FAST_THRESHOLD, FailFastGate,
    HttpTransport, LlmClientCore, LlmConfig, LlmError, LlmTransport, Message, MockTransport,
    dedup_facts, parse_facts, resolve_api_key,
};

// ------------------------------------------------------------------ mock server helpers

#[derive(Debug, Clone)]
struct Captured {
    head: String,
    body: Vec<u8>,
}

impl Captured {
    fn header(&self, name: &str) -> Option<String> {
        self.head
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(k, _)| k.trim().eq_ignore_ascii_case(name))
            .map(|(_, v)| v.trim().to_string())
    }

    fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).expect("mock request body is JSON")
    }
}

enum Reply {
    Now(Vec<u8>),
    After(u64, Vec<u8>),
}

fn read_request(stream: &mut TcpStream) -> Captured {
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
    Captured { head, body }
}

fn spawn_server<F>(handler: F) -> (String, mpsc::Receiver<Captured>)
where
    F: Fn(&Captured) -> Reply + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock");
    let addr = listener.local_addr().expect("mock addr");
    let (tx, rx) = mpsc::channel();
    let handler = Arc::new(handler);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { break };
            let req = read_request(&mut stream);
            let _ = tx.send(req.clone());
            match handler(&req) {
                Reply::Now(bytes) => {
                    let _ = stream.write_all(&bytes);
                }
                Reply::After(ms, bytes) => {
                    thread::sleep(Duration::from_millis(ms));
                    let _ = stream.write_all(&bytes);
                }
            }
            let _ = stream.flush();
        }
    });
    (format!("http://{addr}"), rx)
}

fn drain(rx: &mpsc::Receiver<Captured>) -> Vec<Captured> {
    let mut out = Vec::new();
    while let Ok(item) = rx.try_recv() {
        out.push(item);
    }
    out
}

fn http_response(status: u16, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn chat_ok(content: &str) -> Vec<u8> {
    let body = serde_json::json!({
        "choices": [{ "message": { "role": "assistant", "content": content } }]
    })
    .to_string();
    http_response(200, &body)
}

fn client_for(base_url: &str, key: Option<&str>) -> DeepSeekClient<HttpTransport> {
    DeepSeekClient::new(
        HttpTransport::new(Duration::from_secs(2)),
        LlmConfig {
            api_key: key.map(|k| k.to_string()),
            base_url: base_url.to_string(),
            ..LlmConfig::default()
        },
    )
}

fn tmp_env_file(name: &str, content: &str) -> PathBuf {
    let mut path = std::env::temp_dir();
    path.push(format!(
        "shm-llm-test-{}-{}-{}.env",
        name,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::write(&path, content).expect("write tmp env");
    path
}

const LONG_CONTENT: &str = "张三今天（2026 年 3 月）加入了字节跳动，负责 SHM 记忆系统的 Rust 重写与验证工作，地点在北京，团队规模约十人，计划在年底前完成核心模块迁移并上线。";

// ------------------------------------------------------------------ 断言 #1 / #2

#[test]
fn chat_ok_returns_trimmed_content() {
    let (base_url, rx) = spawn_server(|_| Reply::Now(chat_ok("  hello  ")));
    let client = client_for(&base_url, Some("test-key"));
    let out = client
        .chat(&[Message::new("user", "hi")], 0.3, 1024, None)
        .expect("chat ok");
    assert_eq!(out, "hello");
    let reqs = drain(&rx);
    assert_eq!(reqs.len(), 1);
    let req = &reqs[0];
    assert!(
        req.head.starts_with("POST /chat/completions HTTP/1.1"),
        "got {:?}",
        req.head.lines().next()
    );
    assert_eq!(
        req.header("authorization").as_deref(),
        Some("Bearer test-key")
    );
    let json = req.json();
    assert_eq!(json["model"], "deepseek-v4-flash");
    assert_eq!(json["messages"][0]["role"], "user");
    assert_eq!(json["messages"][0]["content"], "hi");
    assert_eq!(json["max_tokens"], 1024);
}

#[test]
fn chat_falls_back_to_reasoning_content() {
    let body = serde_json::json!({
        "choices": [{ "message": { "content": "", "reasoning_content": "  thought  " } }]
    })
    .to_string();
    let (base_url, _rx) = spawn_server(move |_| Reply::Now(http_response(200, &body)));
    let client = client_for(&base_url, Some("k"));
    let out = client
        .chat(&[Message::new("user", "hi")], 0.3, 1024, None)
        .expect("chat ok");
    assert_eq!(out, "thought");
}

// ------------------------------------------------------------------ 断言 #3

#[test]
fn chat_401_single_request_no_retry() {
    let (base_url, rx) =
        spawn_server(|_| Reply::Now(http_response(401, "{\"error\":\"unauthorized\"}")));
    let client = client_for(&base_url, Some("k"));
    let err = client
        .chat(&[Message::new("user", "hi")], 0.3, 1024, None)
        .expect_err("401 must fail");
    assert_eq!(err, LlmError::Http { status: 401 });
    thread::sleep(Duration::from_millis(100));
    assert_eq!(drain(&rx).len(), 1, "401 must be attempted exactly once");
}

// ------------------------------------------------------------------ 断言 #4

#[test]
fn chat_connection_refused_is_transport() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    drop(listener);
    let client = client_for(&format!("http://{addr}"), Some("k"));
    let err = client
        .chat(&[Message::new("user", "hi")], 0.3, 1024, None)
        .expect_err("must fail");
    assert!(matches!(err, LlmError::Transport(_)), "got {err:?}");
}

// ------------------------------------------------------------------ 断言 #5

#[test]
fn chat_timeout_is_bounded() {
    let (base_url, _rx) = spawn_server(|_| Reply::After(600, chat_ok("late")));
    let client = client_for(&base_url, Some("k"));
    let start = Instant::now();
    let err = client
        .chat_with_timeout(&[Message::new("user", "hi")], 0.3, 1024, None, 0.15)
        .expect_err("must time out");
    assert!(matches!(err, LlmError::Timeout { .. }), "got {err:?}");
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "timeout must not wait for the 8s/15s defaults"
    );
}

// ------------------------------------------------------------------ 断言 #6

#[test]
fn chat_non_json_is_invalid_json() {
    let (base_url, _rx) = spawn_server(|_| Reply::Now(http_response(200, "not json")));
    let client = client_for(&base_url, Some("k"));
    let err = client
        .chat(&[Message::new("user", "hi")], 0.3, 1024, None)
        .expect_err("must fail");
    assert_eq!(err, LlmError::InvalidJson);
}

#[test]
fn chat_empty_content_is_empty_response() {
    let body = serde_json::json!({ "choices": [{ "message": { "content": "   " } }] }).to_string();
    let (base_url, _rx) = spawn_server(move |_| Reply::Now(http_response(200, &body)));
    let client = client_for(&base_url, Some("k"));
    let err = client
        .chat(&[Message::new("user", "hi")], 0.3, 1024, None)
        .expect_err("must fail");
    assert_eq!(err, LlmError::EmptyResponse);
}

// ------------------------------------------------------------------ 断言 #7

#[test]
fn missing_key_is_soft_everywhere() {
    // 不配 key，server 只用于确认「没有任何请求发出」。
    let (base_url, rx) = spawn_server(|_| Reply::Now(chat_ok("nope")));
    let client = client_for(&base_url, None);

    let err = client
        .chat(&[Message::new("user", "hi")], 0.3, 1024, None)
        .expect_err("no key");
    assert_eq!(err, LlmError::NoApiKey);

    let facts = client.extract_facts(LONG_CONTENT);
    assert!(facts.is_empty());

    let summary = client.summarize_community(&["hello world alpha".to_string()], 20);
    assert_eq!(summary.summary, "Community with 1 entries");
    assert!(!summary.keywords.is_empty());

    thread::sleep(Duration::from_millis(100));
    assert!(
        drain(&rx).is_empty(),
        "no request may be sent without a key"
    );
}

// ------------------------------------------------------------------ 断言 #8

#[test]
fn api_key_precedence_explicit_gt_env_gt_file() {
    let path = tmp_env_file(
        "precedence",
        "# comment\nDEEPSEEK_API_KEY=from-file\nEMPTY=\n",
    );
    let env_with = |name: &str| -> Option<String> {
        if name == "DEEPSEEK_API_KEY" {
            Some("from-env".to_string())
        } else {
            None
        }
    };
    let env_none = |_name: &str| -> Option<String> { None };

    assert_eq!(
        resolve_api_key(Some("from-arg".to_string()), Some(&path), &env_with).as_deref(),
        Some("from-arg")
    );
    assert_eq!(
        resolve_api_key(None, Some(&path), &env_with).as_deref(),
        Some("from-env")
    );
    assert_eq!(
        resolve_api_key(None, Some(&path), &env_none).as_deref(),
        Some("from-file")
    );
    assert_eq!(resolve_api_key(None, None, &env_none), None);
    let _ = std::fs::remove_file(&path);
}

// ------------------------------------------------------------------ 断言 #9

#[test]
fn extract_facts_short_content_makes_no_request() {
    let (base_url, rx) = spawn_server(|_| Reply::Now(chat_ok("[]")));
    let client = client_for(&base_url, Some("k"));
    let facts = client.extract_facts("太短了，不够 80 字符");
    assert!(facts.is_empty());
    thread::sleep(Duration::from_millis(100));
    assert!(drain(&rx).is_empty(), "short content must not call LLM");
}

// ------------------------------------------------------------------ 断言 #10

#[test]
fn extract_facts_timeout_returns_empty() {
    // 用 MockTransport 直接给 Timeout，不必真等 8s。
    let transport = MockTransport::new(Err(LlmError::Timeout { secs: 8.0 }));
    let client = DeepSeekClient::new(transport, LlmConfig::new(Some("k".to_string())));
    let facts = client.extract_facts(LONG_CONTENT);
    assert!(facts.is_empty());
}

#[test]
fn deadlines_are_wired_into_the_transport() {
    // 写路径 8s / summarize 15s / chat 30s 的 deadline 必须真的传给 transport。
    #[derive(Debug)]
    struct Recording {
        timeouts: Arc<Mutex<Vec<f64>>>,
        response: Result<ChatResponse, LlmError>,
    }
    impl LlmTransport for Recording {
        fn post(&self, _u: &str, _k: &str, _r: &ChatRequest) -> Result<ChatResponse, LlmError> {
            self.response.clone()
        }
        fn post_with_timeout(
            &self,
            _u: &str,
            _k: &str,
            _r: &ChatRequest,
            timeout: Duration,
        ) -> Result<ChatResponse, LlmError> {
            self.timeouts.lock().unwrap().push(timeout.as_secs_f64());
            self.response.clone()
        }
    }
    let timeouts = Arc::new(Mutex::new(Vec::new()));
    let body = serde_json::json!({
        "choices": [{ "message": { "content": "[]" } }]
    })
    .to_string();
    let transport = Recording {
        timeouts: timeouts.clone(),
        response: Ok(ChatResponse {
            status: 200,
            body: body.into_bytes(),
        }),
    };
    let client = DeepSeekClient::new(transport, LlmConfig::new(Some("k".to_string())));
    let _ = client.extract_facts(LONG_CONTENT);
    let _ = client.summarize_community(&["alpha beta".to_string()], 20);
    let _ = client.chat(&[Message::new("user", "x")], 0.3, 1024, None);
    assert_eq!(*timeouts.lock().unwrap(), vec![8.0, 15.0, 30.0]);
}

// ------------------------------------------------------------------ 断言 #11 / #12

#[test]
fn parse_facts_shapes_and_limits() {
    // 顶层数组
    let arr =
        r#"[{"subject":" 张三 ","predicate":"加入","object":" 字节跳动 ","valid_time":"2026-03"}]"#;
    let facts = parse_facts(arr);
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].subject, "张三");
    assert_eq!(facts[0].predicate, "加入");
    assert_eq!(facts[0].object, "字节跳动");
    assert_eq!(facts[0].valid_time, "2026-03");

    // 顶层 dict：facts / result
    let dict_facts = r#"{"facts":[{"subject":"A","predicate":"B","object":"C"}]}"#;
    assert_eq!(parse_facts(dict_facts).len(), 1);
    let dict_result =
        r#"{"result":[{"subject":"A","predicate":"B","object":"C","valid_time":123}]}"#;
    let facts = parse_facts(dict_result);
    assert_eq!(facts.len(), 1);
    assert_eq!(
        facts[0].valid_time, "",
        "non-str valid_time defaults to empty"
    );

    // 字段缺失 / 非 str / 空白 → 跳过；≤10；非法 JSON → 空
    let dirty = r#"[
        {"subject":"","predicate":"p","object":"o"},
        {"subject":"s","predicate":1,"object":"o"},
        {"subject":"s","predicate":" p ","object":" o ","valid_time":null},
        "not an object"
    ]"#;
    let facts = parse_facts(dirty);
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].predicate, "p");
    assert_eq!(facts[0].object, "o");

    let mut many = String::from("[");
    for i in 0..15 {
        if i > 0 {
            many.push(',');
        }
        many.push_str(&format!(
            "{{\"subject\":\"s{i}\",\"predicate\":\"p\",\"object\":\"o\"}}"
        ));
    }
    many.push(']');
    assert_eq!(parse_facts(&many).len(), 10);

    assert!(parse_facts("not json").is_empty());
    assert!(parse_facts("").is_empty());
    assert!(parse_facts("{\"nope\":[]}").is_empty());
}

#[test]
fn dedup_facts_lowercases_and_keeps_first() {
    let facts = parse_facts(
        r#"[
        {"subject":"Alpha","predicate":"P","object":"Gamma"},
        {"subject":"alpha","predicate":"p","object":"gamma"},
        {"subject":"Beta","predicate":"P","object":"Gamma"}
    ]"#,
    );
    let deduped = dedup_facts(&facts);
    assert_eq!(deduped.len(), 2);
    assert_eq!(deduped[0].subject, "Alpha");
    assert_eq!(deduped[1].subject, "Beta");
}

#[test]
fn extract_facts_uses_mock_response_dict_and_success() {
    let body = serde_json::json!({
        "choices": [{ "message": { "content": "{\"facts\":[{\"subject\":\"李明\",\"predicate\":\"在\",\"object\":\"北京\"}]}" } }]
    })
    .to_string();
    let transport = MockTransport::new(Ok(ChatResponse {
        status: 200,
        body: body.into_bytes(),
    }));
    let client = DeepSeekClient::new(transport, LlmConfig::new(Some("k".to_string())));
    let facts = client.extract_facts(LONG_CONTENT);
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].subject, "李明");
}

// ------------------------------------------------------------------ 断言 #13 / #14

#[test]
fn summarize_fallback_on_llm_failure() {
    let transport = MockTransport::new(Err(LlmError::Http { status: 500 }));
    let client = DeepSeekClient::new(transport, LlmConfig::new(Some("k".to_string())));
    let summary = client.summarize_community(
        &[
            "alpha beta gamma alpha".to_string(),
            "determinism testing matters".to_string(),
        ],
        20,
    );
    assert_eq!(summary.summary, "Community with 2 entries");
    assert_eq!(summary.keywords[0], "alpha");
    assert!(summary.patterns.is_empty());
    assert!(summary.contradictions.is_empty());
}

#[test]
fn summarize_success_truncates_fields() {
    let long_summary = "字".repeat(1500);
    let keywords: Vec<String> = (0..15).map(|i| format!("kw{i}")).collect();
    let payload = serde_json::json!({
        "summary": long_summary,
        "keywords": keywords,
        "patterns": ["p1", "p2"],
        "contradictions": ["c1"],
    })
    .to_string();
    let body = serde_json::json!({
        "choices": [{ "message": { "content": payload } }]
    })
    .to_string();
    let transport = MockTransport::new(Ok(ChatResponse {
        status: 200,
        body: body.into_bytes(),
    }));
    let client = DeepSeekClient::new(transport, LlmConfig::new(Some("k".to_string())));
    let summary = client.summarize_community(&["content".to_string()], 20);
    assert_eq!(summary.summary.chars().count(), 1000);
    assert_eq!(summary.keywords.len(), 10);
    assert_eq!(summary.patterns, vec!["p1", "p2"]);
    assert_eq!(summary.contradictions, vec!["c1"]);
}

#[test]
fn summarize_unparseable_uses_text_fallback() {
    let long_text = "x".repeat(600);
    let body = serde_json::json!({
        "choices": [{ "message": { "content": long_text } }]
    })
    .to_string();
    let transport = MockTransport::new(Ok(ChatResponse {
        status: 200,
        body: body.into_bytes(),
    }));
    let client = DeepSeekClient::new(transport, LlmConfig::new(Some("k".to_string())));
    let summary = client.summarize_community(&["alpha beta".to_string()], 20);
    assert_eq!(summary.summary.chars().count(), 500);
    assert!(summary.patterns.is_empty());
}

#[test]
fn summarize_empty_and_blank_contents() {
    let transport = MockTransport::new(Err(LlmError::NoApiKey));
    let client = DeepSeekClient::new(transport, LlmConfig::new(None));
    let empty = client.summarize_community(&[], 20);
    assert_eq!(
        empty,
        CommunitySummary {
            summary: "Empty community".to_string(),
            ..CommunitySummary::default()
        }
    );
    let blank = client.summarize_community(&["   ".to_string(), "".to_string()], 20);
    assert_eq!(blank.summary, "No meaningful content");
}

// ------------------------------------------------------------------ 断言 #15

#[test]
fn fail_fast_gate_opens_after_three_failures_and_resets() {
    let mut gate = FailFastGate::new(FAIL_FAST_THRESHOLD);
    assert_eq!(FAIL_FAST_THRESHOLD, 3);
    gate.record_failure();
    gate.record_failure();
    assert!(!gate.is_open());
    gate.record_failure();
    assert!(gate.is_open());
    gate.record_success();
    assert!(!gate.is_open());
    assert_eq!(gate.consecutive(), 0);
    assert_eq!(FailFastGate::default().threshold(), 3);
}

// ------------------------------------------------------------------ 防泄（硬要求 3）

#[test]
fn api_key_never_appears_in_debug_or_display() {
    let secret = "sk-super-secret-value-12345";
    let config = LlmConfig::new(Some(secret.to_string()));
    let config_dbg = format!("{config:?}");
    assert!(
        !config_dbg.contains(secret),
        "config Debug leaked key: {config_dbg}"
    );
    assert!(config_dbg.contains("***"));

    let client = DeepSeekClient::new(
        HttpTransport::default(),
        LlmConfig::new(Some(secret.to_string())),
    );
    let client_dbg = format!("{client:?}");
    assert!(!client_dbg.contains(secret), "client Debug leaked key");
    assert!(client.has_api_key());

    let no_key = DeepSeekClient::new(HttpTransport::default(), LlmConfig::new(None));
    assert!(!no_key.has_api_key());
    assert!(!format!("{no_key:?}").contains(secret));

    // 错误 Display 也不含 key（401 路径）
    let err = LlmError::Http { status: 401 };
    assert!(!format!("{err}").contains(secret));
    assert!(!format!("{err:?}").contains(secret));
}

// ------------------------------------------------------------------ 解析健壮性（硬要求 2）

#[test]
fn lowercase_content_length_is_parsed() {
    let body = serde_json::json!({ "choices": [{ "message": { "content": "ok" } }] }).to_string();
    let raw = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{}",
        body.len(),
        body
    );
    let (base_url, _rx) = spawn_server(move |_| Reply::Now(raw.clone().into_bytes()));
    let client = client_for(&base_url, Some("k"));
    assert_eq!(
        client
            .chat(&[Message::new("user", "x")], 0.3, 16, None)
            .unwrap(),
        "ok"
    );
}

#[test]
fn missing_content_length_reads_until_eof() {
    let body = serde_json::json!({ "choices": [{ "message": { "content": "eof" } }] }).to_string();
    let raw = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{body}");
    let (base_url, _rx) = spawn_server(move |_| Reply::Now(raw.clone().into_bytes()));
    let client = client_for(&base_url, Some("k"));
    assert_eq!(
        client
            .chat(&[Message::new("user", "x")], 0.3, 16, None)
            .unwrap(),
        "eof"
    );
}

#[test]
fn truncated_body_and_garbage_are_transport_errors() {
    // body 截断（声明 999 只有部分）
    let (base_url, _rx) = spawn_server(|_| {
        Reply::Now(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 999\r\n\r\n{"
                .to_vec(),
        )
    });
    let client = client_for(&base_url, Some("k"));
    let err = client
        .chat(&[Message::new("user", "x")], 0.3, 16, None)
        .expect_err("truncated");
    assert!(matches!(err, LlmError::Transport(_)), "got {err:?}");

    // 畸形状态行
    let (base_url, _rx) = spawn_server(|_| Reply::Now(b"NOT-HTTP\r\n\r\n".to_vec()));
    let client = client_for(&base_url, Some("k"));
    let err = client
        .chat(&[Message::new("user", "x")], 0.3, 16, None)
        .expect_err("garbage");
    assert!(matches!(err, LlmError::Transport(_)), "got {err:?}");
}

#[test]
fn chunked_body_is_decoded() {
    let body = serde_json::json!({ "choices": [{ "message": { "content": "分块" } }] }).to_string();
    let (head, tail) = body.as_bytes().split_at(10);
    let mut raw = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
    for part in [head, tail] {
        raw.extend_from_slice(format!("{:x}\r\n", part.len()).as_bytes());
        raw.extend_from_slice(part);
        raw.extend_from_slice(b"\r\n");
    }
    raw.extend_from_slice(b"0\r\n\r\n");
    let (base_url, _rx) = spawn_server(move |_| Reply::Now(raw.clone()));
    let client = client_for(&base_url, Some("k"));
    let out = client.chat(&[Message::new("user", "x")], 0.3, 16, None);
    assert_eq!(out.as_deref(), Ok("分块"));
}

#[test]
fn redirect_is_not_followed() {
    let (target, target_rx) = spawn_server(|_| Reply::Now(chat_ok("leaked")));
    let (base_url, _rx) = spawn_server(move |_| {
        Reply::Now(
            format!("HTTP/1.1 302 Found\r\nLocation: {target}\r\nContent-Length: 0\r\n\r\n")
                .into_bytes(),
        )
    });
    let client = client_for(&base_url, Some("k"));
    let err = client
        .chat(&[Message::new("user", "x")], 0.3, 16, None)
        .expect_err("redirect");
    assert!(matches!(err, LlmError::Transport(_)), "got {err:?}");
    thread::sleep(Duration::from_millis(100));
    assert!(drain(&target_rx).is_empty(), "带密钥的请求不得被转走");
}

/// `https://` 必须真的走 TLS：对着明文服务器只会握手失败，密钥不会以明文发出。
#[test]
fn https_never_falls_back_to_plaintext() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
        let mut buf = [0u8; 4096];
        let n = stream.read(&mut buf).unwrap_or(0);
        let _ = stream.write_all(&http_response(200, "{}"));
        buf[..n].to_vec()
    });
    let client = client_for(&format!("https://127.0.0.1:{port}"), Some("plain-key"));
    let err = client
        .chat(&[Message::new("user", "x")], 0.3, 16, None)
        .expect_err("handshake must fail");
    assert!(matches!(err, LlmError::Transport(_)), "got {err:?}");
    let sent = server.join().expect("server");
    assert_eq!(sent.first(), Some(&0x16), "首字节应为 TLS 握手记录");
    assert!(!sent.windows(9).any(|w| w == b"plain-key"));
}

#[test]
fn try_summarize_reports_failures_instead_of_templates() {
    let run = |content: &str| {
        let body = serde_json::json!({ "choices": [{ "message": { "content": content } }] });
        let transport = MockTransport::new(Ok(ChatResponse {
            status: 200,
            body: body.to_string().into_bytes(),
        }));
        DeepSeekClient::new(transport, LlmConfig::new(Some("k".to_string())))
            .try_summarize_community(&["alpha".to_string()], 20)
    };
    assert_eq!(
        run("{\"summary\":\"ok\"}").map(|s| s.summary).as_deref(),
        Ok("ok")
    );
    assert_eq!(run("thinking out loud"), Err(LlmError::InvalidJson));
    assert_eq!(run("{\"summary\":\" \"}"), Err(LlmError::EmptyResponse));
}

#[test]
fn fallback_keywords_word_frequency_order() {
    let transport = MockTransport::new(Err(LlmError::NoApiKey));
    let client = DeepSeekClient::new(transport, LlmConfig::new(None));
    let kw = client.fallback_keywords(
        &[
            "Alpha beta gamma alpha".to_string(),
            "A bb a a alpha".to_string(),
        ],
        5,
    );
    // "alpha" 3 次；单字母与两字母词被过滤；同频按首次出现顺序。
    assert_eq!(kw[0], "alpha");
    assert!(kw.contains(&"beta".to_string()));
    assert!(kw.contains(&"gamma".to_string()));
    assert!(!kw.contains(&"a".to_string()));
    assert!(!kw.contains(&"bb".to_string()));
}
