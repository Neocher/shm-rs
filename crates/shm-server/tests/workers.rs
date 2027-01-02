//! R9-6（TASK-20261229-13）并发 worker 池 / 写门 / 背压 / shutdown / panic 隔离断言（W1–W13）。
//!
//! hermetic：`127.0.0.1:0` 回环随机端口；无真实 `sleep` 等待（用通道 / 条件变量同步）；
//! DB 全落 `temp_dir()`（硬拒绝生产 `data/`）；不联网。

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use shm_http::{
    AppContext, Clock, DreamShared, EpisodeRead, FixedClock, FlatVectorRetrievalBackend,
    HealthStats, HttpConfig, OverGraphStoreBackend, OverGraphWriterBackend, RateLimitConfig,
    RateLimiter, StoreBackend, TokenInfo, WriterOptions, test_context,
};
use shm_server::Server;
use shm_server::config::{Config, parse_request_queue, parse_workers};
use shm_server::http::build_http_config;
use shm_store::{NodeLabel, Props};
use shm_store_overgraph::OverGraphStore;

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);
static DB_SERIAL: Mutex<()> = Mutex::new(());

fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

fn fresh_dir(name: &str) -> PathBuf {
    let n = DIR_SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("shm_r9_6_{}_{}_{}", std::process::id(), name, n));
    let comps: Vec<String> = dir
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => s.to_str().map(str::to_string),
            _ => None,
        })
        .collect();
    assert!(
        !comps
            .windows(2)
            .any(|w| w[0] == "data" && w[1] == "shm_overgraph_db"),
        "workers 测试目录必须落在 tmp，不得指向生产 data/"
    );
    std::fs::create_dir_all(&dir).expect("create tmp dir");
    dir
}

fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

fn dev_cfg(workers: usize, request_queue: usize) -> HttpConfig {
    let mut cfg = HttpConfig::default();
    cfg.auth.dev_mode = true;
    cfg.workers = workers;
    cfg.request_queue = request_queue;
    cfg
}

/// 起 port 0 服务器（注入配置 + 上下文），返回 `(addr, shutdown_flag, join)`。
fn spawn_server(
    cfg: HttpConfig,
    ctx: AppContext,
) -> (SocketAddr, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let server = Server::bind("127.0.0.1", 0).expect("bind port 0");
    let addr = server.local_addr().expect("local_addr");
    let flag = server.shutdown_handle();
    let join = thread::spawn(move || {
        server
            .serve_with_context(cfg, ctx, None)
            .expect("serve_with_context returns Ok");
    });
    (addr, flag, join)
}

/// 发一条原始请求并读完整个响应（`Connection: close` 后 EOF）。
fn roundtrip(addr: SocketAddr, raw: &str) -> String {
    let mut stream = TcpStream::connect(addr).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("read timeout");
    stream.write_all(raw.as_bytes()).expect("write request");
    let mut out = String::new();
    stream.read_to_string(&mut out).expect("read response");
    out
}

fn get_raw(path: &str) -> String {
    format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n")
}

fn status_of(resp: &str) -> u16 {
    resp.split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0)
}

fn body_of(resp: &str) -> &str {
    resp.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("")
}

// ------------------------------------------------------------------ W1 配置

#[test]
fn w1_workers_and_queue_parsing() {
    assert_eq!(parse_workers(Some("4")), 4);
    assert_eq!(parse_workers(Some(" 7 ")), 7);
    assert_eq!(parse_workers(Some("1")), 1);
    assert_eq!(parse_workers(Some("64")), 64);
    for bad in ["0", "65", "-1", "abc", "", "4.5"] {
        assert_eq!(parse_workers(Some(bad)), 4, "bad workers {bad:?} → 4");
    }
    assert_eq!(parse_workers(None), 4);

    assert_eq!(parse_request_queue(Some("0")), 0);
    assert_eq!(parse_request_queue(Some("10")), 10);
    assert_eq!(parse_request_queue(Some("1000")), 1000);
    for bad in ["-1", "abc", ""] {
        assert_eq!(parse_request_queue(Some(bad)), 0, "bad queue {bad:?} → 0");
    }
    assert_eq!(parse_request_queue(None), 0);

    // env 注入（SHM_API__WORKERS / SHM_API__REQUEST_QUEUE）
    let mut env = BTreeMap::new();
    env.insert("SHM_API__WORKERS".to_string(), "7".to_string());
    env.insert("SHM_API__REQUEST_QUEUE".to_string(), "3".to_string());
    let cfg = build_http_config(&env);
    assert_eq!(cfg.workers, 7);
    assert_eq!(cfg.request_queue, 3);

    let mut env_bad = BTreeMap::new();
    env_bad.insert("SHM_API__WORKERS".to_string(), "65".to_string());
    let cfg_bad = build_http_config(&env_bad);
    assert_eq!(cfg_bad.workers, 4, "越界回退 4");
    assert_eq!(cfg_bad.request_queue, 0, "缺省 0=auto");

    // YAML api.workers / api.request_queue（含越界回退）
    let no_env = BTreeMap::new();
    let ok = Config::from_yaml_str("api:\n  workers: 9\n  request_queue: 5\n", &no_env)
        .expect("parse")
        .api()
        .expect("api");
    assert_eq!((ok.workers, ok.request_queue), (9, 5));
    let bad = Config::from_yaml_str("api:\n  workers: 65\n  request_queue: -1\n", &no_env)
        .expect("parse")
        .api()
        .expect("api");
    assert_eq!((bad.workers, bad.request_queue), (4, 0));
    let env_ov = BTreeMap::from([("SHM_API__WORKERS".to_string(), "8".to_string())]);
    let ov = Config::from_yaml_str("api:\n  workers: 2\n", &env_ov)
        .expect("parse")
        .api()
        .expect("api");
    assert_eq!(ov.workers, 8, "SHM_API__WORKERS 覆盖 YAML");
}

// ------------------------------------------------------------------ W2 队列满 → 503

/// 在 `get_episode` 阻塞直到 `release` 的 store（W2/W8 用）。
struct BlockingStore {
    state: Mutex<BlockState>,
    cv: Condvar,
    entered_tx: Mutex<Option<mpsc::Sender<()>>>,
    finished_rx_flag: Arc<AtomicBool>,
}

struct BlockState {
    entered: usize,
    release: bool,
}

impl BlockingStore {
    fn new() -> (Self, mpsc::Receiver<()>, Arc<AtomicBool>) {
        let (tx, rx) = mpsc::channel();
        let finished = Arc::new(AtomicBool::new(false));
        (
            Self {
                state: Mutex::new(BlockState {
                    entered: 0,
                    release: false,
                }),
                cv: Condvar::new(),
                entered_tx: Mutex::new(Some(tx)),
                finished_rx_flag: Arc::clone(&finished),
            },
            rx,
            finished,
        )
    }

    fn release(&self) {
        let mut st = self.state.lock().unwrap();
        st.release = true;
        self.cv.notify_all();
    }
}

impl StoreBackend for BlockingStore {
    fn node_exists(&self, _id: &str) -> bool {
        false
    }

    fn get_episode(&self, _id: &str) -> Option<Option<EpisodeRead>> {
        let mut st = self.state.lock().unwrap();
        st.entered += 1;
        if let Ok(mut tx) = self.entered_tx.lock()
            && let Some(tx) = tx.take()
        {
            let _ = tx.send(());
        }
        while !st.release {
            st = self.cv.wait(st).unwrap();
        }
        self.finished_rx_flag.store(true, Ordering::SeqCst);
        Some(None) // 404（请求已完成，未丢）
    }
}

#[test]
fn w2_queue_full_returns_503_busy_and_recovers() {
    let (store, entered_rx, _finished) = BlockingStore::new();
    let store = Arc::new(store);
    struct Share(Arc<BlockingStore>);
    impl StoreBackend for Share {
        fn node_exists(&self, id: &str) -> bool {
            self.0.node_exists(id)
        }
        fn get_episode(&self, id: &str) -> Option<Option<EpisodeRead>> {
            self.0.get_episode(id)
        }
    }
    let cfg = dev_cfg(1, 1); // 1 worker + 队列容量 1
    let ctx = build_ctx(cfg.rate_limit, Box::new(Share(Arc::clone(&store))));
    let (addr, flag, join) = spawn_server(cfg, ctx);

    // 占住唯一 worker（confirmed via channel，零 sleep）。
    let blocker = thread::spawn(move || roundtrip(addr, &get_raw("/memories/episodes/block")));
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("worker must enter blocked handler");

    // 并发发 6 个请求：队列容量 1 → 至少 1 个被 accept 线程直写 503（不占 worker）。
    let (done_tx, done_rx) = mpsc::channel::<(usize, String)>();
    let mut clients = Vec::new();
    for i in 0..6 {
        let tx = done_tx.clone();
        clients.push(thread::spawn(move || {
            let resp = roundtrip(addr, &get_raw("/health"));
            let _ = tx.send((i, resp));
        }));
    }
    drop(done_tx);

    // 等到至少一个 503 响应（证明队列已满且 accept 线程直写背压响应）。
    let mut responses: Vec<String> = Vec::new();
    let mut first_503: Option<String> = None;
    let deadline = Instant::now() + Duration::from_secs(5);
    while first_503.is_none() && Instant::now() < deadline {
        match done_rx.recv_timeout(Duration::from_millis(200)) {
            Ok((_i, resp)) => {
                if status_of(&resp) == 503 {
                    first_503 = Some(resp.clone());
                }
                responses.push(resp);
            }
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    let busy = first_503.expect("队列满时必须由 accept 线程回 503");
    assert_eq!(status_of(&busy), 503);
    assert_eq!(body_of(&busy).trim(), r#"{"detail":"server busy"}"#);
    assert!(
        busy.to_ascii_lowercase().contains("connection: close"),
        "503 必须带 Connection: close: {busy}"
    );

    // 释放 worker（排空队列里的那个请求），收集剩余响应。
    store.release();
    let blocked_resp = blocker.join().expect("blocker thread");
    assert_ne!(status_of(&blocked_resp), 0, "在飞请求必须完成");
    while let Ok((_i, resp)) = done_rx.recv_timeout(Duration::from_secs(5)) {
        responses.push(resp);
    }
    for c in clients {
        let _ = c.join();
    }
    // 未被 503 的请求（队列里的 1 个）最终 200。
    assert!(
        responses.iter().any(|r| status_of(r) == 200),
        "队列内请求应在 worker 释放后 200"
    );

    // 容量恢复后：worker 存活，新请求 200。
    let after = roundtrip(addr, &get_raw("/health"));
    assert_eq!(status_of(&after), 200, "worker 必须存活: {after}");
    flag.store(true, Ordering::SeqCst);
    join.join().expect("server join");
}

// ------------------------------------------------------------------ W3 两 worker 真并发

/// `health_stats()` 记录最大并发进入数（2 worker 时 max_seen 应 == 2）。
struct ConcurrentHealthStore {
    state: Mutex<ConcState>,
    cv: Condvar,
    max_seen: AtomicUsize,
}

struct ConcState {
    in_flight: usize,
}

impl StoreBackend for ConcurrentHealthStore {
    fn node_exists(&self, _id: &str) -> bool {
        false
    }

    fn health_stats(&self) -> Option<HealthStats> {
        let mut st = self.state.lock().unwrap();
        st.in_flight += 1;
        self.max_seen.fetch_max(st.in_flight, Ordering::SeqCst);
        self.cv.notify_all();
        if st.in_flight < 2 {
            // 最多等 2s（单线程实现下会退化为 max_seen=1，不挂死）。
            let (guard, _timeout) = self
                .cv
                .wait_timeout_while(st, Duration::from_secs(2), |s| s.in_flight < 2)
                .unwrap();
            st = guard;
        }
        st.in_flight -= 1;
        Some(HealthStats {
            node_count: 1,
            hyperedge_count: 0,
            vector_index_size: 0,
        })
    }
}

#[test]
fn w3_two_workers_run_handlers_concurrently() {
    let store = Arc::new(ConcurrentHealthStore {
        state: Mutex::new(ConcState { in_flight: 0 }),
        cv: Condvar::new(),
        max_seen: AtomicUsize::new(0),
    });
    struct Share(Arc<ConcurrentHealthStore>);
    impl StoreBackend for Share {
        fn node_exists(&self, id: &str) -> bool {
            self.0.node_exists(id)
        }
        fn health_stats(&self) -> Option<HealthStats> {
            self.0.health_stats()
        }
    }
    let cfg = dev_cfg(2, 0);
    let ctx = build_ctx(cfg.rate_limit, Box::new(Share(Arc::clone(&store))));
    let (addr, flag, join) = spawn_server(cfg, ctx);

    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut ts = Vec::new();
    for _ in 0..2 {
        let b = Arc::clone(&barrier);
        ts.push(thread::spawn(move || {
            b.wait();
            roundtrip(addr, &get_raw("/health"))
        }));
    }
    for t in ts {
        let r = t.join().expect("client join");
        assert_eq!(status_of(&r), 200, "health must 200: {r}");
    }
    assert_eq!(
        store.max_seen.load(Ordering::SeqCst),
        2,
        "两个 worker 必须并发进入 handler（单线程时 max_seen=1）"
    );
    flag.store(true, Ordering::SeqCst);
    join.join().expect("server join");
}

// ------------------------------------------------------------------ helpers for real store tests

fn build_ctx(rate_limit: RateLimitConfig, store: Box<dyn StoreBackend>) -> AppContext {
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(0));
    AppContext {
        store,
        retrieval: Box::new(FlatVectorRetrievalBackend::empty(512)),
        writer: Box::new(shm_http::InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(rate_limit, clock),
        working_memory: shm_http::WorkingMemory::new(),
        dream: DreamShared::default(),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}

fn build_ctx_with_writer(
    cfg: &HttpConfig,
    store: Arc<OverGraphStore>,
    writer: OverGraphWriterBackend,
) -> AppContext {
    let store_backend = OverGraphStoreBackend::new(Arc::clone(&store));
    let retrieval = Box::new(FlatVectorRetrievalBackend::empty(512));
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(0));
    // 复用 build_context_with_backends（不在此重复字段装配）。
    let mut ctx = shm_server::http::build_context_with_backends(
        cfg,
        Box::new(store_backend),
        Box::new(writer),
        retrieval,
        DreamShared::default(),
    );
    // 保证测试时钟固定（build_context 用 SystemClock）。
    ctx.rate_limiter = RateLimiter::new(cfg.rate_limit, clock);
    ctx
}

fn post_episode_raw(content: &str) -> String {
    let body = format!(r#"{{"content":"{content}","source":"user"}}"#);
    format!(
        "POST /memories/episodes HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

// ------------------------------------------------------------------ W4 并发写 + 写门串行

#[test]
fn w4_concurrent_writes_serialized_by_write_gate() {
    let _g = db_guard();
    let dir = fresh_dir("w4");
    let db_path = dir.join("shm_overgraph_db");
    let store = OverGraphStore::open(&db_path).expect("open");
    let shared = Arc::new(store);
    let gate = Arc::new(Mutex::new(()));
    let writer = OverGraphWriterBackend::with_options(
        shared.as_ref().clone(),
        WriterOptions {
            flush_after_batch: false,
            write_gate: Some(Arc::clone(&gate)),
            ..WriterOptions::default()
        },
    );
    let cfg = dev_cfg(4, 0);
    let ctx = build_ctx_with_writer(&cfg, Arc::clone(&shared), writer);
    let (addr, flag, join) = spawn_server(cfg, ctx);

    // 两路并发写不同 key → 都 200、count_nodes == 2、无竞争异常。
    let mut ts = Vec::new();
    for i in 0..2 {
        ts.push(thread::spawn(move || {
            roundtrip(addr, &post_episode_raw(&format!("w4 content {i}")))
        }));
    }
    for t in ts {
        let r = t.join().expect("write join");
        assert_eq!(status_of(&r), 200, "concurrent write must 200: {r}");
    }
    assert_eq!(
        shared
            .count_nodes(Some(NodeLabel::EpisodeNode))
            .expect("count"),
        2,
        "两次不同 key 写必须落 2 节点"
    );

    // 写门确实被 writer 持有：测试占住 gate 时，写请求不得完成；释放后完成。
    let gate_guard = gate.lock().unwrap();
    let (done_tx, done_rx) = mpsc::channel::<String>();
    let t = thread::spawn(move || {
        let resp = roundtrip(addr, &post_episode_raw("w4 gated content"));
        let _ = done_tx.send(resp);
    });
    assert!(
        matches!(
            done_rx.recv_timeout(Duration::from_millis(300)),
            Err(RecvTimeoutError::Timeout)
        ),
        "写门被持有时写请求必须阻塞（证明 writer 取写门）"
    );
    drop(gate_guard);
    let resp = done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("released write must complete");
    assert_eq!(status_of(&resp), 200, "released write must 200: {resp}");
    t.join().expect("write thread");
    assert_eq!(
        shared
            .count_nodes(Some(NodeLabel::EpisodeNode))
            .expect("count"),
        3
    );

    flag.store(true, Ordering::SeqCst);
    join.join().expect("server join");
    let _ = shared.as_ref().clone().close();
    cleanup(&dir);
}

// ------------------------------------------------------------------ W5 读不取写门

#[test]
fn w5_read_does_not_wait_for_write_gate() {
    let _g = db_guard();
    let dir = fresh_dir("w5");
    let db_path = dir.join("shm_overgraph_db");
    let store = OverGraphStore::open(&db_path).expect("open");
    let shared = Arc::new(store);
    // 预置一个 EpisodeNode（读路径要能读到 200）。
    let mut props = Props::new();
    props.insert("id".to_string(), shm_store::PropValue::Str("ep1".into()));
    props.insert(
        "content".to_string(),
        shm_store::PropValue::Str("hello".into()),
    );
    shared
        .upsert_node(NodeLabel::EpisodeNode, "ep1", &props, None)
        .expect("seed");
    let gate = Arc::new(Mutex::new(()));
    let writer = OverGraphWriterBackend::with_options(
        shared.as_ref().clone(),
        WriterOptions {
            flush_after_batch: false,
            write_gate: Some(Arc::clone(&gate)),
            ..WriterOptions::default()
        },
    );
    let cfg = dev_cfg(2, 0);
    let ctx = build_ctx_with_writer(&cfg, Arc::clone(&shared), writer);
    let (addr, flag, join) = spawn_server(cfg, ctx);

    // 写门被「慢写」持有（测试占住）时，另一 worker 的 GetNode 读仍立即返回。
    let gate_guard = gate.lock().unwrap();
    let (done_tx, done_rx) = mpsc::channel::<String>();
    let t = thread::spawn(move || {
        let resp = roundtrip(addr, &get_raw("/memories/episodes/ep1"));
        let _ = done_tx.send(resp);
    });
    let resp = done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("读不得等写门（写门被持有期间仍应返回）");
    assert_eq!(
        status_of(&resp),
        200,
        "read must 200 while gate held: {resp}"
    );
    assert!(body_of(&resp).contains("hello"), "读内容: {resp}");
    drop(gate_guard);
    t.join().expect("read thread");

    flag.store(true, Ordering::SeqCst);
    join.join().expect("server join");
    let _ = shared.as_ref().clone().close();
    cleanup(&dir);
}

// ------------------------------------------------------------------ W6 on_write 计数 == 成功 upsert 数

#[test]
fn w6_on_write_counter_equals_successful_upserts() {
    let _g = db_guard();
    let dir = fresh_dir("w6");
    let db_path = dir.join("shm_overgraph_db");
    let store = OverGraphStore::open(&db_path).expect("open");
    let shared = Arc::new(store);
    let writes = Arc::new(AtomicUsize::new(0));
    let cb = {
        let w = Arc::clone(&writes);
        Arc::new(move || {
            w.fetch_add(1, Ordering::SeqCst);
        }) as Arc<dyn Fn() + Send + Sync>
    };
    let writer = OverGraphWriterBackend::with_options(
        shared.as_ref().clone(),
        WriterOptions {
            on_write: Some(cb),
            flush_after_batch: false,
            ..WriterOptions::default()
        },
    );
    let cfg = dev_cfg(4, 0);
    let ctx = build_ctx_with_writer(&cfg, Arc::clone(&shared), writer);
    let (addr, flag, join) = spawn_server(cfg, ctx);

    let n = 8usize;
    let mut ts = Vec::new();
    for i in 0..n {
        ts.push(thread::spawn(move || {
            roundtrip(addr, &post_episode_raw(&format!("w6 concurrent {i}")))
        }));
    }
    for t in ts {
        let r = t.join().expect("join");
        assert_eq!(status_of(&r), 200, "write must 200: {r}");
    }
    assert_eq!(
        writes.load(Ordering::SeqCst),
        n,
        "on_write 计数必须 == 成功 upsert 数"
    );
    assert_eq!(
        shared
            .count_nodes(Some(NodeLabel::EpisodeNode))
            .expect("count"),
        n
    );

    flag.store(true, Ordering::SeqCst);
    join.join().expect("server join");
    let _ = shared.as_ref().clone().close();
    cleanup(&dir);
}

// ------------------------------------------------------------------ W7 shutdown 唤醒 ≤1s

#[test]
fn w7_shutdown_wakes_accept_within_one_second() {
    let cfg = dev_cfg(1, 0);
    let server = Server::bind("127.0.0.1", 0).expect("bind");
    let addr = server.local_addr().expect("addr");
    let flag = server.shutdown_handle();
    let wakeups = server.accept_wakeups_handle();
    let join = thread::spawn(move || {
        server.serve_with(cfg, None).expect("serve_with returns Ok");
    });
    // 确认 accept 线程在跑：一次 /health 200。
    assert_eq!(status_of(&roundtrip(addr, &get_raw("/health"))), 200);

    // W7 分辨力断言（Reviewer B1）：空闲 350ms 内 accept 唤醒次数必须落在 1..=3
    // （poll 200ms → 1–2 次；回退旧式非阻塞 accept + sleep(10ms) 轮询 → ~35 次；计数器
    // 若随旧循环一起被删 → 0 次，同样被 ≥1 抓住）。
    let n0 = wakeups.load(Ordering::SeqCst);
    thread::sleep(Duration::from_millis(350));
    let n1 = wakeups.load(Ordering::SeqCst);
    let delta = n1.saturating_sub(n0);
    assert!(
        (1..=3).contains(&delta),
        "空闲 350ms 的 accept 唤醒次数必须在 1..=3（200ms poll），实际 {delta}（≈35 视为回退 10ms 轮询）"
    );

    let t0 = Instant::now();
    flag.store(true, Ordering::SeqCst);
    join.join().expect("accept thread joins");
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_secs(1),
        "shutdown → accept 退出必须 ≤1s（poll 200ms 唤醒），实际 {elapsed:?}"
    );
}

// ------------------------------------------------------------------ W8 drain + 有界 join + flush 恰好一次

/// W8 专用：起服务器并返回 flush 钩子被调用时的信号 channel。
fn spawn_server_hook(
    cfg: HttpConfig,
    ctx: AppContext,
) -> (
    SocketAddr,
    Arc<AtomicBool>,
    thread::JoinHandle<()>,
    mpsc::Receiver<()>,
) {
    let server = Server::bind("127.0.0.1", 0).expect("bind port 0");
    let addr = server.local_addr().expect("local_addr");
    let flag = server.shutdown_handle();
    let (tx, rx) = mpsc::channel::<()>();
    let join = thread::spawn(move || {
        server
            .serve_with_context(
                cfg,
                ctx,
                Some(Box::new(move || {
                    let _ = tx.send(());
                })),
            )
            .expect("serve_with_context returns Ok");
    });
    (addr, flag, join, rx)
}

#[test]
fn w8_shutdown_drains_in_flight_request_before_flush() {
    let (blocking, entered_rx, finished) = BlockingStore::new();
    let blocking = Arc::new(blocking);
    struct Share(Arc<BlockingStore>);
    impl StoreBackend for Share {
        fn node_exists(&self, id: &str) -> bool {
            self.0.node_exists(id)
        }
        fn get_episode(&self, id: &str) -> Option<Option<EpisodeRead>> {
            self.0.get_episode(id)
        }
    }
    let cfg = dev_cfg(2, 0);
    let ctx = build_ctx(cfg.rate_limit, Box::new(Share(Arc::clone(&blocking))));
    let (addr, flag, join, flush_rx) = spawn_server_hook(cfg, ctx);

    let in_flight = thread::spawn(move || roundtrip(addr, &get_raw("/memories/episodes/inflight")));
    entered_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("worker must enter blocked handler");

    // 置 shutdown：accept 线程很快退出，但 worker 仍在飞 → flush 不得提前调用。
    let t0 = Instant::now();
    flag.store(true, Ordering::SeqCst);
    assert!(
        matches!(
            flush_rx.recv_timeout(Duration::from_millis(400)),
            Err(RecvTimeoutError::Timeout)
        ),
        "flush 钩子不得在在飞请求完成前调用"
    );
    // 释放在飞请求 → worker drain 完 → join 有界 → flush 恰一次。
    blocking.release();
    let resp = in_flight.join().expect("inflight join");
    assert_ne!(status_of(&resp), 0, "在飞请求必须被 drain 完成: {resp}");
    assert!(
        matches!(flush_rx.recv_timeout(Duration::from_secs(5)), Ok(())),
        "worker drain 后 flush 必须被调用一次"
    );
    join.join().expect("server join");
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "join 必须有界，实际 {elapsed:?}"
    );
    assert!(finished.load(Ordering::SeqCst), "在飞请求已执行完");
}

// ------------------------------------------------------------------ W9 RateLimiter 跨线程

#[test]
fn w9_rate_limiter_is_thread_safe_no_oversell() {
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(1000));
    let limiter = Arc::new(RateLimiter::new(
        RateLimitConfig {
            window: 60,
            max: 50,
            retry_after: 60,
        },
        clock,
    ));
    let threads = 16usize;
    let per_thread = 20usize;
    let barrier = Arc::new(std::sync::Barrier::new(threads));
    let allowed = Arc::new(AtomicUsize::new(0));
    let mut ts = Vec::new();
    for _ in 0..threads {
        let limiter = Arc::clone(&limiter);
        let barrier = Arc::clone(&barrier);
        let allowed = Arc::clone(&allowed);
        ts.push(thread::spawn(move || {
            barrier.wait();
            let mut ok = 0usize;
            for _ in 0..per_thread {
                if limiter.check("1.2.3.4") {
                    ok += 1;
                }
            }
            allowed.fetch_add(ok, Ordering::SeqCst);
        }));
    }
    for t in ts {
        t.join().expect("join");
    }
    assert_eq!(
        allowed.load(Ordering::SeqCst),
        50,
        "并发 check 总放行必须恰 == max（不超卖）"
    );
}

// ------------------------------------------------------------------ W10 中间件状态码语义（worker 池下）

#[test]
fn w10_middleware_status_semantics_under_worker_pool() {
    let make_cfg = |max: u32| {
        let mut cfg = HttpConfig {
            workers: 4,
            body_size: shm_http::BodySizeLimit { max_body: 64 },
            rate_limit: RateLimitConfig {
                window: 60,
                max,
                retry_after: 60,
            },
            ..HttpConfig::default()
        };
        cfg.auth.dev_mode = false;
        cfg.auth.tokens.insert(
            "secret".to_string(),
            TokenInfo {
                scope: "admin".to_string(),
            },
        );
        cfg
    };
    let cfg1000 = make_cfg(1000);
    let ctx = build_ctx(
        cfg1000.rate_limit,
        Box::new(shm_http::InMemoryStoreBackend::default()),
    );
    let (addr, flag, join) = spawn_server(cfg1000, ctx);

    // 401（无 token）
    let r = roundtrip(addr, &get_raw("/memories/episodes/x"));
    assert_eq!(status_of(&r), 401, "{r}");
    assert_eq!(body_of(&r).trim(), r#"{"error":"unauthorized"}"#);

    // 413（Content-Length 超 max_body=64；不读 body）
    let big = "POST /memories/episodes HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer secret\r\nContent-Length: 999999\r\n\r\n".to_string();
    let r = roundtrip(addr, &big);
    assert_eq!(status_of(&r), 413, "{r}");
    assert!(body_of(&r).contains("request_too_large"), "{r}");

    // 422（坏 JSON，带合法 token）
    let bad = r#"{"content": "#;
    let raw = format!(
        "POST /memories/episodes HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer secret\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{bad}",
        bad.len()
    );
    let r = roundtrip(addr, &raw);
    assert_eq!(status_of(&r), 422, "{r}");
    assert!(body_of(&r).starts_with(r#"{"detail""#), "{r}");

    // 503（默认 store 不支持 get_episode → GraphLite store not available）
    let r = roundtrip(
        addr,
        "GET /memories/episodes/x HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer secret\r\n\r\n",
    );
    assert_eq!(status_of(&r), 503, "{r}");
    assert!(body_of(&r).contains("GraphLite store not available"), "{r}");

    // 503/429 在并发下同样保持：换 max=3 的新服务器测 429 语义。
    flag.store(true, Ordering::SeqCst);
    join.join().expect("server join");

    let cfg3 = make_cfg(3);
    let ctx2 = build_ctx(
        cfg3.rate_limit,
        Box::new(shm_http::InMemoryStoreBackend::default()),
    );
    let (addr2, flag2, join2) = spawn_server(cfg3, ctx2);
    let (tx, rx) = mpsc::channel::<(usize, u16, String)>();
    for i in 0..10 {
        let tx = tx.clone();
        thread::spawn(move || {
            let r = roundtrip(
                addr2,
                "GET /memories/episodes/x HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer secret\r\n\r\n",
            );
            let _ = tx.send((i, status_of(&r), r));
        });
    }
    drop(tx);
    let mut n429 = 0usize;
    let mut n_other = 0usize;
    for _ in 0..10 {
        let (_i, st, r) = rx.recv_timeout(Duration::from_secs(5)).expect("resp");
        if st == 429 {
            n429 += 1;
            assert_eq!(body_of(&r).trim(), r#"{"error":"rate_limit_exceeded"}"#);
            assert!(
                r.to_ascii_lowercase().contains("retry-after:"),
                "429 必须带 Retry-After: {r}"
            );
        } else {
            n_other += 1;
            assert_eq!(st, 503, "非 429 请求应为 503（store 不可用）: {r}");
        }
    }
    assert_eq!(n_other, 3, "限流 max=3 → 恰 3 个放行（不超卖）");
    assert_eq!(n429, 7, "其余 7 个必须 429");
    flag2.store(true, Ordering::SeqCst);
    join2.join().expect("server2 join");
}

// ------------------------------------------------------------------ W12 workers=1 与 workers=4 逐字节等价

#[test]
fn w12_workers_one_is_byte_identical_to_multi_worker() {
    let make_ctx = || {
        let cfg = dev_cfg(1, 0);
        let mut ctx = test_context(Arc::new(FixedClock::new(0)));
        ctx.rate_limiter = RateLimiter::new(cfg.rate_limit, Arc::new(FixedClock::new(0)));
        ctx
    };
    let requests = [
        get_raw("/health"),
        get_raw("/metrics"),
        get_raw("/memories/episodes/missing"),
        get_raw("/nope"),
        post_episode_raw("w12 content"),
        "POST /memories/episodes HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 4\r\n\r\n{".to_string(),
    ];

    let cfg1 = dev_cfg(1, 0);
    let (addr1, flag1, join1) = spawn_server(cfg1, make_ctx());
    let mut out1 = Vec::new();
    for raw in &requests {
        out1.push(roundtrip(addr1, raw));
    }
    flag1.store(true, Ordering::SeqCst);
    join1.join().expect("join1");

    let cfg4 = dev_cfg(4, 0);
    let (addr4, flag4, join4) = spawn_server(cfg4, make_ctx());
    let mut out4 = Vec::new();
    for raw in &requests {
        out4.push(roundtrip(addr4, raw));
    }
    flag4.store(true, Ordering::SeqCst);
    join4.join().expect("join4");

    // R9-11（孔明裁定 A）：/health 的 stats.memory.rss_mb / vms_mb 是每次真读 /proc 的易变值；
    // 仅对 /health 两个响应把这两字段归零（保留 number 类型）后逐字节比较，其余 5 个请求一字不改。
    fn norm_health(resp: &str) -> String {
        let Some((head, body)) = resp.split_once("\r\n\r\n") else {
            return resp.to_string();
        };
        let Ok(mut v) = serde_json::from_str::<serde_json::Value>(body) else {
            return resp.to_string();
        };
        for key in ["rss_mb", "vms_mb"] {
            if let Some(slot) = v
                .get_mut("stats")
                .and_then(|s| s.get_mut("memory"))
                .and_then(|m| m.get_mut(key))
                .filter(|s| s.is_number())
            {
                *slot = serde_json::json!(0);
            }
        }
        // 归一后 body 长度可能变化（原 rss/vms 位数不同 → content-length 不同，CI 实测 452 vs 453），
        // 故按归一后的 body 重写 content-length 头；其余头逐字节比较。
        let body_norm = v.to_string();
        let head_norm: Vec<String> = head
            .lines()
            .map(|l| {
                if l.to_ascii_lowercase().starts_with("content-length:") {
                    format!("content-length: {}", body_norm.len())
                } else {
                    l.to_string()
                }
            })
            .collect();
        format!("{}\r\n\r\n{body_norm}", head_norm.join("\r\n"))
    }
    assert_eq!(
        norm_health(&out1[0]),
        norm_health(&out4[0]),
        "workers=1 的 /health 必须与多 worker 逐字节等价（仅易变 memory 两字段归零）"
    );
    assert_eq!(
        &out1[1..],
        &out4[1..],
        "workers=1 必须与多 worker 逐字节等价（其余请求，同注入时钟 FixedClock(0)）"
    );
}

// ------------------------------------------------------------------ W13 handler panic 隔离

struct PanicStore;

impl StoreBackend for PanicStore {
    fn node_exists(&self, _id: &str) -> bool {
        false
    }
    fn get_episode(&self, id: &str) -> Option<Option<EpisodeRead>> {
        if id == "boom" {
            panic!("simulated handler panic");
        }
        Some(None)
    }
}

#[test]
fn w13_handler_panic_isolated_and_worker_survives() {
    let cfg = dev_cfg(1, 0); // 1 worker：若 panic 杀死 worker，后续请求必失败
    let ctx = build_ctx(cfg.rate_limit, Box::new(PanicStore));
    let (addr, flag, join) = spawn_server(cfg, ctx);

    let r = roundtrip(addr, &get_raw("/memories/episodes/boom"));
    assert_eq!(status_of(&r), 500, "handler panic 必须回 500: {r}");
    assert_eq!(body_of(&r).trim(), r#"{"detail":"internal error"}"#);

    // worker 线程必须存活：后续（以及再次 panic）请求仍正常。
    let r2 = roundtrip(addr, &get_raw("/memories/episodes/boom"));
    assert_eq!(status_of(&r2), 500, "{r2}");
    let r3 = roundtrip(addr, &get_raw("/memories/episodes/ok"));
    assert_eq!(status_of(&r3), 404, "panic 后 worker 必须继续服务: {r3}");

    flag.store(true, Ordering::SeqCst);
    join.join().expect("server join");
}

// ------------------------------------------------------------------ W14 Arc 唯一性（退出钩子 close 原实例）

/// 与 `main.rs` 退出钩子同口径：`AppContext`（含 store_backend/writer/retrieval 的 Arc 克隆）
/// 全部 drop 之后，`Arc<OverGraphStore>` 唯一 → `Arc::get_mut` 可取原实例 `flush()/close()`，
/// 与 `store.rs` 文档「克隆句柄不得调用 close()」一致。
#[test]
fn w14_store_arc_unique_after_context_drop() {
    let _g = db_guard();
    let dir = fresh_dir("w14");
    let db_path = dir.join("shm_overgraph_db");
    let store = OverGraphStore::open(&db_path).expect("open");
    let shared = Arc::new(store);
    let writer = OverGraphWriterBackend::with_options(
        shared.as_ref().clone(),
        WriterOptions {
            flush_after_batch: false,
            ..WriterOptions::default()
        },
    );
    let cfg = dev_cfg(1, 0);
    let ctx = build_ctx_with_writer(&cfg, Arc::clone(&shared), writer);
    drop(ctx);
    let mut shared = shared;
    let s = Arc::get_mut(&mut shared).expect("AppContext drop 后 Arc 必须唯一");
    s.flush().expect("flush on original instance");
    s.close().expect("close on original instance");
    cleanup(&dir);
}
