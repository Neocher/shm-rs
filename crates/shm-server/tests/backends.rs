//! TASK-20261229-01（R8W-1）— `shm-server` 真实后端接线集成测试（T4/T5/T6/T7/T9/T10）。
//!
//! hermetic：DB 全落 `temp_dir()`（`fresh_dir` 硬拒绝生产 `data/` 路径）；不起真实 :8000、
//! 不联网（`HttpEmbed` 指向已关闭 loopback 端口）；`handle()` 直调 + `serve_with_context`
//! 随机端口（`bind("127.0.0.1", 0)`）。

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::Duration;

use serde_json::Value;
use shm_http::{
    AppContext, DreamShared, FixedEmbedder, HttpConfig, HttpEmbed, HttpRequest,
    OverGraphRetrievalBackend, OverGraphStoreBackend, OverGraphWriterBackend, TokenInfo, handle,
};
use shm_server::config::resolve_data_dir;
use shm_server::http::build_context_with_backends;
use shm_server::{Server, signal};
use shm_store::{NodeLabel, PropValue, Props, Query, Store};
use shm_store_overgraph::{DENSE_DIM, OverGraphStore};

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);
static DB_SERIAL: Mutex<()> = Mutex::new(());

fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

fn fresh_dir(name: &str) -> PathBuf {
    let n = DIR_SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "shm_r8w1_srv_{}_{}_{}",
        std::process::id(),
        name,
        n
    ));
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
        "backends 测试目录必须落在 tmp，不得指向生产 data/"
    );
    std::fs::create_dir_all(&dir).expect("create tmp dir");
    dir
}

fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

fn admin_cfg() -> HttpConfig {
    let mut cfg = HttpConfig::default();
    cfg.auth.tokens.insert(
        "secret".to_string(),
        TokenInfo {
            scope: "admin".to_string(),
        },
    );
    cfg
}

fn get(path: &str) -> HttpRequest {
    HttpRequest::new("GET", path).header("Authorization", "Bearer secret")
}

fn post(path: &str, body: &str) -> HttpRequest {
    HttpRequest::new("POST", path)
        .json(body)
        .header("Authorization", "Bearer secret")
}

fn one_hot(i: usize) -> Vec<f32> {
    let mut v = vec![0.0f32; DENSE_DIM];
    v[i] = 1.0;
    v
}

/// 真实三后端上下文（overgraph 共享同一 `Rc<RefCell<OverGraphStore>>`）。
fn real_ctx(
    store: OverGraphStore,
    embed: Box<dyn shm_http::Embed>,
    cfg: &HttpConfig,
    dream: DreamShared,
) -> (Rc<RefCell<OverGraphStore>>, AppContext) {
    let writer = OverGraphWriterBackend::new(store);
    let shared = writer.store();
    let store_backend = OverGraphStoreBackend::new(Rc::clone(&shared));
    let retrieval = OverGraphRetrievalBackend::new(Rc::clone(&shared), embed);
    let ctx = build_context_with_backends(
        cfg,
        Box::new(store_backend),
        Box::new(writer),
        Box::new(retrieval),
        dream,
    );
    (shared, ctx)
}

/// T4：HTTP `POST /memories/episodes`（真实 writer）→ `GET /memories/episodes/{id}` 200 且
/// content 一致；缺失 → 404；`/health` 读真实统计（T7 HTTP）。
#[test]
fn t4_http_write_then_get_episode_and_health() {
    let _g = db_guard();
    let dir = fresh_dir("t4");
    let db_path = dir.join("shm_overgraph_db");
    let store = OverGraphStore::open_locked(&db_path).expect("open_locked");
    let cfg = admin_cfg();
    let (shared, ctx) = real_ctx(
        store,
        Box::new(FixedEmbedder::default()),
        &cfg,
        DreamShared::default(),
    );

    // 写 → 读回
    let resp = handle(
        post(
            "/memories/episodes",
            r#"{"content":"hello","source":"user"}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).expect("JSON");
    let id = v["episode_id"].as_str().unwrap().to_string();
    assert_eq!(v["status"], "created");

    let got = handle(get(&format!("/memories/episodes/{id}")), &cfg, &ctx);
    assert_eq!(got.status, 200, "{}", got.body);
    let g: Value = serde_json::from_str(&got.body).expect("JSON");
    assert_eq!(g["episode_id"], id.as_str());
    assert_eq!(g["content"], "hello");
    assert_eq!(g["source"], "user");
    assert_eq!(g["status"], "created");
    assert!(g["error"].is_null());

    // 缺失 → 404（不是 503：真实后端支持 get_episode）。
    let missing = handle(get("/memories/episodes/does-not-exist"), &cfg, &ctx);
    assert_eq!(missing.status, 404, "{}", missing.body);

    // T7（HTTP）：/health 真实统计（node_count 含刚写的 1 个 EpisodeNode；hyperedge 0）。
    let health = handle(HttpRequest::new("GET", "/health"), &cfg, &ctx);
    assert_eq!(health.status, 200, "{}", health.body);
    let hv: Value = serde_json::from_str(&health.body).expect("health JSON");
    assert!(
        hv["stats"]["node_count"].as_u64().unwrap() >= 1,
        "real health must report real node_count: {}",
        health.body
    );
    assert_eq!(hv["stats"]["hyperedge_count"], 0);
    assert_eq!(hv["stats"]["vector_index_size"], 0);

    let _ = shared.borrow_mut().close();
    drop(ctx);
    cleanup(&dir);
}

/// T5 + T6（后端/HTTP）：预置 dense corpus → `POST /memories/retrieve` 命中；
/// `POST /search/vector` 200 非空；`HttpEmbed` sidecar 未起 → 503。
#[test]
fn t5_t6_http_retrieve_and_search_vector() {
    let _g = db_guard();
    let dir = fresh_dir("t5");
    let db_path = dir.join("shm_overgraph_db");
    let mut store = OverGraphStore::open_dense(&db_path).expect("open_dense");
    for (i, key) in ["e0", "e1", "e2"].iter().enumerate() {
        let mut p = Props::new();
        p.insert("content".to_string(), PropValue::Str(format!("doc-{i}")));
        store
            .execute(&Query::UpsertNode {
                label: NodeLabel::EpisodeNode,
                key: (*key).to_string(),
                props: p,
                dense_vector: Some(one_hot(i)),
            })
            .expect("upsert dense node");
    }
    store.flush().expect("flush");

    let cfg = admin_cfg();
    let mut map: BTreeMap<String, Vec<f32>> = BTreeMap::new();
    map.insert("q".to_string(), one_hot(0));
    let embed = FixedEmbedder::from_pairs(map);
    let (shared, ctx) = real_ctx(store, Box::new(embed), &cfg, DreamShared::default());

    // T5：POST /memories/retrieve（vector 通道真实）
    let resp = handle(
        post("/memories/retrieve", r#"{"query":"q","top_k":5}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).expect("JSON");
    let results = v["results"].as_array().expect("results array");
    assert!(
        !results.is_empty(),
        "retrieve 应命中预置 dense corpus: {}",
        resp.body
    );
    assert_eq!(results[0]["node_id"], "e0");
    assert_eq!(v["degraded"], false);

    // T6：POST /search/vector（FixedEmbedder 命中）→ 200 非空
    let sv = handle(
        post("/search/vector", r#"{"query":"q","limit":5}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(sv.status, 200, "{}", sv.body);
    let svv: Value = serde_json::from_str(&sv.body).expect("JSON");
    let results = svv["results"].as_array().expect("results array");
    assert!(!results.is_empty(), "search/vector 应命中: {}", sv.body);
    assert_eq!(results[0]["node_id"], "e0");
    assert_eq!(svv["faiss_id"], 0);

    let _ = shared.borrow_mut().close();
    drop(ctx);
    cleanup(&dir);
}

/// T6：`HttpEmbed` 指向已关闭 loopback 端口（sidecar 未起）→ `/search/vector` 503，
/// `/memories/retrieve` 软降级 200 空结果。
#[test]
fn t6_http_search_vector_sidecar_down_503() {
    let _g = db_guard();
    let dir = fresh_dir("t6down");
    let db_path = dir.join("shm_overgraph_db");
    let mut store = OverGraphStore::open_dense(&db_path).expect("open_dense");
    let mut p = Props::new();
    p.insert("content".to_string(), PropValue::Str("doc".to_string()));
    store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: "e0".to_string(),
            props: p,
            dense_vector: Some(one_hot(0)),
        })
        .expect("upsert");
    store.flush().expect("flush");

    let port = {
        let l = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
        l.local_addr().expect("addr").port()
    };
    let embed = HttpEmbed::new(format!("127.0.0.1:{port}"))
        .with_connect_timeout(Duration::from_millis(200));
    let cfg = admin_cfg();
    let (shared, ctx) = real_ctx(store, Box::new(embed), &cfg, DreamShared::default());

    let sv = handle(
        post("/search/vector", r#"{"query":"anything","limit":5}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(sv.status, 503, "sidecar 未起应 503: {}", sv.body);
    let svv: Value = serde_json::from_str(&sv.body).expect("JSON");
    assert_eq!(svv["detail"], "vector search unavailable");

    let ret = handle(
        post("/memories/retrieve", r#"{"query":"anything","top_k":5}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(ret.status, 200, "retrieve 软降级 200: {}", ret.body);
    let rv: Value = serde_json::from_str(&ret.body).expect("JSON");
    assert!(
        rv["results"]
            .as_array()
            .map(|a| a.is_empty())
            .unwrap_or(false),
        "vector 通道空 → results []: {}",
        ret.body
    );

    let _ = shared.borrow_mut().close();
    drop(ctx);
    cleanup(&dir);
}

/// T9：`serve_with_context` 退出钩子（flush + close）在 shutdown 后恰好调用一次；关闭后
/// DB 数据落盘可重开读回。
#[test]
fn t9_flush_close_hook_runs_exactly_once_and_persists() {
    let _g = db_guard();
    signal::reset_shutdown();
    let dir = fresh_dir("t9");
    let db_path = dir.join("shm_overgraph_db");
    let store = OverGraphStore::open_locked(&db_path).expect("open_locked");
    let cfg = admin_cfg();

    let writer = OverGraphWriterBackend::new(store);
    let shared = writer.store();
    let store_backend = OverGraphStoreBackend::new(Rc::clone(&shared));
    let retrieval =
        OverGraphRetrievalBackend::new(Rc::clone(&shared), Box::new(FixedEmbedder::default()));
    let ctx = build_context_with_backends(
        &cfg,
        Box::new(store_backend),
        Box::new(writer),
        Box::new(retrieval),
        DreamShared::default(),
    );
    // 先经 HTTP 写一条（持久化数据用于关闭后读回验证）。
    let w = handle(
        post(
            "/memories/episodes",
            r#"{"content":"persisted","source":"user"}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(w.status, 200, "{}", w.body);

    let calls = Arc::new(AtomicUsize::new(0));
    let hook = {
        let shared = Rc::clone(&shared);
        let calls = Arc::clone(&calls);
        Box::new(move || {
            let mut s = shared.borrow_mut();
            let _ = s.flush();
            let _ = s.close();
            calls.fetch_add(1, Ordering::SeqCst);
        })
    };

    let server = Server::bind("127.0.0.1", 0).expect("bind");
    let addr = server.local_addr().expect("addr");
    let calls_watcher = Arc::clone(&calls);
    let killer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(80));
        assert_eq!(
            calls_watcher.load(Ordering::SeqCst),
            0,
            "flush hook 不得在 accept 循环结束前调用"
        );
        // 循环运行期间可连入
        assert!(TcpStream::connect_timeout(&addr, Duration::from_millis(300)).is_ok());
        signal::request_shutdown(); // 等价 SIGTERM（不真发信号、不起子进程）
    });

    let result = server.serve_with_context(cfg, ctx, Some(hook));
    let _ = killer.join();
    assert!(
        result.is_ok(),
        "serve_with_context must return Ok: {result:?}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "flush+close 钩子必须恰好调用一次"
    );

    // 关闭后：store 已 close（stats Err），DB 数据落盘可重开读回。
    assert!(shared.borrow().stats().is_err(), "close 后 store 应不可用");
    let mut reopened = OverGraphStore::connect(&db_path).expect("reopen after flush+close");
    let count = reopened
        .execute(&Query::CountNodes {
            label: Some(NodeLabel::EpisodeNode),
        })
        .expect("CountNodes after reopen");
    assert!(
        matches!(count, shm_store::QueryResult::Count(n) if n >= 1),
        "flush+close 后 EpisodeNode 应落盘可读: {count:?}"
    );
    let _ = reopened.close();
    signal::reset_shutdown();
    cleanup(&dir);
}

/// T10：`build_context_with_dream` 仍是 in-memory（`health_stats()==None`、`/health` 硬编码 0、
/// GET episode → 503）；真实后端 ctx 的 `/health` 走真实值（对照）。
#[test]
fn t10_build_context_with_dream_remains_in_memory() {
    let cfg = admin_cfg();
    let ctx = shm_server::http::build_context_with_dream(&cfg, DreamShared::default());
    assert_eq!(
        ctx.store.health_stats(),
        None,
        "in-memory 后端必须 health_stats()==None"
    );

    let health = handle(HttpRequest::new("GET", "/health"), &cfg, &ctx);
    assert_eq!(health.status, 200);
    let hv: Value = serde_json::from_str(&health.body).expect("health JSON");
    assert_eq!(hv["stats"]["node_count"], 0, "in-memory 保留硬编码 0");
    assert_eq!(hv["stats"]["hyperedge_count"], 0);
    assert_eq!(hv["stats"]["vector_index_size"], 0);

    // in-memory store 未实现 get_episode → 503（与真实后端 404 对照）。
    let got = handle(get("/memories/episodes/whatever"), &cfg, &ctx);
    assert_eq!(
        got.status, 503,
        "in-memory store 不支持 → 503: {}",
        got.body
    );
}

/// `resolve_data_dir`：缺省 `./data`、`SHM_DATA_DIR` 覆盖生效（R8W-1 §2）。
#[test]
fn resolve_data_dir_defaults_and_override() {
    let empty: BTreeMap<String, String> = BTreeMap::new();
    assert_eq!(resolve_data_dir(&empty), PathBuf::from("./data"));

    let mut env = BTreeMap::new();
    env.insert("SHM_DATA_DIR".to_string(), "/tmp/shm-x".to_string());
    assert_eq!(resolve_data_dir(&env), PathBuf::from("/tmp/shm-x"));

    let mut blank = BTreeMap::new();
    blank.insert("SHM_DATA_DIR".to_string(), "   ".to_string());
    assert_eq!(resolve_data_dir(&blank), PathBuf::from("./data"));
}
