//! TASK-20261229-02（R8W-2）— 写入/检索向量化闭环 + 检索降级 + restore fail-closed
//! （design §10 断言 #5–#12 + P3 硬修正 + 硬要求 2 的 HTTP 闭环）。
//!
//! hermetic：DB 全落 `temp_dir()`（硬拒绝生产 `data/shm_overgraph_db`）；embed 用
//! `MockEmbed`（无 socket）或进程内 `TcpListener` mock `/embed`（真走 `HttpEmbed` TCP）；
//! 不联网、不读 `$HOME`、不起真实 sidecar。DB open 测试用全局 Mutex 串行化。

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Mutex, MutexGuard};
use std::thread;
use std::time::Duration;

use serde_json::Value;
use shm_http::{
    AppContext, Clock, Embed, EmbedError, FixedClock, HttpConfig, HttpEmbed, HttpRequest,
    InMemoryDreamCandidateStore, InMemoryRetrievalBackend, InMemoryStoreBackend, OntologyRegistry,
    OverGraphRetrievalBackend, OverGraphWriterBackend, RateLimitConfig, RateLimiter,
    RetrievalBackend, TokenInfo, WorkingMemory, WriterBackend, WriterOptions, handle,
};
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
        "shm_r8w2_emb_{}_{}_{}",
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
        "embed_pipeline 测试目录必须落在 tmp，不得指向生产 data/"
    );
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

fn post(path: &str, body: &str) -> HttpRequest {
    HttpRequest::new("POST", path)
        .json(body)
        .header("Authorization", "Bearer secret")
}

fn make_ctx(writer: Box<dyn WriterBackend>, retrieval: Box<dyn RetrievalBackend>) -> AppContext {
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(0));
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval,
        writer,
        rate_limiter: RateLimiter::new(
            RateLimitConfig {
                window: 60,
                max: 1000,
                retry_after: 60,
            },
            clock,
        ),
        working_memory: WorkingMemory::new(),
        dream: shm_http::DreamShared::default(),
        candidates: Arc::new(InMemoryDreamCandidateStore::default()),
        ontology: OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}

fn one_hot(i: usize) -> Vec<f32> {
    let mut v = vec![0.0f32; DENSE_DIM];
    v[i % DENSE_DIM] = 1.0;
    v
}

/// 可编程 `Embed`：命中 map 或 default 返回向量；`fail` 存在时恒 Err（克隆）。
#[derive(Clone)]
struct MockEmbed {
    map: BTreeMap<String, Vec<f32>>,
    default: Option<Vec<f32>>,
    fail: Option<EmbedError>,
}

impl MockEmbed {
    fn ok_default(v: Vec<f32>) -> Self {
        Self {
            map: BTreeMap::new(),
            default: Some(v),
            fail: None,
        }
    }

    fn failing(e: EmbedError) -> Self {
        Self {
            map: BTreeMap::new(),
            default: None,
            fail: Some(e),
        }
    }

    fn with(mut self, key: &str, v: Vec<f32>) -> Self {
        self.map.insert(key.to_string(), v);
        self
    }
}

impl Embed for MockEmbed {
    fn embed(&self, key: &str) -> Result<Vec<f32>, EmbedError> {
        if let Some(e) = &self.fail {
            return Err(e.clone());
        }
        if let Some(v) = self.map.get(key) {
            return Ok(v.clone());
        }
        match &self.default {
            Some(v) => Ok(v.clone()),
            None => Err(EmbedError::UnknownKey(key.to_string())),
        }
    }
}

fn writer_with_embed(
    store: OverGraphStore,
    embed: Option<Arc<dyn Embed>>,
) -> OverGraphWriterBackend {
    OverGraphWriterBackend::with_options(
        store,
        WriterOptions {
            embed,
            ..WriterOptions::default()
        },
    )
}

fn search_hits(store: &Arc<OverGraphStore>, q: &[f32]) -> Vec<String> {
    store
        .vector_search_dense(q, 10, None)
        .expect("vector_search_dense")
        .into_iter()
        .map(|(id, _)| id)
        .collect()
}

fn get_episode_props(store: &Arc<OverGraphStore>, id: &str) -> Option<Props> {
    match store
        .as_ref()
        .clone()
        .execute(&Query::GetNode {
            label: NodeLabel::EpisodeNode,
            key: id.to_string(),
        })
        .expect("GetNode")
    {
        shm_store::QueryResult::Nodes(rows) => rows.into_iter().next().map(|(_, p)| p),
        _ => None,
    }
}

fn seed_episode(store: &Arc<OverGraphStore>, id: &str, content: &str, dense: Option<Vec<f32>>) {
    let mut p = Props::new();
    p.insert("id".to_string(), PropValue::Str(id.to_string()));
    p.insert("content".to_string(), PropValue::Str(content.to_string()));
    p.insert("archived".to_string(), PropValue::Str("true".to_string()));
    store
        .as_ref()
        .clone()
        .execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: id.to_string(),
            props: p,
            dense_vector: dense,
        })
        .expect("seed episode");
    store.as_ref().clone().flush().expect("flush");
}

fn write_episode(cfg: &HttpConfig, ctx: &AppContext, content: &str) -> (u16, String) {
    let body = format!(
        "{{\"content\":{},\"source\":\"user\"}}",
        serde_json::Value::String(content.to_string())
    );
    let resp = handle(post("/memories/episodes", &body), cfg, ctx);
    let v: Value = serde_json::from_str(&resp.body).unwrap_or(Value::Null);
    let id = v["episode_id"].as_str().unwrap_or("").to_string();
    (resp.status, id)
}

// ── 测试用 TCP mock /embed（真走 HttpEmbed）──────────────────────────────────

fn read_http_request(stream: &mut TcpStream) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 4096];
    let head_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        let n = stream.read(&mut tmp).unwrap_or(0);
        if n == 0 {
            return;
        }
        buf.extend_from_slice(&tmp[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let content_length = head
        .lines()
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.trim().eq_ignore_ascii_case("content-length"))
        .and_then(|(_, v)| v.trim().parse::<usize>().ok())
        .unwrap_or(0);
    let mut body_len = buf.len() - (head_end + 4);
    while body_len < content_length {
        let n = stream.read(&mut tmp).unwrap_or(0);
        if n == 0 {
            break;
        }
        body_len += n;
    }
}

/// 起一个接受 `conns` 次连接的 mock `/embed`，每次返回固定 `{"vectors":[[512d]]}`。
fn spawn_embed_sidecar(vector: Vec<f32>, conns: usize) -> (String, Receiver<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock embed");
    let addr: SocketAddr = listener.local_addr().expect("addr");
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let body = format!(
            "{{\"vectors\":[{}]}}",
            serde_json::to_string(&vector).expect("json vector")
        );
        for _ in 0..conns {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            read_http_request(&mut stream);
            let raw = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(raw.as_bytes());
            let _ = stream.flush();
            let _ = tx.send(());
        }
    });
    (addr.to_string(), rx)
}

fn closed_loopback_endpoint() -> String {
    let l = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    let port = l.local_addr().expect("addr").port();
    drop(l);
    format!("127.0.0.1:{port}")
}

// ═══════════════════════════════════════════════════════════════════════════
// 断言 #5：写路径 MockEmbed=Ok(512) → vector_search_dense 命中该 episode
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn t5_write_path_embeds_and_vector_search_hits() {
    let _g = db_guard();
    let dir = fresh_dir("t5");
    let store = OverGraphStore::open_dense(dir.join("db")).expect("open_dense");
    let embed = MockEmbed::ok_default(one_hot(7)).with("hello", one_hot(7));
    let writer = writer_with_embed(store, Some(Arc::new(embed)));
    let handle_store = writer.store();
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer), Box::new(InMemoryRetrievalBackend));

    let (status, ep_id) = write_episode(&cfg, &ctx, "hello");
    assert_eq!(status, 200, "写路径 embed 成功 → 200");
    assert!(!ep_id.is_empty());
    let hits = search_hits(&handle_store, &one_hot(7));
    assert!(
        hits.contains(&ep_id),
        "dense_vector 未写入/未命中：hits={hits:?} ep={ep_id}"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// 断言 #6：写路径 MockEmbed=Err(Unavailable) → 仍 Created(200) 落库，无向量
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn t6_write_path_embed_failure_soft_degrades_to_no_vector() {
    let _g = db_guard();
    let dir = fresh_dir("t6");
    let store = OverGraphStore::open_dense(dir.join("db")).expect("open_dense");
    let embed = MockEmbed::failing(EmbedError::Unavailable("sidecar down".to_string()));
    let writer = writer_with_embed(store, Some(Arc::new(embed)));
    let handle_store = writer.store();
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer), Box::new(InMemoryRetrievalBackend));

    let (status, ep_id) = write_episode(&cfg, &ctx, "hello");
    assert_eq!(status, 200, "embed 失败不得 500/503，须软降级落库");
    assert!(
        get_episode_props(&handle_store, &ep_id).is_some(),
        "节点仍须落库"
    );
    let hits = search_hits(&handle_store, &one_hot(0));
    assert!(
        !hits.contains(&ep_id),
        "无向量节点不得被 vector_search_dense 命中: {hits:?}"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// 断言 #12：MockEmbed 返 InvalidVector（非 512 维）→ 写仍 200 落库无向量
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn t12_invalid_vector_and_short_vector_soft_degrade_write() {
    let _g = db_guard();
    let cfg = admin_cfg();

    // 12a：EmbedError::InvalidVector
    let dir = fresh_dir("t12a");
    let store = OverGraphStore::open_dense(dir.join("db")).expect("open_dense");
    let embed = MockEmbed::failing(EmbedError::InvalidVector("dim 3".to_string()));
    let writer = writer_with_embed(store, Some(Arc::new(embed)));
    let handle_store = writer.store();
    let ctx = make_ctx(Box::new(writer), Box::new(InMemoryRetrievalBackend));
    let (status, ep_id) = write_episode(&cfg, &ctx, "hello");
    assert_eq!(status, 200, "InvalidVector 也须软降级（不 500）");
    assert!(get_episode_props(&handle_store, &ep_id).is_some());
    assert!(!search_hits(&handle_store, &one_hot(0)).contains(&ep_id));
    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);

    // 12b：Embed 返回非 512 维向量（引擎校验拒 → retry None 落库）
    let dir = fresh_dir("t12b");
    let store = OverGraphStore::open_dense(dir.join("db")).expect("open_dense");
    let embed = MockEmbed::ok_default(vec![0.1f32; 3]);
    let writer = writer_with_embed(store, Some(Arc::new(embed)));
    let handle_store = writer.store();
    let ctx = make_ctx(Box::new(writer), Box::new(InMemoryRetrievalBackend));
    let (status, ep_id) = write_episode(&cfg, &ctx, "hello");
    assert_eq!(status, 200, "非 512 维向量 → retry None 仍落库");
    assert!(get_episode_props(&handle_store, &ep_id).is_some());
    assert!(!search_hits(&handle_store, &one_hot(0)).contains(&ep_id));
    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// 断言 #7（P1/D8）：open_locked 新库（无 dense 配置）+ dense_vector:Some
// → 引擎拒 → retry None 落库成功
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn t7_open_locked_new_db_rejects_dense_then_retries_none() {
    let _g = db_guard();
    let dir = fresh_dir("t7");
    std::fs::create_dir_all(&dir).expect("create tmp dir");
    let store = OverGraphStore::open_locked(dir.join("db")).expect("open_locked");
    // 证明引擎确实拒绝 dense 写（D8）。
    let mut probe = Some(store);
    {
        let mut p = Props::new();
        p.insert("content".to_string(), PropValue::Str("probe".to_string()));
        let err = probe
            .as_mut()
            .unwrap()
            .execute(&Query::UpsertNode {
                label: NodeLabel::EpisodeNode,
                key: "probe".to_string(),
                props: p,
                dense_vector: Some(one_hot(0)),
            })
            .expect_err("非 dense 库必须拒绝 dense 写");
        assert!(
            err.to_string().contains("dense"),
            "预期 dense 配置错误，实际: {err}"
        );
    }
    let embed = MockEmbed::ok_default(one_hot(0));
    let writer = writer_with_embed(probe.unwrap(), Some(Arc::new(embed)));
    let handle_store = writer.store();
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer), Box::new(InMemoryRetrievalBackend));

    let (status, ep_id) = write_episode(&cfg, &ctx, "hello");
    assert_eq!(
        status, 200,
        "dense 被拒 → retry None，仍 200 落库: 状态={status}"
    );
    assert!(get_episode_props(&handle_store, &ep_id).is_some());

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// 断言 #8：restore 后 vector_search_dense 仍命中该节点（restore re-embed，不抹向量）
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn t8_restore_reembeds_and_keeps_vector() {
    let _g = db_guard();
    let dir = fresh_dir("t8");
    let store = OverGraphStore::open_dense(dir.join("db")).expect("open_dense");
    let embed = MockEmbed::ok_default(one_hot(3));
    let writer = writer_with_embed(store, Some(Arc::new(embed)));
    let handle_store = writer.store();
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer), Box::new(InMemoryRetrievalBackend));

    seed_episode(&handle_store, "ep-r8", "hello", Some(one_hot(3)));
    assert!(search_hits(&handle_store, &one_hot(3)).contains(&"ep-r8".to_string()));

    let resp = handle(
        HttpRequest::new("POST", "/episodes/ep-r8/restore")
            .header("Authorization", "Bearer secret"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let props = get_episode_props(&handle_store, "ep-r8").expect("node exists");
    assert_eq!(
        props.get("archived"),
        Some(&PropValue::Str("false".to_string())),
        "restore 须 unarchive"
    );
    assert!(
        search_hits(&handle_store, &one_hot(3)).contains(&"ep-r8".to_string()),
        "restore 后向量仍须命中（不得写 dense_vector:None 抹掉）"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// P3 硬修正：restore 未注入 embed / embed 失败 → fail-closed 503，不落库、原节点/向量保留
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn t8b_restore_embed_missing_or_failed_is_fail_closed_503() {
    let _g = db_guard();
    let cfg = admin_cfg();

    for (tag, embed) in [
        ("none", None::<Arc<dyn Embed>>),
        (
            "failed",
            Some(Arc::new(MockEmbed::failing(EmbedError::Unavailable(
                "down".to_string(),
            ))) as Arc<dyn Embed>),
        ),
    ] {
        let dir = fresh_dir(&format!("t8b_{tag}"));
        let store = OverGraphStore::open_dense(dir.join("db")).expect("open_dense");
        let writer = writer_with_embed(store, embed);
        let handle_store = writer.store();
        let ctx = make_ctx(Box::new(writer), Box::new(InMemoryRetrievalBackend));

        seed_episode(&handle_store, "ep-fc", "hello", Some(one_hot(4)));
        assert!(search_hits(&handle_store, &one_hot(4)).contains(&"ep-fc".to_string()));

        let resp = handle(
            HttpRequest::new("POST", "/episodes/ep-fc/restore")
                .header("Authorization", "Bearer secret"),
            &cfg,
            &ctx,
        );
        assert_eq!(
            resp.status, 503,
            "[{tag}] restore 无可用 embed → fail-closed 503: {}",
            resp.body
        );
        let v: Value = serde_json::from_str(&resp.body).expect("json");
        assert!(v["detail"].is_string(), "错误体 {{detail}}: {}", resp.body);

        // 不落库：archived 仍为 "true"。
        let props = get_episode_props(&handle_store, "ep-fc").expect("node still exists");
        assert_eq!(
            props.get("archived"),
            Some(&PropValue::Str("true".to_string())),
            "[{tag}] fail-closed 不得改写节点"
        );
        // 原向量保留：vector_search_dense 仍命中。
        assert!(
            search_hits(&handle_store, &one_hot(4)).contains(&"ep-fc".to_string()),
            "[{tag}] 原向量必须保留"
        );

        drop(ctx);
        let _ = handle_store.as_ref().clone().close();
        cleanup(&dir);
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// 断言 #9 / #11：sidecar 不可用（HttpEmbed 连已关闭 loopback 端口）
// → /memories/retrieve 200 + degraded=true；/search/vector 503
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn t9_t11_sidecar_down_retrieve_degrades_200_search_vector_503() {
    let _g = db_guard();
    let dir = fresh_dir("t9");
    let store = OverGraphStore::open_dense(dir.join("db")).expect("open_dense");
    let writer = writer_with_embed(store, None);
    let handle_store = writer.store();
    seed_episode(&handle_store, "e0", "doc", Some(one_hot(0)));

    let embed =
        HttpEmbed::new(closed_loopback_endpoint()).with_connect_timeout(Duration::from_millis(200));
    let retrieval = OverGraphRetrievalBackend::new(Arc::clone(&handle_store), Box::new(embed));
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer), Box::new(retrieval));

    let ret = handle(
        post("/memories/retrieve", r#"{"query":"anything","top_k":5}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(ret.status, 200, "retrieve 软降级 200: {}", ret.body);
    let rv: Value = serde_json::from_str(&ret.body).expect("json");
    assert_eq!(
        rv["degraded"],
        Value::Bool(true),
        "sidecar down → degraded=true: {}",
        ret.body
    );
    assert!(
        rv["results"]
            .as_array()
            .map(|a| a.is_empty())
            .unwrap_or(false),
        "sidecar down → 结果空: {}",
        ret.body
    );

    let sv = handle(
        post("/search/vector", r#"{"query":"anything","limit":5}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(
        sv.status, 503,
        "search/vector sidecar down 保持 503: {}",
        sv.body
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// 断言 #10：sidecar 可用（进程内 TCP mock /embed）→ retrieve 200 + degraded=false + 非空
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn t10_sidecar_up_retrieve_degraded_false_nonempty() {
    let _g = db_guard();
    let dir = fresh_dir("t10");
    let store = OverGraphStore::open_dense(dir.join("db")).expect("open_dense");
    let writer = writer_with_embed(store, None);
    let handle_store = writer.store();
    seed_episode(&handle_store, "e0", "doc", Some(one_hot(0)));

    let (endpoint, rx) = spawn_embed_sidecar(one_hot(0), 1);
    let embed = HttpEmbed::new(endpoint);
    let retrieval = OverGraphRetrievalBackend::new(Arc::clone(&handle_store), Box::new(embed));
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer), Box::new(retrieval));

    let ret = handle(
        post(
            "/memories/retrieve",
            r#"{"query":"q","top_k":5,"include_archived":true}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(ret.status, 200, "{}", ret.body);
    let rv: Value = serde_json::from_str(&ret.body).expect("json");
    assert_eq!(
        rv["degraded"],
        Value::Bool(false),
        "sidecar up → degraded=false: {}",
        ret.body
    );
    let results = rv["results"].as_array().expect("results array");
    assert!(!results.is_empty(), "sidecar up → 非空: {}", ret.body);
    assert_eq!(results[0]["node_id"], "e0");
    match rx.recv_timeout(Duration::from_secs(2)) {
        Ok(()) => {}
        Err(RecvTimeoutError::Timeout) => panic!("mock /embed 未被调用"),
        Err(e) => panic!("mock /embed channel error: {e}"),
    }

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// 硬要求 2：HTTP 写→向量→检索闭环（POST /memories/episodes → POST /memories/retrieve 命中）
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn closed_loop_http_write_then_retrieve_hits() {
    let _g = db_guard();
    let dir = fresh_dir("loop");
    let store = OverGraphStore::open_dense(dir.join("db")).expect("open_dense");
    let writer_embed = MockEmbed::ok_default(one_hot(11)).with("alpha", one_hot(11));
    let writer = writer_with_embed(store, Some(Arc::new(writer_embed)));
    let handle_store = writer.store();
    let retrieval_embed = MockEmbed::ok_default(one_hot(11)).with("alpha", one_hot(11));
    let retrieval =
        OverGraphRetrievalBackend::new(Arc::clone(&handle_store), Box::new(retrieval_embed));
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer), Box::new(retrieval));

    let (status, ep_id) = write_episode(&cfg, &ctx, "alpha");
    assert_eq!(status, 200);
    assert!(!ep_id.is_empty());

    let ret = handle(
        post("/memories/retrieve", r#"{"query":"alpha","top_k":5}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(ret.status, 200, "{}", ret.body);
    let rv: Value = serde_json::from_str(&ret.body).expect("json");
    assert_eq!(rv["degraded"], Value::Bool(false));
    let results = rv["results"].as_array().expect("results array");
    assert!(
        results.iter().any(|r| r["node_id"] == ep_id.as_str()),
        "写后立刻检索应命中 {ep_id}: {}",
        ret.body
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// 设计 §2.2 表：promote 同样写入 dense 向量
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn promote_embeds_layer1_content() {
    let _g = db_guard();
    let dir = fresh_dir("promote");
    let store = OverGraphStore::open_dense(dir.join("db")).expect("open_dense");
    let writer_embed = MockEmbed::ok_default(one_hot(9)).with("beta", one_hot(9));
    let writer = writer_with_embed(store, Some(Arc::new(writer_embed)));
    let handle_store = writer.store();

    seed_episode(&handle_store, "ep-p1", "beta", None);
    let outcome = writer.promote("ep-p1", 1.0);
    let new_id = match outcome {
        shm_http::PromoteOutcome::Created { episode_id } => episode_id,
        other => panic!("promote failed: {other:?}"),
    };
    assert!(
        search_hits(&handle_store, &one_hot(9)).contains(&new_id),
        "promote 须写入 Layer1 content 的 dense 向量"
    );

    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}
