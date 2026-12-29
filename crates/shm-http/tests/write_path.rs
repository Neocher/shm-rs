//! TASK-20261228-14 — R4 写路径（`/memories/episodes`、`/memories/sensory`、
//! `/memories/episodes/batch`）断言：design §4 #1–#12 + 孔明硬要求 1–5。
//!
//! hermetic：`OverGraphStore` 落 tmp 目录（硬拒绝生产 `data/shm_overgraph_db` 路径）；
//! 不联网、不读 `$HOME`、不起 socket（直接 `handle()` + 注入 `FixedClock`）。
//! overgraph 全局参与者池 + 异步 drop → DB 打开测试用全局 Mutex 串行化。

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use serde_json::Value;
use shm_engine::{DefenseChecker, DefenseVerdict, SsmClassifier};
use shm_http::{
    AppContext, Clock, FixedClock, HttpConfig, HttpRequest, InMemoryRetrievalBackend,
    InMemoryStoreBackend, MediaKind, OverGraphWriterBackend, RateLimitConfig, RateLimiter,
    TokenInfo, WriterBackend, WriterOptions, handle,
};
use shm_store::{NodeLabel, PropValue, Props, Query, QueryResult, Store};
use shm_store_overgraph::OverGraphStore;

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);
static DB_SERIAL: Mutex<()> = Mutex::new(());

/// 串行化 DB open/close（见模块 doc）。
fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

/// 唯一 tmp 目录（不预创建，交由 overgraph `create_if_missing` 创建）；硬拒绝生产路径。
fn fresh_dir(name: &str) -> PathBuf {
    let n = DIR_SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("shm_r4_{}_{}_{}", std::process::id(), name, n));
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
        "write_path 测试目录必须落在 tmp，不得指向生产 data/"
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

fn make_ctx(writer: Box<dyn WriterBackend>) -> AppContext {
    let clock: Rc<dyn Clock> = Rc::new(FixedClock::new(0));
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer,
        rate_limiter: RateLimiter::new(
            RateLimitConfig {
                window: 60,
                max: 100,
                retry_after: 60,
            },
            clock,
        ),
        working_memory: shm_http::WorkingMemory::new(),
        dream: shm_http::DreamShared::default(),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
    }
}

fn post(path: &str, body: &str) -> HttpRequest {
    HttpRequest::new("POST", path)
        .json(body)
        .header("Authorization", "Bearer secret")
}

/// 打开 tmp store + 真实 writer，并返回可读回的共享句柄。
fn open_backend(name: &str) -> (OverGraphWriterBackend, Rc<RefCell<OverGraphStore>>, PathBuf) {
    let dir = fresh_dir(name);
    let store = OverGraphStore::open(&dir).expect("open tmp OverGraphStore");
    let writer = OverGraphWriterBackend::new(store);
    let store_handle = writer.store();
    (writer, store_handle, dir)
}

fn get_node(store: &Rc<RefCell<OverGraphStore>>, id: &str) -> Option<Props> {
    let mut s = store.borrow_mut();
    match s
        .execute(&Query::GetNode {
            label: NodeLabel::EpisodeNode,
            key: id.to_string(),
        })
        .expect("GetNode")
    {
        QueryResult::Nodes(rows) => rows.into_iter().next().map(|(_, props)| props),
        QueryResult::Empty => None,
        other => panic!("unexpected GetNode result: {other:?}"),
    }
}

fn node_count(store: &Rc<RefCell<OverGraphStore>>) -> usize {
    let mut s = store.borrow_mut();
    match s
        .execute(&Query::CountNodes {
            label: Some(NodeLabel::EpisodeNode),
        })
        .expect("CountNodes")
    {
        QueryResult::Count(n) => n,
        other => panic!("unexpected CountNodes result: {other:?}"),
    }
}

fn prop_str<'a>(props: &'a Props, key: &str) -> Option<&'a str> {
    match props.get(key) {
        Some(PropValue::Str(s)) => Some(s.as_str()),
        _ => None,
    }
}

fn prop_f64(props: &Props, key: &str) -> Option<f64> {
    match props.get(key) {
        Some(PropValue::Float(f)) => Some(*f),
        _ => None,
    }
}

fn body_keys(v: &Value) -> BTreeSet<String> {
    v.as_object()
        .expect("response body should be JSON object")
        .keys()
        .cloned()
        .collect()
}

struct RejectAllSsm;

impl SsmClassifier for RejectAllSsm {
    fn should_keep(&self, _content_len: usize, _force_promote: bool) -> bool {
        false
    }
}

struct BlockingDefense;

impl DefenseChecker for BlockingDefense {
    fn pre_check(&self, _content: &str, _source: &str) -> DefenseVerdict {
        DefenseVerdict::Block {
            reason: "poison".to_string(),
        }
    }
}

// ── #1/#2/#3：写→库→读一致（content/source/props）+ episode_id 同源 + tau_decay 1800 ──

#[test]
fn write_read_roundtrip_fields_and_tau() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("roundtrip");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let req = post(
        "/memories/episodes",
        r#"{"content":"hello","source":"user","namespace":"ns1","visibility":"shared","metadata":{"k":1,"tag":"t"}}"#,
    );
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).expect("JSON body");

    // 8 字段（golden response_fields）且取值来源正确。
    assert_eq!(
        body_keys(&v),
        BTreeSet::from([
            "episode_id".to_string(),
            "content".to_string(),
            "tau_initial".to_string(),
            "tau_decay_seconds".to_string(),
            "created_at".to_string(),
            "source".to_string(),
            "status".to_string(),
            "error".to_string(),
        ])
    );
    assert_eq!(v["status"], "created");
    assert_eq!(v["content"], "hello");
    assert_eq!(v["source"], "user");
    assert_eq!(v["error"], Value::Null);
    // #3：tau_decay_seconds == 1800（对齐 TauConfig::default / defaults.yaml）。
    assert_eq!(v["tau_decay_seconds"].as_f64().unwrap(), 1800.0);
    // tau_initial 来自管线 TauRegisterStep：min(1.0, 5/1000)。
    assert!((v["tau_initial"].as_f64().unwrap() - 0.005).abs() < 1e-12);
    assert_eq!(v["created_at"].as_f64().unwrap(), 0.0);

    let id = v["episode_id"].as_str().unwrap().to_string();
    assert!(!id.is_empty(), "episode_id must be non-empty");

    // #1/#2：按 WriteResult.episode_id 读回节点，content/source/props 逐字段一致。
    let props = get_node(&store, &id).expect("written node must be readable");
    assert_eq!(prop_str(&props, "id"), Some(id.as_str()));
    assert_eq!(prop_str(&props, "content"), Some("hello"));
    assert_eq!(prop_str(&props, "source"), Some("user"));
    assert_eq!(prop_str(&props, "source_type"), Some("direct"));
    assert_eq!(prop_str(&props, "namespace"), Some("ns1"));
    assert_eq!(prop_str(&props, "visibility"), Some("shared"));
    let meta = prop_str(&props, "metadata").expect("metadata prop");
    assert!(meta.contains("\"tag\":\"t\""), "metadata prop: {meta}");
    assert!((prop_f64(&props, "tau_initial").unwrap() - 0.005).abs() < 1e-12);
    assert_eq!(prop_f64(&props, "tau_decay_seconds"), Some(1800.0));

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #3 延伸：tau_initial 走管线（长文本 → 1.0）+ 响应 content 截断 200 ────────

#[test]
fn tau_initial_from_pipeline_and_content_truncated() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("tau_long");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let long = "x".repeat(2500);
    let body = format!("{{\"content\":\"{long}\",\"source\":\"user\"}}");
    let resp = handle(post("/memories/episodes", &body), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["status"], "created");
    assert_eq!(v["tau_initial"].as_f64().unwrap(), 1.0);
    assert_eq!(v["content"].as_str().unwrap().chars().count(), 200);

    let id = v["episode_id"].as_str().unwrap().to_string();
    let props = get_node(&store, &id).expect("node should be persisted");
    assert_eq!(prop_str(&props, "content").unwrap().chars().count(), 2500);

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #4/#5：content 缺失或非 str → 422 {"detail":...} ─────────────────────────

#[test]
fn missing_or_non_string_content_422() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("content_422");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    for body in [
        "{\"source\":\"user\"}",
        "{\"content\":123,\"source\":\"user\"}",
        "{}",
    ] {
        let resp = handle(post("/memories/episodes", body), &cfg, &ctx);
        assert_eq!(resp.status, 422, "body={body} resp={}", resp.body);
        let v: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(body_keys(&v), BTreeSet::from(["detail".to_string()]));
        assert_eq!(v["detail"], "content field required");
    }
    assert_eq!(node_count(&store), 0, "422 must not persist anything");

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #6：defense block → 403 {"error":"blocked_by_defense","reason":...} ──────

#[test]
fn defense_block_403() {
    let _g = db_guard();
    let dir = fresh_dir("defense_403");
    let store = OverGraphStore::open(&dir).expect("open tmp store");
    let writer = OverGraphWriterBackend::with_options(
        store,
        WriterOptions {
            defense: Box::new(BlockingDefense),
            ..WriterOptions::default()
        },
    );
    let store_handle = writer.store();
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let resp = handle(
        post("/memories/episodes", r#"{"content":"bad"}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 403, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(
        body_keys(&v),
        BTreeSet::from(["error".to_string(), "reason".to_string()])
    );
    assert_eq!(v["error"], "blocked_by_defense");
    assert_eq!(v["reason"], "poison");
    assert_eq!(node_count(&store_handle), 0, "403 must not persist");

    drop(ctx);
    drop(store_handle);
    cleanup(&dir);
}

// ── #7：store 关闭 → 真触发 503 {"detail":...}（不静默成功） ─────────────────

#[test]
fn store_closed_503() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("store_503");
    store.borrow_mut().close().expect("close tmp store");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let resp = handle(post("/memories/episodes", r#"{"content":"x"}"#), &cfg, &ctx);
    assert_eq!(resp.status, 503, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(body_keys(&v), BTreeSet::from(["detail".to_string()]));
    assert!(
        v["detail"].as_str().unwrap().contains("closed"),
        "detail: {}",
        v["detail"]
    );

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #8：force_promote=true 绕过 SSM → Created 且落库 ─────────────────────────

#[test]
fn force_promote_bypasses_ssm() {
    let _g = db_guard();
    let dir = fresh_dir("force_promote");
    let store = OverGraphStore::open(&dir).expect("open tmp store");
    let writer = OverGraphWriterBackend::with_options(
        store,
        WriterOptions {
            classifier: Box::new(RejectAllSsm),
            ..WriterOptions::default()
        },
    );
    let store_handle = writer.store();
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let resp = handle(
        post(
            "/memories/episodes",
            r#"{"content":"forced","force_promote":true}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["status"], "created");
    let id = v["episode_id"].as_str().unwrap().to_string();
    assert!(
        get_node(&store_handle, &id).is_some(),
        "force_promote must persist"
    );
    assert_eq!(node_count(&store_handle), 1);

    drop(ctx);
    drop(store_handle);
    cleanup(&dir);
}

// ── #9：SSM 拒 → Filtered 且不落库（对照：可查询节点不存在） ────────────────

#[test]
fn ssm_filtered_does_not_persist() {
    let _g = db_guard();
    let dir = fresh_dir("ssm_filtered");
    let store = OverGraphStore::open(&dir).expect("open tmp store");
    let writer = OverGraphWriterBackend::with_options(
        store,
        WriterOptions {
            classifier: Box::new(RejectAllSsm),
            ..WriterOptions::default()
        },
    );
    let store_handle = writer.store();
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let resp = handle(
        post("/memories/episodes", r#"{"content":"low value"}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["status"], "filtered");
    let id = v["episode_id"].as_str().unwrap().to_string();
    assert!(
        get_node(&store_handle, &id).is_none(),
        "filtered episode must not be persisted"
    );
    assert_eq!(node_count(&store_handle), 0);

    drop(ctx);
    drop(store_handle);
    cleanup(&dir);
}

// ── P5 + #4（硬要求）：sensory 落库 props 含 source_type（resolve_source_type） ─

#[test]
fn sensory_persists_resolved_source_type_and_has_no_tau_fields() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("sensory");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    // agent + 缺省 direct → inferred
    let resp = handle(
        post(
            "/memories/sensory",
            r#"{"content":"sens","source":"agent"}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    let keys = body_keys(&v);
    assert_eq!(
        keys,
        BTreeSet::from([
            "episode_id".to_string(),
            "content".to_string(),
            "source".to_string(),
            "status".to_string(),
            "error".to_string(),
        ]),
        "sensory 响应字段集对齐 golden（无 tau_*）"
    );
    assert!(keys.iter().all(|k| !k.starts_with("tau_")), "{keys:?}");
    assert_eq!(v["status"], "created");
    let id = v["episode_id"].as_str().unwrap().to_string();
    let props = get_node(&store, &id).expect("sensory node must be persisted");
    assert_eq!(prop_str(&props, "source_type"), Some("inferred"));

    // user + 缺省 direct → direct
    let resp2 = handle(
        post(
            "/memories/sensory",
            r#"{"content":"sens2","source":"user"}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp2.status, 200, "{}", resp2.body);
    let v2: Value = serde_json::from_str(&resp2.body).unwrap();
    let id2 = v2["episode_id"].as_str().unwrap().to_string();
    let props2 = get_node(&store, &id2).expect("second sensory node");
    assert_eq!(prop_str(&props2, "source_type"), Some("direct"));

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── P5：episodes 的 source_type 解析（user+tool→tool / agent+direct→inferred） ─

#[test]
fn episodes_source_type_resolution() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("source_type");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    for (body, expected) in [
        (
            r#"{"content":"a","source":"user","source_type":"tool"}"#,
            "tool",
        ),
        (r#"{"content":"b","source":"agent"}"#, "inferred"),
        (
            r#"{"content":"c","source":"user","source_type":"direct"}"#,
            "direct",
        ),
    ] {
        let resp = handle(post("/memories/episodes", body), &cfg, &ctx);
        assert_eq!(resp.status, 200, "body={body} resp={}", resp.body);
        let v: Value = serde_json::from_str(&resp.body).unwrap();
        let id = v["episode_id"].as_str().unwrap().to_string();
        let props = get_node(&store, &id).expect("node persisted");
        assert_eq!(
            prop_str(&props, "source_type"),
            Some(expected),
            "body={body}"
        );
    }

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #10：batch 3 条（1 缺 content + 2 合法）→ 200、created==2、errors.len()==1、results.len()==2 ─

#[test]
fn batch_partial_failure_continues() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("batch_partial");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let body = r#"{"episodes":[{"content":"a","source":"user"},{"source":"user"},{"content":"c","source":"user"}]}"#;
    let resp = handle(post("/memories/episodes/batch", body), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(
        body_keys(&v),
        BTreeSet::from([
            "created".to_string(),
            "results".to_string(),
            "errors".to_string(),
        ])
    );
    assert_eq!(v["created"], 2);
    let results = v["results"].as_array().unwrap();
    let errors = v["errors"].as_array().unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(errors.len(), 1);

    // errors 每项 {"index":N,"error":{...}}（错误体 {"detail"}），index 指向缺 content 那条。
    let err0 = &errors[0];
    assert_eq!(
        body_keys(err0),
        BTreeSet::from(["index".to_string(), "error".to_string()])
    );
    assert_eq!(err0["index"], 1);
    assert_eq!(
        body_keys(&err0["error"]),
        BTreeSet::from(["detail".to_string()])
    );
    assert_eq!(err0["error"]["detail"], "content field required");

    // results 每项为完整 WriteResponse（8 字段），且均已落库。
    for item in results {
        let keys = body_keys(item);
        assert!(keys.contains("episode_id"), "{keys:?}");
        assert!(keys.contains("tau_decay_seconds"), "{keys:?}");
        assert!(
            !keys.contains("index"),
            "results must not carry error shape"
        );
        assert_eq!(item["status"], "created");
        let id = item["episode_id"].as_str().unwrap().to_string();
        assert!(get_node(&store, &id).is_some(), "result {id} not persisted");
    }
    assert_eq!(node_count(&store), 2);

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── 硬要求 1：batch 多条 episode_id 互不相同（同毫秒/同内容也不撞） ────────────

#[test]
fn batch_three_valid_episode_ids_unique() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("batch_unique");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let body = r#"{"episodes":[{"content":"dup"},{"content":"dup"},{"content":"dup"}]}"#;
    let resp = handle(post("/memories/episodes/batch", body), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["created"], 3);
    let results = v["results"].as_array().unwrap();
    assert_eq!(results.len(), 3);
    assert!(v["errors"].as_array().unwrap().is_empty());

    let mut ids = BTreeSet::new();
    for item in results {
        let id = item["episode_id"].as_str().unwrap().to_string();
        assert!(ids.insert(id.clone()), "duplicate episode_id: {id}");
        assert!(get_node(&store, &id).is_some(), "id {id} not persisted");
    }
    assert_eq!(ids.len(), 3);
    assert_eq!(node_count(&store), 3);

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── 硬要求 1（确定性）：同一批次在同一顺序下重跑 → episode_id 序列一致 ─────

#[test]
fn episode_ids_are_deterministic_across_identical_runs() {
    let _g = db_guard();
    let body = r#"{"episodes":[{"content":"a"},{"content":"b"}]}"#;
    let cfg = admin_cfg();

    let (w1, s1, d1) = open_backend("determinism_1");
    let ctx1 = make_ctx(Box::new(w1));
    let r1 = handle(post("/memories/episodes/batch", body), &cfg, &ctx1);
    assert_eq!(r1.status, 200, "{}", r1.body);
    let v1: Value = serde_json::from_str(&r1.body).unwrap();
    let ids1: Vec<String> = v1["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["episode_id"].as_str().unwrap().to_string())
        .collect();
    drop(ctx1);
    drop(s1);
    cleanup(&d1);

    let (w2, s2, d2) = open_backend("determinism_2");
    let ctx2 = make_ctx(Box::new(w2));
    let r2 = handle(post("/memories/episodes/batch", body), &cfg, &ctx2);
    assert_eq!(r2.status, 200, "{}", r2.body);
    let v2: Value = serde_json::from_str(&r2.body).unwrap();
    let ids2: Vec<String> = v2["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["episode_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(ids1, ids2, "同输入同顺序的 episode_id 序列应确定一致");
    assert_eq!(ids1.len(), 2);
    assert_ne!(ids1[0], ids1[1]);
    drop(ctx2);
    drop(s2);
    cleanup(&d2);
}

// ── #11 + P3：batch 校验（episodes 缺失/非数组 → 422；>100 → 422） ────────────

#[test]
fn batch_validation_422() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("batch_422");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    for body in ["{}", r#"{"episodes":"nope"}"#, r#"{"episodes":123}"#] {
        let resp = handle(post("/memories/episodes/batch", body), &cfg, &ctx);
        assert_eq!(resp.status, 422, "body={body} resp={}", resp.body);
        let v: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(body_keys(&v), BTreeSet::from(["detail".to_string()]));
    }

    // P3：上限 100，101 条 → 422 {"detail":"too many episodes (max 100)"}，且不落库。
    let too_many = format!(
        "{{\"episodes\":[{}]}}",
        vec![r#"{"content":"x"}"#; 101].join(",")
    );
    let resp = handle(post("/memories/episodes/batch", &too_many), &cfg, &ctx);
    assert_eq!(resp.status, 422, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["detail"], "too many episodes (max 100)");
    assert_eq!(node_count(&store), 0, "422 batch must not persist");

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── P4：batch 单项 403 错误体走 {"error"} 形状（不混用 {"detail"}） ────────────

#[test]
fn batch_item_defense_block_uses_error_shape() {
    let _g = db_guard();
    let dir = fresh_dir("batch_block");
    let store = OverGraphStore::open(&dir).expect("open tmp store");
    let writer = OverGraphWriterBackend::with_options(
        store,
        WriterOptions {
            defense: Box::new(BlockingDefense),
            ..WriterOptions::default()
        },
    );
    let store_handle = writer.store();
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let resp = handle(
        post(
            "/memories/episodes/batch",
            r#"{"episodes":[{"content":"x"}]}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["created"], 0);
    assert!(v["results"].as_array().unwrap().is_empty());
    let errors = v["errors"].as_array().unwrap();
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0]["index"], 0);
    let err = &errors[0]["error"];
    assert_eq!(
        body_keys(err),
        BTreeSet::from(["error".to_string(), "reason".to_string()])
    );
    assert_eq!(err["error"], "blocked_by_defense");
    assert_eq!(err["reason"], "poison");
    assert_eq!(node_count(&store_handle), 0);

    drop(ctx);
    drop(store_handle);
    cleanup(&dir);
}

// ── R8W-5（TASK-20261229-05）：id 带每进程 base，跨重启唯一、旧节点不被覆盖 ────

fn writer_with_base(store: OverGraphStore, base: &str) -> OverGraphWriterBackend {
    OverGraphWriterBackend::with_options(
        store,
        WriterOptions {
            id_base: Some(base.to_string()),
            ..WriterOptions::default()
        },
    )
}

/// 关闭当前 store 并重新打开同一目录（模拟进程重启：fresh store + fresh writer）。
///
/// `close()` 同步落盘并释放会话 → 立即 reopen 可行（同 `close_reopen_persists`）。
fn close_and_reopen(store: &Rc<RefCell<OverGraphStore>>, dir: &Path) -> OverGraphStore {
    store.borrow_mut().close().expect("close tmp store");
    OverGraphStore::open(dir).expect("reopen same dir after close")
}

/// #1 重启模拟（跨进程不覆盖）：A 写 `ep:user:p1:1`(A)，B 写 `ep:user:p2:1`(B)，
/// 旧节点 content 仍 == "A"（不被覆盖）。抓：seq 重置导致同 key 覆盖。
#[test]
fn restart_episode_ids_differ_and_old_node_preserved() {
    let _g = db_guard();
    let cfg = admin_cfg();
    let dir = fresh_dir("restart_ep");

    // 进程 A
    let store = OverGraphStore::open(&dir).expect("open tmp store");
    let writer = writer_with_base(store, "p1");
    let store_a = writer.store();
    let ctx = make_ctx(Box::new(writer));
    let resp = handle(
        post("/memories/episodes", r#"{"content":"A","source":"user"}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["status"], "created");
    assert_eq!(v["episode_id"], "ep:user:p1:1");
    assert_eq!(
        prop_str(&get_node(&store_a, "ep:user:p1:1").unwrap(), "content"),
        Some("A")
    );
    drop(ctx);

    // 进程 B（重启）：同一目录重新打开，注入不同 base。
    let store2 = close_and_reopen(&store_a, &dir);
    drop(store_a);
    let writer2 = writer_with_base(store2, "p2");
    let store_b = writer2.store();
    let ctx2 = make_ctx(Box::new(writer2));
    let resp2 = handle(
        post("/memories/episodes", r#"{"content":"B","source":"user"}"#),
        &cfg,
        &ctx2,
    );
    assert_eq!(resp2.status, 200, "{}", resp2.body);
    let v2: Value = serde_json::from_str(&resp2.body).unwrap();
    assert_eq!(v2["status"], "created");
    assert_eq!(v2["episode_id"], "ep:user:p2:1");

    // 旧节点 content 保留（不被覆盖），新节点 content 正确。
    assert_eq!(
        prop_str(&get_node(&store_b, "ep:user:p1:1").unwrap(), "content"),
        Some("A"),
        "旧节点内容不得被新的 id 覆盖"
    );
    assert_eq!(
        prop_str(&get_node(&store_b, "ep:user:p2:1").unwrap(), "content"),
        Some("B")
    );
    assert_eq!(node_count(&store_b), 2);

    drop(ctx2);
    drop(store_b);
    cleanup(&dir);
}

/// #2 同进程单调：同一 writer 连写两笔 → `ep:user:p1:1`、`ep:user:p1:2` 且互异。
#[test]
fn same_writer_episode_ids_monotonic_with_base() {
    let _g = db_guard();
    let cfg = admin_cfg();
    let dir = fresh_dir("monotonic_base");
    let store = OverGraphStore::open(&dir).expect("open tmp store");
    let writer = writer_with_base(store, "p1");
    let store_handle = writer.store();
    let ctx = make_ctx(Box::new(writer));

    let r1 = handle(
        post("/memories/episodes", r#"{"content":"one","source":"user"}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(r1.status, 200, "{}", r1.body);
    let v1: Value = serde_json::from_str(&r1.body).unwrap();
    assert_eq!(v1["episode_id"], "ep:user:p1:1");

    let r2 = handle(
        post("/memories/episodes", r#"{"content":"two","source":"user"}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(r2.status, 200, "{}", r2.body);
    let v2: Value = serde_json::from_str(&r2.body).unwrap();
    assert_eq!(v2["episode_id"], "ep:user:p1:2");
    assert_ne!(v1["episode_id"], v2["episode_id"]);
    assert_eq!(node_count(&store_handle), 2);

    drop(ctx);
    drop(store_handle);
    cleanup(&dir);
}

/// 硬要求 #2：默认 id_base（None）在同一进程两个 fresh writer 共享同一 base（同 id 序列）。
#[test]
fn default_id_base_shared_by_two_fresh_writers_in_process() {
    let _g = db_guard();
    let cfg = admin_cfg();

    let (writer1, store1, dir1) = open_backend("default_base_1");
    let ctx1 = make_ctx(Box::new(writer1));
    let r1 = handle(
        post("/memories/episodes", r#"{"content":"x","source":"user"}"#),
        &cfg,
        &ctx1,
    );
    assert_eq!(r1.status, 200, "{}", r1.body);
    let v1: Value = serde_json::from_str(&r1.body).unwrap();
    let id1 = v1["episode_id"].as_str().unwrap().to_string();
    drop(ctx1);
    drop(store1);
    cleanup(&dir1);

    let (writer2, store2, dir2) = open_backend("default_base_2");
    let ctx2 = make_ctx(Box::new(writer2));
    let r2 = handle(
        post("/memories/episodes", r#"{"content":"x","source":"user"}"#),
        &cfg,
        &ctx2,
    );
    assert_eq!(r2.status, 200, "{}", r2.body);
    let v2: Value = serde_json::from_str(&r2.body).unwrap();
    let id2 = v2["episode_id"].as_str().unwrap().to_string();
    drop(ctx2);
    drop(store2);
    cleanup(&dir2);

    assert_eq!(
        id1, id2,
        "同进程两个 fresh writer 应共享同一 base（同 id 序列）"
    );
    let parts: Vec<&str> = id1.split(':').collect();
    assert_eq!(parts.len(), 4, "应为 ep:{{source}}:{{base}}:{{seq}}：{id1}");
    assert_eq!(parts[0], "ep");
    assert_eq!(parts[1], "user");
    assert!(!parts[2].is_empty(), "默认 base 不得为空");
    assert_eq!(parts[3], "1");
}

/// #4 promote 跨重启：注入不同 base 两次 promote 同源记录 → 两个新 id 互异、
/// 旧 Layer2 节点不被覆盖。抓：promote 覆盖。
#[test]
fn promote_ids_differ_across_restart_and_old_layer2_preserved() {
    let _g = db_guard();
    let cfg = admin_cfg();
    let dir = fresh_dir("restart_promote");

    // 进程 A：写 layer1 + promote。
    let store = OverGraphStore::open(&dir).expect("open tmp store");
    let writer = writer_with_base(store, "p1");
    let store_a = writer.store();
    let ctx = make_ctx(Box::new(writer));
    let r1 = handle(
        post(
            "/memories/episodes",
            r#"{"content":"layer1","source":"user"}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(r1.status, 200, "{}", r1.body);
    let layer1_id = serde_json::from_str::<Value>(&r1.body).unwrap()["episode_id"]
        .as_str()
        .unwrap()
        .to_string();

    let rp1 = handle(
        post(
            "/memories/promote",
            &format!(r#"{{"episode_id":"{layer1_id}"}}"#),
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(rp1.status, 200, "{}", rp1.body);
    let vp1: Value = serde_json::from_str(&rp1.body).unwrap();
    assert_eq!(vp1["status"], "ok");
    assert_eq!(vp1["episode_id"], "promote:p1:2");
    drop(ctx);

    // 进程 B：重新打开同一目录，另注入 base p2，promote 同一条 layer1。
    let store2 = close_and_reopen(&store_a, &dir);
    drop(store_a);
    let writer2 = writer_with_base(store2, "p2");
    let store_b = writer2.store();
    let ctx2 = make_ctx(Box::new(writer2));
    let rp2 = handle(
        post(
            "/memories/promote",
            &format!(r#"{{"episode_id":"{layer1_id}"}}"#),
        ),
        &cfg,
        &ctx2,
    );
    assert_eq!(rp2.status, 200, "{}", rp2.body);
    let vp2: Value = serde_json::from_str(&rp2.body).unwrap();
    assert_eq!(vp2["status"], "ok");
    assert_eq!(vp2["episode_id"], "promote:p2:1");
    assert_ne!(vp1["episode_id"], vp2["episode_id"]);

    // 旧 Layer2 节点仍在且 content 未被覆盖；新节点 content 正确。
    assert_eq!(
        prop_str(&get_node(&store_b, "promote:p1:2").unwrap(), "content"),
        Some("layer1"),
        "旧 Layer2 节点不得被覆盖"
    );
    assert_eq!(
        prop_str(&get_node(&store_b, "promote:p2:1").unwrap(), "content"),
        Some("layer1")
    );
    assert_eq!(node_count(&store_b), 3, "layer1 + 两个 promote 节点");

    drop(ctx2);
    drop(store_b);
    cleanup(&dir);
}

/// #5 write_multimodal 跨重启：注入不同 base → 两个 `mm:{source}:{base}:{seq}`
/// 互异、content 各自保留。抓：mm 覆盖。
#[test]
fn multimodal_ids_differ_across_restart_and_contents_preserved() {
    let _g = db_guard();
    let cfg = admin_cfg();
    let dir = fresh_dir("restart_mm");

    let store = OverGraphStore::open(&dir).expect("open tmp store");
    let writer = writer_with_base(store, "p1");
    let store_a = writer.store();
    let ctx = make_ctx(Box::new(writer));
    let r1 = handle(
        post("/memories/multimodal", r#"{"text":"mm-A","source":"user"}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(r1.status, 200, "{}", r1.body);
    let v1: Value = serde_json::from_str(&r1.body).unwrap();
    assert_eq!(v1["episode_id"], "mm:user:p1:1");
    assert_eq!(
        prop_str(&get_node(&store_a, "mm:user:p1:1").unwrap(), "content"),
        Some("mm-A")
    );
    drop(ctx);

    let store2 = close_and_reopen(&store_a, &dir);
    drop(store_a);
    let writer2 = writer_with_base(store2, "p2");
    let store_b = writer2.store();
    let ctx2 = make_ctx(Box::new(writer2));
    let r2 = handle(
        post("/memories/multimodal", r#"{"text":"mm-B","source":"user"}"#),
        &cfg,
        &ctx2,
    );
    assert_eq!(r2.status, 200, "{}", r2.body);
    let v2: Value = serde_json::from_str(&r2.body).unwrap();
    assert_eq!(v2["episode_id"], "mm:user:p2:1");
    assert_ne!(v1["episode_id"], v2["episode_id"]);

    assert_eq!(
        prop_str(&get_node(&store_b, "mm:user:p1:1").unwrap(), "content"),
        Some("mm-A"),
        "旧 mm 节点内容不得被覆盖"
    );
    assert_eq!(
        prop_str(&get_node(&store_b, "mm:user:p2:1").unwrap(), "content"),
        Some("mm-B")
    );
    assert_eq!(node_count(&store_b), 2);

    drop(ctx2);
    drop(store_b);
    cleanup(&dir);
}

/// #6 媒体文件跨重启：注入不同 base 两次 `save_media(image, …)` → 两个文件名互异
/// （`{kind}-{base}-{seq}.{ext}`）、旧文件字节保留。抓：媒体覆盖。
#[test]
fn media_filenames_differ_across_restart_and_old_bytes_preserved() {
    let _g = db_guard();
    let dir = fresh_dir("restart_media_db");
    let media_dir = fresh_dir("restart_media_files");

    // 进程 A
    let store = OverGraphStore::open(&dir).expect("open tmp store");
    let writer = OverGraphWriterBackend::with_options(
        store,
        WriterOptions {
            media_dir: Some(media_dir.clone()),
            id_base: Some("p1".to_string()),
            ..WriterOptions::default()
        },
    );
    let store_a = writer.store();
    let p1 = writer
        .save_media(MediaKind::Image, b"FIRST-MEDIA")
        .expect("save media in process A");
    assert!(Path::new(&p1).starts_with(&media_dir));
    assert!(
        p1.ends_with("image-p1-1.png"),
        "文件名应为 {{kind}}-{{base}}-{{seq}}.{{ext}}：{p1}"
    );
    assert_eq!(std::fs::read(&p1).unwrap(), b"FIRST-MEDIA");
    drop(writer);

    // 进程 B（重启）
    let store2 = close_and_reopen(&store_a, &dir);
    drop(store_a);
    let writer2 = OverGraphWriterBackend::with_options(
        store2,
        WriterOptions {
            media_dir: Some(media_dir.clone()),
            id_base: Some("p2".to_string()),
            ..WriterOptions::default()
        },
    );
    let store_b = writer2.store();
    let p2 = writer2
        .save_media(MediaKind::Image, b"SECOND-MEDIA")
        .expect("save media in process B");
    assert_ne!(p1, p2, "跨重启媒体文件名必须互异");
    assert!(
        p2.ends_with("image-p2-1.png"),
        "文件名应为 {{kind}}-{{base}}-{{seq}}.{{ext}}：{p2}"
    );
    // 旧文件字节保留（未被覆盖）。
    assert_eq!(std::fs::read(&p1).unwrap(), b"FIRST-MEDIA");
    assert_eq!(std::fs::read(&p2).unwrap(), b"SECOND-MEDIA");

    drop(writer2);
    drop(store_b);
    cleanup(&media_dir);
    cleanup(&dir);
}

/// #7 前缀保留 + 纯字符串：ep / promote / mm 三种 id 均为字符串、非空、前缀不变。
#[test]
fn id_prefixes_preserved_and_plain_strings() {
    let _g = db_guard();
    let cfg = admin_cfg();
    let dir = fresh_dir("prefixes_base");
    let store = OverGraphStore::open(&dir).expect("open tmp store");
    let writer = writer_with_base(store, "p9");
    let ctx = make_ctx(Box::new(writer));

    let ep = handle(
        post("/memories/episodes", r#"{"content":"p","source":"user"}"#),
        &cfg,
        &ctx,
    );
    let ep_id = serde_json::from_str::<Value>(&ep.body).unwrap()["episode_id"]
        .as_str()
        .unwrap()
        .to_string();

    let pr = handle(
        post(
            "/memories/promote",
            &format!(r#"{{"episode_id":"{ep_id}"}}"#),
        ),
        &cfg,
        &ctx,
    );
    let pr_id = serde_json::from_str::<Value>(&pr.body).unwrap()["episode_id"]
        .as_str()
        .unwrap()
        .to_string();

    let mm = handle(
        post("/memories/multimodal", r#"{"text":"m","source":"user"}"#),
        &cfg,
        &ctx,
    );
    let mm_id = serde_json::from_str::<Value>(&mm.body).unwrap()["episode_id"]
        .as_str()
        .unwrap()
        .to_string();

    for (label, id, prefix) in [
        ("episode", &ep_id, "ep:"),
        ("promote", &pr_id, "promote:"),
        ("multimodal", &mm_id, "mm:"),
    ] {
        assert!(!id.is_empty(), "{label} id 必须非空");
        assert!(id.starts_with(prefix), "{label} 前缀应保留 {prefix}: {id}");
        assert!(id.contains(":p9:"), "{label} 应含注入的 base: {id}");
    }

    drop(ctx);
    cleanup(&dir);
}
