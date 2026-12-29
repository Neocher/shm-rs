//! TASK-20261229-04（R8W-4）— 检索结果项富化（`NodeSummary` + enriched 序列化器，T1–T10）。
//!
//! hermetic：DB 落 `temp_dir()`（硬拒绝生产 `data/`）；embed 用 `FixedEmbedder`；
//! 不联网、不起 socket。overgraph 全局参与者池 + 异步 drop → DB 打开测试用全局 Mutex 串行化。

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use serde_json::Value;
use shm_http::{
    AppContext, CandidateSource, Clock, FixedClock, FixedEmbedder, FusionRetrievalBackend,
    HttpConfig, HttpRequest, InMemoryStoreBackend, InMemoryWriterBackend,
    OverGraphRetrievalBackend, OverGraphStoreBackend, RateLimitConfig, RateLimiter,
    RetrievalBackend, StoreBackend, TokenInfo, handle,
};
use shm_retrieval::{Candidate, Clock as BudgetClock, ManualClock};
use shm_store::{NodeLabel, PropValue, Props, Query, Store};
use shm_store_overgraph::{DENSE_DIM, OverGraphStore};

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);
static DB_SERIAL: Mutex<()> = Mutex::new(());

fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

/// 唯一 tmp 目录（硬拒绝生产 `data/shm_overgraph_db` 路径）。
fn fresh_dir(name: &str) -> PathBuf {
    let n = DIR_SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "shm_r8w4_retr_{}_{}_{}",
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
        "retrieve_summary 测试目录必须落在 tmp，不得指向生产 data/"
    );
    std::fs::create_dir_all(&dir).expect("create tmp dir");
    dir
}

fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

fn one_hot(i: usize) -> Vec<f32> {
    let mut v = vec![0.0f32; DENSE_DIM];
    v[i] = 1.0;
    v
}

fn fixed_embedder(pairs: &[(&str, usize)]) -> FixedEmbedder {
    let mut map: BTreeMap<String, Vec<f32>> = BTreeMap::new();
    for (k, i) in pairs {
        map.insert((*k).to_string(), one_hot(*i));
    }
    FixedEmbedder::from_pairs(map)
}

fn upsert_episode(
    store: &Rc<RefCell<OverGraphStore>>,
    key: &str,
    pairs: &[(&str, PropValue)],
    vec: Vec<f32>,
) {
    let mut p = Props::new();
    for (k, v) in pairs {
        p.insert((*k).to_string(), v.clone());
    }
    store
        .borrow_mut()
        .execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: key.to_string(),
            props: p,
            dense_vector: Some(vec),
        })
        .expect("UpsertNode");
}

fn str_prop(s: &str) -> PropValue {
    PropValue::Str(s.to_string())
}

/// 打开 tmp dense DB（`open_dense`，512 维 Cosine；空库）。
fn open_dense(name: &str) -> (Rc<RefCell<OverGraphStore>>, PathBuf) {
    let dir = fresh_dir(name);
    let path = dir.join("shm_overgraph_db");
    let store = OverGraphStore::open_dense(&path).expect("open_dense");
    (Rc::new(RefCell::new(store)), dir)
}

fn flush(store: &Rc<RefCell<OverGraphStore>>) {
    store.borrow_mut().flush().expect("flush");
}

/// T1/T2/T7 共用语料：单个 EpisodeNode `e0`（content "hello"、source "user"、
/// created_at 1000.0、tau_initial 0.42、无 tau_value prop）+ one_hot(0) 向量。
fn hello_corpus(name: &str) -> (Rc<RefCell<OverGraphStore>>, PathBuf) {
    let (store, dir) = open_dense(name);
    upsert_episode(
        &store,
        "e0",
        &[
            ("id", str_prop("e0")),
            ("content", str_prop("hello")),
            ("source", str_prop("user")),
            ("created_at", PropValue::Float(1000.0)),
            ("tau_initial", PropValue::Float(0.42)),
        ],
        one_hot(0),
    );
    flush(&store);
    (store, dir)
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

fn default_clock() -> Rc<dyn Clock> {
    Rc::new(FixedClock::new(0))
}

fn ctx_with(store: Box<dyn StoreBackend>, retrieval: Box<dyn RetrievalBackend>) -> AppContext {
    AppContext {
        store,
        retrieval,
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(
            RateLimitConfig {
                window: 60,
                max: 100,
                retry_after: 60,
            },
            default_clock(),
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

/// 真实 OverGraph 后端上下文（`store` 与 `retrieval` 共享同一 `Rc<RefCell<..>>`）。
fn ctx_overgraph(store: &Rc<RefCell<OverGraphStore>>, embedder: FixedEmbedder) -> AppContext {
    let store_backend = OverGraphStoreBackend::new(Rc::clone(store));
    let retrieval = OverGraphRetrievalBackend::new(Rc::clone(store), Box::new(embedder));
    ctx_with(Box::new(store_backend), Box::new(retrieval))
}

/// 固定向量通道候选源（其余两路空）。
struct FixedCandidateSource {
    vector: Vec<Candidate>,
}

impl CandidateSource for FixedCandidateSource {
    fn vector(&self, _q: &str) -> Vec<Candidate> {
        self.vector.clone()
    }
    fn bm25(&self, _q: &str) -> Vec<Candidate> {
        Vec::new()
    }
    fn entity(&self, _q: &str) -> Vec<Candidate> {
        Vec::new()
    }
}

fn ctx_fusion(store: Box<dyn StoreBackend>, ids: &[&str]) -> AppContext {
    let clock: Rc<dyn BudgetClock> = Rc::new(ManualClock::new(0.0));
    let source = FixedCandidateSource {
        vector: ids
            .iter()
            .map(|id| Candidate {
                node_id: (*id).to_string(),
                score: 0.9,
            })
            .collect(),
    };
    let retrieval = FusionRetrievalBackend::new(Box::new(source), clock);
    ctx_with(store, Box::new(retrieval))
}

fn obj(v: &Value) -> &serde_json::Map<String, Value> {
    v.as_object().expect("JSON object")
}

fn sorted_keys(v: &Value) -> Vec<String> {
    let mut keys: Vec<String> = obj(v).keys().cloned().collect();
    keys.sort_unstable();
    keys
}

fn results_of(resp: &shm_http::HttpResponse) -> Value {
    let v: Value = serde_json::from_str(&resp.body).expect("response JSON");
    v["results"].clone()
}

// ── T1：retrieve 命中项 11 字段齐全 + content 从 props 读 + 字段顺序 ──────────

#[test]
fn t1_retrieve_item_has_eleven_fields_with_content() {
    let _g = db_guard();
    let (store, dir) = hello_corpus("t1");
    let ctx = ctx_overgraph(&store, fixed_embedder(&[("q", 0)]));
    let resp = handle(
        post("/memories/retrieve", r#"{"query":"q"}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);

    let results = results_of(&resp);
    let arr = results.as_array().expect("results array");
    let item = arr
        .iter()
        .find(|r| r["node_id"] == Value::String("e0".to_string()))
        .expect("e0 in results");
    assert_eq!(sorted_keys(item), {
        let mut k = vec![
            "node_id",
            "content",
            "score",
            "tau_value",
            "source",
            "hyperedge_id",
            "community_id",
            "created_at",
            "retrieval_level",
            "risk_level",
            "modality",
        ];
        k.sort_unstable();
        k.into_iter().map(str::to_string).collect::<Vec<String>>()
    });
    assert_eq!(item["content"], Value::String("hello".to_string()));
    assert!(item["score"].is_number(), "score 应为数字");

    // 原始 body 中字段顺序与设计一致（T1：11 字段顺序）。
    let order = [
        "\"node_id\"",
        "\"content\"",
        "\"score\"",
        "\"tau_value\"",
        "\"source\"",
        "\"hyperedge_id\"",
        "\"community_id\"",
        "\"created_at\"",
        "\"retrieval_level\"",
        "\"risk_level\"",
        "\"modality\"",
    ];
    let mut last = 0usize;
    for k in order {
        let pos = resp.body.find(k).unwrap_or_else(|| panic!("缺少字段 {k}"));
        assert!(pos >= last, "字段顺序错：{k}");
        last = pos;
    }

    let _ = store.borrow_mut().close();
    cleanup(&dir);
}

// ── T2：11 字段逐项取值（硬编码 / null / props 读）──────────────────────────

#[test]
fn t2_retrieve_item_field_values() {
    let _g = db_guard();
    let (store, dir) = hello_corpus("t2");
    let ctx = ctx_overgraph(&store, fixed_embedder(&[("q", 0)]));
    let resp = handle(
        post("/memories/retrieve", r#"{"query":"q"}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let results = results_of(&resp);
    let item = results
        .as_array()
        .expect("array")
        .iter()
        .find(|r| r["node_id"] == Value::String("e0".to_string()))
        .expect("e0")
        .clone();

    assert_eq!(item["source"], Value::String("user".to_string()));
    assert_eq!(item["created_at"].as_f64(), Some(1000.0));
    assert_eq!(item["tau_value"].as_f64(), Some(0.0));
    assert_eq!(
        item["retrieval_level"],
        Value::String("l1_faiss".to_string())
    );
    assert_eq!(item["risk_level"], Value::String("none".to_string()));
    assert!(item["hyperedge_id"].is_null(), "hyperedge_id 恒 null");
    assert!(item["community_id"].is_null(), "community_id 恒 null");
    assert!(item["modality"].is_null(), "modality 恒 null");

    let _ = store.borrow_mut().close();
    cleanup(&dir);
}

// ── T3：search_vector 命中项精确 4 键（无 sources/multi，faiss_id=0）──────────

#[test]
fn t3_search_vector_item_exact_four_keys() {
    let _g = db_guard();
    let (store, dir) = hello_corpus("t3");
    let ctx = ctx_overgraph(&store, fixed_embedder(&[("q", 0)]));
    let resp = handle(
        post("/search/vector", r#"{"query":"q"}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let results = results_of(&resp);
    let item = results
        .as_array()
        .expect("array")
        .iter()
        .find(|r| r["node_id"] == Value::String("e0".to_string()))
        .expect("e0")
        .clone();
    assert_eq!(
        sorted_keys(&item),
        vec!["content", "faiss_id", "node_id", "score"]
    );
    assert_eq!(item["content"], Value::String("hello".to_string()));
    assert_eq!(item["faiss_id"], Value::from(0));
    assert!(item["score"].is_number());
    assert!(item.get("sources").is_none(), "enriched 无 sources");
    assert!(item.get("multi").is_none(), "enriched 无 multi");

    // 原始 body 中 4 字段顺序：node_id, content, faiss_id, score。
    let order = ["\"node_id\"", "\"content\"", "\"faiss_id\"", "\"score\""];
    let mut last = 0usize;
    for k in order {
        let pos = resp.body.find(k).unwrap_or_else(|| panic!("缺少字段 {k}"));
        assert!(pos >= last, "字段顺序错：{k}");
        last = pos;
    }

    let _ = store.borrow_mut().close();
    cleanup(&dir);
}

// ── T4：InMemoryStoreBackend（summary=None）→ 仍 legacy 4 字段（零回归）───────

#[test]
fn t4_inmemory_backend_keeps_legacy_shape() {
    let _g = db_guard();
    let ctx = ctx_fusion(Box::new(InMemoryStoreBackend::default()), &["a"]);
    let resp = handle(
        post("/memories/retrieve", r#"{"query":"q"}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let results = results_of(&resp);
    let item = &results.as_array().expect("array")[0];
    assert_eq!(
        sorted_keys(item),
        vec!["multi", "node_id", "score", "sources"]
    );
    assert_eq!(item["node_id"], Value::String("a".to_string()));
    assert_eq!(item["sources"], Value::from(1));
    assert_eq!(item["multi"], Value::Bool(false));
    assert!(item.get("content").is_none(), "legacy 无 content");
}

// ── T5：OverGraph 节点缺失（GetNode 空）→ 该项回退 legacy，不崩不 5xx ─────────

#[test]
fn t5_missing_node_falls_back_to_legacy() {
    let _g = db_guard();
    let (store, dir) = hello_corpus("t5");
    let store_backend = OverGraphStoreBackend::new(Rc::clone(&store));
    let ctx = ctx_fusion(Box::new(store_backend), &["ghost"]);
    let resp = handle(
        post("/memories/retrieve", r#"{"query":"q"}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "缺失节点不应 5xx，body={}", resp.body);
    let results = results_of(&resp);
    let item = &results.as_array().expect("array")[0];
    assert_eq!(item["node_id"], Value::String("ghost".to_string()));
    assert_eq!(
        sorted_keys(item),
        vec!["multi", "node_id", "score", "sources"]
    );
    assert!(item.get("content").is_none());

    let _ = store.borrow_mut().close();
    cleanup(&dir);
}

// ── T6：store 关闭/读失败 → 该项回退 legacy，响应仍 200 ──────────────────────

#[test]
fn t6_closed_store_falls_back_to_legacy_and_stays_200() {
    let _g = db_guard();
    let (store, dir) = hello_corpus("t6");
    store.borrow_mut().close().expect("close");
    let store_backend = OverGraphStoreBackend::new(Rc::clone(&store));
    let ctx = ctx_fusion(Box::new(store_backend), &["a"]);
    let resp = handle(
        post("/memories/retrieve", r#"{"query":"q"}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "store 关闭不应 5xx，body={}", resp.body);
    let results = results_of(&resp);
    let item = &results.as_array().expect("array")[0];
    assert_eq!(item["node_id"], Value::String("a".to_string()));
    assert_eq!(
        sorted_keys(item),
        vec!["multi", "node_id", "score", "sources"]
    );
    assert!(item.get("content").is_none());

    cleanup(&dir);
}

// ── T7：retrieve 顶层仍 4 键（无 total_found / strategy_used）────────────────

#[test]
fn t7_retrieve_top_level_keys_unchanged() {
    let _g = db_guard();
    let (store, dir) = hello_corpus("t7");
    let ctx = ctx_overgraph(&store, fixed_embedder(&[("q", 0)]));
    let resp = handle(
        post("/memories/retrieve", r#"{"query":"q"}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).expect("JSON");
    assert_eq!(
        sorted_keys(&v),
        vec!["degraded", "query", "results", "strategy"]
    );
    assert!(v.get("total_found").is_none());
    assert!(v.get("strategy_used").is_none());

    let _ = store.borrow_mut().close();
    cleanup(&dir);
}

// ── T8：search_vector 顶层仍 2 键 {results,faiss_id} ──────────────────────────

#[test]
fn t8_search_vector_top_level_keys_unchanged() {
    let _g = db_guard();
    let (store, dir) = hello_corpus("t8");
    let ctx = ctx_overgraph(&store, fixed_embedder(&[("q", 0)]));
    let resp = handle(
        post("/search/vector", r#"{"query":"q"}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).expect("JSON");
    assert_eq!(sorted_keys(&v), vec!["faiss_id", "results"]);
    assert_eq!(v["faiss_id"], Value::from(0));

    let _ = store.borrow_mut().close();
    cleanup(&dir);
}

// ── T9：content 含引号 / 反斜杠 / emoji → JSON 转义正确 ──────────────────────

#[test]
fn t9_content_json_escaping() {
    let _g = db_guard();
    let content = "he said \"hi\" \\ 😀";
    let (store, dir) = open_dense("t9");
    upsert_episode(
        &store,
        "e9",
        &[
            ("id", str_prop("e9")),
            ("content", str_prop(content)),
            ("source", str_prop("user")),
        ],
        one_hot(0),
    );
    flush(&store);
    let ctx = ctx_overgraph(&store, fixed_embedder(&[("q", 0)]));
    let resp = handle(
        post("/memories/retrieve", r#"{"query":"q"}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    // 原始 body 必须含转义后的 \" 与 \\（不破坏 JSON 语法）。
    assert!(resp.body.contains("\\\""), "引号应转义，body={}", resp.body);
    assert!(
        resp.body.contains("\\\\"),
        "反斜杠应转义，body={}",
        resp.body
    );
    let results = results_of(&resp);
    let item = results
        .as_array()
        .expect("array")
        .iter()
        .find(|r| r["node_id"] == Value::String("e9".to_string()))
        .expect("e9")
        .clone();
    assert_eq!(item["content"], Value::String(content.to_string()));

    let _ = store.borrow_mut().close();
    cleanup(&dir);
}

// ── T10：tau_value prop 缺省 → 0.0（写只存 tau_initial 不存 tau_value）────────

#[test]
fn t10_tau_value_defaults_to_zero() {
    let _g = db_guard();
    let (store, dir) = open_dense("t10");
    // t_default：只有 tau_initial（无 tau_value prop）→ 0.0。
    upsert_episode(
        &store,
        "t_default",
        &[
            ("content", str_prop("c0")),
            ("tau_initial", PropValue::Float(0.9)),
        ],
        one_hot(0),
    );
    // t_set：显式 tau_value=0.5 → 读 props["tau_value"]。
    upsert_episode(
        &store,
        "t_set",
        &[
            ("content", str_prop("c1")),
            ("tau_value", PropValue::Float(0.5)),
        ],
        one_hot(1),
    );
    flush(&store);
    let ctx = ctx_overgraph(&store, fixed_embedder(&[("q0", 0), ("q1", 1)]));

    let resp0 = handle(
        post("/memories/retrieve", r#"{"query":"q0"}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp0.status, 200, "body={}", resp0.body);
    let res0 = results_of(&resp0);
    let it0 = res0
        .as_array()
        .expect("array")
        .iter()
        .find(|r| r["node_id"] == Value::String("t_default".to_string()))
        .expect("t_default")
        .clone();
    assert_eq!(
        it0["tau_value"].as_f64(),
        Some(0.0),
        "缺省 tau_value 应为 0.0"
    );

    let resp1 = handle(
        post("/memories/retrieve", r#"{"query":"q1"}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp1.status, 200, "body={}", resp1.body);
    let res1 = results_of(&resp1);
    let it1 = res1
        .as_array()
        .expect("array")
        .iter()
        .find(|r| r["node_id"] == Value::String("t_set".to_string()))
        .expect("t_set")
        .clone();
    assert_eq!(
        it1["tau_value"].as_f64(),
        Some(0.5),
        "显式 tau_value 应从 props 读"
    );

    let _ = store.borrow_mut().close();
    cleanup(&dir);
}
