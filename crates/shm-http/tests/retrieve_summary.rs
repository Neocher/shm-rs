//! TASK-20261229-04（R8W-4）— 检索结果项富化（`NodeSummary` + enriched 序列化器，T1–T10）。
//!
//! hermetic：DB 落 `temp_dir()`（硬拒绝生产 `data/`）；embed 用 `FixedEmbedder`；
//! 不联网、不起 socket。overgraph 全局参与者池 + 异步 drop → DB 打开测试用全局 Mutex 串行化。

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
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
    store: &Arc<OverGraphStore>,
    key: &str,
    pairs: &[(&str, PropValue)],
    vec: Vec<f32>,
) {
    let mut p = Props::new();
    for (k, v) in pairs {
        p.insert((*k).to_string(), v.clone());
    }
    store
        .as_ref()
        .clone()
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
fn open_dense(name: &str) -> (Arc<OverGraphStore>, PathBuf) {
    let dir = fresh_dir(name);
    let path = dir.join("shm_overgraph_db");
    let store = OverGraphStore::open_dense(&path).expect("open_dense");
    (Arc::new(store), dir)
}

fn flush(store: &Arc<OverGraphStore>) {
    store.as_ref().clone().flush().expect("flush");
}

/// T1/T2/T7 共用语料：单个 EpisodeNode `e0`（content "hello"、source "user"、
/// created_at 1000.0、tau_initial 0.42、无 tau_value prop）+ one_hot(0) 向量。
fn hello_corpus(name: &str) -> (Arc<OverGraphStore>, PathBuf) {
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

fn default_clock() -> Arc<dyn Clock> {
    Arc::new(FixedClock::new(0))
}

fn ctx_with(store: Box<dyn StoreBackend>, retrieval: Box<dyn RetrievalBackend>) -> AppContext {
    ctx_with_clock(store, retrieval, default_clock())
}

/// R9-8：可注入时钟版本（`ctx.now()` → `tau_value` 的 `now` 入参）。
fn ctx_with_clock(
    store: Box<dyn StoreBackend>,
    retrieval: Box<dyn RetrievalBackend>,
    clock: Arc<dyn Clock>,
) -> AppContext {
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
            clock,
        ),
        working_memory: shm_http::WorkingMemory::new(),
        dream: shm_http::DreamShared::default(),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}

fn post(path: &str, body: &str) -> HttpRequest {
    HttpRequest::new("POST", path)
        .json(body)
        .header("Authorization", "Bearer secret")
}

/// 真实 OverGraph 后端上下文（`store` 与 `retrieval` 共享同一 `Arc<RefCell<..>>`）。
fn ctx_overgraph(store: &Arc<OverGraphStore>, embedder: FixedEmbedder) -> AppContext {
    let store_backend = OverGraphStoreBackend::new(Arc::clone(store));
    let retrieval = OverGraphRetrievalBackend::new(Arc::clone(store), Box::new(embedder));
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
    let clock: Arc<dyn BudgetClock> = Arc::new(ManualClock::new(0.0));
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

    let _ = store.as_ref().clone().close();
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
    // R9-8：τ 由 (now, created_at) 实时计算（TauConfig::default(): τ0=1.0 / decay=1800s / Exp）。
    // 本用例 now=0（FixedClock::new(0)）、created_at=1000 → dt=max(0,-1000)=0 → τ=1.0。
    assert_eq!(item["tau_value"].as_f64(), Some(1.0));
    assert_eq!(
        item["retrieval_level"],
        Value::String("l1_faiss".to_string())
    );
    assert_eq!(item["risk_level"], Value::String("none".to_string()));
    assert!(item["hyperedge_id"].is_null(), "hyperedge_id 恒 null");
    assert!(item["community_id"].is_null(), "community_id 恒 null");
    assert!(item["modality"].is_null(), "modality 恒 null");

    let _ = store.as_ref().clone().close();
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

    let _ = store.as_ref().clone().close();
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
    let store_backend = OverGraphStoreBackend::new(Arc::clone(&store));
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

    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

// ── T6：store 关闭/读失败 → 该项回退 legacy，响应仍 200 ──────────────────────

#[test]
fn t6_closed_store_falls_back_to_legacy_and_stays_200() {
    let _g = db_guard();
    let (store, dir) = hello_corpus("t6");
    store.as_ref().clone().close().expect("close");
    let store_backend = OverGraphStoreBackend::new(Arc::clone(&store));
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

    let _ = store.as_ref().clone().close();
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

    let _ = store.as_ref().clone().close();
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

    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

// ── R9-8：tau_value 实时重算（不读 prop）+ retrieval_level 按通道映射 ───────────

/// R9-8：带注入时钟的 OverGraph 上下文（`ctx.now()` → `tau_value` 的 `now`）。
fn ctx_overgraph_clock(
    store: &Arc<OverGraphStore>,
    embedder: FixedEmbedder,
    now: u64,
) -> AppContext {
    let store_backend = OverGraphStoreBackend::new(Arc::clone(store));
    let retrieval = OverGraphRetrievalBackend::new(Arc::clone(store), Box::new(embedder));
    ctx_with_clock(
        Box::new(store_backend),
        Box::new(retrieval),
        Arc::new(FixedClock::new(now)),
    )
}

/// R9-8：三路可控候选源（用于 `retrieval_level` 按 `FusedItem.sources` 映射断言）。
struct MultiChannelSource {
    vector: Vec<Candidate>,
    bm25: Vec<Candidate>,
    entity: Vec<Candidate>,
}

impl CandidateSource for MultiChannelSource {
    fn vector(&self, _q: &str) -> Vec<Candidate> {
        self.vector.clone()
    }
    fn bm25(&self, _q: &str) -> Vec<Candidate> {
        self.bm25.clone()
    }
    fn entity(&self, _q: &str) -> Vec<Candidate> {
        self.entity.clone()
    }
}

fn cand(id: &str) -> Candidate {
    Candidate {
        node_id: id.to_string(),
        score: 0.9,
    }
}

fn ctx_fusion_multi_clock(
    store: Box<dyn StoreBackend>,
    source: MultiChannelSource,
    now: u64,
) -> AppContext {
    let clock: Arc<dyn BudgetClock> = Arc::new(ManualClock::new(0.0));
    let retrieval = FusionRetrievalBackend::new(Box::new(source), clock);
    ctx_with_clock(store, Box::new(retrieval), Arc::new(FixedClock::new(now)))
}

/// 建单节点 `m0` 语料（`content` + 可选 `created_at`），flush；返回 (store, dir)。
fn multi_corpus(name: &str, created_at: Option<f64>) -> (Arc<OverGraphStore>, PathBuf) {
    let (store, dir) = open_dense(name);
    let mut pairs: Vec<(&str, PropValue)> = vec![("content", str_prop("c"))];
    if let Some(ts) = created_at {
        pairs.push(("created_at", PropValue::Float(ts)));
    }
    upsert_episode(&store, "m0", &pairs, one_hot(0));
    flush(&store);
    (store, dir)
}

/// 经 FusionRetrievalBackend 走 `/memories/retrieve`，返回 `m0` 项的 JSON。
fn retrieve_m0(
    store: &Arc<OverGraphStore>,
    source: MultiChannelSource,
    now: u64,
) -> (String, Value) {
    let ctx = ctx_fusion_multi_clock(
        Box::new(OverGraphStoreBackend::new(Arc::clone(store))),
        source,
        now,
    );
    let resp = handle(
        post("/memories/retrieve", r#"{"query":"q"}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert!(
        !resp.body.contains("NaN") && !resp.body.contains("Inf"),
        "JSON 不得含 NaN/Inf: {}",
        resp.body
    );
    let results = results_of(&resp);
    let item = results
        .as_array()
        .expect("array")
        .iter()
        .find(|r| r["node_id"] == Value::String("m0".to_string()))
        .expect("m0")
        .clone();
    (resp.body, item)
}

// ── T10（重写，R9-8）：τ 由 (now, created_at) 现算，不读 tau_value / tau_initial prop ──

#[test]
fn t10_tau_computed_from_now_and_created_at_not_props() {
    let _g = db_guard();
    let (store, dir) = open_dense("t10");
    // t_props：显式 tau_value=0.5 / tau_initial=0.9 / 无 created_at → 仍按 (now, 0.0) 算。
    upsert_episode(
        &store,
        "t_props",
        &[
            ("content", str_prop("c0")),
            ("tau_value", PropValue::Float(0.5)),
            ("tau_initial", PropValue::Float(0.9)),
        ],
        one_hot(0),
    );
    // t_ts：tau_value=0.5 + created_at=1000 → 按 (now, 1000) 算。
    upsert_episode(
        &store,
        "t_ts",
        &[
            ("content", str_prop("c1")),
            ("tau_value", PropValue::Float(0.5)),
            ("created_at", PropValue::Float(1000.0)),
        ],
        one_hot(1),
    );
    flush(&store);

    // now=0：t_props dt=max(0,0-0)=0 → 1.0（不读 prop 0.5/0.9）；t_ts dt=0 → 1.0。
    let ctx0 = ctx_overgraph_clock(&store, fixed_embedder(&[("q0", 0), ("q1", 1)]), 0);
    let resp0 = handle(
        post("/memories/retrieve", r#"{"query":"q0"}"#),
        &admin_cfg(),
        &ctx0,
    );
    assert_eq!(resp0.status, 200, "body={}", resp0.body);
    let res0 = results_of(&resp0);
    let it0 = res0
        .as_array()
        .expect("array")
        .iter()
        .find(|r| r["node_id"] == Value::String("t_props".to_string()))
        .expect("t_props")
        .clone();
    assert_eq!(
        it0["tau_value"].as_f64(),
        Some(1.0),
        "τ 应按 (now=0, created_at=0) 算 = 1.0，不读 tau_value prop(0.5)/tau_initial(0.9)"
    );

    let resp1 = handle(
        post("/memories/retrieve", r#"{"query":"q1"}"#),
        &admin_cfg(),
        &ctx0,
    );
    assert_eq!(resp1.status, 200, "body={}", resp1.body);
    let res1 = results_of(&resp1);
    let it1 = res1
        .as_array()
        .expect("array")
        .iter()
        .find(|r| r["node_id"] == Value::String("t_ts".to_string()))
        .expect("t_ts")
        .clone();
    assert_eq!(
        it1["tau_value"].as_f64().map(|t| (t - 1.0).abs() < 1e-12),
        Some(true),
        "τ 应按 (now=0, created_at=1000) 算 = 1.0，不读 tau_value prop(0.5)"
    );

    // now=3600：t_props（created_at 缺省 0.0）→ dt=3600 → exp(-2)。
    let ctx3600 = ctx_overgraph_clock(&store, fixed_embedder(&[("q0", 0)]), 3600);
    let resp2 = handle(
        post("/memories/retrieve", r#"{"query":"q0"}"#),
        &admin_cfg(),
        &ctx3600,
    );
    assert_eq!(resp2.status, 200, "body={}", resp2.body);
    let res2 = results_of(&resp2);
    let it2 = res2
        .as_array()
        .expect("array")
        .iter()
        .find(|r| r["node_id"] == Value::String("t_props".to_string()))
        .expect("t_props")
        .clone();
    let exp2 = (-2.0f64).exp();
    let got2 = it2["tau_value"].as_f64().expect("tau");
    assert!(
        (got2 - exp2).abs() < 1e-12,
        "created_at 缺省 0.0、now=3600 → exp(-2)={exp2}, got={got2}"
    );

    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

// ── T-11..T-13：τ 的边界与公式 ──────────────────────────────────────────────

#[test]
fn t11_tau_created_at_after_now_is_one() {
    let _g = db_guard();
    // now=0，created_at=1000（> now）→ dt 钳到 0 → τ=1.0。
    let (store, dir) = multi_corpus("t11", Some(1000.0));
    let (_, item) = retrieve_m0(
        &store,
        MultiChannelSource {
            vector: vec![cand("m0")],
            bm25: vec![],
            entity: vec![],
        },
        0,
    );
    assert_eq!(item["tau_value"].as_f64(), Some(1.0));
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

#[test]
fn t12_tau_exp_formula_exact() {
    let _g = db_guard();
    // now=2000，created_at=1000 → dt=1000 → exp(-1000/1800)。
    let (store, dir) = multi_corpus("t12", Some(1000.0));
    let (_, item) = retrieve_m0(
        &store,
        MultiChannelSource {
            vector: vec![cand("m0")],
            bm25: vec![],
            entity: vec![],
        },
        2000,
    );
    let expected = (-1000.0f64 / 1800.0).exp();
    let got = item["tau_value"].as_f64().expect("tau");
    assert!(
        (got - expected).abs() < 1e-12,
        "exp(-1000/1800)={expected}, got={got}"
    );
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

#[test]
fn t13_tau_now_equals_created_at_is_one() {
    let _g = db_guard();
    // now == created_at → dt=0 → τ=1.0。
    let (store, dir) = multi_corpus("t13", Some(1000.0));
    let (_, item) = retrieve_m0(
        &store,
        MultiChannelSource {
            vector: vec![cand("m0")],
            bm25: vec![],
            entity: vec![],
        },
        1000,
    );
    assert_eq!(item["tau_value"].as_f64(), Some(1.0));
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

// ── T-14：created_at 缺省（0.0）语义 + 新鲜/老节点 τ ─────────────────────────

#[test]
fn t14_tau_fresh_old_and_missing_created_at() {
    let _g = db_guard();
    // 新鲜：created_at = now - 60 → exp(-60/1800) ≈ 0.9672。
    let (store, dir) = multi_corpus("t14a", Some(99940.0));
    let (_, item) = retrieve_m0(
        &store,
        MultiChannelSource {
            vector: vec![cand("m0")],
            bm25: vec![],
            entity: vec![],
        },
        100000,
    );
    let expected = (-60.0f64 / 1800.0).exp();
    let got = item["tau_value"].as_f64().expect("tau");
    assert!(
        (got - expected).abs() < 1e-9,
        "fresh: exp(-60/1800)={expected}, got={got}"
    );
    assert!((got - 0.9672).abs() < 1e-3, "≈0.9672, got={got}");
    let _ = store.as_ref().clone().close();
    cleanup(&dir);

    // 老：created_at = now - 86400 → exp(-48) ≈ 1.4e-21 < 1e-20。
    let (store, dir) = multi_corpus("t14b", Some(13600.0));
    let (_, item) = retrieve_m0(
        &store,
        MultiChannelSource {
            vector: vec![cand("m0")],
            bm25: vec![],
            entity: vec![],
        },
        100000,
    );
    let got = item["tau_value"].as_f64().expect("tau");
    assert!(got < 1e-20, "old: τ 应 < 1e-20, got={got}");
    let _ = store.as_ref().clone().close();
    cleanup(&dir);

    // 缺省 created_at（0.0）：now=200000 → exp(-111.1) ≈ 0（< 1e-20）。
    let (store, dir) = multi_corpus("t14c", None);
    let (_, item) = retrieve_m0(
        &store,
        MultiChannelSource {
            vector: vec![cand("m0")],
            bm25: vec![],
            entity: vec![],
        },
        200000,
    );
    let got = item["tau_value"].as_f64().expect("tau");
    assert!(
        got < 1e-20,
        "created_at 缺省 0.0、now=200000 → τ≈0 (<1e-20), got={got}"
    );
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

// ── T-15..T-18 + 0b011：retrieval_level 按 FusedItem.sources 映射（HTTP 路径）──

#[test]
fn t15_vector_only_maps_l1_faiss() {
    let _g = db_guard();
    let (store, dir) = multi_corpus("t15", Some(1000.0));
    let (_, item) = retrieve_m0(
        &store,
        MultiChannelSource {
            vector: vec![cand("m0")],
            bm25: vec![],
            entity: vec![],
        },
        0,
    );
    assert_eq!(
        item["retrieval_level"],
        Value::String("l1_faiss".to_string())
    );
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

#[test]
fn t16_bm25_only_maps_bm25() {
    let _g = db_guard();
    let (store, dir) = multi_corpus("t16", Some(1000.0));
    let (_, item) = retrieve_m0(
        &store,
        MultiChannelSource {
            vector: vec![],
            bm25: vec![cand("m0")],
            entity: vec![],
        },
        0,
    );
    assert_eq!(item["retrieval_level"], Value::String("bm25".to_string()));
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

#[test]
fn t17_entity_only_maps_entity_match() {
    let _g = db_guard();
    let (store, dir) = multi_corpus("t17", Some(1000.0));
    let (_, item) = retrieve_m0(
        &store,
        MultiChannelSource {
            vector: vec![],
            bm25: vec![],
            entity: vec![cand("m0")],
        },
        0,
    );
    assert_eq!(
        item["retrieval_level"],
        Value::String("entity_match".to_string())
    );
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

#[test]
fn t18_multi_bit_maps_fusion_multi() {
    let _g = db_guard();
    // vector + bm25（0b011）→ fusion_multi。
    let (store, dir) = multi_corpus("t18a", Some(1000.0));
    let (_, item) = retrieve_m0(
        &store,
        MultiChannelSource {
            vector: vec![cand("m0")],
            bm25: vec![cand("m0")],
            entity: vec![],
        },
        0,
    );
    assert_eq!(
        item["retrieval_level"],
        Value::String("fusion_multi".to_string())
    );
    let _ = store.as_ref().clone().close();
    cleanup(&dir);

    // vector + bm25 + entity（0b111）→ fusion_multi。
    let (store, dir) = multi_corpus("t18b", Some(1000.0));
    let (_, item) = retrieve_m0(
        &store,
        MultiChannelSource {
            vector: vec![cand("m0")],
            bm25: vec![cand("m0")],
            entity: vec![cand("m0")],
        },
        0,
    );
    assert_eq!(
        item["retrieval_level"],
        Value::String("fusion_multi".to_string())
    );
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

// ── T-20：顶层恰 {results,degraded,strategy,query}（R9-8 不动项守护）──────────

#[test]
fn t20_top_level_keys_unchanged() {
    let _g = db_guard();
    let (store, dir) = multi_corpus("t20", Some(1000.0));
    let (body, _) = retrieve_m0(
        &store,
        MultiChannelSource {
            vector: vec![cand("m0")],
            bm25: vec![],
            entity: vec![],
        },
        2000,
    );
    let v: Value = serde_json::from_str(&body).expect("JSON");
    assert_eq!(
        sorted_keys(&v),
        vec![
            "degraded".to_string(),
            "query".to_string(),
            "results".to_string(),
            "strategy".to_string()
        ]
    );
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

// ── 纯函数：retrieval_level_of 映射表 + tau 有限性守卫 ─────────────────────────

#[test]
fn t21_retrieval_level_of_table_and_high_bit_mask() {
    use shm_http::handlers::retrieval_level_of;
    assert_eq!(retrieval_level_of(0b001), "l1_faiss");
    assert_eq!(retrieval_level_of(0b010), "bm25");
    assert_eq!(retrieval_level_of(0b100), "entity_match");
    assert_eq!(retrieval_level_of(0b1000), "graph_expansion");
    assert_eq!(retrieval_level_of(0b011), "fusion_multi");
    assert_eq!(retrieval_level_of(0b111), "fusion_multi");
    assert_eq!(retrieval_level_of(0b000), "hypergraph");
    // 未知高位 bit 忽略（先 mask 0b1111）。
    assert_eq!(retrieval_level_of(0b10001), "l1_faiss");
    assert_eq!(retrieval_level_of(0b11111), "fusion_multi");
    assert_eq!(retrieval_level_of(0b10000), "hypergraph");
}

#[test]
fn t22_tau_finite_guard_no_nan_inf() {
    use shm_http::handlers::tau_for_item;
    // 非有限输入 → 0.0（不 panic、不出 NaN/Inf）。
    assert_eq!(tau_for_item(f64::NAN, 1000.0), 0.0);
    assert_eq!(tau_for_item(1000.0, f64::NAN), 0.0);
    assert_eq!(tau_for_item(f64::INFINITY, 0.0), 0.0);
    assert_eq!(tau_for_item(0.0, f64::INFINITY), 0.0);
    assert_eq!(tau_for_item(f64::NEG_INFINITY, f64::NAN), 0.0);
    // 有限输入 → 结果有限且 ∈ [0,1]。
    for t in [
        tau_for_item(0.0, 0.0),
        tau_for_item(0.0, 1000.0),
        tau_for_item(1e12, 0.0),
        tau_for_item(-1e12, 1e12),
        tau_for_item(2000.0, 1000.0),
    ] {
        assert!(t.is_finite() && (0.0..=1.0).contains(&t), "τ={t}");
    }
}
