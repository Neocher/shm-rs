//! TASK-20261229-09（R9-2）— 检索批量取节点断言（B1–B6）。
//!
//! hermetic：DB 落 `temp_dir()`（硬拒绝生产 `data/shm_overgraph_db`）；不联网、不起
//! socket；DB 打开测试用全局 Mutex 串行化（overgraph 全局参与者池 + 异步 drop）。

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use serde_json::Value;
use shm_http::{
    AppContext, CandidateSource, Clock, FixedClock, HttpConfig, HttpRequest, InMemoryWriterBackend,
    NodeSummary, OverGraphStoreBackend, RateLimitConfig, RateLimiter, RetrievalBackend,
    RetrieveRequest, RetrieveResult, SearchError, StoreBackend, TokenInfo, VectorResult, handle,
};
use shm_retrieval::{Candidate, FusedItem, SRC_VECTOR};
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
        "shm_r92_retr_{}_{}_{}",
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
        "retrieve_batch 测试目录必须落在 tmp，不得指向生产 data/"
    );
    std::fs::create_dir_all(&dir).expect("create tmp dir");
    dir
}

fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

fn str_prop(s: &str) -> PropValue {
    PropValue::Str(s.to_string())
}

/// 打开 tmp dense DB（512 维 Cosine；空库）。
fn open_dense(name: &str) -> (Arc<OverGraphStore>, PathBuf) {
    let dir = fresh_dir(name);
    let path = dir.join("shm_overgraph_db");
    let store = OverGraphStore::open_dense(&path).expect("open_dense");
    (Arc::new(store), dir)
}

fn upsert_episode(store: &Arc<OverGraphStore>, key: &str, content: &str, created_at: f64) {
    let mut p = Props::new();
    p.insert("id".to_string(), str_prop(key));
    p.insert("content".to_string(), str_prop(content));
    p.insert("source".to_string(), str_prop("user"));
    p.insert("created_at".to_string(), PropValue::Float(created_at));
    p.insert("tau_value".to_string(), PropValue::Float(0.5));
    store
        .as_ref()
        .clone()
        .execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: key.to_string(),
            props: p,
            dense_vector: Some(vec![0.0f32; DENSE_DIM]),
        })
        .expect("UpsertNode");
}

/// 构造 N 个 EpisodeNode（`prefix` + 0..N）并 flush。
fn corpus(name: &str, ids: &[String]) -> (Arc<OverGraphStore>, PathBuf) {
    let (store, dir) = open_dense(name);
    for (i, id) in ids.iter().enumerate() {
        upsert_episode(&store, id, &format!("c{i}"), 1000.0 + i as f64);
    }
    store.as_ref().clone().flush().expect("flush");
    (store, dir)
}

fn ids_e0_through_e19() -> Vec<String> {
    (0..20).map(|i| format!("e{i}")).collect()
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
        passages: None,
        usage: None,
    }
}

fn post(path: &str, body: &str) -> HttpRequest {
    HttpRequest::new("POST", path)
        .json(body)
        .header("Authorization", "Bearer secret")
}

fn obj(v: &Value) -> &serde_json::Map<String, Value> {
    v.as_object().expect("JSON object")
}

fn sorted_keys(v: &Value) -> Vec<String> {
    let mut keys: Vec<String> = obj(v).keys().cloned().collect();
    keys.sort_unstable();
    keys
}

fn body_json(resp: &shm_http::HttpResponse) -> Value {
    serde_json::from_str(&resp.body).expect("response JSON")
}

/// 计数包装：委托给 `OverGraphStoreBackend`，分别统计 `node_summary` / `node_summaries` 调用。
struct CountingStoreBackend {
    inner: OverGraphStoreBackend,
    summary_calls: Arc<AtomicUsize>,
    summaries_calls: Arc<AtomicUsize>,
}

impl CountingStoreBackend {
    fn new(store: Arc<OverGraphStore>) -> (Self, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let summary_calls = Arc::new(AtomicUsize::new(0));
        let summaries_calls = Arc::new(AtomicUsize::new(0));
        (
            Self {
                inner: OverGraphStoreBackend::new(store),
                summary_calls: Arc::clone(&summary_calls),
                summaries_calls: Arc::clone(&summaries_calls),
            },
            summary_calls,
            summaries_calls,
        )
    }
}

impl StoreBackend for CountingStoreBackend {
    fn node_exists(&self, id: &str) -> bool {
        self.inner.node_exists(id)
    }

    fn node_summary(&self, id: &str) -> Option<NodeSummary> {
        self.summary_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.node_summary(id)
    }

    fn node_summaries(&self, ids: &[String]) -> Vec<Option<NodeSummary>> {
        self.summaries_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.node_summaries(ids)
    }
}

/// 逐条单读包装：`node_summaries` 用 trait 默认（逐条 `node_summary`），作为批量路径的
/// 字节级对照 oracle。
struct SingleReadStoreBackend {
    inner: OverGraphStoreBackend,
}

impl StoreBackend for SingleReadStoreBackend {
    fn node_exists(&self, id: &str) -> bool {
        self.inner.node_exists(id)
    }

    fn node_summary(&self, id: &str) -> Option<NodeSummary> {
        self.inner.node_summary(id)
    }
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

fn fusion_retrieval(ids: &[String]) -> Box<dyn RetrievalBackend> {
    let clock: Arc<dyn shm_retrieval::Clock> = Arc::new(shm_retrieval::ManualClock::new(0.0));
    let source = FixedCandidateSource {
        vector: ids
            .iter()
            .map(|id| Candidate {
                node_id: id.clone(),
                score: 0.9,
            })
            .collect(),
    };
    Box::new(shm_http::FusionRetrievalBackend::new(
        Box::new(source),
        clock,
    ))
}

const RETRIEVE_11: [&str; 11] = [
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

const LEGACY_4: [&str; 4] = ["node_id", "score", "sources", "multi"];

fn sorted(mut v: Vec<&str>) -> Vec<String> {
    v.sort_unstable();
    v.into_iter().map(str::to_string).collect()
}

// ── B1：20 条结果经 OverGraphStoreBackend → node_summaries 恰 1 次、node_summary 0 次 ──

#[test]
fn b1_retrieve_uses_one_batch_summary_call_and_zero_single_reads() {
    let _g = db_guard();
    let ids = ids_e0_through_e19();
    let (store, dir) = corpus("b1", &ids);
    let (counting, summary_calls, summaries_calls) = CountingStoreBackend::new(Arc::clone(&store));
    let ctx = ctx_with(Box::new(counting), fusion_retrieval(&ids));
    let resp = handle(
        post("/memories/retrieve", r#"{"query":"q","top_k":20}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let body = body_json(&resp);
    assert_eq!(
        body["results"].as_array().expect("results array").len(),
        20,
        "20 条候选应全部返回"
    );
    assert_eq!(
        summaries_calls.load(Ordering::SeqCst),
        1,
        "20 条结果应只调 1 次 node_summaries（批量）"
    );
    assert_eq!(
        summary_calls.load(Ordering::SeqCst),
        0,
        "序列化期间不得回落逐条 node_summary（N+1 回归）"
    );

    store.as_ref().clone().close().expect("close");
    cleanup(&dir);
}

// ── B2：批量路径输出逐字节 == 逐条单读路径输出（同语料）─────────────────────────

#[test]
fn b2_batch_output_byte_identical_to_single_read() {
    let _g = db_guard();
    let ids = ids_e0_through_e19();
    let (store, dir) = corpus("b2", &ids);

    let (counting, _, _) = CountingStoreBackend::new(Arc::clone(&store));
    let ctx_batch = ctx_with(Box::new(counting), fusion_retrieval(&ids));
    let req_body = r#"{"query":"q","top_k":20}"#;
    let batch = handle(
        post("/memories/retrieve", req_body),
        &admin_cfg(),
        &ctx_batch,
    );
    assert_eq!(batch.status, 200, "body={}", batch.body);

    let single = SingleReadStoreBackend {
        inner: OverGraphStoreBackend::new(Arc::clone(&store)),
    };
    let ctx_single = ctx_with(Box::new(single), fusion_retrieval(&ids));
    let one = handle(
        post("/memories/retrieve", req_body),
        &admin_cfg(),
        &ctx_single,
    );
    assert_eq!(one.status, 200, "body={}", one.body);

    assert_eq!(
        batch.body, one.body,
        "批量序列化与逐条序列化输出必须逐字节一致"
    );

    store.as_ref().clone().close().expect("close");
    cleanup(&dir);
}

// ── B3：某 key 缺失 → 该项回退 legacy、其余 enriched、数组顺序不变 ────────────────

#[test]
fn b3_missing_key_falls_back_to_legacy_at_same_position() {
    let _g = db_guard();
    let mut ids = ids_e0_through_e19();
    // 把 e5 换成不存在节点（store 里也不建它）。
    ids[5] = "missing5".to_string();
    let existing: Vec<String> = ids
        .iter()
        .filter(|id| id.as_str() != "missing5")
        .cloned()
        .collect();
    let (store, dir) = corpus("b3", &existing);

    let (counting, summary_calls, summaries_calls) = CountingStoreBackend::new(Arc::clone(&store));
    let ctx = ctx_with(Box::new(counting), fusion_retrieval(&ids));
    let resp = handle(
        post("/memories/retrieve", r#"{"query":"q","top_k":20}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(
        summaries_calls.load(Ordering::SeqCst),
        1,
        "仍应只 1 次批量读"
    );
    assert_eq!(
        summary_calls.load(Ordering::SeqCst),
        0,
        "缺项由批量返回 None，不回落逐条单读"
    );

    let body = body_json(&resp);
    let arr = body["results"].as_array().expect("results array");
    let missing = arr
        .iter()
        .find(|it| it["node_id"] == Value::String("missing5".to_string()))
        .expect("missing5 in results");
    assert_eq!(
        sorted_keys(missing),
        sorted(LEGACY_4.to_vec()),
        "缺失 key 该项必须回退 legacy 4 字段"
    );
    let e0 = arr
        .iter()
        .find(|it| it["node_id"] == Value::String("e0".to_string()))
        .expect("e0 in results");
    assert_eq!(
        sorted_keys(e0),
        sorted(RETRIEVE_11.to_vec()),
        "其余项仍 enriched 11 字段"
    );
    assert_eq!(e0["content"], Value::String("c0".to_string()));

    // 数组顺序与逐条单读路径一致（批量不得重排）。
    let single = SingleReadStoreBackend {
        inner: OverGraphStoreBackend::new(Arc::clone(&store)),
    };
    let ctx_single = ctx_with(Box::new(single), fusion_retrieval(&ids));
    let one = handle(
        post("/memories/retrieve", r#"{"query":"q","top_k":20}"#),
        &admin_cfg(),
        &ctx_single,
    );
    let order = |v: &Value| -> Vec<String> {
        v["results"]
            .as_array()
            .expect("results array")
            .iter()
            .map(|it| it["node_id"].as_str().expect("node_id").to_string())
            .collect()
    };
    assert_eq!(order(&body), order(&body_json(&one)), "数组顺序必须不变");

    store.as_ref().clone().close().expect("close");
    cleanup(&dir);
}

// ── B4：store 关闭（批量 Err）→ 全 legacy、响应仍 200 ─────────────────────────────

#[test]
fn b4_closed_store_returns_all_legacy_200() {
    let _g = db_guard();
    let ids = ids_e0_through_e19();
    let (store, dir) = corpus("b4", &ids);
    let (counting, _, summaries_calls) = CountingStoreBackend::new(Arc::clone(&store));
    let ctx = ctx_with(Box::new(counting), fusion_retrieval(&ids));
    store.as_ref().clone().close().expect("close");

    let resp = handle(
        post("/memories/retrieve", r#"{"query":"q","top_k":20}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "store 关闭不得 5xx：body={}", resp.body);
    let body = body_json(&resp);
    let arr = body["results"].as_array().expect("results array");
    assert_eq!(arr.len(), 20, "长度不得漂移");
    for it in arr {
        assert_eq!(
            sorted_keys(it),
            sorted(LEGACY_4.to_vec()),
            "批量 Err 后应全 legacy（item={it}）"
        );
    }
    assert_eq!(
        summaries_calls.load(Ordering::SeqCst),
        1,
        "仍是一次批量路径进入"
    );

    cleanup(&dir);
}

// ── B5：search_vector 4 键、retrieve 11 字段 + 顶层键逐字节不变 ───────────────────

#[test]
fn b5_search_vector_and_retrieve_shapes_unchanged() {
    let _g = db_guard();
    let ids = vec!["e0".to_string(), "e1".to_string()];
    let (store, dir) = corpus("b5", &ids);

    struct StaticRetrieval {
        ids: Vec<String>,
    }
    impl StaticRetrieval {
        fn items(&self) -> Vec<FusedItem> {
            self.ids
                .iter()
                .enumerate()
                .map(|(i, id)| FusedItem {
                    node_id: id.clone(),
                    score: 0.5 + i as f64 * 0.1,
                    sources: SRC_VECTOR,
                    multi: false,
                })
                .collect()
        }
    }
    impl RetrievalBackend for StaticRetrieval {
        fn retrieve(&self, _req: &RetrieveRequest) -> RetrieveResult {
            RetrieveResult {
                results: self.items(),
                degraded: false,
                strategy: "fusion".to_string(),
                outdated: Default::default(),
                amended: Default::default(),
            }
        }
        fn search_vector(&self, _q: &str, _limit: usize) -> Result<VectorResult, SearchError> {
            Ok(VectorResult {
                results: self.items(),
                faiss_id: 0,
            })
        }
    }

    let (counting, summary_calls, summaries_calls) = CountingStoreBackend::new(Arc::clone(&store));
    let ctx = ctx_with(
        Box::new(counting),
        Box::new(StaticRetrieval { ids: ids.clone() }),
    );

    // retrieve：results 每项 11 字段 + 顶层 4 键。
    let resp = handle(
        post("/memories/retrieve", r#"{"query":"q","top_k":20}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let body = body_json(&resp);
    assert_eq!(
        sorted_keys(&body),
        sorted(vec!["results", "degraded", "strategy", "query"]),
        "retrieve 顶层键不变"
    );
    let items = body["results"].as_array().expect("results array");
    assert_eq!(items.len(), 2);
    for it in items {
        assert_eq!(sorted_keys(it), sorted(RETRIEVE_11.to_vec()));
    }

    // search_vector：每项 4 键 {node_id,content,faiss_id,score} + 顶层 {results,faiss_id}。
    let sv = handle(
        post("/search/vector", r#"{"query":"q","limit":10}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(sv.status, 200, "body={}", sv.body);
    let sv_body = body_json(&sv);
    assert_eq!(
        sorted_keys(&sv_body),
        sorted(vec!["results", "faiss_id"]),
        "search_vector 顶层键不变"
    );
    let sv_items = sv_body["results"].as_array().expect("results array");
    assert_eq!(sv_items.len(), 2);
    for it in sv_items {
        assert_eq!(
            sorted_keys(it),
            sorted(vec!["node_id", "content", "faiss_id", "score"])
        );
    }
    assert_eq!(
        summaries_calls.load(Ordering::SeqCst),
        2,
        "retrieve + search_vector 各 1 次批量读"
    );
    assert_eq!(summary_calls.load(Ordering::SeqCst), 0, "无单读回落");

    store.as_ref().clone().close().expect("close");
    cleanup(&dir);
}

// ── B6：空结果 → "[]"（node_summaries(&[]) → 空；不触引擎读）─────────────────────

#[test]
fn b6_empty_results_returns_empty_array() {
    let _g = db_guard();
    let (store, dir) = open_dense("b6");
    let (counting, _, summaries_calls) = CountingStoreBackend::new(Arc::clone(&store));
    let ctx = ctx_with(Box::new(counting), fusion_retrieval(&[]));
    let before = store.read_counts();

    let resp = handle(
        post("/memories/retrieve", r#"{"query":"q","top_k":20}"#),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert!(
        resp.body.contains("\"results\":[]"),
        "空结果应为 []：{}",
        resp.body
    );
    assert_eq!(
        summaries_calls.load(Ordering::SeqCst),
        1,
        "空 ids 仍走一次批量入口"
    );
    assert_eq!(store.read_counts(), before, "空 ids 不得触引擎批量读");

    store.as_ref().clone().close().expect("close");
    cleanup(&dir);
}
