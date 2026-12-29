//! TASK-20261229-01（R8W-1）— `OverGraphRetrievalBackend` / `OverGraphVectorCandidateSource`
//! （T5/T6 后端面 + D9 软降级）。
//!
//! hermetic：DB 落 `temp_dir()`（硬拒绝生产 `data/`）；embed 用 `FixedEmbedder` 或
//! 指向已关闭 loopback 端口的 `HttpEmbed`（连接拒绝即 `Unavailable`，不依赖 sidecar 状态）。

use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use shm_http::{
    CandidateSource, EmbedError, FixedEmbedder, HttpEmbed, OverGraphRetrievalBackend,
    OverGraphVectorCandidateSource, RetrievalBackend, RetrieveRequest, SearchError, Strategy,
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
        "shm_r8w1_retr_{}_{}_{}",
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
        "retrieval_overgraph 测试目录必须落在 tmp，不得指向生产 data/"
    );
    dir
}

fn one_hot(i: usize) -> Vec<f32> {
    let mut v = vec![0.0f32; DENSE_DIM];
    v[i] = 1.0;
    v
}

/// 预置 dense corpus（3 个 EpisodeNode：e0/e1/e2 各自 one-hot 向量）。
fn preset_corpus(name: &str) -> (Arc<OverGraphStore>, PathBuf) {
    let dir = fresh_dir(name);
    let path = dir.join("shm_overgraph_db");
    let mut store = OverGraphStore::open_dense(&path).expect("open_dense");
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
    (Arc::new(store), dir)
}

fn fixed_embedder() -> FixedEmbedder {
    let mut map: BTreeMap<String, Vec<f32>> = BTreeMap::new();
    map.insert("q".to_string(), one_hot(0));
    map.insert("q1".to_string(), one_hot(1));
    FixedEmbedder::from_pairs(map)
}

fn req(query: &str) -> RetrieveRequest {
    RetrieveRequest {
        query: query.to_string(),
        top_k: 10,
        strategy: Strategy::Auto,
        ..RetrieveRequest::default()
    }
}

/// T5：预置 dense corpus → `retrieve` 命中（vector 通道真实；bm25/entity 空 D9）。
#[test]
fn t5_retrieve_hits_preset_dense_corpus() {
    let _g = db_guard();
    let (store, dir) = preset_corpus("t5");
    let backend = OverGraphRetrievalBackend::new(Arc::clone(&store), Box::new(fixed_embedder()));
    let res = backend.retrieve(&req("q"));
    assert!(!res.results.is_empty(), "retrieve 应命中预置 dense corpus");
    assert_eq!(res.results[0].node_id, "e0", "one-hot 同向应排第一");
    assert!(
        res.results.iter().any(|r| r.node_id == "e0"),
        "results={:?}",
        res.results.iter().map(|r| &r.node_id).collect::<Vec<_>>()
    );
    backend_results_truncated_to_top_k(&store);
    let _ = store.as_ref().clone().close();
    let _ = std::fs::remove_dir_all(&dir);
}

fn backend_results_truncated_to_top_k(store: &Arc<OverGraphStore>) {
    let backend = OverGraphRetrievalBackend::new(Arc::clone(store), Box::new(fixed_embedder()));
    let mut r = req("q");
    r.top_k = 1;
    let res = backend.retrieve(&r);
    assert_eq!(res.results.len(), 1, "top_k=1 截断");
}

/// T6（后端面）：`search_vector` 命中非空；未知 key → `SearchError::Embed`。
#[test]
fn t6_search_vector_hits_and_unknown_key_is_embed_error() {
    let _g = db_guard();
    let (store, dir) = preset_corpus("t6");
    let backend = OverGraphRetrievalBackend::new(Arc::clone(&store), Box::new(fixed_embedder()));

    let ok = backend.search_vector("q", 5).expect("search_vector ok");
    assert!(!ok.results.is_empty(), "FixedEmbedder 命中应非空");
    assert_eq!(ok.results[0].node_id, "e0");
    assert_eq!(ok.faiss_id, 0);

    let err = backend.search_vector("unknown-key", 5).unwrap_err();
    assert!(
        matches!(err, SearchError::Embed(EmbedError::UnknownKey(_))),
        "未知 query key → Embed 错误，实际 {err:?}"
    );

    let _ = store.as_ref().clone().close();
    let _ = std::fs::remove_dir_all(&dir);
}

/// T6（sidecar 未起）：`HttpEmbed` 指向关闭的 loopback 端口 → `search_vector` 503 信号
/// （`SearchError::Embed(Unavailable)`）；`retrieve` 软降级为空结果（不 5xx，D9）。
#[test]
fn t6_sidecar_down_search_vector_errors_retrieve_soft_degrades() {
    let _g = db_guard();
    let (store, dir) = preset_corpus("t6_down");
    // 取一个刚释放的 loopback 端口（连接会被拒绝 → Unavailable）。
    let port = {
        let l = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
        l.local_addr().expect("addr").port()
    };
    let embed = HttpEmbed::new(format!("127.0.0.1:{port}"))
        .with_connect_timeout(Duration::from_millis(200));
    let backend = OverGraphRetrievalBackend::new(Arc::clone(&store), Box::new(embed));

    let err = backend.search_vector("q", 5).unwrap_err();
    assert!(
        matches!(err, SearchError::Embed(EmbedError::Unavailable(_))),
        "sidecar 未起 → Embed(Unavailable)，实际 {err:?}"
    );

    let res = backend.retrieve(&req("q"));
    assert!(
        res.results.is_empty(),
        "embed 失败 → vector 通道空（软降级，不 panic）"
    );
    // R8W-2（design §3.1）：sidecar 不可用 → 向量通道空 + degraded=true（原 -01「degraded=false」
    // 断言锁定的是未接降级信号的旧行为，随口径收窄同步更新）。
    assert!(res.degraded, "sidecar 不可用 → 200 + degraded=true");

    let _ = store.as_ref().clone().close();
    let _ = std::fs::remove_dir_all(&dir);
}

/// `OverGraphVectorCandidateSource`：vector 路真实、bm25/entity 空、未知 key 空。
#[test]
fn candidate_source_vector_real_other_channels_empty() {
    let _g = db_guard();
    let (store, dir) = preset_corpus("source");
    let embed: Arc<dyn shm_http::Embed> = Arc::new(fixed_embedder());
    let src = OverGraphVectorCandidateSource::new(Arc::clone(&store), embed);

    let hits = src.vector("q");
    assert!(!hits.is_empty());
    assert_eq!(hits[0].node_id, "e0");
    assert!(
        src.bm25("q").is_empty(),
        "D2: 无 BM25 索引注入时 bm25 通道空"
    );
    assert!(src.entity("q").is_empty(), "D2: entity 通道空");
    assert!(
        src.vector("unknown-key").is_empty(),
        "embed 失败 → 空（软降级）"
    );

    let _ = store.as_ref().clone().close();
    let _ = std::fs::remove_dir_all(&dir);
}
