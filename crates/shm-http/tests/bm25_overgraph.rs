//! TASK-20261229-14（R9-7）— BM25 内存倒排通道：OverGraph 集成断言（design §7.2 #10–#20 +
//! 硬要求 #23；#20 为 `#[ignore]` 实测）。
//!
//! hermetic：DB 落 `temp_dir()`（硬拒绝生产 `data/`）；不联网、不起 socket；DB 打开/关闭用
//! 全局 Mutex 串行化（overgraph 全局参与者池 + 异步 drop）。

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use shm_engine::PipelineOutcome;
use shm_http::{
    Bm25Config, Bm25Index, OverGraphRetrievalBackend, OverGraphVectorCandidateSource,
    OverGraphWriterBackend, RetrievalBackend, RetrieveRequest, Strategy, WriterBackend,
    WriterOptions, build_bm25_index, build_bm25_index_for_config,
};
use shm_model::SourceType;
use shm_retrieval::fusion::FusionWeights;
use shm_retrieval::pipeline::CandidateSource;
use shm_retrieval::{SRC_BM25, SRC_VECTOR};
use shm_store::{EdgeLabel, NodeLabel, NodeRef, PropValue, Props, Query, Store};
use shm_store_overgraph::{DENSE_DIM, OverGraphStore};

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);
static DB_SERIAL: Mutex<()> = Mutex::new(());

fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

/// 唯一 tmp 目录（不预创建）；硬拒绝生产 `data/shm_overgraph_db` 路径。
fn fresh_dir(name: &str) -> PathBuf {
    let n = DIR_SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "shm_r9_7_bm25_{}_{}_{}",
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
        "bm25_overgraph 测试目录必须落在 tmp，不得指向生产 data/"
    );
    dir
}

fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

fn props(pairs: &[(&str, PropValue)]) -> Props {
    let mut p = Props::new();
    for (k, v) in pairs {
        p.insert((*k).to_string(), v.clone());
    }
    p
}

fn upsert_episode(store: &OverGraphStore, key: &str, content: &str) {
    let p = props(&[
        ("id", PropValue::Str(key.to_string())),
        ("content", PropValue::Str(content.to_string())),
    ]);
    store
        .upsert_node(NodeLabel::EpisodeNode, key, &p, None)
        .expect("upsert EpisodeNode");
}

fn upsert_edge(
    store: &OverGraphStore,
    from: (NodeLabel, &str),
    to: (NodeLabel, &str),
    label: EdgeLabel,
) {
    let mut s = store.clone();
    s.execute(&Query::UpsertEdge {
        from: NodeRef {
            label: from.0,
            key: from.1.to_string(),
        },
        to: NodeRef {
            label: to.0,
            key: to.1.to_string(),
        },
        label,
        props: Props::new(),
    })
    .expect("upsert edge");
}

fn open_store(name: &str) -> (Arc<OverGraphStore>, PathBuf) {
    let dir = fresh_dir(name);
    let path = dir.join("shm_overgraph_db");
    let store = OverGraphStore::open(&path).expect("open tmp OverGraphStore");
    (Arc::new(store), dir)
}

fn open_dense_store(name: &str) -> (Arc<OverGraphStore>, PathBuf) {
    let dir = fresh_dir(name);
    let path = dir.join("shm_overgraph_db");
    let store = OverGraphStore::open_dense(&path).expect("open_dense tmp OverGraphStore");
    (Arc::new(store), dir)
}

fn one_hot(i: usize) -> Vec<f32> {
    let mut v = vec![0.0f32; DENSE_DIM];
    v[i] = 1.0;
    v
}

fn fixed_embedder_zeros_ok() -> shm_http::FixedEmbedder {
    let mut map: BTreeMap<String, Vec<f32>> = BTreeMap::new();
    map.insert("q".to_string(), one_hot(0));
    shm_http::FixedEmbedder::from_pairs(map)
}

struct ConstDense;

impl shm_http::Embed for ConstDense {
    fn embed(&self, _key: &str) -> Result<Vec<f32>, shm_http::EmbedError> {
        Ok(one_hot(0))
    }
}

fn write_input(content: &str, namespace: Option<&str>) -> shm_http::WriteInput {
    shm_http::WriteInput {
        content: content.to_string(),
        source: "user".to_string(),
        force_promote: false,
        source_type: SourceType::Direct,
        namespace: namespace.map(str::to_string),
        visibility: "private".to_string(),
        metadata: None,
        created_at: 0.0,
        supersedes: Vec::new(),
        amends: Vec::new(),
    }
}

fn write_episode(
    writer: &OverGraphWriterBackend,
    content: &str,
    namespace: Option<&str>,
) -> String {
    let res = writer.run_pipeline(&write_input(content, namespace));
    assert_eq!(
        res.outcome,
        PipelineOutcome::Created,
        "write must be Created"
    );
    res.episode_id
}

fn query_ids(index: &Bm25Index, q: &str, top_k: usize) -> Vec<String> {
    index
        .query(q, top_k)
        .into_iter()
        .map(|c| c.node_id)
        .collect()
}

// ── #10 启动建索引：3 个含 content 的 EpisodeNode → total_docs==3 且可查 ──
#[test]
fn build_index_from_episode_nodes() {
    let _g = db_guard();
    let (store, dir) = open_store("build");
    upsert_episode(&store, "e1", "alpha beta");
    upsert_episode(&store, "e2", "beta gamma");
    upsert_episode(&store, "e3", "delta");
    // 无 content 的节点（跳过不索引）+ label 非 EpisodeNode 的节点（不参与）。
    store
        .upsert_node(
            NodeLabel::EpisodeNode,
            "e4",
            &props(&[("id", PropValue::Str("e4".to_string()))]),
            None,
        )
        .expect("upsert no-content");
    store
        .upsert_node(
            NodeLabel::OntologyEntity,
            "ent",
            &props(&[("content", PropValue::Str("alpha".to_string()))]),
            None,
        )
        .expect("upsert entity");

    let index = build_bm25_index(&store).expect("build_bm25_index");
    assert_eq!(
        index.total_docs(),
        3,
        "只有含 content 的 3 个 EpisodeNode 被索引"
    );
    assert!(index.df("beta") == 2);
    let ids = query_ids(&index, "beta", 10);
    assert_eq!(ids.len(), 2);
    assert!(ids.contains(&"e1".to_string()));
    assert!(ids.contains(&"e2".to_string()));
    assert!(!ids.contains(&"e3".to_string()));
    assert!(!index.contains("e4"));
    drop(store);
    cleanup(&dir);
}

// ── #11 写后立即可搜（persist_episode 写门内 add） ──
#[test]
fn write_then_bm25_search_immediately() {
    let _g = db_guard();
    let (store, dir) = open_store("write_search");
    let index = Arc::new(std::sync::RwLock::new(Bm25Index::default()));
    let writer = OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            bm25: Some(Arc::clone(&index)),
            ..WriterOptions::default()
        },
    );
    let eid = write_episode(&writer, "文档内容 alpha beta", None);

    // 索引直接可查。
    let guard = index.read().unwrap();
    let hits = query_ids(&guard, "alpha", 10);
    assert!(hits.contains(&eid), "写后索引应命中新 episode: {hits:?}");
    let hits_zh = query_ids(&guard, "文档", 10);
    assert!(hits_zh.contains(&eid), "中文 bigram 应命中: {hits_zh:?}");
    drop(guard);

    // 经候选源 `bm25()` 亦命中（注入路径生效）。
    let src = OverGraphVectorCandidateSource::with_bm25(
        Arc::clone(&store),
        Arc::new(ConstDense),
        Arc::clone(&index),
        100,
    );
    let cand = src.bm25("alpha");
    assert!(
        cand.iter().any(|c| c.node_id == eid),
        "候选源 bm25 应返回新 episode"
    );
    assert!(cand.iter().all(|c| c.score >= 0.0));
    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #12 改后更新：同 id 新 content → 新 content 命中、旧 content 不命中 ──
#[test]
fn update_content_same_id_replaces_index() {
    let _g = db_guard();
    let (store, dir) = open_store("update_same_id");
    let index = Arc::new(std::sync::RwLock::new(Bm25Index::default()));
    let writer = OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            embed: Some(Arc::new(ConstDense)),
            bm25: Some(Arc::clone(&index)),
            ..WriterOptions::default()
        },
    );
    let eid = write_episode(&writer, "old apple content", None);
    assert!(query_ids(&index.read().unwrap(), "apple", 10).contains(&eid));

    // 同 id 换 content（直接改 store 后走 restore 写路径：读回 props → upsert → bm25_add 同 id）。
    upsert_episode(&store, &eid, "new banana content");
    let outcome = writer.restore(&eid);
    assert!(
        matches!(outcome, shm_http::RestoreOutcome::Restored),
        "restore 应成功: {outcome:?}"
    );

    let guard = index.read().unwrap();
    let new_hits = query_ids(&guard, "banana", 10);
    assert!(new_hits.contains(&eid), "新 content 应命中: {new_hits:?}");
    let old_hits = query_ids(&guard, "apple", 10);
    assert!(
        !old_hits.contains(&eid),
        "旧 content 不应再命中: {old_hits:?}"
    );
    assert_eq!(guard.total_docs(), 1, "同 id 更新不翻倍");
    drop(guard);
    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #13 删后不命中（delete_namespace 每个 EpisodeNode DeleteNode Ok 后 remove） ──
#[test]
fn delete_namespace_removes_episode_from_index() {
    let _g = db_guard();
    let (store, dir) = open_store("delete_ns");
    let index = Arc::new(std::sync::RwLock::new(Bm25Index::default()));
    let writer = OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            bm25: Some(Arc::clone(&index)),
            ..WriterOptions::default()
        },
    );
    let eid = write_episode(&writer, "alpha delete me", Some("ns-a"));
    assert!(query_ids(&index.read().unwrap(), "delete", 10).contains(&eid));
    // 关联 SessionNode + SESSION_MEMBER 边（delete_namespace 按此枚举 Episode）。
    store
        .upsert_node(
            NodeLabel::SessionNode,
            "ns-a",
            &props(&[("id", PropValue::Str("ns-a".to_string()))]),
            None,
        )
        .expect("upsert session");
    upsert_edge(
        &store,
        (NodeLabel::SessionNode, "ns-a"),
        (NodeLabel::EpisodeNode, &eid),
        EdgeLabel::SessionMember,
    );

    let outcome = writer.delete_namespace("ns-a");
    assert!(
        matches!(
            outcome,
            shm_http::DeleteNamespaceOutcome::Deleted { count: 1 }
        ),
        "delete_namespace 应删除 1 条: {outcome:?}"
    );
    let guard = index.read().unwrap();
    assert!(
        !query_ids(&guard, "delete", 10).contains(&eid),
        "删后索引不得再命中"
    );
    assert!(!guard.contains(&eid));
    assert_eq!(guard.total_docs(), 0);
    drop(guard);
    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #14 delete_namespace 只删该 namespace：另一 ns 的 episode 仍命中 ──
#[test]
fn delete_namespace_leaves_other_namespace_indexed() {
    let _g = db_guard();
    let (store, dir) = open_store("delete_ns_other");
    let index = Arc::new(std::sync::RwLock::new(Bm25Index::default()));
    let writer = OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            bm25: Some(Arc::clone(&index)),
            ..WriterOptions::default()
        },
    );
    let ep_a = write_episode(&writer, "alpha sharedterm", Some("ns-a"));
    let ep_b = write_episode(&writer, "beta sharedterm", Some("ns-b"));
    assert!(query_ids(&index.read().unwrap(), "sharedterm", 10).len() == 2);

    store
        .upsert_node(
            NodeLabel::SessionNode,
            "ns-a",
            &props(&[("id", PropValue::Str("ns-a".to_string()))]),
            None,
        )
        .expect("upsert session a");
    upsert_edge(
        &store,
        (NodeLabel::SessionNode, "ns-a"),
        (NodeLabel::EpisodeNode, &ep_a),
        EdgeLabel::SessionMember,
    );
    let outcome = writer.delete_namespace("ns-a");
    assert!(
        matches!(
            outcome,
            shm_http::DeleteNamespaceOutcome::Deleted { count: 1 }
        ),
        "delete_namespace 应删除 1 条: {outcome:?}"
    );
    let guard = index.read().unwrap();
    let hits = query_ids(&guard, "sharedterm", 10);
    assert!(!hits.contains(&ep_a), "ns-a 的 episode 应被移除");
    assert!(hits.contains(&ep_b), "ns-b 的 episode 必须仍在: {hits:?}");
    assert_eq!(guard.total_docs(), 1);
    drop(guard);
    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #15 new() 无索引注入 → bm25 空（默认构造零行为变化） ──
#[test]
fn new_without_index_keeps_bm25_empty() {
    let _g = db_guard();
    let (store, dir) = open_dense_store("new_empty");
    upsert_episode(&store, "e0", "alpha");
    let embed: Arc<dyn shm_http::Embed> = Arc::new(fixed_embedder_zeros_ok());
    let src = OverGraphVectorCandidateSource::new(Arc::clone(&store), embed);
    assert!(src.bm25("alpha").is_empty(), "无索引注入 → bm25 空");
    assert!(src.bm25("q").is_empty());
    assert!(src.entity("q").is_empty());

    let backend =
        OverGraphRetrievalBackend::new(Arc::clone(&store), Box::new(fixed_embedder_zeros_ok()));
    let res = backend.retrieve(&RetrieveRequest {
        query: "alpha".to_string(),
        top_k: 10,
        strategy: Strategy::Auto,
        ..RetrieveRequest::default()
    });
    assert!(
        res.results.iter().all(|r| r.sources & SRC_BM25 == 0),
        "new() 后端不得出现 bm25 来源位: {:?}",
        res.results
    );
    drop(store);
    cleanup(&dir);
}

// ── #16 with_bm25 注入 → bm25 非空 + 融合分变化 ──
#[test]
fn with_bm25_adds_channel_and_changes_fused_score() {
    let _g = db_guard();
    let (store, dir) = open_dense_store("with_bm25");
    // e0 dense = one_hot(0)（与 query "q" 同向）；e1/e2 正交（vector 分 0）。
    let mut s = store.as_ref().clone();
    for (i, (k, content)) in [("e0", "doc zero"), ("e1", "doc one"), ("e2", "q q q")]
        .iter()
        .enumerate()
    {
        let p = props(&[
            ("id", PropValue::Str((*k).to_string())),
            ("content", PropValue::Str((*content).to_string())),
        ]);
        s.execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: (*k).to_string(),
            props: p,
            dense_vector: Some(one_hot(i)),
        })
        .expect("upsert dense");
    }
    drop(s);

    let index = Arc::new(std::sync::RwLock::new(
        build_bm25_index(&store).expect("build index"),
    ));
    let req = RetrieveRequest {
        query: "q".to_string(),
        top_k: 10,
        strategy: Strategy::Auto,
        ..RetrieveRequest::default()
    };

    let baseline =
        OverGraphRetrievalBackend::new(Arc::clone(&store), Box::new(fixed_embedder_zeros_ok()));
    let base_res = baseline.retrieve(&req);
    let base_e0 = base_res
        .results
        .iter()
        .find(|r| r.node_id == "e0")
        .expect("baseline e0 via vector")
        .score;
    let base_e2 = base_res
        .results
        .iter()
        .find(|r| r.node_id == "e2")
        .map(|r| r.score)
        .unwrap_or(0.0);

    let with = OverGraphRetrievalBackend::with_bm25(
        Arc::clone(&store),
        Box::new(fixed_embedder_zeros_ok()),
        Arc::clone(&index),
        100,
    );
    let res = with.retrieve(&req);
    let e2 = res
        .results
        .iter()
        .find(|r| r.node_id == "e2")
        .expect("with_bm25 应返回 e2（bm25 命中）");
    assert!(
        e2.sources & SRC_BM25 != 0,
        "e2 应带 SRC_BM25 位, sources={:#b}",
        e2.sources
    );
    assert!(
        e2.score > base_e2,
        "融合分应高于 baseline: {} vs {}",
        e2.score,
        base_e2
    );
    assert!(e2.score > 0.0);
    // e0 仅 vector 命中，分数不变（权重不重归一）。
    let e0 = res.results.iter().find(|r| r.node_id == "e0").expect("e0");
    assert!((e0.score - base_e0).abs() < 1e-12, "e0 分数不应变化");
    assert!(e0.sources & SRC_VECTOR != 0 && e0.sources & SRC_BM25 == 0);
    // bm25 融合权重上限验证：e2 分数 = 0.40 * s/(s+1) ∈ (0, 0.40)。
    assert!(e2.score < 0.40 + 1e-12);
    drop(index);
    drop(store);
    cleanup(&dir);
}

// ── #17 FUSION 权重不变（0.35/0.40/0.25，不重归一） ──
#[test]
fn fusion_weights_unchanged() {
    let w = FusionWeights::default();
    assert_eq!(w.vector, 0.35);
    assert_eq!(w.bm25, 0.40);
    assert_eq!(w.entity, 0.25);
    assert!((w.vector + w.bm25 + w.entity - 1.0).abs() < 1e-12);
}

// ── #18 中文 query 命中中文 doc、英文 query 命中英文 doc、混合 query ──
#[test]
fn cjk_english_mixed_query_hits_right_docs() {
    let _g = db_guard();
    let (store, dir) = open_store("cjk_en");
    upsert_episode(&store, "zh", "自然语言处理");
    upsert_episode(&store, "en", "hello world");
    let index = build_bm25_index(&store).expect("build");

    let zh = query_ids(&index, "自然语言", 10);
    assert_eq!(zh, vec!["zh".to_string()], "中文 query 只命中中文 doc");
    let en = query_ids(&index, "hello", 10);
    assert_eq!(en, vec!["en".to_string()], "英文 query 只命中英文 doc");
    let mixed = query_ids(&index, "hello 自然", 10);
    assert!(mixed.contains(&"zh".to_string()), "mixed: {mixed:?}");
    assert!(mixed.contains(&"en".to_string()), "mixed: {mixed:?}");
    // 单字中文 doc 可被单字 query 命中。
    upsert_episode(&store, "single", "中");
    let index2 = build_bm25_index(&store).expect("rebuild");
    let one = query_ids(&index2, "中", 10);
    assert!(one.contains(&"single".to_string()), "单字 CJK: {one:?}");
    drop(store);
    cleanup(&dir);
}

// ── #19 bm25_enabled=false → 不建索引、bm25 空（配置开关接线） ──
#[test]
fn bm25_disabled_builds_no_index_and_channel_empty() {
    let _g = db_guard();
    let (store, dir) = open_store("disabled");
    upsert_episode(&store, "e1", "alpha beta");
    let disabled = Bm25Config {
        enabled: false,
        ..Bm25Config::default()
    };
    let idx = build_bm25_index_for_config(&store, &disabled);
    assert!(idx.is_none(), "enabled=false → 不建索引（None）");
    // 主路径：None → OverGraphRetrievalBackend::new → bm25 通道空。
    let backend =
        OverGraphRetrievalBackend::new(Arc::clone(&store), Box::new(fixed_embedder_zeros_ok()));
    let res = backend.retrieve(&RetrieveRequest {
        query: "alpha".to_string(),
        top_k: 10,
        strategy: Strategy::Auto,
        ..RetrieveRequest::default()
    });
    assert!(res.results.iter().all(|r| r.sources & SRC_BM25 == 0));

    // 对照：enabled=true → 建出索引且可查。
    let enabled = Bm25Config::default();
    let idx = build_bm25_index_for_config(&store, &enabled).expect("enabled=true 应建索引");
    assert_eq!(
        idx.read().unwrap().total_docs(),
        1,
        "enabled=true 索引应有 1 doc"
    );
    drop(store);
    cleanup(&dir);
}

// ── 额外（P4）：build 失败 fail-open → 空索引（不 panic、不阻断） ──
#[test]
fn build_fail_open_on_closed_store() {
    let _g = db_guard();
    let (store, dir) = open_store("fail_open");
    upsert_episode(&store, "e1", "alpha");
    let mut closed = store.as_ref().clone();
    closed.close().expect("close tmp store");

    let idx = build_bm25_index_for_config(&store, &Bm25Config::default())
        .expect("fail-open：失败仍返回空索引（Some）");
    let guard = idx.read().unwrap();
    assert_eq!(guard.total_docs(), 0, "fail-open 空索引");
    assert!(guard.query("alpha", 10).is_empty());
    drop(guard);
    drop(store);
    cleanup(&dir);
}

// ── #23 top_k 流转：5 个匹配 doc + top_k=2 → bm25 候选 <=2 且是分最高的 2 个 ──
#[test]
fn bm25_top_k_flows_from_construction() {
    let _g = db_guard();
    let (store, dir) = open_dense_store("topk_flow");
    // 5 个 doc 与 query "q" 命中：内容重复 "q" 次数递增 → bm25 分递增。
    // 用固定 embedder 让 vector 通道也给分（不影响 bm25 候选顺序断言）。
    let mut index_builder = Bm25Index::default();
    let mut s = store.as_ref().clone();
    for i in 0..5 {
        let key = format!("d{i}");
        let content = "q ".repeat(i + 1);
        s.execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: key.clone(),
            props: props(&[
                ("id", PropValue::Str(key.clone())),
                ("content", PropValue::Str(content.clone())),
            ]),
            dense_vector: Some(one_hot(i)),
        })
        .expect("upsert dense");
        index_builder.add(&key, &content);
    }
    drop(s);
    let full = query_ids(&index_builder, "q", 5);
    assert_eq!(full.len(), 5);
    let expected_top2 = full[..2].to_vec();

    let index = Arc::new(std::sync::RwLock::new(index_builder));
    let src = OverGraphVectorCandidateSource::with_bm25(
        Arc::clone(&store),
        Arc::new(fixed_embedder_zeros_ok()),
        Arc::clone(&index),
        2,
    );
    let cand = src.bm25("q");
    assert!(cand.len() <= 2, "top_k=2 截断: {:?}", cand);
    assert_eq!(cand.len(), 2);
    let got: Vec<String> = cand.into_iter().map(|c| c.node_id).collect();
    assert_eq!(got, expected_top2, "应为分最高的 2 个");
    drop(store);
    cleanup(&dir);
}

fn rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse().ok())
        })
        .unwrap_or(0)
}

// ── #20（#[ignore]）启动耗时 / 内存实测（release；只入交付报告） ──
//
// 运行：把生产副本拷到 tmp（不得直接开生产 data/），再：
//   SHM_BM25_BENCH_DB=/tmp/shm_bm25_bench_db/shm_overgraph_db \
//     cargo test --release -p shm-http --test bm25_overgraph -- --ignored startup_benchmark
#[test]
#[ignore = "R9-7 #20 startup benchmark on production copy (release, manual; not in verify.sh)"]
fn startup_benchmark_on_production_copy() {
    let db = std::env::var("SHM_BM25_BENCH_DB")
        .unwrap_or_else(|_| "/tmp/shm_bm25_bench_db/shm_overgraph_db".to_string());
    let path = PathBuf::from(&db);
    if !path.exists() {
        eprintln!("BENCH skip: {db} not found (copy production db to tmp first)");
        return;
    }
    let store = OverGraphStore::open(&path).expect("open bench db copy");

    // ── 1) 真实生产副本（tmp 拷贝） ──
    let rss0 = rss_kb();
    let t0 = std::time::Instant::now();
    let index = build_bm25_index(&store).expect("build index on bench copy");
    let build_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let rss1 = rss_kb();
    let st = index.stats();
    let est_mb = st.estimated_bytes as f64 / (1024.0 * 1024.0);
    eprintln!(
        "BENCH real: docs={} terms={} postings_entries={} total_tokens={} avgdl={:.1} est_bytes={} ({:.1} MB) rss_delta={} KB build_ms={:.1}",
        st.total_docs,
        st.terms,
        st.postings_entries,
        st.total_tokens,
        if st.total_docs > 0 {
            st.total_tokens as f64 / st.total_docs as f64
        } else {
            0.0
        },
        st.estimated_bytes,
        est_mb,
        rss1.saturating_sub(rss0),
        build_ms,
    );

    // 典型 query：取一个在索引里的常见词；跑 200 次取 p50/p95。
    let candidates = [
        "the", "user", "memory", "data", "note", "system", "agent", "time", "project", "test",
        "文件", "记忆",
    ];
    let q = candidates
        .iter()
        .find(|t| index.df(t) > 0)
        .copied()
        .unwrap_or("the");
    let mut lat: Vec<f64> = Vec::with_capacity(200);
    let mut hits = 0usize;
    for _ in 0..200 {
        let t = std::time::Instant::now();
        let res = index.query(q, 100);
        lat.push(t.elapsed().as_secs_f64() * 1000.0);
        hits = res.len();
    }
    lat.sort_by(|a, b| a.total_cmp(b));
    eprintln!(
        "BENCH query: q={q:?} df={} hits_top100={hits} p50={:.4}ms p95={:.4}ms max={:.4}ms (200 runs)",
        index.df(q),
        lat[lat.len() / 2],
        lat[(lat.len() * 95) / 100],
        lat[lat.len() - 1],
    );

    // ── 2) 规模外推：用真实 content 分布合成 N=82,600 文档（每 doc 追加唯一 token 防全同） ──
    let mut contents: Vec<String> = Vec::new();
    let mut after: Option<u64> = None;
    loop {
        let (nodes, next) = store
            .get_nodes_by_label_page(NodeLabel::EpisodeNode, 1024, after)
            .expect("page real docs");
        for (_, props) in nodes {
            if let Some(PropValue::Str(c)) = props.get("content") {
                contents.push(c.clone());
            }
        }
        match next {
            Some(c) => after = Some(c),
            None => break,
        }
    }
    drop(index);
    if !contents.is_empty() {
        const SCALE_N: usize = 82_600;
        let rss_a = rss_kb();
        let t = std::time::Instant::now();
        let mut scaled = Bm25Index::default();
        for i in 0..SCALE_N {
            let base = &contents[i % contents.len()];
            let content = format!("{base} utok{i}");
            scaled.add(&format!("ep_scale_{i}"), &content);
        }
        let scaled_ms = t.elapsed().as_secs_f64() * 1000.0;
        let rss_b = rss_kb();
        let sst = scaled.stats();
        eprintln!(
            "BENCH scale: docs={} (target {SCALE_N}) terms={} postings_entries={} total_tokens={} avgdl={:.1} est_bytes={} ({:.1} MB) rss_delta={} KB build_ms={:.1}",
            sst.total_docs,
            sst.terms,
            sst.postings_entries,
            sst.total_tokens,
            sst.total_tokens as f64 / sst.total_docs as f64,
            sst.estimated_bytes,
            sst.estimated_bytes as f64 / (1024.0 * 1024.0),
            rss_b.saturating_sub(rss_a),
            scaled_ms,
        );
    }
    drop(store);
}
