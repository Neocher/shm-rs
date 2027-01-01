//! TASK-20261230-01（R9-16）— entity 检索通道断言（design §5 E1–E18）。
//!
//! hermetic：DB 落 `temp_dir()`（硬拒绝生产 `data/`）；不联网、不起 socket；DB 打开/关闭用
//! 全局 Mutex 串行化（overgraph 全局参与者池 + 异步 drop）。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use shm_engine::{EntityCandidate, PipelineOutcome, extract_entity_candidates};
use shm_http::handlers::retrieval_level_of;
use shm_http::{
    Bm25Index, Embed, EmbedError, EntityIndex, OverGraphRetrievalBackend,
    OverGraphVectorCandidateSource, OverGraphWriterBackend, RestoreOutcome, RetrievalBackend,
    RetrieveRequest, Strategy, WriteInput, WriterBackend, WriterOptions,
};
use shm_model::SourceType;
use shm_retrieval::pipeline::CandidateSource;
use shm_retrieval::{SRC_BM25, SRC_ENTITY, SRC_VECTOR};
use shm_store::{EdgeLabel, NodeLabel, NodeRef, PropValue, Props};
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
        "shm_r9_16_entity_retrieval_{}_{}_{}",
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
        "entity_retrieval 测试目录必须落在 tmp，不得指向生产 data/"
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

fn open_store(name: &str) -> (Arc<OverGraphStore>, PathBuf) {
    let dir = fresh_dir(name);
    let path = dir.join("shm_overgraph_db");
    std::fs::create_dir_all(&dir).expect("create tmp dir");
    let store = OverGraphStore::open(&path).expect("open tmp OverGraphStore");
    (Arc::new(store), dir)
}

/// 注入一个 embed 让 vector 通道恒空（只观察 entity 通道）。
struct FailEmbed;

impl Embed for FailEmbed {
    fn embed(&self, key: &str) -> Result<Vec<f32>, EmbedError> {
        Err(EmbedError::UnknownKey(key.to_string()))
    }
}

/// restore 用：常量 512 维向量（dot 比例无关）。
struct ConstDense;

impl Embed for ConstDense {
    fn embed(&self, _key: &str) -> Result<Vec<f32>, EmbedError> {
        let mut v = vec![0.0f32; DENSE_DIM];
        v[0] = 1.0;
        Ok(v)
    }
}

fn write_input(content: &str) -> WriteInput {
    WriteInput {
        content: content.to_string(),
        source: "user".to_string(),
        force_promote: false,
        source_type: SourceType::Direct,
        namespace: None,
        visibility: "private".to_string(),
        metadata: None,
        created_at: 1_700_000_000.0,
        supersedes: Vec::new(),
        amends: Vec::new(),
    }
}

fn writer_with_entities(
    store: &Arc<OverGraphStore>,
    index: &Arc<RwLock<EntityIndex>>,
    base: &str,
) -> OverGraphWriterBackend {
    OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            entities: Some(Arc::clone(index)),
            id_base: Some(base.to_string()),
            ..WriterOptions::default()
        },
    )
}

fn write_episode(writer: &OverGraphWriterBackend, content: &str) -> String {
    let res = writer.run_pipeline(&write_input(content));
    assert_eq!(
        res.outcome,
        PipelineOutcome::Created,
        "write must be Created"
    );
    res.episode_id
}

fn mk_entity(store: &OverGraphStore, id: &str, norm: &str) {
    let p = props(&[
        ("id", PropValue::Str(id.to_string())),
        ("norm_name", PropValue::Str(norm.to_string())),
        ("archived", PropValue::Bool(false)),
    ]);
    store
        .upsert_node(NodeLabel::EntityNode, id, &p, None)
        .expect("upsert EntityNode");
}

fn mk_episode(store: &OverGraphStore, key: &str) {
    let p = props(&[
        ("id", PropValue::Str(key.to_string())),
        ("content", PropValue::Str(format!("content {key}"))),
    ]);
    store
        .upsert_node(NodeLabel::EpisodeNode, key, &p, None)
        .expect("upsert EpisodeNode");
}

fn mk_edge(
    store: &OverGraphStore,
    from: (NodeLabel, &str),
    to: (NodeLabel, &str),
    label: EdgeLabel,
) {
    store
        .upsert_edge(
            &NodeRef {
                label: from.0,
                key: from.1.to_string(),
            },
            &NodeRef {
                label: to.0,
                key: to.1.to_string(),
            },
            &label,
            &Props::new(),
        )
        .expect("upsert edge");
}

fn req(query: &str) -> RetrieveRequest {
    RetrieveRequest {
        query: query.to_string(),
        top_k: 10,
        strategy: Strategy::Auto,
        ..RetrieveRequest::default()
    }
}

fn ids(cands: &[shm_retrieval::Candidate]) -> Vec<String> {
    cands.iter().map(|c| c.node_id.clone()).collect()
}

// ── E1 零回归：未注入索引 / 无实体 → entity() 恒空；retrieve 不带 SRC_ENTITY ──
#[test]
fn e1_no_index_entity_channel_empty() {
    let _g = db_guard();
    let (store, dir) = open_store("e1");

    // 未注入索引（new）。
    let src = OverGraphVectorCandidateSource::new(Arc::clone(&store), Arc::new(FailEmbed));
    assert!(src.entity("王小明先生").is_empty(), "未注入 → entity 空");
    assert!(src.entity("任意").is_empty());

    // with_bm25 不注入 entity（签名不变，零回归）。
    let bm25 = Arc::new(RwLock::new(Bm25Index::default()));
    let src_bm25 = OverGraphVectorCandidateSource::with_bm25(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        bm25,
        100,
    );
    assert!(
        src_bm25.entity("王小明先生").is_empty(),
        "with_bm25 不注入 entity → entity 空"
    );

    // retrieve 结果无 SRC_ENTITY 位。
    let backend = OverGraphRetrievalBackend::new(Arc::clone(&store), Box::new(FailEmbed));
    let res = backend.retrieve(&req("王小明先生"));
    assert!(
        res.results.iter().all(|r| r.sources & SRC_ENTITY == 0),
        "未注入索引不应产生 SRC_ENTITY"
    );
    drop(store);
    cleanup(&dir);
}

// ── E2 + E14：写入即索引（写门内、无需重启）→ entity() 命中；retrieve 带 SRC_ENTITY ──
#[test]
fn e2_e14_write_then_entity_hit_immediately() {
    let _g = db_guard();
    let (store, dir) = open_store("e2");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    let writer = writer_with_entities(&store, &index, "e2");
    let eid = write_episode(&writer, "王小明先生到访");

    // E14：同一 store/index（无需重启）立即命中。
    let src = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    let cands = src.entity("王小明先生");
    assert_eq!(
        ids(&cands),
        vec![eid.clone()],
        "entity 命中新写入的 episode"
    );
    assert_eq!(cands.len(), 1, "单个 episode 只 1 条 Candidate（去重）");
    assert!((cands[0].score - 1.0).abs() < 1e-12, "k/total = 1/1");

    // E2：经 retrieve 带 SRC_ENTITY 位；retrieval_level == "entity_match"。
    let backend = OverGraphRetrievalBackend::with_entity_index(
        Arc::clone(&store),
        Box::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    let res = backend.retrieve(&req("王小明先生"));
    let hit = res
        .results
        .iter()
        .find(|r| r.node_id == eid)
        .expect("retrieve 应返回 entity 命中的 episode");
    assert!(
        hit.sources & SRC_ENTITY != 0,
        "sources 应带 SRC_ENTITY, sources={:#b}",
        hit.sources
    );
    assert_eq!(hit.sources, SRC_ENTITY, "仅 entity 通道命中");
    assert_eq!(retrieval_level_of(hit.sources), "entity_match");
    drop(writer);
    drop(src);
    drop(backend);
    drop(store);
    cleanup(&dir);
}

// ── E3：称谓前仅 1 CJK 字 → 不命中（规则不命中 + 子串阈值跳过） ──
#[test]
fn e3_single_cjk_before_title_not_matched() {
    let _g = db_guard();
    let (store, dir) = open_store("e3");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    let writer = writer_with_entities(&store, &index, "e3");
    let _eid = write_episode(&writer, "王小明先生到访");
    // 噪声：库中另有 1-CJK 实体「王」（低于子串阈值 → 不参与扫描）。
    index.write().unwrap().insert("王", "ent_short");
    mk_entity(&store, "ent_short", "王");
    mk_episode(&store, "ep_short");
    mk_edge(
        &store,
        (NodeLabel::EntityNode, "ent_short"),
        (NodeLabel::EpisodeNode, "ep_short"),
        EdgeLabel::Mentions,
    );

    // 规则抽取 "王先生" → 空（称谓前仅 1 CJK）。
    assert!(extract_entity_candidates("王先生").is_empty());

    let src = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    assert!(
        src.entity("王先生").is_empty(),
        "单 CJK 称谓不命中（规则不命中 + 子串阈值 2 跳过）"
    );
    drop(writer);
    drop(src);
    drop(store);
    cleanup(&dir);
}

// ── E4：库中另有 norm「王」→ 不参与子串扫描（CJK<2），只命中「王小明先生」 ──
#[test]
fn e4_short_norm_below_threshold_not_scanned() {
    let _g = db_guard();
    let (store, dir) = open_store("e4");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    {
        let mut g = index.write().unwrap();
        g.insert("王小明先生", "ent_wang");
        g.insert("王", "ent_short");
    }
    mk_entity(&store, "ent_wang", "王小明先生");
    mk_entity(&store, "ent_short", "王");
    mk_episode(&store, "ep_wang");
    mk_episode(&store, "ep_short");
    mk_edge(
        &store,
        (NodeLabel::EntityNode, "ent_wang"),
        (NodeLabel::EpisodeNode, "ep_wang"),
        EdgeLabel::Mentions,
    );
    mk_edge(
        &store,
        (NodeLabel::EntityNode, "ent_short"),
        (NodeLabel::EpisodeNode, "ep_short"),
        EdgeLabel::Mentions,
    );

    let src = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    let got = ids(&src.entity("王小明先生"));
    assert_eq!(
        got,
        vec!["ep_wang".to_string()],
        "只命中长 norm 对应 episode"
    );
    assert!(!got.contains(&"ep_short".to_string()), "「王」不参与扫描");
    drop(src);
    drop(store);
    cleanup(&dir);
}

// ── E5：ASCII 边界：norm「AB」(<3) 不扫描；norm「IBM」(==3) 扫描命中 ──
#[test]
fn e5_ascii_threshold_boundary() {
    let _g = db_guard();
    let (store, dir) = open_store("e5");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    {
        let mut g = index.write().unwrap();
        g.insert("ab", "ent_ab");
        g.insert("ibm", "ent_ibm");
    }
    for (id, norm, ep) in [("ent_ab", "ab", "ep_ab"), ("ent_ibm", "ibm", "ep_ibm")] {
        mk_entity(&store, id, norm);
        mk_episode(&store, ep);
        mk_edge(
            &store,
            (NodeLabel::EntityNode, id),
            (NodeLabel::EpisodeNode, ep),
            EdgeLabel::Mentions,
        );
    }
    let src = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    assert!(
        src.entity("call ab now").is_empty(),
        "「ab」2 ASCII < 3 → 不扫描"
    );
    assert_eq!(
        ids(&src.entity("call ibm now")),
        vec!["ep_ibm".to_string()],
        "「ibm」3 ASCII == 3 → 扫描命中"
    );
    drop(src);
    drop(store);
    cleanup(&dir);
}

// ── E6：子串扫描：库中 norm「Acme Corp」，query 含之 → 命中 ──
#[test]
fn e6_substring_scan_matches_known_norm() {
    let _g = db_guard();
    let (store, dir) = open_store("e6");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    index.write().unwrap().insert("acme corp", "ent_acme");
    mk_entity(&store, "ent_acme", "Acme Corp");
    mk_episode(&store, "ep_acme");
    mk_edge(
        &store,
        (NodeLabel::EntityNode, "ent_acme"),
        (NodeLabel::EpisodeNode, "ep_acme"),
        EdgeLabel::Mentions,
    );
    let src = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    assert_eq!(
        ids(&src.entity("We met Acme Corp yesterday")),
        vec!["ep_acme".to_string()],
        "大写 query 命中"
    );
    // 全小写 query 规则抽取不命中（无 EN 人名/缩写）→ 证明子串扫描独立生效。
    assert!(extract_entity_candidates("we met acme corp yesterday").is_empty());
    assert_eq!(
        ids(&src.entity("we met acme corp yesterday")),
        vec!["ep_acme".to_string()],
        "子串扫描命中（非规则路径）"
    );
    drop(src);
    drop(store);
    cleanup(&dir);
}

// ── E7：多实体命中同一 episode → 只 1 条 Candidate，score == 1.0 ──
#[test]
fn e7_multi_entity_single_episode_dedup() {
    let _g = db_guard();
    let (store, dir) = open_store("e7");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    {
        let mut g = index.write().unwrap();
        g.insert("alpha", "ent_a");
        g.insert("bravo", "ent_b");
    }
    mk_entity(&store, "ent_a", "alpha");
    mk_entity(&store, "ent_b", "bravo");
    mk_episode(&store, "ep1");
    for ent in ["ent_a", "ent_b"] {
        mk_edge(
            &store,
            (NodeLabel::EntityNode, ent),
            (NodeLabel::EpisodeNode, "ep1"),
            EdgeLabel::Mentions,
        );
    }
    let src = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    let cands = src.entity("alpha bravo");
    assert_eq!(cands.len(), 1, "同一 episode 去重为 1 条");
    assert_eq!(cands[0].node_id, "ep1");
    assert!((cands[0].score - 1.0).abs() < 1e-12, "2/2 = 1.0");
    drop(src);
    drop(store);
    cleanup(&dir);
}

// ── E8：score 口径：3 实体命中；ep1 被 1 个提及 → 1/3；ep2 被 2 个提及 → 2/3 ──
#[test]
fn e8_score_is_entity_hit_ratio() {
    let _g = db_guard();
    let (store, dir) = open_store("e8");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    {
        let mut g = index.write().unwrap();
        g.insert("alpha", "ent_a");
        g.insert("bravo", "ent_b");
        g.insert("charlie", "ent_c");
    }
    for (id, norm) in [("ent_a", "alpha"), ("ent_b", "bravo"), ("ent_c", "charlie")] {
        mk_entity(&store, id, norm);
    }
    mk_episode(&store, "ep1");
    mk_episode(&store, "ep2");
    mk_edge(
        &store,
        (NodeLabel::EntityNode, "ent_a"),
        (NodeLabel::EpisodeNode, "ep1"),
        EdgeLabel::Mentions,
    );
    for ent in ["ent_a", "ent_b"] {
        mk_edge(
            &store,
            (NodeLabel::EntityNode, ent),
            (NodeLabel::EpisodeNode, "ep2"),
            EdgeLabel::Mentions,
        );
    }
    let src = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    let cands = src.entity("alpha bravo charlie");
    assert_eq!(cands.len(), 2);
    let ep1 = cands.iter().find(|c| c.node_id == "ep1").expect("ep1");
    let ep2 = cands.iter().find(|c| c.node_id == "ep2").expect("ep2");
    assert!(
        (ep1.score - 1.0 / 3.0).abs() < 1e-12,
        "ep1 score={}",
        ep1.score
    );
    assert!(
        (ep2.score - 2.0 / 3.0).abs() < 1e-12,
        "ep2 score={}",
        ep2.score
    );
    // 排序：score 降序（ep2 在前）。
    assert_eq!(cands[0].node_id, "ep2");
    drop(src);
    drop(store);
    cleanup(&dir);
}

// ── E9：只取 MENTIONS 边 且 目标为 EpisodeNode（非 MENTIONS / 指向 EntityNode 不命中） ──
#[test]
fn e9_only_mentions_edges_to_episode_nodes() {
    let _g = db_guard();
    let (store, dir) = open_store("e9");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    index.write().unwrap().insert("alpha", "ent_a");
    mk_entity(&store, "ent_a", "alpha");
    mk_entity(&store, "ent_b", "beta");
    mk_episode(&store, "ep_rel");
    mk_episode(&store, "ep_ok");
    // 非 MENTIONS 边（RELATES_TO）→ 不命中。
    mk_edge(
        &store,
        (NodeLabel::EntityNode, "ent_a"),
        (NodeLabel::EpisodeNode, "ep_rel"),
        EdgeLabel::RelatesTo,
    );
    // MENTIONS 边但目标非 EpisodeNode（EntityNode）→ 不命中。
    mk_edge(
        &store,
        (NodeLabel::EntityNode, "ent_a"),
        (NodeLabel::EntityNode, "ent_b"),
        EdgeLabel::Mentions,
    );
    // 合法边。
    mk_edge(
        &store,
        (NodeLabel::EntityNode, "ent_a"),
        (NodeLabel::EpisodeNode, "ep_ok"),
        EdgeLabel::Mentions,
    );
    let src = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    assert_eq!(
        ids(&src.entity("alpha")),
        vec!["ep_ok".to_string()],
        "只有 MENTIONS 且目标 EpisodeNode 的边命中"
    );
    drop(src);
    drop(store);
    cleanup(&dir);
}

// ── E10：方向（D-direction）：出边 EntityNode --MENTIONS--> EpisodeNode 命中；反向边不命中 ──
#[test]
fn e10_direction_outgoing_mentions_only() {
    let _g = db_guard();
    let (store, dir) = open_store("e10");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    index.write().unwrap().insert("alpha", "ent_a");
    mk_entity(&store, "ent_a", "alpha");
    mk_episode(&store, "ep_out");
    mk_episode(&store, "ep_in");
    // 正向（出边）：EntityNode → EpisodeNode。
    mk_edge(
        &store,
        (NodeLabel::EntityNode, "ent_a"),
        (NodeLabel::EpisodeNode, "ep_out"),
        EdgeLabel::Mentions,
    );
    // 反向边：EpisodeNode → EntityNode（incoming_edges 会命中的那条）。
    mk_edge(
        &store,
        (NodeLabel::EpisodeNode, "ep_in"),
        (NodeLabel::EntityNode, "ent_a"),
        EdgeLabel::Mentions,
    );
    let src = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    let got = ids(&src.entity("alpha"));
    assert_eq!(got, vec!["ep_out".to_string()], "出边命中");
    assert!(
        !got.contains(&"ep_in".to_string()),
        "反向边不命中（不得用 incoming_edges）"
    );
    drop(src);
    drop(store);
    cleanup(&dir);
}

// ── E12（查询时 store 已关闭）：entity() 返回 [] 不 panic ──
#[test]
fn e12_query_on_closed_store_returns_empty() {
    let _g = db_guard();
    let (store, dir) = open_store("e12_query");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    index.write().unwrap().insert("alpha", "ent_a");
    mk_entity(&store, "ent_a", "alpha");
    mk_episode(&store, "ep1");
    mk_edge(
        &store,
        (NodeLabel::EntityNode, "ent_a"),
        (NodeLabel::EpisodeNode, "ep1"),
        EdgeLabel::Mentions,
    );
    let mut closed = store.as_ref().clone();
    closed.close().expect("close tmp store");
    let closed = Arc::new(closed);
    let src = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&closed),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    assert!(
        src.entity("alpha").is_empty(),
        "store 关闭 → edges 读错 fail-open → 空（不 panic）"
    );
    drop(src);
    drop(closed);
    cleanup(&dir);
}

// ── E13：写路径失败不改 outcome / 不触碰索引（fail-open seam：空名实体） ──
#[test]
fn e13_entity_write_failure_is_fail_open() {
    let _g = db_guard();
    let (store, dir) = open_store("e13");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    let writer = writer_with_entities(&store, &index, "e13");

    // 直调 seam：空名候选 → Entity::new Err → fail-open（不 panic、索引无该条、不建节点）。
    writer.write_entities(
        "ep_unused",
        0.0,
        &[EntityCandidate {
            name: "   ".to_string(),
            entity_type: "Person".to_string(),
            position: 0,
        }],
    );
    assert_eq!(index.read().unwrap().len(), 0, "写失败候选不应进入索引");

    // 正常写仍 Created（entities 注入不影响主写 outcome）。
    let eid = write_episode(&writer, "王小明先生到访");
    assert!(!eid.is_empty());
    assert_eq!(index.read().unwrap().len(), 1);
    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── E15：确定性：同 query 两次 entity() 结果完全一致（含排序） ──
#[test]
fn e15_entity_channel_deterministic() {
    let _g = db_guard();
    let (store, dir) = open_store("e15");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    {
        let mut g = index.write().unwrap();
        g.insert("alpha", "ent_a");
        g.insert("bravo", "ent_b");
        g.insert("charlie", "ent_c");
    }
    for (id, norm, ep) in [
        ("ent_a", "alpha", "ep_a"),
        ("ent_b", "bravo", "ep_b"),
        ("ent_c", "charlie", "ep_c"),
    ] {
        mk_entity(&store, id, norm);
        mk_episode(&store, ep);
        mk_edge(
            &store,
            (NodeLabel::EntityNode, id),
            (NodeLabel::EpisodeNode, ep),
            EdgeLabel::Mentions,
        );
    }
    let src = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    let key = |c: &shm_retrieval::Candidate| (c.node_id.clone(), c.score.to_bits());
    let a: Vec<_> = src.entity("alpha bravo charlie").iter().map(key).collect();
    let b: Vec<_> = src.entity("alpha bravo charlie").iter().map(key).collect();
    assert_eq!(a, b, "同 query 两次结果逐位一致（含排序）");
    assert_eq!(a.len(), 3);
    drop(src);
    drop(store);
    cleanup(&dir);
}

// ── E16：entity_topk 截断：>top_k 命中 → 结果 ≤ top_k ──
#[test]
fn e16_entity_topk_truncates() {
    let _g = db_guard();
    let (store, dir) = open_store("e16");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    let norms = ["alpha", "bravo", "charlie", "delta", "echo"];
    for (i, norm) in norms.iter().enumerate() {
        let ent = format!("ent_{i}");
        let ep = format!("ep_{i}");
        index.write().unwrap().insert(norm, &ent);
        mk_entity(&store, &ent, norm);
        mk_episode(&store, &ep);
        mk_edge(
            &store,
            (NodeLabel::EntityNode, ent.as_str()),
            (NodeLabel::EpisodeNode, ep.as_str()),
            EdgeLabel::Mentions,
        );
    }
    // top_k = 3。
    let src = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        3,
    );
    let cands = src.entity("alpha bravo charlie delta echo");
    assert_eq!(cands.len(), 3, "截断到 entity_topk=3");
    // 对照：top_k=100 返回全部 5 条。
    let src_all = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    assert_eq!(src_all.entity("alpha bravo charlie delta echo").len(), 5);
    drop(src);
    drop(src_all);
    drop(store);
    cleanup(&dir);
}

// ── E17：restore 不重复插索引（写→restore→命中仍 1 条） ──
#[test]
fn e17_restore_does_not_duplicate_entity_index() {
    let _g = db_guard();
    let (store, dir) = open_store("e17");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    let writer = OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            embed: Some(Arc::new(ConstDense)),
            entities: Some(Arc::clone(&index)),
            id_base: Some("e17".to_string()),
            ..WriterOptions::default()
        },
    );
    let eid = write_episode(&writer, "王小明先生到访");
    assert_eq!(index.read().unwrap().len(), 1);

    let outcome = writer.restore(&eid);
    assert!(
        matches!(outcome, RestoreOutcome::Restored),
        "restore 应成功: {outcome:?}"
    );

    assert_eq!(index.read().unwrap().len(), 1, "restore 重放不重复插索引");
    let src = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    assert_eq!(
        ids(&src.entity("王小明先生")),
        vec![eid.clone()],
        "restore 后命中仍 1 条"
    );
    drop(src);
    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── E18：并发快照：多线程并发 entity() 读同一 Arc<RwLock<EntityIndex>>，无死锁、结果稳定 ──
#[test]
fn e18_concurrent_reads_stable() {
    let _g = db_guard();
    let (store, dir) = open_store("e18");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    {
        let mut g = index.write().unwrap();
        g.insert("alpha", "ent_a");
        g.insert("bravo", "ent_b");
    }
    mk_entity(&store, "ent_a", "alpha");
    mk_entity(&store, "ent_b", "bravo");
    mk_episode(&store, "ep1");
    mk_episode(&store, "ep2");
    mk_edge(
        &store,
        (NodeLabel::EntityNode, "ent_a"),
        (NodeLabel::EpisodeNode, "ep1"),
        EdgeLabel::Mentions,
    );
    mk_edge(
        &store,
        (NodeLabel::EntityNode, "ent_b"),
        (NodeLabel::EpisodeNode, "ep2"),
        EdgeLabel::Mentions,
    );

    let src = Arc::new(OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    ));
    let baseline: Vec<String> = ids(&src.entity("alpha bravo"));
    assert_eq!(baseline.len(), 2);

    let mut handles = Vec::new();
    for _ in 0..4 {
        let s = Arc::clone(&src);
        handles.push(std::thread::spawn(move || {
            let mut out = Vec::new();
            for _ in 0..50 {
                out.push(ids(&s.entity("alpha bravo")));
            }
            out
        }));
    }
    for h in handles {
        let all = h.join().expect("thread must not panic");
        assert_eq!(all.len(), 50);
        assert!(
            all.iter().all(|got| got == &baseline),
            "并发读结果应始终稳定: {baseline:?}"
        );
    }
    drop(src);
    drop(store);
    cleanup(&dir);
}

// 防 unused 常量：SRC_BM25 / SRC_VECTOR 仅用于语义对照（entity 命中是唯一位）。
#[test]
fn entity_source_bit_is_distinct_from_other_channels() {
    assert_ne!(SRC_ENTITY & SRC_BM25, SRC_ENTITY);
    assert_ne!(SRC_ENTITY & SRC_VECTOR, SRC_ENTITY);
}

// ── 微基准（#[ignore]）：entity() 1000 次调用耗时（默认跳过；`--ignored --nocapture` 跑） ──
#[test]
#[ignore]
fn bench_entity_channel_1000_calls() {
    let _g = db_guard();
    let (store, dir) = open_store("bench");
    let index = Arc::new(RwLock::new(EntityIndex::new()));
    const N: usize = 100;
    for i in 0..N {
        let ent = format!("ent_{i:03}");
        let norm = format!("entity {i:03}");
        let ep = format!("ep_{i:03}");
        index.write().unwrap().insert(&norm, &ent);
        mk_entity(&store, &ent, &norm);
        mk_episode(&store, &ep);
        mk_edge(
            &store,
            (NodeLabel::EntityNode, ent.as_str()),
            (NodeLabel::EpisodeNode, ep.as_str()),
            EdgeLabel::Mentions,
        );
    }
    let src = OverGraphVectorCandidateSource::with_entity_index(
        Arc::clone(&store),
        Arc::new(FailEmbed),
        Arc::clone(&index),
        100,
    );
    // 预热。
    for _ in 0..20 {
        let _ = src.entity("entity 050 entity 051");
    }
    let mut samples = Vec::with_capacity(1000);
    for _ in 0..1000 {
        let t0 = std::time::Instant::now();
        let c = src.entity("entity 050 entity 051");
        samples.push(t0.elapsed());
        assert_eq!(c.len(), 2);
    }
    samples.sort();
    let total_us: f64 = samples.iter().map(|d| d.as_secs_f64() * 1e6).sum();
    let mean = total_us / samples.len() as f64;
    let p50 = samples[samples.len() / 2].as_secs_f64() * 1e6;
    let p95 = samples[samples.len() * 95 / 100].as_secs_f64() * 1e6;
    eprintln!(
        "entity() bench: N=1000 (index=100 entities, 2 matched) total={:.2}ms mean={:.1}us p50={:.1}us p95={:.1}us",
        total_us / 1000.0,
        mean,
        p50,
        p95
    );
    assert!(total_us < 10_000_000.0, "sanity: 1000 calls < 10s");
    drop(src);
    drop(store);
    cleanup(&dir);
}
