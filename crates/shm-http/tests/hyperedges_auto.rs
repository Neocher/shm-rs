//! TASK-20261229-16（R9-9）— 写入确定性超边 + Entity/MENTIONS 规则抽取（design §12 #7–#21）。
//!
//! hermetic：DB 落 `temp_dir()`（硬拒绝生产 `data/shm_overgraph_db` 路径）；不联网、不起
//! socket；overgraph 全局参与者池 + 异步 drop → DB 打开测试用全局 Mutex 串行化。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::Value;
use shm_engine::{EntityCandidate, PipelineOutcome};
use shm_http::{
    AppContext, Clock, FixedClock, HttpConfig, HttpRequest, InMemoryRetrievalBackend,
    OverGraphStoreBackend, OverGraphWriterBackend, RateLimitConfig, RateLimiter, TokenInfo,
    WriteInput, WriterBackend, WriterOptions, handle,
};
use shm_model::{Entity, SourceType};
use shm_store::{EdgeLabel, NodeLabel, NodeRef, PropValue, Props};
use shm_store_overgraph::OverGraphStore;

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);
static DB_SERIAL: Mutex<()> = Mutex::new(());

/// 串行化 DB open/close（overgraph 全局参与者池 + 异步 drop）。
fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

/// 唯一 tmp 目录（不预创建）；硬拒绝生产 `data/shm_overgraph_db` 路径。
fn fresh_dir(name: &str) -> PathBuf {
    let n = DIR_SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "shm_r9_9_hedge_{}_{}_{}",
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
        "hyperedge 测试目录必须落在 tmp，不得指向生产 data/"
    );
    dir
}

fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

fn open_store(name: &str) -> (Arc<OverGraphStore>, PathBuf) {
    let dir = fresh_dir(name);
    let path = dir.join("shm_overgraph_db");
    std::fs::create_dir_all(&dir).expect("create tmp dir");
    let store = OverGraphStore::open(&path).expect("open tmp OverGraphStore");
    (Arc::new(store), dir)
}

fn input(content: &str, source: &str, created_at: f64) -> WriteInput {
    WriteInput {
        content: content.to_string(),
        source: source.to_string(),
        force_promote: false,
        source_type: SourceType::Direct,
        namespace: None,
        visibility: "private".to_string(),
        metadata: None,
        created_at,
        supersedes: Vec::new(),
        amends: Vec::new(),
    }
}

fn writer_with_base(store: &Arc<OverGraphStore>, base: &str) -> OverGraphWriterBackend {
    OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            id_base: Some(base.to_string()),
            ..WriterOptions::default()
        },
    )
}

fn write(writer: &OverGraphWriterBackend, content: &str, source: &str, ts: f64) -> String {
    let res = writer.run_pipeline(&input(content, source, ts));
    assert_eq!(
        res.outcome,
        PipelineOutcome::Created,
        "write must be Created"
    );
    res.episode_id
}

fn entity_id(name: &str, ty: &str, ts: f64) -> String {
    Entity::new(name, ty, ts)
        .expect("Entity::new")
        .id()
        .0
        .clone()
}

fn props_str<'a>(props: &'a Props, key: &str) -> Option<&'a str> {
    match props.get(key) {
        Some(PropValue::Str(s)) => Some(s.as_str()),
        _ => None,
    }
}

fn props_f64(props: &Props, key: &str) -> Option<f64> {
    match props.get(key) {
        Some(PropValue::Float(f)) => Some(*f),
        _ => None,
    }
}

fn hyperedge_node_ids(store: &Arc<OverGraphStore>) -> Vec<String> {
    let rows = store
        .get_nodes_by_label_paged(NodeLabel::HyperedgeNode, 1000)
        .expect("list HyperedgeNode");
    rows.into_iter().map(|(k, _)| k).collect()
}

fn member_ids(store: &Arc<OverGraphStore>, hyperedge_id: &str) -> Vec<String> {
    store
        .edges(
            &NodeRef {
                label: NodeLabel::HyperedgeNode,
                key: hyperedge_id.to_string(),
            },
            Some(EdgeLabel::HyperedgeMember),
        )
        .expect("edges HyperedgeNode")
        .into_iter()
        .map(|e| e.to.key)
        .collect()
}

fn hyperedge_props(store: &Arc<OverGraphStore>, hyperedge_id: &str) -> Option<Props> {
    store
        .get_node(NodeLabel::HyperedgeNode, hyperedge_id)
        .expect("get HyperedgeNode")
        .map(|(_, p)| p)
}

/// 找到指定 `type` 的超边（按 `created_at` 升序返回 `(id, props)`）。
fn hyperedges_of_type(store: &Arc<OverGraphStore>, ty: &str) -> Vec<(String, Props)> {
    let mut out: Vec<(String, Props)> = hyperedge_node_ids(store)
        .into_iter()
        .filter_map(|id| {
            let props = hyperedge_props(store, &id)?;
            if props_str(&props, "type") == Some(ty) {
                Some((id, props))
            } else {
                None
            }
        })
        .collect();
    out.sort_by(|a, b| {
        props_f64(&a.1, "created_at")
            .partial_cmp(&props_f64(&b.1, "created_at"))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    out
}

// ── #7：实体落库（props 逐字段） ────────────────────────────────────────────

#[test]
fn entity_node_persisted_with_python_props() {
    let _g = db_guard();
    let (store, dir) = open_store("entity_props");
    let writer = writer_with_base(&store, "b7");
    let ep = write(&writer, "Alice Smith helps", "s1", 1000.0);

    let eid = entity_id("Alice Smith", "Person", 1000.0);
    assert!(eid.starts_with("ent_"));
    let (_, props) = store
        .get_node(NodeLabel::EntityNode, &eid)
        .expect("get EntityNode")
        .expect("entity node exists");
    assert_eq!(props_str(&props, "id"), Some(eid.as_str()));
    assert_eq!(props_str(&props, "name"), Some("Alice Smith"));
    assert_eq!(props_str(&props, "norm_name"), Some("alice smith"));
    assert_eq!(props_str(&props, "entity_type"), Some("Person"));
    assert_eq!(props.get("archived"), Some(&PropValue::Bool(false)));
    assert_eq!(props_f64(&props, "created_at"), Some(1000.0));
    let _ = ep;

    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #7b：同名实体覆盖写（同 id；created_at 刷新为本次 now） ──────────────────

#[test]
fn entity_overwrite_refreshes_created_at_keeps_single_node() {
    let _g = db_guard();
    let (store, dir) = open_store("entity_overwrite");
    let writer = writer_with_base(&store, "bo");
    let _ = write(&writer, "Alice Smith first", "s1", 1000.0);
    let _ = write(&writer, "Alice Smith second", "s1", 1010.0);

    let eid = entity_id("Alice Smith", "Person", 1010.0);
    let (_, props) = store
        .get_node(NodeLabel::EntityNode, &eid)
        .expect("get EntityNode")
        .expect("entity node exists");
    // Python `create_entity` 语义：同名同 id，created_at 刷新为本次 now（不保留首写）。
    assert_eq!(props_f64(&props, "created_at"), Some(1010.0));
    let rows = store
        .get_nodes_by_label_paged(NodeLabel::EntityNode, 100)
        .unwrap();
    assert_eq!(rows.len(), 1, "same norm_name → single EntityNode");

    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #8：MENTIONS 边（EntityNode → EpisodeNode） ──────────────────────────────

#[test]
fn mentions_edge_links_entity_to_episode() {
    let _g = db_guard();
    let (store, dir) = open_store("mentions");
    let writer = writer_with_base(&store, "b8");
    let ep = write(&writer, "华为科技有限公司发布", "s1", 1000.0);

    let eid = entity_id("华为科技有限公司", "Organization", 1000.0);
    let edges = store
        .edges(
            &NodeRef {
                label: NodeLabel::EntityNode,
                key: eid.clone(),
            },
            Some(EdgeLabel::Mentions),
        )
        .expect("edges EntityNode");
    assert_eq!(edges.len(), 1, "one MENTIONS edge");
    assert_eq!(edges[0].from.label, NodeLabel::EntityNode);
    assert_eq!(edges[0].from.key, eid);
    assert_eq!(edges[0].to.label, NodeLabel::EpisodeNode);
    assert_eq!(edges[0].to.key, ep);

    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #9：MENTIONS 幂等（同实体同 episode 重写 → 边数不增） ─────────────────────

#[test]
fn mentions_edge_is_idempotent_on_rewrite() {
    let _g = db_guard();
    let (store, dir) = open_store("mentions_idem");
    // 两个 writer 用同一 id_base → 第二次写产出同一 episode_id（`ep:s:b:1`）。
    let w1 = writer_with_base(&store, "bi");
    let ep1 = write(&w1, "Alice Smith and Bob Jones", "s", 1000.0);
    let w2 = writer_with_base(&store, "bi");
    let ep2 = write(&w2, "Alice Smith and Bob Jones", "s", 1000.0);
    assert_eq!(ep1, ep2, "same id_base + seq → same episode id");

    let eid = entity_id("Alice Smith", "Person", 1000.0);
    let edges = store
        .edges(
            &NodeRef {
                label: NodeLabel::EntityNode,
                key: eid,
            },
            Some(EdgeLabel::Mentions),
        )
        .expect("edges EntityNode");
    assert_eq!(edges.len(), 1, "rewrite must not duplicate MENTIONS edge");

    drop(w1);
    drop(w2);
    drop(store);
    cleanup(&dir);
}

// ── #10：fail-open（实体失败/embed 失败不阻塞主写；单实体失败不影响其它实体） ─

struct FailEmbed;

impl shm_http::Embed for FailEmbed {
    fn embed(&self, _key: &str) -> Result<Vec<f32>, shm_http::EmbedError> {
        Err(shm_http::EmbedError::Unavailable("boom".to_string()))
    }
}

#[test]
fn fail_open_entity_and_embed_failures_do_not_block_write() {
    let _g = db_guard();
    let (store, dir) = open_store("fail_open_embed");
    let writer = OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            id_base: Some("bf".to_string()),
            embed: Some(Arc::new(FailEmbed)),
            ..WriterOptions::default()
        },
    );
    // embed 失败 → dense 降级 None，EpisodeNode 仍落库；实体仍落库；outcome 恒 Created。
    let res = writer.run_pipeline(&input("Alice Smith test", "s", 1000.0));
    assert_eq!(res.outcome, PipelineOutcome::Created);
    assert!(
        store
            .get_node(NodeLabel::EpisodeNode, &res.episode_id)
            .unwrap()
            .is_some()
    );
    let eid = entity_id("Alice Smith", "Person", 1000.0);
    assert!(
        store
            .get_node(NodeLabel::EntityNode, &eid)
            .unwrap()
            .is_some()
    );

    drop(writer);
    drop(store);
    cleanup(&dir);
}

#[test]
fn fail_open_single_entity_failure_does_not_affect_others() {
    let _g = db_guard();
    let (store, dir) = open_store("fail_open_entity");
    let writer = writer_with_base(&store, "be");
    let ep = write(&writer, "plain", "s", 1000.0);

    // 直接走 fail-open seam：空名候选 → Entity::new Err（eprintln）；有效候选仍落库。
    writer.write_entities(
        &ep,
        1000.0,
        &[
            EntityCandidate {
                name: "   ".to_string(),
                entity_type: "Person".to_string(),
                position: 0,
            },
            EntityCandidate {
                name: "Bob Jones".to_string(),
                entity_type: "Person".to_string(),
                position: 4,
            },
        ],
    );
    let eid = entity_id("Bob Jones", "Person", 1000.0);
    assert!(
        store
            .get_node(NodeLabel::EntityNode, &eid)
            .unwrap()
            .is_some(),
        "valid entity must persist despite sibling failure"
    );

    // 关闭 store 后 write_entities / write_hyperedges 只留痕不 panic（fail-open）。
    let _ = store.as_ref().clone().close();
    writer.write_entities(
        &ep,
        1000.0,
        &[EntityCandidate {
            name: "Carol White".to_string(),
            entity_type: "Person".to_string(),
            position: 0,
        }],
    );
    writer.write_hyperedges(&ep, "s", 1000.0);

    drop(writer);
    drop(store);
    cleanup(&dir);
}

#[test]
fn fail_open_hyperedge_failure_does_not_block_write() {
    let _g = db_guard();
    let (store, dir) = open_store("fail_open_hedge");
    let writer = writer_with_base(&store, "bh");
    let e1 = write(&writer, "first", "s", 1000.0);
    // 删掉 e1（缓冲仍记着它）→ 下一次写触发 temporal 对超边时成员 e1 不存在 →
    // HYPEREDGE_MEMBER 边失败 → eprintln + 继续；e2 仍 Created 且落库。
    store
        .delete_node(NodeLabel::EpisodeNode, &e1)
        .expect("delete e1");
    let res = writer.run_pipeline(&input("second", "s", 1010.0));
    assert_eq!(res.outcome, PipelineOutcome::Created, "fail-open");
    assert!(
        store
            .get_node(NodeLabel::EpisodeNode, &res.episode_id)
            .unwrap()
            .is_some(),
        "episode must persist"
    );

    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #11：temporal 窗口（3 条 → 第 3 条生成 [self] + 前 2） ──────────────────

#[test]
fn temporal_hyperedge_window_three_episodes() {
    let _g = db_guard();
    let (store, dir) = open_store("temporal3");
    let writer = writer_with_base(&store, "bt3");
    let e1 = write(&writer, "a", "s1", 1000.0);
    let e2 = write(&writer, "b", "s1", 1010.0);
    let e3 = write(&writer, "c", "s1", 1020.0);

    let temporal = hyperedges_of_type(&store, "temporal");
    assert_eq!(temporal.len(), 2, "pair at 2nd write + 3-member at 3rd");
    // 第 3 条写生成的 temporal：created_at=1020 → 成员 [e3] + DESC 前 2 = [e2, e1]。
    let (hid, props) = &temporal[1];
    assert_eq!(props_f64(props, "created_at"), Some(1020.0));
    assert_eq!(
        member_ids(&store, hid),
        vec![e3.clone(), e2.clone(), e1.clone()]
    );
    // 第 2 条写生成的对超边：成员 [e2, e1]。
    assert_eq!(member_ids(&store, &temporal[0].0), vec![e2, e1]);

    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #12：temporal 下界（仅 1 条同 source → 不建超边） ────────────────────────

#[test]
fn single_episode_creates_no_hyperedge() {
    let _g = db_guard();
    let (store, dir) = open_store("single");
    let writer = writer_with_base(&store, "bs");
    let _ = write(&writer, "a", "s1", 1000.0);
    assert!(
        hyperedge_node_ids(&store).is_empty(),
        "single episode must not create hyperedge"
    );
    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #13：temporal 对（2 条 → [self, 前 1]） ──────────────────────────────────

#[test]
fn temporal_pair_hyperedge() {
    let _g = db_guard();
    let (store, dir) = open_store("temporal_pair");
    let writer = writer_with_base(&store, "btp");
    let e1 = write(&writer, "a", "s1", 1000.0);
    let e2 = write(&writer, "b", "s1", 1010.0);
    let temporal = hyperedges_of_type(&store, "temporal");
    assert_eq!(temporal.len(), 1);
    assert_eq!(member_ids(&store, &temporal[0].0), vec![e2, e1]);
    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #14：episode 窗口（5 条 <3600s → episode 超边成员 [self] + 前 7） ────────

#[test]
fn episode_hyperedge_window_five_episodes() {
    let _g = db_guard();
    let (store, dir) = open_store("episode5");
    let writer = writer_with_base(&store, "be5");
    let mut eps = Vec::new();
    for i in 0..5 {
        eps.push(write(&writer, "x", "s1", 1000.0 + (i as f64) * 10.0));
    }
    let episode = hyperedges_of_type(&store, "episode");
    assert_eq!(episode.len(), 1, "window>=4 reached at 5th write only");
    let (hid, props) = &episode[0];
    assert_eq!(props_f64(props, "created_at"), Some(1040.0));
    let expected = vec![
        eps[4].clone(),
        eps[3].clone(),
        eps[2].clone(),
        eps[1].clone(),
        eps[0].clone(),
    ];
    assert_eq!(member_ids(&store, hid), expected);
    // 同一次写也创建了 temporal（recent>=2）。
    assert_eq!(hyperedges_of_type(&store, "temporal").len(), 4);

    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #15：窗口过期（差 >3600s → 不建） ────────────────────────────────────────

#[test]
fn window_expiry_beyond_3600s_creates_no_hyperedge() {
    let _g = db_guard();
    let (store, dir) = open_store("expiry");
    let writer = writer_with_base(&store, "bx");
    let _ = write(&writer, "a", "s1", 1000.0);
    let _ = write(&writer, "b", "s1", 5000.0);
    assert!(
        hyperedge_node_ids(&store).is_empty(),
        "3600s 窗口外的历史条目不参与判定"
    );
    drop(writer);
    drop(store);
    cleanup(&dir);
}

#[test]
fn window_3600_includes_episodes_older_than_300s() {
    let _g = db_guard();
    let (store, dir) = open_store("window_3600");
    let writer = writer_with_base(&store, "b36");
    // e1@1000 距 e5@2300 = 1300s：>300s（不进 recent）但 <3600s（仍在 window）。
    let e1 = write(&writer, "a", "s1", 1000.0);
    let e2 = write(&writer, "b", "s1", 2000.0);
    let e3 = write(&writer, "c", "s1", 2100.0);
    let e4 = write(&writer, "d", "s1", 2200.0);
    let e5 = write(&writer, "e", "s1", 2300.0);

    // window（3600s）≥4 → episode 超边含 e1（若误按 300s 剪枝会只剩 3 条 → 不建）。
    let episode = hyperedges_of_type(&store, "episode");
    assert_eq!(episode.len(), 1, "episode window uses 3600s, not 300s");
    let (hid, props) = &episode[0];
    assert_eq!(props_f64(props, "created_at"), Some(2300.0));
    assert_eq!(
        member_ids(&store, hid),
        vec![e5.clone(), e4.clone(), e3.clone(), e2.clone(), e1.clone()],
        "e1 older than 300s must still be a window member"
    );
    // 该次写 recent = [e4, e3, e2]（e2@2000 距 2300 = 300 含边界；e1 不含）→ temporal [e5]+3。
    let temporal = hyperedges_of_type(&store, "temporal");
    let last = &temporal[temporal.len() - 1];
    assert_eq!(
        member_ids(&store, &last.0),
        vec![e5.clone(), e4.clone(), e3.clone(), e2.clone()],
        "recent excludes e1 (older than 300s)"
    );

    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #16：HYPEREDGE_MEMBER 幂等 ───────────────────────────────────────────────

#[test]
fn hyperedge_member_edge_is_idempotent() {
    let _g = db_guard();
    let (store, dir) = open_store("member_idem");
    let writer = writer_with_base(&store, "bmi");
    let e1 = write(&writer, "a", "s1", 1000.0);
    let e2 = write(&writer, "b", "s1", 1010.0);
    let hedge = hyperedges_of_type(&store, "temporal")[0].0.clone();
    let before = member_ids(&store, &hedge);
    assert_eq!(before, vec![e2.clone(), e1.clone()]);

    // 重复 upsert 同一 (HyperedgeNode → EpisodeNode, HYPEREDGE_MEMBER) 边 → 幂等不增。
    store
        .upsert_edge(
            &NodeRef {
                label: NodeLabel::HyperedgeNode,
                key: hedge.clone(),
            },
            &NodeRef {
                label: NodeLabel::EpisodeNode,
                key: e1.clone(),
            },
            &EdgeLabel::HyperedgeMember,
            &Props::new(),
        )
        .expect("upsert_edge idempotent");
    let after = member_ids(&store, &hedge);
    assert_eq!(after, before, "edge must not duplicate");

    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #17：超边 props 逐字段 ───────────────────────────────────────────────────

#[test]
fn hyperedge_props_match_python_shape() {
    let _g = db_guard();
    let (store, dir) = open_store("hedge_props");
    let writer = writer_with_base(&store, "bp");
    let _ = write(&writer, "a", "src-x", 1000.0);
    let _ = write(&writer, "b", "src-x", 1010.0);

    // temporal 对超边。
    let (hid, props) = hyperedges_of_type(&store, "temporal")[0].clone();
    assert_eq!(hid, "hedge:bp:1");
    assert_eq!(props_str(&props, "id"), Some(hid.as_str()));
    assert_eq!(props_str(&props, "type"), Some("temporal"));
    assert_eq!(props_f64(&props, "created_at"), Some(1010.0));
    assert_eq!(props_f64(&props, "gate_value"), Some(1.0));
    let metadata_raw = props_str(&props, "metadata").expect("metadata string");
    let metadata: Value = serde_json::from_str(metadata_raw).expect("metadata JSON");
    assert_eq!(metadata["start_time"], 710.0, "now-300");
    assert_eq!(metadata["end_time"], 1010.0);
    assert_eq!(props_str(&props, "agent_scope"), Some("\"global\""));
    assert_eq!(props_str(&props, "source_agent_id"), Some("system"));
    assert_eq!(props_f64(&props, "source_timestamp"), Some(0.0));
    // `supersession_of: Null` 写入后被 store 转换剔除（对齐 Python 剔 None）→ 读回缺失。
    assert!(!props.contains_key("supersession_of"));

    // episode 超边（5 条同 source）。
    let writer2 = writer_with_base(&store, "bp2");
    for i in 0..5 {
        let _ = write(&writer2, "x", "src-y", 2000.0 + (i as f64) * 10.0);
    }
    let episode = hyperedges_of_type(&store, "episode");
    assert_eq!(episode.len(), 1);
    let (_, props) = &episode[0];
    assert_eq!(props_str(props, "type"), Some("episode"));
    let metadata_raw = props_str(props, "metadata").expect("metadata string");
    let metadata: Value = serde_json::from_str(metadata_raw).expect("metadata JSON");
    assert_eq!(metadata["topic"], "batch_src-y_2040");

    drop(writer);
    drop(writer2);
    drop(store);
    cleanup(&dir);
}

// ── #18：超边 id 跨写唯一且确定 ──────────────────────────────────────────────

#[test]
fn hyperedge_ids_unique_and_deterministic() {
    let _g = db_guard();
    let (store, dir) = open_store("hedge_ids");
    let writer = writer_with_base(&store, "baseX");
    let _ = write(&writer, "a", "s1", 1000.0);
    let _ = write(&writer, "b", "s1", 1010.0);
    let _ = write(&writer, "c", "s1", 1020.0);
    let mut ids = hyperedge_node_ids(&store);
    ids.sort();
    assert_eq!(ids, vec!["hedge:baseX:1", "hedge:baseX:2"]);
    assert!(ids.iter().all(|id| id.starts_with("hedge:baseX:")));
    drop(writer);
    drop(store);
    cleanup(&dir);
}

// ── #19：/hyperedges 4 条只读路由接线（真实 StoreBackend） ───────────────────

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

fn ctx_with_real_backends(store: &Arc<OverGraphStore>, clock: Arc<FixedClock>) -> AppContext {
    let writer = OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            id_base: Some("rt".to_string()),
            ..WriterOptions::default()
        },
    );
    AppContext {
        store: Box::new(OverGraphStoreBackend::new(Arc::clone(store))),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer: Box::new(writer),
        rate_limiter: RateLimiter::new(
            RateLimitConfig {
                window: 60,
                max: 10000,
                retry_after: 60,
            },
            clock as Arc<dyn Clock>,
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

fn get_auth(path: &str) -> HttpRequest {
    HttpRequest::new("GET", path).header("Authorization", "Bearer secret")
}

fn post_auth(path: &str, body: &str) -> HttpRequest {
    HttpRequest::new("POST", path)
        .json(body)
        .header("Authorization", "Bearer secret")
}

#[test]
fn hyperedges_routes_served_from_real_backend() {
    let _g = db_guard();
    let (store, dir) = open_store("routes");
    let clock = Arc::new(FixedClock::new(1000));
    let ctx = ctx_with_real_backends(&store, Arc::clone(&clock));
    let cfg = admin_cfg();

    let r1 = handle(
        post_auth(
            "/memories/episodes",
            r#"{"content":"Alice Smith first","source":"s1"}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(r1.status, 200, "{}", r1.body);
    let e1 = serde_json::from_str::<Value>(&r1.body).unwrap()["episode_id"]
        .as_str()
        .unwrap()
        .to_string();
    clock.advance(10);
    let r2 = handle(
        post_auth(
            "/memories/episodes",
            r#"{"content":"second","source":"s1"}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(r2.status, 200, "{}", r2.body);
    let e2 = serde_json::from_str::<Value>(&r2.body).unwrap()["episode_id"]
        .as_str()
        .unwrap()
        .to_string();

    // GET /hyperedges → 200 {"hyperedges":[...], "total": N}（≥1，成员含两 episode）。
    let resp = handle(get_auth("/hyperedges"), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    let list = v["hyperedges"].as_array().expect("hyperedges array");
    assert_eq!(v["total"].as_u64(), Some(list.len() as u64));
    assert!(
        !list.is_empty(),
        "GET /hyperedges must return the created hyperedge"
    );
    let temporal = list
        .iter()
        .find(|h| h["type"] == "temporal")
        .expect("temporal hyperedge present");
    let members: Vec<&str> = temporal["member_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m.as_str().unwrap())
        .collect();
    assert!(members.contains(&e1.as_str()), "members={members:?}");
    assert!(members.contains(&e2.as_str()), "members={members:?}");
    // 6 字段形状。
    let keys: Vec<&str> = temporal
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    let mut sorted = keys.clone();
    sorted.sort_unstable();
    assert_eq!(
        sorted,
        vec![
            "created_at",
            "gate_value",
            "id",
            "member_ids",
            "metadata",
            "type"
        ]
    );
    assert!(temporal["metadata"].is_object(), "metadata must be object");

    let hid = temporal["id"].as_str().unwrap().to_string();

    // GET /hyperedges/{id} → 200。
    let resp = handle(get_auth(&format!("/hyperedges/{hid}")), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let one: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(one["id"].as_str(), Some(hid.as_str()));
    assert_eq!(one["gate_value"], 1.0);

    // GET /hyperedges/{unknown} → 404。
    let resp = handle(get_auth("/hyperedges/no-such-hedge"), &cfg, &ctx);
    assert_eq!(resp.status, 404, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["detail"], "Hyperedge no-such-hedge not found");

    // GET /hyperedges/by-node/{e1} 与 GET /nodes/{e1}/hyperedges → 200 同源。
    let r_by = handle(get_auth(&format!("/hyperedges/by-node/{e1}")), &cfg, &ctx);
    assert_eq!(r_by.status, 200, "{}", r_by.body);
    let v_by: Value = serde_json::from_str(&r_by.body).unwrap();
    assert_eq!(v_by["total"].as_u64(), Some(1));
    assert_eq!(v_by["hyperedges"][0]["id"].as_str(), Some(hid.as_str()));
    let r_nb = handle(get_auth(&format!("/nodes/{e1}/hyperedges")), &cfg, &ctx);
    assert_eq!(r_nb.status, 200, "{}", r_nb.body);
    let v_nb: Value = serde_json::from_str(&r_nb.body).unwrap();
    assert_eq!(v_nb["total"].as_u64(), Some(1));
    assert_eq!(v_nb["hyperedges"][0]["id"].as_str(), Some(hid.as_str()));

    // 未知节点的 by-node → 200 空表 total 0。
    let r_none = handle(get_auth("/hyperedges/by-node/nope"), &cfg, &ctx);
    assert_eq!(r_none.status, 200, "{}", r_none.body);
    let v_none: Value = serde_json::from_str(&r_none.body).unwrap();
    assert_eq!(v_none["total"].as_u64(), Some(0));
    assert!(v_none["hyperedges"].as_array().unwrap().is_empty());

    // limit 非法 → 422 精确 detail。
    let resp = handle(
        HttpRequest::new("GET", "/hyperedges")
            .with_query("limit", "0")
            .header("Authorization", "Bearer secret"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 422, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["detail"], "limit must be an integer between 1 and 500");
    let resp = handle(
        HttpRequest::new("GET", "/hyperedges")
            .with_query("limit", "501")
            .header("Authorization", "Bearer secret"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 422, "{}", resp.body);

    // POST /hyperedges 保持 503（手动创建不在 scope）。
    let resp = handle(
        post_auth(
            "/hyperedges",
            r#"{"type":"episode","member_ids":["a","b"]}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 503, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["detail"], "Hyperedge manager not available");

    // 路由写路径同时落了实体节点（内容含 Alice Smith）。
    let eid = entity_id("Alice Smith", "Person", 1000.0);
    assert!(
        store
            .get_node(NodeLabel::EntityNode, &eid)
            .unwrap()
            .is_some()
    );

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #20：InMemory 默认后端仍 503（语义不回归，见 list_routes/router_table） ───

// ── #21：性能（`#[ignore]`；100 条 batch 含实体+超边，录 p50/p95，不写硬门） ──

#[test]
#[ignore]
fn perf_100_writes_with_entities_and_hyperedges() {
    let _g = db_guard();
    let (store, dir) = open_store("perf100");
    let writer = writer_with_base(&store, "perf");
    const N: usize = 100;
    let mut samples: Vec<f64> = Vec::with_capacity(N);
    for i in 0..N {
        let content = format!(
            "Alice Smith and 华为科技有限公司 discussed topic {} with Bob Jones",
            i
        );
        let start = std::time::Instant::now();
        let res = writer.run_pipeline(&input(&content, "perf-src", 1000.0 + i as f64));
        let elapsed = start.elapsed().as_secs_f64() * 1e6; // µs
        assert_eq!(res.outcome, PipelineOutcome::Created);
        samples.push(elapsed);
    }
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let p50 = samples[N / 2];
    let p95 = samples[(N * 95) / 100];
    println!("R9-9 perf: n={N} write-with-entities+hyperedges p50={p50:.1}us p95={p95:.1}us");
    // 至少落了实体 + 超边。
    assert!(
        !store
            .get_nodes_by_label_paged(NodeLabel::HyperedgeNode, 1000)
            .unwrap()
            .is_empty()
    );
    drop(writer);
    drop(store);
    cleanup(&dir);
}

/// 8 线程并发写 200 条（含实体+超边；生产口径写门 `write_gate: Some`）→ p50/p95 与吞吐。
///
/// 孔明裁定 A 补充（硬要求 8 第 4 点）：确认写门内串行段从 1→~18 次引擎调用后，
/// 并发写下不造成写吞吐明显下降。
#[test]
#[ignore]
fn perf_concurrent_8_threads_200_writes() {
    let _g = db_guard();
    let (store, dir) = open_store("perf_conc");
    let writer = Arc::new(OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            id_base: Some("perfc".to_string()),
            write_gate: Some(Arc::new(Mutex::new(()))),
            ..WriterOptions::default()
        },
    ));
    const THREADS: usize = 8;
    const PER_THREAD: usize = 200;
    let t0 = std::time::Instant::now();
    let mut joins = Vec::with_capacity(THREADS);
    for t in 0..THREADS {
        let w = Arc::clone(&writer);
        joins.push(std::thread::spawn(move || {
            let mut samples = Vec::with_capacity(PER_THREAD);
            for i in 0..PER_THREAD {
                let content =
                    format!("Alice Smith and 华为科技有限公司 thread {t} item {i} with Bob Jones");
                let start = std::time::Instant::now();
                let res = w.run_pipeline(&input(
                    &content,
                    "perf-conc-src",
                    1000.0 + (t * PER_THREAD + i) as f64,
                ));
                samples.push(start.elapsed().as_secs_f64() * 1e6);
                assert_eq!(res.outcome, PipelineOutcome::Created);
            }
            samples
        }));
    }
    let mut all = Vec::with_capacity(THREADS * PER_THREAD);
    for j in joins {
        all.extend(j.join().expect("join"));
    }
    let total_elapsed = t0.elapsed().as_secs_f64();
    all.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = all.len();
    let p50 = all[n / 2];
    let p95 = all[(n * 95) / 100];
    println!(
        "R9-9 perf CONCURRENT: threads={THREADS} writes/thread={PER_THREAD} total={n} p50={p50:.1}us p95={p95:.1}us throughput={:.0}/s elapsed={total_elapsed:.2}s",
        n as f64 / total_elapsed
    );
    assert!(n == THREADS * PER_THREAD);
    drop(writer);
    drop(store);
    cleanup(&dir);
}
