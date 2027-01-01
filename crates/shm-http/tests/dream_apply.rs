//! TASK-20261229-17 — R9-10 Dream PERSIST 落库 + `/dream/candidates/apply` 真应用
//! （design §8 A1–A18）。
//!
//! hermetic：DB 全落 `temp_dir()`（硬拒绝生产 `data/shm_overgraph_db`）；embed 用
//! `MockEmbed`（无 socket）；audit 用内存 spy；不读 `$HOME`、不联网、不 systemctl。
//! overgraph 全局参与者池 + 异步 drop → DB 打开的测试用全局 Mutex 串行化。

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use serde_json::Value;
use shm_engine::MemberNode;
use shm_governance::audit::{AuditOperation, AuditTrace, BlockStats};
use shm_http::{
    AppContext, AuditBackend, Bm25Index, Clock, CommunitySummary, DreamApplyOps,
    DreamCandidateRecord, DreamCandidateStore, DreamDataSource, DreamShared, Embed, EmbedError,
    FixedClock, HttpConfig, HttpRequest, HttpResponse, InMemoryDreamCandidateStore,
    InMemoryWriterBackend, MergeOp, OverGraphRetrievalBackend, OverGraphStoreBackend,
    OverGraphWriterBackend, PruneOp, RateLimitConfig, RateLimiter, RetrievalBackend, SidecarError,
    StoreBackend, TokenInfo, WriterBackend, WriterOptions, build_bm25_index, candidate_record,
    handle, run_dream_pipeline,
};
use shm_store::{EdgeLabel, NodeLabel, NodeRef, PropValue, Props};
use shm_store_overgraph::{DENSE_DIM, OverGraphStore};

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
        "shm_r9_10_apply_{}_{}_{}",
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
        "dream_apply 测试目录必须落在 tmp，不得指向生产 data/"
    );
    dir
}

fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

/// 打开 dense tmp store（`DENSE_DIM=512` 索引可用）。
fn open_dense(name: &str) -> (Arc<OverGraphStore>, PathBuf) {
    let dir = fresh_dir(name);
    std::fs::create_dir_all(&dir).expect("create tmp dir");
    let store = OverGraphStore::open_dense(dir.join("db")).expect("open_dense");
    (Arc::new(store), dir)
}

fn one_hot(i: usize) -> Vec<f32> {
    let mut v = vec![0.0f32; DENSE_DIM];
    v[i % DENSE_DIM] = 1.0;
    v
}

/// 可编程 `Embed`：`fail=true` → 恒 `Err`；否则恒返回 `default` 向量。
struct MockEmbed {
    default: Vec<f32>,
    fail: bool,
}

impl MockEmbed {
    fn ok_default(v: Vec<f32>) -> Self {
        Self {
            default: v,
            fail: false,
        }
    }

    fn failing() -> Self {
        Self {
            default: Vec::new(),
            fail: true,
        }
    }
}

impl Embed for MockEmbed {
    fn embed(&self, _key: &str) -> Result<Vec<f32>, EmbedError> {
        if self.fail {
            Err(EmbedError::Unavailable("boom".to_string()))
        } else {
            Ok(self.default.clone())
        }
    }
}

/// 审计 spy：记录 append 次数 / 最近 ops+stats / append 时写门是否被持有。
struct SpyAudit {
    gate: Option<Arc<Mutex<()>>>,
    calls: AtomicUsize,
    gate_held: AtomicBool,
    fail: bool,
    /// append 时执行一次（模拟审计之后存储出错 / 观察改库前的状态）。
    on_append: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    blocks: Mutex<Vec<Vec<AuditOperation>>>,
    last_ops: Mutex<Vec<AuditOperation>>,
    last_stats: Mutex<Option<BlockStats>>,
}

impl SpyAudit {
    fn new(gate: Option<Arc<Mutex<()>>>) -> Self {
        Self {
            gate,
            calls: AtomicUsize::new(0),
            gate_held: AtomicBool::new(false),
            fail: false,
            on_append: Mutex::new(None),
            blocks: Mutex::new(Vec::new()),
            last_ops: Mutex::new(Vec::new()),
            last_stats: Mutex::new(None),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn ops(&self) -> Vec<AuditOperation> {
        self.last_ops
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn stats(&self) -> Option<BlockStats> {
        *self.last_stats.lock().unwrap_or_else(|p| p.into_inner())
    }
}

impl AuditBackend for SpyAudit {
    fn trace(&self, _node_id: &str) -> Option<AuditTrace> {
        None
    }

    fn append(&self, ops: &[AuditOperation], stats: &BlockStats) -> Result<String, SidecarError> {
        if let Some(gate) = &self.gate {
            // 写门被持有 → try_lock 失败（审计与随后的改库在同一临界区）。
            self.gate_held
                .store(gate.try_lock().is_err(), Ordering::SeqCst);
        }
        if let Some(hook) = self.on_append.lock().unwrap().take() {
            hook();
        }
        if self.fail {
            return Err(SidecarError::BadStructure("audit disk full".to_string()));
        }
        self.blocks.lock().unwrap().push(ops.to_vec());
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.last_ops.lock().unwrap_or_else(|p| p.into_inner()) = ops.to_vec();
        *self.last_stats.lock().unwrap_or_else(|p| p.into_inner()) = Some(*stats);
        Ok("spy-hash".to_string())
    }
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
        .header("Authorization", "Bearer secret")
        .header("Content-Length", body.len().to_string())
        .json(body)
}

fn get(path: &str) -> HttpRequest {
    HttpRequest::new("GET", path).header("Authorization", "Bearer secret")
}

fn json(body: &str) -> Value {
    serde_json::from_str(body).expect("JSON body")
}

/// 种子 `EpisodeNode`（props = id/content + extra；可选 dense 向量）。
fn seed_episode(
    store: &Arc<OverGraphStore>,
    id: &str,
    content: &str,
    extra: &[(&str, PropValue)],
    dense: Option<Vec<f32>>,
) {
    let mut p = Props::new();
    p.insert("id".to_string(), PropValue::Str(id.to_string()));
    p.insert("content".to_string(), PropValue::Str(content.to_string()));
    for (k, v) in extra {
        p.insert(k.to_string(), v.clone());
    }
    store
        .upsert_node(NodeLabel::EpisodeNode, id, &p, dense.as_deref())
        .expect("seed episode");
}

fn get_props(store: &Arc<OverGraphStore>, id: &str) -> Option<Props> {
    store
        .get_node(NodeLabel::EpisodeNode, id)
        .expect("get_node")
        .map(|(_, p)| p)
}

fn get_content(store: &Arc<OverGraphStore>, id: &str) -> Option<String> {
    get_props(store, id).map(|p| match p.get("content") {
        Some(PropValue::Str(s)) => s.clone(),
        _ => String::new(),
    })
}

fn writer_with(
    store: &Arc<OverGraphStore>,
    embed: Option<Arc<dyn Embed>>,
    bm25: Option<Arc<RwLock<Bm25Index>>>,
    write_gate: Option<Arc<Mutex<()>>>,
) -> OverGraphWriterBackend {
    OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            embed,
            bm25,
            write_gate,
            id_base: Some("applytest".to_string()),
            dream_apply_enabled: true,
            ..WriterOptions::default()
        },
    )
}

fn make_ctx(
    store: &Arc<OverGraphStore>,
    writer: Box<dyn WriterBackend>,
    retrieval: Box<dyn RetrievalBackend>,
    audit: Option<Arc<dyn AuditBackend>>,
    candidates: Arc<dyn DreamCandidateStore>,
) -> AppContext {
    let store_backend: Box<dyn StoreBackend> = match audit {
        Some(a) => Box::new(OverGraphStoreBackend::with_audit(Arc::clone(store), a)),
        None => Box::new(OverGraphStoreBackend::new(Arc::clone(store))),
    };
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(0));
    AppContext {
        store: store_backend,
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
        working_memory: shm_http::WorkingMemory::new(),
        dream: DreamShared::default(),
        candidates,
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
    }
}

fn make_record(
    id: &str,
    prune: &[&str],
    merge: &[(&str, &str)],
    communities: &[(&str, &[&str])],
) -> DreamCandidateRecord {
    let mut stats: BTreeMap<String, i64> = BTreeMap::new();
    stats.insert("created".to_string(), communities.len() as i64);
    stats.insert("updated".to_string(), 0);
    stats.insert("deleted".to_string(), prune.len() as i64);
    DreamCandidateRecord {
        dream_id: id.to_string(),
        created_at: 0.0,
        trigger_mode: "explicit".to_string(),
        stats,
        community_count: communities.len(),
        prune_count: prune.len(),
        conflict_count: merge.len(),
        community_summaries: communities
            .iter()
            .map(|(cid, members)| CommunitySummary {
                id: cid.to_string(),
                member_count: members.len(),
                member_ids: members.iter().map(|s| s.to_string()).collect(),
                text: None,
            })
            .collect(),
        prune_ops: prune
            .iter()
            .map(|n| PruneOp {
                node_id: n.to_string(),
                reason: "test".to_string(),
            })
            .collect(),
        merge_ops: merge
            .iter()
            .map(|(s, t)| MergeOp {
                node_id: s.to_string(),
                target: t.to_string(),
                reason: "test".to_string(),
            })
            .collect(),
        applied: false,
        discarded: false,
    }
}

fn apply(ctx: &AppContext, cfg: &HttpConfig, id: &str) -> HttpResponse {
    handle(
        post(&format!("/dream/candidates/{id}/apply"), "{}"),
        cfg,
        ctx,
    )
}

fn apply_dry(ctx: &AppContext, cfg: &HttpConfig, id: &str) -> HttpResponse {
    handle(
        post(&format!("/dream/candidates/{id}/apply"), "{}").with_query("dry_run", "true"),
        cfg,
        ctx,
    )
}

fn retrieve(ctx: &AppContext, cfg: &HttpConfig, query: &str) -> Vec<Value> {
    let body = format!("{{\"query\":{}}}", Value::String(query.to_string()));
    let resp = handle(post("/memories/retrieve", &body), cfg, ctx);
    assert_eq!(resp.status, 200, "retrieve body={}", resp.body);
    let v = json(&resp.body);
    v["results"].as_array().cloned().unwrap_or_default()
}

fn result_ids(results: &[Value]) -> Vec<String> {
    results
        .iter()
        .filter_map(|r| r["node_id"].as_str().map(str::to_string))
        .collect()
}

// ═══════════════════════════════════════════════════════════════════════════
// A1：apply 后 CommunityNode / HyperedgeNode / member 边落库；候选从列表消失
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a1_apply_persists_community_and_removes_candidate_from_list() {
    let _g = db_guard();
    let (store, dir) = open_dense("a1");
    seed_episode(&store, "e1", "one", &[], None);
    seed_episode(&store, "e2", "two", &[], None);
    let writer = writer_with(&store, None, None, None);
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a1", &[], &[], &[("c1", &["e1", "e2"])]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let before = handle(get("/dream/candidates"), &cfg, &ctx);
    assert_eq!(json(&before.body)["total"], 1);

    let resp = apply(&ctx, &cfg, "dream_a1");
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);

    // 社区 + 超边节点 + 成员边落库。
    let (_, cprops) = handle_store
        .get_node(NodeLabel::CommunityNode, "c1")
        .expect("get community")
        .expect("community c1 必须落库");
    assert_eq!(
        cprops.get("members"),
        Some(&PropValue::Str("e1,e2".to_string()))
    );
    assert!(
        handle_store
            .get_node(NodeLabel::HyperedgeNode, "he_c1")
            .expect("get hyperedge")
            .is_some(),
        "he_c1 HyperedgeNode 必须落库"
    );
    let edges = handle_store
        .edges(
            &NodeRef {
                label: NodeLabel::HyperedgeNode,
                key: "he_c1".to_string(),
            },
            Some(EdgeLabel::HyperedgeMember),
        )
        .expect("edges");
    let mut members: Vec<String> = edges
        .iter()
        .filter(|e| e.to.label == NodeLabel::EpisodeNode)
        .map(|e| e.to.key.clone())
        .collect();
    members.sort();
    assert_eq!(members, vec!["e1".to_string(), "e2".to_string()]);

    // 候选已 applied → 列表消失。
    let after = handle(get("/dream/candidates"), &cfg, &ctx);
    assert_eq!(json(&after.body)["total"], 0, "{}", after.body);
    let detail = handle(get("/dream/candidates/dream_a1"), &cfg, &ctx);
    assert_eq!(json(&detail.body)["applied"], true);

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A2：prune 真删（get_node None）
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a2_prune_deletes_node() {
    let _g = db_guard();
    let (store, dir) = open_dense("a2");
    for id in ["e1", "e2", "e3", "e4"] {
        seed_episode(&store, id, "content", &[], None);
    }
    let writer = writer_with(&store, None, None, None);
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a2", &["e1"], &[], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = apply(&ctx, &cfg, "dream_a2");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    assert!(get_props(&handle_store, "e1").is_none(), "e1 必须被删");
    for id in ["e2", "e3", "e4"] {
        assert!(get_props(&handle_store, id).is_some(), "{id} 不应被删");
    }

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A3：merge 读-合并-写（target content = T + " | merged: " + S；source 被删；
//     其它 props 保留）
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a3_merge_content_and_delete_source_preserving_other_props() {
    let _g = db_guard();
    let (store, dir) = open_dense("a3");
    seed_episode(
        &store,
        "t",
        "alpha apple",
        &[("namespace", PropValue::Str("ns1".to_string()))],
        None,
    );
    seed_episode(
        &store,
        "s",
        "beta banana",
        &[("namespace", PropValue::Str("ns1".to_string()))],
        None,
    );
    let writer = writer_with(
        &store,
        Some(Arc::new(MockEmbed::ok_default(one_hot(3)))),
        None,
        None,
    );
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a3", &[], &[("s", "t")], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = apply(&ctx, &cfg, "dream_a3");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    assert_eq!(
        get_content(&handle_store, "t").as_deref(),
        Some("alpha apple | merged: beta banana")
    );
    let tp = get_props(&handle_store, "t").expect("target exists");
    assert_eq!(
        tp.get("namespace"),
        Some(&PropValue::Str("ns1".to_string())),
        "merge 只改 content，其它 props 应保留"
    );
    assert!(get_props(&handle_store, "s").is_none(), "source 必须被删");

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A4：合并后超过 2000 字符 → 整条跳过，两条都原样保留（不截断）
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a4_oversized_merge_is_skipped_without_loss() {
    let _g = db_guard();
    let (store, dir) = open_dense("a4");
    // 1500 + 11 + 1000 = 2511 chars（多字节 'é'）→ 超限。
    let t_content = "é".repeat(1500);
    let s_content = "ü".repeat(1000);
    seed_episode(&store, "t", &t_content, &[], None);
    seed_episode(&store, "s", &s_content, &[], None);
    let writer = writer_with(
        &store,
        Some(Arc::new(MockEmbed::ok_default(one_hot(3)))),
        None,
        None,
    );
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a4", &[], &[("s", "t")], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = apply(&ctx, &cfg, "dream_a4");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    assert_eq!(get_content(&handle_store, "t"), Some(t_content));
    assert_eq!(get_content(&handle_store, "s"), Some(s_content));

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A5：二次 apply → success:false 且不重复写
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a5_second_apply_returns_false_without_rewriting() {
    let _g = db_guard();
    let (store, dir) = open_dense("a5");
    seed_episode(&store, "e1", "one", &[], None);
    seed_episode(&store, "e2", "two", &[], None);
    let writer = writer_with(&store, None, None, None);
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a5", &[], &[], &[("c1", &["e1", "e2"])]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let first = apply(&ctx, &cfg, "dream_a5");
    assert_eq!(json(&first.body)["success"], true, "{}", first.body);
    let cprops_before = handle_store
        .get_node(NodeLabel::CommunityNode, "c1")
        .expect("get")
        .expect("some")
        .1;

    let second = apply(&ctx, &cfg, "dream_a5");
    assert_eq!(second.status, 200, "{}", second.body);
    let v = json(&second.body);
    assert_eq!(v["success"], false, "{}", second.body);
    assert_eq!(v["message"], "Apply failed (see logs)");

    // 不重复写：社区节点 props 原样。
    let cprops_after = handle_store
        .get_node(NodeLabel::CommunityNode, "c1")
        .expect("get")
        .expect("some")
        .1;
    assert_eq!(cprops_before, cprops_after);

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A6：prune 目标 protected=true → 仍在，其余照删
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a6_prune_skips_protected_node() {
    let _g = db_guard();
    let (store, dir) = open_dense("a6");
    seed_episode(
        &store,
        "p",
        "keep",
        &[("protected", PropValue::Bool(true))],
        None,
    );
    seed_episode(&store, "q", "drop", &[], None);
    seed_episode(&store, "r", "other", &[], None);
    seed_episode(&store, "s", "other2", &[], None);
    let writer = writer_with(&store, None, None, None);
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a6", &["p", "q"], &[], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = apply(&ctx, &cfg, "dream_a6");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    assert!(
        get_props(&handle_store, "p").is_some(),
        "protected p 必须保留"
    );
    assert!(get_props(&handle_store, "q").is_none(), "非保护 q 应被删");
    for id in ["r", "s"] {
        assert!(get_props(&handle_store, id).is_some());
    }

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A7：prune 目标 quarantine="1"（prop_truthy）→ 仍在
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a7_prune_skips_quarantined_node() {
    let _g = db_guard();
    let (store, dir) = open_dense("a7");
    seed_episode(
        &store,
        "q1",
        "quarantined",
        &[("quarantine", PropValue::Str("1".to_string()))],
        None,
    );
    seed_episode(&store, "e2", "two", &[], None);
    seed_episode(&store, "e3", "three", &[], None);
    let writer = writer_with(&store, None, None, None);
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a7", &["q1"], &[], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = apply(&ctx, &cfg, "dream_a7");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    assert!(
        get_props(&handle_store, "q1").is_some(),
        "quarantine 节点必须保留"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A8：merge target protected → 整条 skip（target 未改、source 未删）
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a8_merge_skipped_when_target_protected() {
    let _g = db_guard();
    let (store, dir) = open_dense("a8");
    seed_episode(
        &store,
        "t",
        "T0",
        &[("protected", PropValue::Str("1".to_string()))],
        None,
    );
    seed_episode(&store, "s", "S0", &[], None);
    seed_episode(&store, "x", "X", &[], None);
    seed_episode(&store, "y", "Y", &[], None);
    let writer = writer_with(
        &store,
        Some(Arc::new(MockEmbed::ok_default(one_hot(5)))),
        None,
        None,
    );
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a8", &[], &[("s", "t")], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = apply(&ctx, &cfg, "dream_a8");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    assert_eq!(
        get_content(&handle_store, "t").as_deref(),
        Some("T0"),
        "protected target content 不得改"
    );
    assert!(
        get_props(&handle_store, "s").is_some(),
        "整条 skip → source 不得删"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A9：prune >50% → success:false + 库零变化（含 total==0 && prune>0）
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a9_prune_over_half_aborts_with_zero_writes() {
    let _g = db_guard();
    let (store, dir) = open_dense("a9");
    seed_episode(&store, "e1", "one", &[], None);
    seed_episode(&store, "e2", "two", &[], None);
    let writer = writer_with(&store, None, None, None);
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a9", &["e1", "e2"], &[], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = apply(&ctx, &cfg, "dream_a9");
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp.body);
    assert_eq!(v["success"], false, "{}", resp.body);
    assert_eq!(
        v["message"],
        "Apply aborted: prune would delete >50% of episodes (2 of 2)"
    );
    assert!(get_props(&handle_store, "e1").is_some(), "中止 → 零落库 e1");
    assert!(get_props(&handle_store, "e2").is_some(), "中止 → 零落库 e2");
    // 未标 applied：候选仍在列表 / detail applied=false。
    let detail = handle(get("/dream/candidates/dream_a9"), &cfg, &ctx);
    assert_eq!(json(&detail.body)["applied"], false, "{}", detail.body);

    // total==0 && prune>0 → 仍中止（严格 > 的边界）。
    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
    let (store0, dir0) = open_dense("a9_empty");
    let writer0 = writer_with(&store0, None, None, None);
    let handle_store0 = writer0.store();
    let candidates0: Arc<dyn DreamCandidateStore> =
        Arc::new(InMemoryDreamCandidateStore::default());
    candidates0.save(make_record("dream_a9_empty", &["ghost"], &[], &[]));
    let ctx0 = make_ctx(
        &store0,
        Box::new(writer0),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates0),
    );
    let resp0 = apply(&ctx0, &cfg, "dream_a9_empty");
    assert_eq!(json(&resp0.body)["success"], false, "{}", resp0.body);
    assert_eq!(
        json(&resp0.body)["message"],
        "Apply aborted: prune would delete >50% of episodes (1 of 0)"
    );
    drop(ctx0);
    let _ = handle_store0.as_ref().clone().close();
    cleanup(&dir0);
}

// ═══════════════════════════════════════════════════════════════════════════
// A10：dry_run → 预览 + 库零写 + applied:false + blocked 去重排序
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a10_dry_run_previews_without_writing() {
    let _g = db_guard();
    let (store, dir) = open_dense("a10");
    seed_episode(&store, "e1", "one", &[], None);
    seed_episode(&store, "e2", "two", &[], None);
    seed_episode(&store, "e3", "three", &[], None);
    seed_episode(
        &store,
        "e4",
        "four",
        &[("protected", PropValue::Bool(true))],
        None,
    );
    seed_episode(&store, "e5", "five", &[], None);
    let writer = writer_with(
        &store,
        Some(Arc::new(MockEmbed::ok_default(one_hot(3)))),
        None,
        None,
    );
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record(
        "dream_a10",
        &["e1", "e4"],
        &[("e2", "e3")],
        &[("c1", &["e1", "e2"])],
    ));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = apply_dry(&ctx, &cfg, "dream_a10");
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp.body);
    assert_eq!(v["dry_run"], true, "{}", resp.body);
    assert_eq!(v["dream_id"], "dream_a10");
    assert_eq!(
        v["would_prune"], 1,
        "e1 计入；e4 protected 不计: {}",
        resp.body
    );
    assert_eq!(v["would_merge"], 1, "{}", resp.body);
    assert_eq!(v["would_create_communities"], 1, "{}", resp.body);
    assert_eq!(v["blocked"], serde_json::json!(["e4"]), "{}", resp.body);

    // 库零写 + 未标 applied。
    assert!(
        get_props(&handle_store, "e1").is_some(),
        "dry_run 不得删 e1"
    );
    assert_eq!(get_content(&handle_store, "e3").as_deref(), Some("three"));
    assert!(get_props(&handle_store, "e2").is_some());
    assert!(
        handle_store
            .get_node(NodeLabel::CommunityNode, "c1")
            .expect("get")
            .is_none(),
        "dry_run 不得建社区"
    );
    let detail = handle(get("/dream/candidates/dream_a10"), &cfg, &ctx);
    assert_eq!(json(&detail.body)["applied"], false, "{}", detail.body);
    let list = handle(get("/dream/candidates"), &cfg, &ctx);
    assert_eq!(json(&list.body)["total"], 1, "{}", list.body);

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A11：成功响应逐字节 == 约定形状
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a11_success_response_matches_exact_bytes() {
    let _g = db_guard();
    let (store, dir) = open_dense("a11");
    seed_episode(&store, "e1", "one", &[], None);
    seed_episode(&store, "e2", "two", &[], None);
    let writer = writer_with(&store, None, None, None);
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a11", &["e1"], &[], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = apply(&ctx, &cfg, "dream_a11");
    assert_eq!(resp.status, 200);
    assert_eq!(
        resp.body,
        "{\"success\":true,\"dream_id\":\"dream_a11\",\"message\":\"Dream applied to production\"}"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A12：store 关闭 apply → 503 + 不标 applied
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a12_closed_store_returns_503_and_does_not_mark_applied() {
    let _g = db_guard();
    let (store, dir) = open_dense("a12");
    seed_episode(&store, "e1", "one", &[], None);
    seed_episode(&store, "e2", "two", &[], None);
    let writer = writer_with(&store, None, None, None);
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a12", &["e1"], &[], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let _ = handle_store.as_ref().clone().close();

    let resp = apply(&ctx, &cfg, "dream_a12");
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(resp.body, "{\"detail\":\"GraphLite store not available\"}");
    let detail = handle(get("/dream/candidates/dream_a12"), &cfg, &ctx);
    assert_eq!(json(&detail.body)["applied"], false, "{}", detail.body);

    drop(ctx);
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A13：成功 → spy audit append 计数 +1（写门内、改库前）+ ops/stats 形状
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a13_success_appends_audit_block_inside_write_gate() {
    let _g = db_guard();
    let (store, dir) = open_dense("a13");
    seed_episode(&store, "e1", "one", &[], None);
    seed_episode(&store, "e2", "two", &[], None);
    seed_episode(&store, "e3", "three", &[], None);
    seed_episode(
        &store,
        "e4",
        "four",
        &[("protected", PropValue::Bool(true))],
        None,
    );
    let gate = Arc::new(Mutex::new(()));
    let spy = Arc::new(SpyAudit::new(Some(Arc::clone(&gate))));
    let writer = writer_with(
        &store,
        Some(Arc::new(MockEmbed::ok_default(one_hot(3)))),
        None,
        Some(Arc::clone(&gate)),
    );
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    // prune: e1（删）+ e4（protected 跳过）；merge: e2→e3（更新）；community: c1（成员 e3 存活）。
    candidates.save(make_record(
        "dream_a13",
        &["e1", "e4"],
        &[("e2", "e3")],
        &[("c1", &["e3"])],
    ));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        Some(Arc::clone(&spy) as Arc<dyn AuditBackend>),
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    assert_eq!(spy.calls(), 0, "apply 前无审计");
    let resp = apply(&ctx, &cfg, "dream_a13");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);

    assert_eq!(spy.calls(), 1, "成功 apply → 恰好 append 1 块");
    assert!(
        spy.gate_held.load(Ordering::SeqCst),
        "审计 append 必须在写门内（审计之后、改库之前不得插入其他写）"
    );
    let ops = spy.ops();
    // R3：merge 记两条（Update(target=e3) + Delete(source=e2)），prune 记一条 Delete(e1)，
    // 共 3 条；skipped（e4 protected）不进 ops。
    assert_eq!(
        ops.len(),
        3,
        "ops = prune delete(e1) + merge update(e3/target) + merge delete(e2/source)，不含 skipped: {ops:?}"
    );
    assert!(
        ops.iter()
            .any(|o| o.op_type == shm_governance::audit::OpType::Delete
                && o.node_id == "e1"
                && o.reason == "dream_apply: prune"),
        "应含 e1 delete（prune）: {ops:?}"
    );
    assert!(
        ops.iter()
            .any(|o| o.op_type == shm_governance::audit::OpType::Update
                && o.node_id == "e3"
                && o.reason == "dream_apply: merge"),
        "R3：merge 的 Update 必须指向被改写的 target（e3）: {ops:?}"
    );
    assert!(
        ops.iter()
            .any(|o| o.op_type == shm_governance::audit::OpType::Delete
                && o.node_id == "e2"
                && o.reason == "dream_apply: merge"),
        "R3：merge 的 Delete 指向被删的 source（e2）: {ops:?}"
    );
    // 被删/被改的节点都留有原文快照，可据审计恢复。
    for (id, content) in [("e1", "one"), ("e2", "two"), ("e3", "three")] {
        let op = ops.iter().find(|o| o.node_id == id).expect("op");
        let old = json(op.old_value.as_deref().expect("old_value"));
        assert_eq!(old["content"], content, "{ops:?}");
    }
    let stats = spy.stats().expect("stats recorded");
    assert_eq!(stats.created, 1, "实建社区数");
    assert_eq!(stats.updated, 1, "实际 merge 成功数");
    assert_eq!(
        stats.deleted, 1,
        "R3 口径：stats.deleted 只算 prune 删除数（e4 protected 不计；merge 的 source 删除不计入）"
    );
    assert_eq!(stats.before_size, 4);
    assert_eq!(
        stats.after_size, 2,
        "before 4 → 删 e1（prune）+ 删 e2（merge source）→ 2（社区节点不计 EpisodeNode）"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A15：merge 后 target 仍可向量检索（B0 重嵌向量；content == merged）
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a15_merge_reembeds_target_dense_vector() {
    let _g = db_guard();
    let (store, dir) = open_dense("a15");
    seed_episode(&store, "t", "alpha one", &[], Some(one_hot(1)));
    seed_episode(&store, "s", "beta two", &[], Some(one_hot(2)));
    // MockEmbed 恒返回 one_hot(9)（merge 重嵌后的向量）。
    let writer = writer_with(
        &store,
        Some(Arc::new(MockEmbed::ok_default(one_hot(9)))),
        None,
        None,
    );
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a15", &[], &[("s", "t")], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = apply(&ctx, &cfg, "dream_a15");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);

    let merged = "alpha one | merged: beta two".to_string();
    assert_eq!(
        get_content(&handle_store, "t").as_deref(),
        Some(merged.as_str())
    );
    let hits: Vec<String> = handle_store
        .vector_search_dense(&one_hot(9), 10, None)
        .expect("vector_search_dense")
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert!(
        hits.contains(&"t".to_string()),
        "merge 后 target 必须带重嵌向量可检索（B0）: hits={hits:?}"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A16：embed 失败（B0 None）→ merge 整条 skip（source 仍在、target content 未变）
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a16_embed_failure_skips_merge_entirely() {
    let _g = db_guard();
    let (store, dir) = open_dense("a16");
    seed_episode(&store, "t", "alpha one", &[], Some(one_hot(1)));
    seed_episode(&store, "s", "beta two", &[], Some(one_hot(2)));
    let writer = writer_with(&store, Some(Arc::new(MockEmbed::failing())), None, None);
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a16", &[], &[("s", "t")], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = apply(&ctx, &cfg, "dream_a16");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    assert_eq!(
        get_content(&handle_store, "t").as_deref(),
        Some("alpha one"),
        "embed 失败 → target 不得改"
    );
    assert!(
        get_props(&handle_store, "s").is_some(),
        "embed 失败 → source 不得删"
    );
    // target 原向量仍在（未写 None 抹除）。
    let hits: Vec<String> = handle_store
        .vector_search_dense(&one_hot(1), 10, None)
        .expect("vector_search_dense")
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert!(
        hits.contains(&"t".to_string()),
        "B0：embed 失败不得写 None 抹 target 既有向量: hits={hits:?}"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A17：prune 后 retrieve 不命中该 node（bm25_remove 生效）
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a17_prune_removes_from_bm25_retrieve() {
    let _g = db_guard();
    let (store, dir) = open_dense("a17");
    seed_episode(&store, "e1", "alpha apple", &[], None);
    seed_episode(&store, "e2", "beta banana", &[], None);
    seed_episode(&store, "e3", "gamma grape", &[], None);
    seed_episode(&store, "e4", "delta melon", &[], None);
    let index = Arc::new(RwLock::new(build_bm25_index(&store).expect("bm25 index")));
    let writer = writer_with(
        &store,
        Some(Arc::new(MockEmbed::ok_default(one_hot(9)))),
        Some(Arc::clone(&index)),
        None,
    );
    let handle_store = writer.store();
    let retrieval = OverGraphRetrievalBackend::with_bm25(
        Arc::clone(&store),
        Box::new(MockEmbed::ok_default(one_hot(9))),
        Arc::clone(&index),
        100,
    );
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a17", &["e1"], &[], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(retrieval),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    // 前置：apply 前 retrieve 命中 e1（证明断言可证伪）。
    let before = result_ids(&retrieve(&ctx, &cfg, "alpha"));
    assert!(
        before.contains(&"e1".to_string()),
        "apply 前应命中 e1: {before:?}"
    );

    let resp = apply(&ctx, &cfg, "dream_a17");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);

    let after = result_ids(&retrieve(&ctx, &cfg, "alpha"));
    assert!(
        !after.contains(&"e1".to_string()),
        "prune 后 retrieve 不得命中 e1（bm25_remove 生效）: {after:?}"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// A18：merge 后 retrieve 命中 target（内容 merged）、不命中 source
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a18_merge_syncs_bm25_target_hit_source_miss() {
    let _g = db_guard();
    let (store, dir) = open_dense("a18");
    seed_episode(&store, "t", "alpha apple", &[], None);
    seed_episode(&store, "s", "beta banana", &[], None);
    seed_episode(&store, "x", "gamma grape", &[], None);
    seed_episode(&store, "y", "delta melon", &[], None);
    let index = Arc::new(RwLock::new(build_bm25_index(&store).expect("bm25 index")));
    let writer = writer_with(
        &store,
        Some(Arc::new(MockEmbed::ok_default(one_hot(9)))),
        Some(Arc::clone(&index)),
        None,
    );
    let handle_store = writer.store();
    let retrieval = OverGraphRetrievalBackend::with_bm25(
        Arc::clone(&store),
        Box::new(MockEmbed::ok_default(one_hot(9))),
        Arc::clone(&index),
        100,
    );
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_a18", &[], &[("s", "t")], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(retrieval),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    // 前置：source 的独有词 banana 命中 s。
    let before = result_ids(&retrieve(&ctx, &cfg, "banana"));
    assert!(
        before.contains(&"s".to_string()),
        "apply 前 banana 应命中 s: {before:?}"
    );

    let resp = apply(&ctx, &cfg, "dream_a18");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);

    // merge 后：banana 只命中 target（内容 merged），不命中 source（已删 + bm25_remove）。
    let after = retrieve(&ctx, &cfg, "banana");
    let after_ids = result_ids(&after);
    assert!(
        after_ids.contains(&"t".to_string()),
        "merge 后 banana 应命中 target: {after_ids:?}"
    );
    assert!(
        !after_ids.contains(&"s".to_string()),
        "merge 后不得命中 source: {after_ids:?}"
    );
    let t_item = after
        .iter()
        .find(|r| r["node_id"] == Value::String("t".to_string()))
        .expect("target item");
    assert_eq!(
        t_item["content"],
        Value::String("alpha apple | merged: beta banana".to_string()),
        "target 检索内容应为 merged"
    );

    // D-source-missing：merge source 缺失 → skip no-op（不写 target；不得拼空 source）。
    seed_episode(&store, "t2", "T2 body", &[], None);
    candidates.save(make_record(
        "dream_a18_missing",
        &[],
        &[("ghost_src", "t2")],
        &[],
    ));
    let resp2 = apply(&ctx, &cfg, "dream_a18_missing");
    assert_eq!(json(&resp2.body)["success"], true, "{}", resp2.body);
    assert_eq!(
        get_content(&handle_store, "t2").as_deref(),
        Some("T2 body"),
        "source 缺失必须 skip no-op（不得把空 source 拼进 target）"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// R1(a)：社区成员被同次 apply 的 prune/merge 删除 → 跳过该边（不 503），社区节点照建
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn r1a_community_skips_members_pruned_or_merged_in_same_apply() {
    let _g = db_guard();
    let (store, dir) = open_dense("r1a");
    // p1 将被 prune；p2 存活；m1 是 merge source（被删）；t1 是 merge target（存活）。
    seed_episode(&store, "p1", "prune me", &[], None);
    seed_episode(&store, "p2", "alive", &[], None);
    seed_episode(&store, "m1", "merge src", &[], None);
    seed_episode(&store, "t1", "merge tgt", &[], None);
    let writer = writer_with(
        &store,
        Some(Arc::new(MockEmbed::ok_default(one_hot(3)))),
        None,
        None,
    );
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record(
        "dream_r1a",
        &["p1"],
        &[("m1", "t1")],
        &[("c1", &["p1", "p2", "m1"])],
    ));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = apply(&ctx, &cfg, "dream_r1a");
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    let detail = handle(get("/dream/candidates/dream_r1a"), &cfg, &ctx);
    assert_eq!(
        json(&detail.body)["applied"],
        true,
        "R1：缺成员不得 503，应成功并标 applied: {}",
        detail.body
    );

    // 社区节点 + 超边节点照建；只有存活的 p2 有边（p1 被 prune、m1 被 merge 删）。
    assert!(
        handle_store
            .get_node(NodeLabel::CommunityNode, "c1")
            .expect("get community")
            .is_some(),
        "R1：社区节点必须落库"
    );
    assert!(
        handle_store
            .get_node(NodeLabel::HyperedgeNode, "he_c1")
            .expect("get hyperedge")
            .is_some(),
        "R1：超边节点必须落库"
    );
    let edges = handle_store
        .edges(
            &NodeRef {
                label: NodeLabel::HyperedgeNode,
                key: "he_c1".to_string(),
            },
            Some(EdgeLabel::HyperedgeMember),
        )
        .expect("edges");
    let members: Vec<String> = edges
        .iter()
        .filter(|e| e.to.label == NodeLabel::EpisodeNode)
        .map(|e| e.to.key.clone())
        .collect();
    assert_eq!(
        members,
        vec!["p2".to_string()],
        "R1：p1（prune）/m1（merge）无边，只有存活 p2 有边: {members:?}"
    );
    assert!(
        get_props(&handle_store, "p1").is_none(),
        "p1 必须被 prune 删"
    );
    assert!(
        get_props(&handle_store, "m1").is_none(),
        "m1 必须被 merge 删"
    );
    assert!(get_props(&handle_store, "p2").is_some(), "p2 存活");
    assert_eq!(
        get_content(&handle_store, "t1").as_deref(),
        Some("merge tgt | merged: merge src")
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// R1(b)：真实 8 步管线产候选（e1 τ 过期被 PRUNE、社区含 e1）→ apply 成功、无 503
// ═══════════════════════════════════════════════════════════════════════════

struct ExpiredPlusFreshSource {
    now: f64,
}

impl DreamDataSource for ExpiredPlusFreshSource {
    fn has_access_signal(&self) -> bool {
        true
    }

    fn load_nodes(&self) -> Vec<MemberNode> {
        vec![
            // e1：极老（约 116 天；τ≈0.02 < 0.1；degree=1 ≤ 1）→ PRUNE。
            MemberNode {
                id: "e1".to_string(),
                content: "old episode".to_string(),
                created_at: self.now - 10_000_000.0,
                tau_value: 1.0,
                protected: false,
                quarantine: false,
                superseded: false,
                scope: String::new(),
                embedding: Some(vec![1.0, 0.0]),
            },
            // e2：新鲜（age=0 < 7200 → 受保护保留）。
            MemberNode {
                id: "e2".to_string(),
                content: "fresh episode".to_string(),
                created_at: self.now,
                tau_value: 1.0,
                protected: false,
                quarantine: false,
                superseded: false,
                scope: String::new(),
                embedding: Some(vec![1.0, 0.0]),
            },
        ]
    }

    fn load_connections(&self) -> BTreeMap<String, BTreeMap<String, f64>> {
        let mut map: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
        let mut c: BTreeMap<String, f64> = BTreeMap::new();
        c.insert("e2".to_string(), 0.9);
        map.insert("e1".to_string(), c);
        map
    }
}

#[test]
fn r1b_pipeline_candidate_pruned_member_in_community_applies_without_503() {
    let _g = db_guard();
    let (store, dir) = open_dense("r1b");
    seed_episode(&store, "e1", "old episode", &[], None);
    seed_episode(&store, "e2", "fresh episode", &[], None);
    let now = 10_000.0;
    let sink: Arc<Mutex<Vec<shm_store::Query>>> = Arc::new(Mutex::new(Vec::new()));
    let run = run_dream_pipeline(now, &ExpiredPlusFreshSource { now }, &sink).expect("8 步成功");
    let mut rec = candidate_record("dream_pipe_r1b".to_string(), now, &run);
    assert!(
        rec.prune_ops.iter().any(|p| p.node_id == "e1"),
        "管线应把 τ 过期的 e1 标为 PRUNE: {:?}",
        rec.prune_ops
    );
    assert!(
        rec.community_summaries.is_empty(),
        "已剪枝的成员不留在社区里: {:?}",
        rec.community_summaries
    );
    // 旧候选文件里的社区仍可能引用将被剪枝的成员。
    rec.community_summaries.push(shm_http::CommunitySummary {
        id: "c0".to_string(),
        member_count: 2,
        member_ids: vec!["e1".to_string(), "e2".to_string()],
        text: None,
    });

    let writer = writer_with(&store, None, None, None);
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(rec);
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = apply(&ctx, &cfg, "dream_pipe_r1b");
    assert_eq!(
        resp.status, 200,
        "R1(b)：真实管线候选 apply 不应 503: {}",
        resp.body
    );
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    assert!(
        get_props(&handle_store, "e1").is_none(),
        "e1 必须被 prune 删"
    );
    assert!(get_props(&handle_store, "e2").is_some(), "e2 存活");

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// R2：target 存在但 content 为空 → 仍合并（merged = " | merged: " + source），不丢内容
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn r2_merge_into_existing_empty_target_writes_merged_content() {
    let _g = db_guard();
    let (store, dir) = open_dense("r2");
    seed_episode(&store, "t", "", &[], None);
    seed_episode(&store, "s", "S0", &[], None);
    let writer = writer_with(
        &store,
        Some(Arc::new(MockEmbed::ok_default(one_hot(3)))),
        None,
        None,
    );
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_r2", &[], &[("s", "t")], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    // 干跑：target 存在（即便 content 空）→ would_merge 计 1。
    let dry = apply_dry(&ctx, &cfg, "dream_r2");
    assert_eq!(dry.status, 200, "{}", dry.body);
    assert_eq!(json(&dry.body)["would_merge"], 1, "{}", dry.body);
    assert_eq!(get_content(&handle_store, "t").as_deref(), Some(""));

    let resp = apply(&ctx, &cfg, "dream_r2");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    assert_eq!(
        get_content(&handle_store, "t").as_deref(),
        Some(" | merged: S0"),
        "R2：target 空内容也必须合并（Python: ('' + ' | merged: ' + S)[:2000]）"
    );
    assert!(get_props(&handle_store, "s").is_none(), "source 必须被删");

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// R4：merge 的 embed 调用在写门外（写门内不包 embed）
// ═══════════════════════════════════════════════════════════════════════════

struct GateSpyEmbed {
    gate: Arc<Mutex<()>>,
    unlocked: AtomicBool,
    calls: AtomicUsize,
    dense: Vec<f32>,
}

impl Embed for GateSpyEmbed {
    fn embed(&self, _key: &str) -> Result<Vec<f32>, EmbedError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        // 写门已被释放 → try_lock 成功（同线程持锁时 try_lock 必 Err）。
        self.unlocked
            .store(self.gate.try_lock().is_ok(), Ordering::SeqCst);
        Ok(self.dense.clone())
    }
}

#[test]
fn r4_merge_embed_runs_outside_write_gate() {
    let _g = db_guard();
    let (store, dir) = open_dense("r4");
    seed_episode(&store, "t", "T0", &[], None);
    seed_episode(&store, "s", "S0", &[], None);
    let gate = Arc::new(Mutex::new(()));
    let spy = Arc::new(GateSpyEmbed {
        gate: Arc::clone(&gate),
        unlocked: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
        dense: one_hot(4),
    });
    let writer = writer_with(
        &store,
        Some(Arc::clone(&spy) as Arc<dyn Embed>),
        None,
        Some(Arc::clone(&gate)),
    );
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_r4", &[], &[("s", "t")], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = apply(&ctx, &cfg, "dream_r4");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    assert_eq!(
        get_content(&handle_store, "t").as_deref(),
        Some("T0 | merged: S0")
    );
    assert!(
        spy.calls.load(Ordering::SeqCst) >= 1,
        "merge 必须调用 embed（B0 重嵌）"
    );
    assert!(
        spy.unlocked.load(Ordering::SeqCst),
        "R4：embed 必须在写门之外调用（embed 时 try_lock 应成功）"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// R5/X2/X3：口径与小项断言
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn r5_dry_run_non_bool_returns_422() {
    let _g = db_guard();
    let (store, dir) = open_dense("r5dry");
    seed_episode(&store, "e1", "one", &[], None);
    let writer = writer_with(&store, None, None, None);
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_r5dry", &["e1"], &[], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let resp = handle(
        post("/dream/candidates/dream_r5dry/apply", "{}").with_query("dry_run", "foo"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 422, "{}", resp.body);
    assert_eq!(resp.body, "{\"detail\":\"dry_run must be a boolean\"}");
    assert!(get_props(&handle_store, "e1").is_some(), "422 不得写库");

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

#[test]
fn r5_merge_source_protected_is_skipped() {
    let _g = db_guard();
    let (store, dir) = open_dense("r5src");
    seed_episode(&store, "t", "T0", &[], None);
    seed_episode(
        &store,
        "s",
        "S0",
        &[("protected", PropValue::Str("1".to_string()))],
        None,
    );
    let writer = writer_with(
        &store,
        Some(Arc::new(MockEmbed::ok_default(one_hot(5)))),
        None,
        None,
    );
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_r5src", &[], &[("s", "t")], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let dry = apply_dry(&ctx, &cfg, "dream_r5src");
    assert_eq!(json(&dry.body)["would_merge"], 0, "{}", dry.body);
    assert_eq!(json(&dry.body)["blocked"], serde_json::json!(["s"]));

    let resp = apply(&ctx, &cfg, "dream_r5src");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    assert_eq!(
        get_content(&handle_store, "t").as_deref(),
        Some("T0"),
        "source 受保护 → 整条 skip，target 不得改"
    );
    assert_eq!(
        get_content(&handle_store, "s").as_deref(),
        Some("S0"),
        "source 受保护 → 不得删 source"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

#[test]
fn r5_merge_target_missing_keeps_source() {
    let _g = db_guard();
    let (store, dir) = open_dense("r5tgt");
    seed_episode(&store, "s", "S0", &[], None);
    let writer = writer_with(
        &store,
        Some(Arc::new(MockEmbed::ok_default(one_hot(5)))),
        None,
        None,
    );
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_r5tgt", &[], &[("s", "ghost_t")], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let dry = apply_dry(&ctx, &cfg, "dream_r5tgt");
    assert_eq!(
        json(&dry.body)["would_merge"],
        0,
        "target 缺失 → 跳过，不计 would_merge: {}",
        dry.body
    );

    let resp = apply(&ctx, &cfg, "dream_r5tgt");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    assert_eq!(
        get_content(&handle_store, "s").as_deref(),
        Some("S0"),
        "target 缺失 → 必须保留 source"
    );
    assert!(get_props(&handle_store, "ghost_t").is_none());

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

#[test]
fn r5_merge_source_equals_target_is_skipped() {
    let _g = db_guard();
    let (store, dir) = open_dense("r5same");
    seed_episode(&store, "e", "E0", &[], None);
    let writer = writer_with(
        &store,
        Some(Arc::new(MockEmbed::ok_default(one_hot(5)))),
        None,
        None,
    );
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_r5same", &[], &[("e", "e")], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let dry = apply_dry(&ctx, &cfg, "dream_r5same");
    assert_eq!(json(&dry.body)["would_merge"], 0, "{}", dry.body);
    let resp = apply(&ctx, &cfg, "dream_r5same");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    assert_eq!(
        get_content(&handle_store, "e").as_deref(),
        Some("E0"),
        "source==target → skip（防自杀，不得自合并/自删）"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

#[test]
fn r5_discarded_candidate_apply_returns_success_false() {
    let _g = db_guard();
    let (store, dir) = open_dense("r5disc");
    seed_episode(&store, "e1", "one", &[], None);
    let writer = writer_with(&store, None, None, None);
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_r5disc", &["e1"], &[], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let disc = handle(
        post("/dream/candidates/dream_r5disc/discard", "{}"),
        &cfg,
        &ctx,
    );
    assert_eq!(disc.status, 200, "{}", disc.body);

    let resp = apply(&ctx, &cfg, "dream_r5disc");
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(json(&resp.body)["success"], false, "{}", resp.body);
    assert!(
        get_props(&handle_store, "e1").is_some(),
        "discarded 不得写库"
    );

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// X2：>50% 熔断先于 dry_run（干跑同样 Aborted，不返回 Planned）。
#[test]
fn x2_dry_run_over_half_prune_is_aborted() {
    let _g = db_guard();
    let (store, dir) = open_dense("x2");
    seed_episode(&store, "e1", "one", &[], None);
    seed_episode(&store, "e2", "two", &[], None);
    let writer = writer_with(&store, None, None, None);
    let handle_store = writer.store();
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    // prune 2 of 2 = 100% > 50%。
    candidates.save(make_record("dream_x2", &["e1", "e2"], &[], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        Arc::clone(&candidates),
    );
    let cfg = admin_cfg();

    let dry = apply_dry(&ctx, &cfg, "dream_x2");
    assert_eq!(dry.status, 200, "{}", dry.body);
    let v = json(&dry.body);
    assert_eq!(
        v["success"], false,
        "X2：干跑超 50% 也 Aborted: {}",
        dry.body
    );
    assert!(v["dry_run"].is_null(), "{}", dry.body);
    assert!(
        v["message"]
            .as_str()
            .unwrap_or_default()
            .contains("Apply aborted"),
        "{}",
        dry.body
    );
    assert!(get_props(&handle_store, "e1").is_some(), "干跑不得删");
    assert!(get_props(&handle_store, "e2").is_some(), "干跑不得删");

    drop(ctx);
    let _ = handle_store.as_ref().clone().close();
    cleanup(&dir);
}

// X3：占位后端 `InMemoryWriterBackend::apply_dream(dry_run=true)` 返回 Planned（纯计数）。
#[test]
fn x3_in_memory_backend_dry_run_returns_planned() {
    let backend = InMemoryWriterBackend::default();
    let ops = DreamApplyOps {
        prune: vec!["p".to_string()],
        merge: vec![("a".to_string(), "b".to_string())],
        communities: vec![CommunitySummary {
            id: "c".to_string(),
            member_count: 1,
            member_ids: vec!["x".to_string()],
            text: None,
        }],
    };
    match backend.apply_dream(&ops, true, None) {
        shm_http::DreamApplyOutcome::Planned {
            would_prune,
            would_merge,
            would_create_communities,
            blocked,
        } => {
            assert_eq!(would_prune, 1);
            assert_eq!(would_merge, 1);
            assert_eq!(would_create_communities, 1);
            assert!(blocked.is_empty());
        }
        other => panic!("dry_run 应返回 Planned，实际 {other:?}"),
    }
    // 非 dry_run 仍 Applied（保既有行为）。
    assert!(matches!(
        backend.apply_dream(&ops, false, None),
        shm_http::DreamApplyOutcome::Applied
    ));
}

// ═══ 止损：默认关闭 / 隔离域 / 链式合并 ═══

fn apply_fixture(
    store: &Arc<OverGraphStore>,
    enabled: bool,
    merges: &[(&str, &str)],
) -> AppContext {
    let writer = shm_http::OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        shm_http::WriterOptions {
            embed: Some(Arc::new(MockEmbed::ok_default(one_hot(3)))),
            dream_apply_enabled: enabled,
            ..Default::default()
        },
    );
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_x", &[], merges, &[]));
    make_ctx(
        store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        candidates,
    )
}

#[test]
fn apply_is_disabled_by_default_but_dry_run_works() {
    let _g = db_guard();
    assert!(!shm_http::WriterOptions::default().dream_apply_enabled);
    let (store, dir) = open_dense("disabled");
    seed_episode(&store, "t", "T", &[], None);
    seed_episode(&store, "s", "S", &[], None);
    let ctx = apply_fixture(&store, false, &[("s", "t")]);
    let cfg = admin_cfg();

    let dry = apply_dry(&ctx, &cfg, "dream_x");
    assert_eq!(json(&dry.body)["would_merge"], 1, "{}", dry.body);
    let resp = apply(&ctx, &cfg, "dream_x");
    assert_eq!(resp.status, 200);
    let v = json(&resp.body);
    assert_eq!(v["success"], false, "{}", resp.body);
    assert!(v["message"].as_str().unwrap().contains("disabled"));
    assert_eq!(get_content(&store, "t").as_deref(), Some("T"));
    assert_eq!(get_content(&store, "s").as_deref(), Some("S"));

    drop(ctx);
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

#[test]
fn merge_never_crosses_namespace_or_visibility() {
    let _g = db_guard();
    let (store, dir) = open_dense("scope");
    let ns = |n: &str| ("namespace", PropValue::Str(n.to_string()));
    let shared = ("visibility", PropValue::Str("shared".to_string()));
    seed_episode(&store, "t", "T", &[ns("a"), shared], None);
    seed_episode(&store, "other_ns", "B", &[ns("b")], None);
    seed_episode(&store, "private", "P", &[ns("a")], None);
    let ctx = apply_fixture(&store, true, &[("other_ns", "t"), ("private", "t")]);
    let cfg = admin_cfg();

    let dry = apply_dry(&ctx, &cfg, "dream_x");
    assert_eq!(json(&dry.body)["would_merge"], 0, "{}", dry.body);
    let resp = apply(&ctx, &cfg, "dream_x");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    assert_eq!(get_content(&store, "t").as_deref(), Some("T"));
    assert_eq!(get_content(&store, "other_ns").as_deref(), Some("B"));
    assert_eq!(get_content(&store, "private").as_deref(), Some("P"));

    drop(ctx);
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

#[test]
fn chained_merge_keeps_all_content() {
    let _g = db_guard();
    let (store, dir) = open_dense("chain");
    for (id, c) in [("a", "AAA"), ("b", "BBB"), ("c", "CCC")] {
        seed_episode(&store, id, c, &[], None);
    }
    let ctx = apply_fixture(&store, true, &[("a", "b"), ("b", "c")]);
    let resp = apply(&ctx, &admin_cfg(), "dream_x");
    assert_eq!(json(&resp.body)["success"], true, "{}", resp.body);
    let c = get_content(&store, "c").expect("c");
    for part in ["AAA", "BBB", "CCC"] {
        assert!(c.contains(part), "{c}");
    }
    assert!(get_props(&store, "a").is_none() && get_props(&store, "b").is_none());

    drop(ctx);
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// 先审计后执行：审计失败不改库；执行中途出错另记未执行的 op
// ═══════════════════════════════════════════════════════════════════════════

/// 种子 e1/e2/e3，候选 = prune e1 + merge e2→e3，返回 apply 响应、候选是否 applied。
fn apply_with_spy(
    name: &str,
    spy: &Arc<SpyAudit>,
    embed: MockEmbed,
    check: impl FnOnce(&Arc<OverGraphStore>),
    before: impl FnOnce(&Arc<OverGraphStore>),
) -> (u16, String, bool) {
    let (store, dir) = open_dense(name);
    for (id, content) in [
        ("e1", "one"),
        ("e2", "two"),
        ("e3", "three"),
        ("e4", "four"),
    ] {
        seed_episode(&store, id, content, &[], None);
    }
    before(&store);
    let writer = writer_with(&store, Some(Arc::new(embed)), None, None);
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    candidates.save(make_record("dream_x", &["e1"], &[("e2", "e3")], &[]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        Some(Arc::clone(spy) as Arc<dyn AuditBackend>),
        Arc::clone(&candidates),
    );
    let resp = apply(&ctx, &admin_cfg(), "dream_x");
    let applied = candidates.get("dream_x").expect("candidate").applied;
    check(&store);
    drop(ctx);
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
    (resp.status, resp.body, applied)
}

#[test]
fn audit_failure_refuses_apply_and_changes_nothing() {
    let _g = db_guard();
    let mut spy = SpyAudit::new(None);
    spy.fail = true;
    let spy = Arc::new(spy);
    let (status, body, applied) = apply_with_spy(
        "audit_refuse",
        &spy,
        MockEmbed::ok_default(one_hot(3)),
        |store| {
            for (id, content) in [("e1", "one"), ("e2", "two"), ("e3", "three")] {
                assert_eq!(get_content(store, id).as_deref(), Some(content), "{id}");
            }
        },
        |_| {},
    );
    assert_eq!(status, 503, "{body}");
    assert!(body.contains("nothing was changed"), "{body}");
    assert!(!applied);
}

#[test]
fn audit_is_written_before_any_change() {
    let _g = db_guard();
    let spy = Arc::new(SpyAudit::new(None));
    let seen = Arc::new(Mutex::new(None));
    let (status, body, applied) = apply_with_spy(
        "audit_first",
        &spy,
        MockEmbed::ok_default(one_hot(3)),
        |store| assert!(get_content(store, "e1").is_none()),
        |store| {
            let (store, seen) = (Arc::clone(store), Arc::clone(&seen));
            *spy.on_append.lock().unwrap() = Some(Box::new(move || {
                *seen.lock().unwrap() = get_content(&store, "e1");
            }));
        },
    );
    assert_eq!(status, 200, "{body}");
    assert!(applied);
    assert_eq!(seen.lock().unwrap().as_deref(), Some("one"));
}

#[test]
fn partial_apply_audits_the_ops_that_did_not_run() {
    let _g = db_guard();
    let spy = Arc::new(SpyAudit::new(None));
    // 维度不对的向量：prune 成功，merge 写 target 时被引擎拒绝。
    let (status, body, applied) = apply_with_spy(
        "partial",
        &spy,
        MockEmbed::ok_default(vec![1.0; 3]),
        |store| {
            assert!(get_content(store, "e1").is_none(), "prune 已执行");
            assert_eq!(get_content(store, "e2").as_deref(), Some("two"));
            assert_eq!(get_content(store, "e3").as_deref(), Some("three"));
        },
        |_| {},
    );
    assert_eq!(status, 503, "{body}");
    assert!(body.contains("partial changes were audited"), "{body}");
    assert!(!applied);

    let blocks = spy.blocks.lock().unwrap();
    assert_eq!(blocks.len(), 2, "{blocks:?}");
    assert_eq!(blocks[0].len(), 3);
    let undone: Vec<(&str, &str)> = blocks[1]
        .iter()
        .map(|o| (o.node_id.as_str(), o.reason.as_str()))
        .collect();
    let reason = "dream_apply: not executed (store error)";
    assert_eq!(undone, vec![("e3", reason), ("e2", reason)]);
}

#[test]
fn store_closed_after_audit_records_everything_as_not_executed() {
    let _g = db_guard();
    let spy = Arc::new(SpyAudit::new(None));
    let (status, _, applied) = apply_with_spy(
        "closed",
        &spy,
        MockEmbed::ok_default(one_hot(3)),
        |_| {},
        |store| {
            let mut store = store.as_ref().clone();
            *spy.on_append.lock().unwrap() = Some(Box::new(move || {
                let _ = store.close();
            }));
        },
    );
    assert_eq!(status, 503);
    assert!(!applied);
    let blocks = spy.blocks.lock().unwrap();
    assert_eq!(blocks.len(), 2, "{blocks:?}");
    assert_eq!(blocks[1].len(), 3);
}

/// 请求体里的 `dry_run` 也必须生效：只预览，不改库；非布尔 → 422。
#[test]
fn dry_run_in_request_body_does_not_execute() {
    let _g = db_guard();
    let (store, dir) = open_dense("dry_body");
    seed_episode(&store, "t", "T", &[], None);
    seed_episode(&store, "s", "S", &[], None);
    let ctx = apply_fixture(&store, true, &[("s", "t")]);
    let cfg = admin_cfg();
    let send = |body: &str| handle(post("/dream/candidates/dream_x/apply", body), &cfg, &ctx);

    assert_eq!(send(r#"{"dry_run":"yes"}"#).status, 422);
    assert_eq!(send("{bad").status, 422);
    let dry = send(r#"{"dry_run":true}"#);
    assert_eq!(json(&dry.body)["would_merge"], 1, "{}", dry.body);
    assert!(get_props(&store, "s").is_some(), "预览不得改库");
    let real = send(r#"{"dry_run":false}"#);
    assert_eq!(json(&real.body)["success"], true, "{}", real.body);
    assert!(get_props(&store, "s").is_none());

    drop(ctx);
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

/// 新一轮 apply 换掉上一轮 dream 的社区，其他来源的社区和超边不动。
#[test]
fn apply_replaces_previous_dream_communities_only() {
    let _g = db_guard();
    let (store, dir) = open_dense("stale_comm");
    seed_episode(&store, "e1", "one", &[], None);
    seed_episode(&store, "e2", "two", &[], None);
    let writer = writer_with(&store, None, None, None);
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    let (old, new) = ("c_00000000000000aa", "c_00000000000000bb");
    candidates.save(make_record(
        "d1",
        &[],
        &[],
        &[(old, &["e1", "e2"]), ("legacy", &["e1"])],
    ));
    candidates.save(make_record("d2", &[], &[], &[(new, &["e1", "e2"])]));
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        candidates,
    );
    let cfg = admin_cfg();
    for id in ["d1", "d2"] {
        assert_eq!(json(&apply(&ctx, &cfg, id).body)["success"], true);
    }
    let has = |label, key: &str| store.get_node(label, key).expect("get").is_some();
    assert!(!has(NodeLabel::CommunityNode, old));
    assert!(!has(NodeLabel::HyperedgeNode, &format!("he_{old}")));
    assert!(has(NodeLabel::CommunityNode, new));
    assert!(has(NodeLabel::CommunityNode, "legacy"));
    assert!(has(NodeLabel::HyperedgeNode, "he_legacy"));

    drop(ctx);
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}

/// 摘要随分组落库；有成员已被删时不写摘要，避免留下已删记忆的内容。
#[test]
fn apply_persists_summary_only_when_all_members_exist() {
    let _g = db_guard();
    let mut dev = admin_cfg();
    dev.auth.dev_mode = true;
    let (store, dir) = open_dense("summary");
    seed_episode(&store, "e1", "one", &[], None);
    seed_episode(&store, "e2", "two", &[], None);
    // 迁移来的大量旧社区不得把新分组挤出列表。
    for i in 0..1_200 {
        let props = [("created_at".to_string(), PropValue::Float(i as f64))].into();
        store
            .upsert_node(
                NodeLabel::CommunityNode,
                &format!("old{i:04}"),
                &props,
                None,
            )
            .expect("old community");
    }
    let writer = writer_with(&store, None, None, None);
    let candidates: Arc<dyn DreamCandidateStore> = Arc::new(InMemoryDreamCandidateStore::default());
    let (full, partial) = ("c_00000000000000aa", "c_00000000000000bb");
    let mut rec = make_record(
        "d1",
        &[],
        &[],
        &[(full, &["e1", "e2"]), (partial, &["e1", "gone"])],
    );
    for c in &mut rec.community_summaries {
        c.text = Some(shm_http::CommunityText {
            report: "摘要".to_string(),
            keywords: vec!["k".to_string()],
            ..Default::default()
        });
    }
    candidates.save(rec);
    let ctx = make_ctx(
        &store,
        Box::new(writer),
        Box::new(shm_http::InMemoryRetrievalBackend),
        None,
        candidates,
    );
    assert_eq!(json(&apply(&ctx, &admin_cfg(), "d1").body)["success"], true);
    let props = |key: &str| {
        store
            .get_node(NodeLabel::CommunityNode, key)
            .expect("get")
            .expect("community")
            .1
    };
    assert_eq!(
        props(full).get("summary"),
        Some(&PropValue::Str("摘要".to_string()))
    );
    assert_eq!(
        props(full).get("keywords"),
        Some(&PropValue::Str("[\"k\"]".to_string()))
    );
    assert!(!props(partial).contains_key("summary"));

    let get = |path: &str| handle(HttpRequest::new("GET", path), &dev, &ctx);
    let one = get(&format!("/communities/{full}"));
    assert_eq!(one.status, 200);
    let one = json(&one.body);
    assert_eq!(one["summary"], "摘要");
    assert_eq!(one["keywords"][0], "k");
    assert_eq!(one["member_count"], 2);
    let page = |offset: &str| {
        let req = HttpRequest::new("GET", "/communities")
            .with_query("limit", "3")
            .with_query("offset", offset);
        let body = json(&handle(req, &dev, &ctx).body);
        let ids: Vec<String> = body["communities"]
            .as_array()
            .expect("list")
            .iter()
            .map(|c| c["id"].as_str().expect("id").to_string())
            .collect();
        ids
    };
    assert_eq!(page("0"), [full, partial, "old1199"]);
    assert_eq!(page("1200"), ["old0001", "old0000"]);
    assert_eq!(get("/communities/none").status, 404);

    drop(ctx);
    let _ = store.as_ref().clone().close();
    cleanup(&dir);
}
