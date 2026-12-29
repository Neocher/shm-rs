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
use shm_governance::audit::{AuditOperation, AuditTrace, BlockStats};
use shm_http::{
    AppContext, AuditBackend, Bm25Index, Clock, CommunitySummary, DreamCandidateRecord,
    DreamCandidateStore, DreamShared, Embed, EmbedError, FixedClock, HttpConfig, HttpRequest,
    HttpResponse, InMemoryDreamCandidateStore, MergeOp, OverGraphRetrievalBackend,
    OverGraphStoreBackend, OverGraphWriterBackend, PruneOp, RateLimitConfig, RateLimiter,
    RetrievalBackend, SidecarError, StoreBackend, TokenInfo, WriterBackend, WriterOptions,
    build_bm25_index, handle,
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

/// 审计 spy：记录 append 次数 / 最近 ops+stats / append 时写门是否已释放。
struct SpyAudit {
    gate: Option<Arc<Mutex<()>>>,
    calls: AtomicUsize,
    gate_unlocked: AtomicBool,
    last_ops: Mutex<Vec<AuditOperation>>,
    last_stats: Mutex<Option<BlockStats>>,
}

impl SpyAudit {
    fn new(gate: Option<Arc<Mutex<()>>>) -> Self {
        Self {
            gate,
            calls: AtomicUsize::new(0),
            gate_unlocked: AtomicBool::new(false),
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
            // 写门已被释放 → try_lock 成功（审计 append 在写门之外）。
            self.gate_unlocked
                .store(gate.try_lock().is_ok(), Ordering::SeqCst);
        }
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
    seed_episode(&store, "s", "beta banana", &[], None);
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
// A4：merge content 按 char 截断到 2000（非 byte）
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a4_merge_content_truncated_to_2000_chars() {
    let _g = db_guard();
    let (store, dir) = open_dense("a4");
    // 1500 + 11 + 1000 = 2511 chars（多字节 'é'：byte 长度 2×）→ 截到 2000 chars。
    let t_content = "é".repeat(1500);
    let s_content = "é".repeat(1000);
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
    let merged = get_content(&handle_store, "t").expect("target exists");
    assert_eq!(merged.chars().count(), 2000, "按 char 截断到 2000");
    assert!(
        merged.ends_with('é'),
        "截断边界落在 char 上（不切坏多字节）"
    );
    // 1500 个 'é' + " | merged: "（11 chars）+ 489 个 'é'。
    assert!(merged.contains(" | merged: "));
    assert!(get_props(&handle_store, "s").is_none());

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
// A13：成功 → spy audit append 计数 +1（写门外）+ ops/stats 形状
// ═══════════════════════════════════════════════════════════════════════════

#[test]
fn a13_success_appends_audit_block_outside_write_gate() {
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
        spy.gate_unlocked.load(Ordering::SeqCst),
        "审计 append 必须在写门之外（append 时 try_lock 成功）"
    );
    let ops = spy.ops();
    assert_eq!(
        ops.len(),
        2,
        "ops = 实际 prune delete + merge update，不含 skipped: {ops:?}"
    );
    // delete op（e1）与 update op（e2：source）。
    assert!(
        ops.iter()
            .any(|o| o.op_type == shm_governance::audit::OpType::Delete && o.node_id == "e1"),
        "应含 e1 delete: {ops:?}"
    );
    assert!(
        ops.iter()
            .any(|o| o.op_type == shm_governance::audit::OpType::Update && o.node_id == "e2"),
        "应含 e2 update: {ops:?}"
    );
    assert!(
        ops.iter()
            .all(|o| o.old_value.is_none() && o.new_value.is_none()),
        "old_value/new_value 应为 None: {ops:?}"
    );
    let stats = spy.stats().expect("stats recorded");
    assert_eq!(stats.created, 1, "实建社区数");
    assert_eq!(stats.updated, 1, "实际 merge 成功数");
    assert_eq!(stats.deleted, 1, "实际 prune 删除数（e4 protected 不计）");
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
