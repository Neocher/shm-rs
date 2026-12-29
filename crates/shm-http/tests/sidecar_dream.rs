//! TASK-20261229-03（R8W-3）— dream 真实数据源 + 写路径 audit 追加（G1/G2 + 修正 2）。
//!
//! hermetic：只写 `temp_dir()` 唯一 DB/侧车目录，不碰生产 data/；不启动真实服务。

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::Value;
use shm_engine::{DreamError, DreamStep, MemberNode, TauConfig, gather};
use shm_http::dream_candidate::DreamCandidateStore;
use shm_http::{
    AppContext, AuditBackend, AuditChainFile, Clock, DreamDataSource, DreamShared,
    FileDreamCandidateStore, FixedClock, HttpConfig, HttpRequest, InMemoryDreamCandidateStore,
    InMemoryRetrievalBackend, InMemoryWriterBackend, OntologyRegistry, OverGraphDreamDataSource,
    OverGraphStoreBackend, RateLimitConfig, RateLimiter, StoreBackend, TokenInfo, WorkingMemory,
    finalize_dream_run, handle, sync_spawner,
};
use shm_store::{NodeLabel, PropValue, Props, Query, Store};
use shm_store_overgraph::OverGraphStore;

/// 全局串行化 DB open/close（overgraph 全局参与者池竞争；同 embed_pipeline 口径）。
static DB_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn db_guard() -> std::sync::MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

static SEQ: AtomicUsize = AtomicUsize::new(0);

fn fresh_dir(name: &str) -> PathBuf {
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "shm_r8w3_dream_{}_{}_{}",
        std::process::id(),
        name,
        n
    ));
    let _ = fs::create_dir_all(&dir);
    dir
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

fn post_trigger() -> HttpRequest {
    HttpRequest::new("POST", "/memories/dream/trigger")
        .json("{}")
        .header("Authorization", "Bearer secret")
}

fn get_audit(node_id: &str) -> HttpRequest {
    HttpRequest::new("GET", &format!("/memories/audit/{node_id}"))
        .header("Authorization", "Bearer secret")
}

/// 写一个 `EpisodeNode`（`archived`/`protected`/`quarantine` 用 Str 值，对齐 Python 字符串口径）。
fn seed_episode(
    store: &mut OverGraphStore,
    id: &str,
    content: &str,
    created_at: f64,
    archived: Option<&str>,
    protected: Option<&str>,
    quarantine: Option<&str>,
) {
    let mut props = Props::new();
    props.insert("id".to_string(), PropValue::Str(id.to_string()));
    props.insert("content".to_string(), PropValue::Str(content.to_string()));
    props.insert("created_at".to_string(), PropValue::Float(created_at));
    if let Some(v) = archived {
        props.insert("archived".to_string(), PropValue::Str(v.to_string()));
    }
    if let Some(v) = protected {
        props.insert("protected".to_string(), PropValue::Str(v.to_string()));
    }
    if let Some(v) = quarantine {
        props.insert("quarantine".to_string(), PropValue::Str(v.to_string()));
    }
    store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: id.to_string(),
            props,
            dense_vector: None,
        })
        .expect("seed episode");
}

fn make_ctx(
    audit: Arc<dyn AuditBackend>,
    candidates: Arc<dyn DreamCandidateStore>,
    store_for_source: OverGraphStore,
    store_for_backend: OverGraphStore,
) -> AppContext {
    let source = Arc::new(OverGraphDreamDataSource::new(store_for_source));
    let backend =
        OverGraphStoreBackend::with_audit(Rc::new(RefCell::new(store_for_backend)), audit);
    let clock: Rc<dyn Clock> = Rc::new(FixedClock::new(0));
    AppContext {
        store: Box::new(backend),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(
            RateLimitConfig {
                window: 60,
                max: 1000,
                retry_after: 60,
            },
            clock,
        ),
        working_memory: WorkingMemory::new(),
        // R9-4：同步 spawner（trigger 在 handle 内联跑完 8 步；候选/run_count 断言不变）。
        dream: DreamShared::new(0.0)
            .with_source(source)
            .with_spawner(sync_spawner()),
        candidates,
        ontology: OntologyRegistry::default(),
        evidence: None,
    }
}

// ═══ G1：load_nodes 只含非 archived；透传 protected/quarantine；GATHER 滤 quarantine ═══

#[test]
fn g1_dream_source_filters_archived_and_passes_flags() {
    let _g = db_guard();
    let dir = fresh_dir("g1");
    let mut store = OverGraphStore::open(dir.join("db")).expect("open");
    seed_episode(
        &mut store,
        "ep-normal",
        "normal",
        0.0,
        Some("false"),
        None,
        None,
    );
    seed_episode(
        &mut store,
        "ep-archived",
        "archived",
        0.0,
        Some("true"),
        None,
        None,
    );
    seed_episode(
        &mut store,
        "ep-quarantine",
        "quarantined",
        0.0,
        None,
        None,
        Some("true"),
    );
    seed_episode(
        &mut store,
        "ep-protected",
        "protected",
        0.0,
        None,
        Some("true"),
        None,
    );
    // archived 用 Bool(true)（Python 真值）也应被过滤。
    let mut props = Props::new();
    props.insert(
        "id".to_string(),
        PropValue::Str("ep-archived-bool".to_string()),
    );
    props.insert(
        "content".to_string(),
        PropValue::Str("archived bool".to_string()),
    );
    props.insert("archived".to_string(), PropValue::Bool(true));
    store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: "ep-archived-bool".to_string(),
            props,
            dense_vector: None,
        })
        .expect("seed archived bool");
    store.flush().expect("flush");

    let src = OverGraphDreamDataSource::new(store.clone());
    let nodes: Vec<MemberNode> = src.load_nodes();
    let ids: BTreeSet<String> = nodes.iter().map(|n| n.id.clone()).collect();
    assert!(ids.contains("ep-normal"), "普通节点应载入: {ids:?}");
    assert!(
        !ids.contains("ep-archived"),
        "archived=\"true\" 必须被过滤: {ids:?}"
    );
    assert!(
        !ids.contains("ep-archived-bool"),
        "archived=true 必须被过滤: {ids:?}"
    );
    assert!(
        ids.contains("ep-quarantine"),
        "quarantine 透传（由 GATHER 滤）: {ids:?}"
    );
    assert!(ids.contains("ep-protected"), "protected 透传: {ids:?}");

    let q = nodes.iter().find(|n| n.id == "ep-quarantine").unwrap();
    assert!(q.quarantine && !q.protected);
    let p = nodes.iter().find(|n| n.id == "ep-protected").unwrap();
    assert!(p.protected && !p.quarantine);
    let n = nodes.iter().find(|n| n.id == "ep-normal").unwrap();
    assert_eq!(n.content, "normal");
    assert_eq!(n.tau_value, 0.0, "tau_value 由 GATHER 重算，数据源置 0.0");

    // GATHER：quarantine 节点被滤除。
    let gathered = gather(&nodes, 0.0, &TauConfig::default());
    let gids: BTreeSet<String> = gathered.iter().map(|n| n.id.clone()).collect();
    assert!(
        !gids.contains("ep-quarantine"),
        "GATHER 必须滤除 quarantine: {gids:?}"
    );
    assert!(gids.contains("ep-normal"));
    assert!(gids.contains("ep-protected"));

    let _ = store.close();
    let _ = fs::remove_dir_all(&dir);
}

// ═══ G2 + 修正 2：trigger 在夹具上走 8 步 → 产候选 + 追加 audit 块 + trace 可见 ═══

#[test]
fn g2_trigger_runs_eight_steps_candidates_and_audit_block() {
    let _g = db_guard();
    let dir = fresh_dir("g2");
    let mut store = OverGraphStore::open(dir.join("db")).expect("open");
    // 1 个旧节点（created_at=-8000, now=0 → age 8000 ≥7200, tau≈0.012 <0.1 → 被 PRUNE）
    // + 2 个年轻节点（age=0 <7200 → 保护）→ 剪枝比例 1/3 ≤ 50%。
    seed_episode(
        &mut store,
        "ep-old",
        "old content",
        -8000.0,
        Some("false"),
        None,
        None,
    );
    seed_episode(
        &mut store,
        "ep-young-1",
        "young one",
        0.0,
        Some("false"),
        None,
        None,
    );
    seed_episode(
        &mut store,
        "ep-young-2",
        "young two",
        0.0,
        Some("false"),
        None,
        None,
    );
    store.flush().expect("flush");

    let audit_path = dir.join("audit_chain.json");
    let audit = Arc::new(AuditChainFile::with_clock(
        &audit_path,
        Box::new(|| 1_798_502_580u64), // 2026-12-29T00:03:00
    ));
    let cand_dir = dir.join("dream_candidates");
    let ctx = make_ctx(
        audit.clone(),
        Arc::new(FileDreamCandidateStore::new(&cand_dir)),
        store.clone(),
        store.clone(),
    );
    let cfg = admin_cfg();

    // 8 步管线经真实数据源：R9-4 异步受理 → 响应恒 running；同步 spawner 已跑完 8 步。
    let resp = handle(post_trigger(), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let body: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(
        body["status"], "running",
        "trigger 受理响应必须 running: {}",
        resp.body
    );
    assert_eq!(body["dream_id"], "dream_0_1");
    assert_eq!(ctx.dream.snapshot().run_count, 1);

    // 候选落盘（trigger 产候选；FileDreamCandidateStore）。
    assert!(
        cand_dir.join("dream_0_1.json").exists(),
        "trigger Ok 必须写出候选文件"
    );
    let rec = ctx.candidates.get("dream_0_1").expect("候选可读");
    assert_eq!(rec.prune_ops.len(), 1, "应剪枝 ep-old");
    assert_eq!(rec.prune_ops[0].node_id, "ep-old");
    // CLUSTER 在 PRUNE 之前（8 步序），社区由 3 个 GATHER 节点构成（无连接 → 3 社区）。
    assert_eq!(
        rec.community_count, 3,
        "CLUSTER 先于 PRUNE：3 节点 → 3 社区"
    );

    // audit 块追加（修正 2）：新块 1 块、timestamp 来自注入 clock、prev genesis、ops=prune+merge。
    let chain = AuditChainFile::new(&audit_path);
    let trace = chain.trace("ep-old").expect("audit trace 可读");
    assert!(trace.chain_verified, "新链必须 verify 通过");
    assert_eq!(trace.total_blocks, 1);
    assert_eq!(trace.operations.len(), 1);
    assert_eq!(
        trace.operations[0].op_type,
        shm_governance::audit::OpType::Delete
    );
    assert_eq!(trace.operations[0].node_id, "ep-old");
    assert_eq!(
        trace.operations[0].old_value.as_deref(),
        Some("old content")
    );
    assert_eq!(trace.operations[0].new_value, None);
    assert_eq!(trace.operations[0].reason, "tau_decay");

    let raw: Value = serde_json::from_str(&fs::read_to_string(&audit_path).unwrap()).unwrap();
    assert_eq!(raw[0]["timestamp"], "2026-12-29T00:03:00");
    assert_eq!(raw[0]["prev_hash"], "0".repeat(64));
    // stats 公式：created=ctx.created(3 社区，CLUSTER 先于 PRUNE), updated=Update op 数(0),
    // deleted=ctx.deleted(Prune 1 + Persist 1 = 2), before_size=ctx.nodes.len()(2),
    // after_size=before_size.saturating_sub(deleted)=0。
    assert_eq!(raw[0]["stats"]["created"], 3);
    assert_eq!(raw[0]["stats"]["updated"], 0);
    assert_eq!(raw[0]["stats"]["deleted"], 2);
    assert_eq!(raw[0]["stats"]["before_size"], 2);
    assert_eq!(raw[0]["stats"]["after_size"], 0);

    // GET /memories/audit/{node_id} 能 trace 到新块 ops（fixture 断言）。
    let get_resp = handle(get_audit("ep-old"), &cfg, &ctx);
    assert_eq!(get_resp.status, 200, "{}", get_resp.body);
    let gv: Value = serde_json::from_str(&get_resp.body).unwrap();
    assert_eq!(gv["node_id"], "ep-old");
    assert_eq!(gv["chain_verified"], true);
    assert_eq!(gv["total_blocks"], 1);
    let ops = gv["operations"].as_array().unwrap();
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0]["op_type"], "delete");
    assert_eq!(ops[0]["node_id"], "ep-old");
    assert_eq!(ops[0]["reason"], "tau_decay");
    assert_eq!(ops[0]["new_value"], Value::Null);

    drop(ctx);
    let _ = fs::remove_dir_all(&dir);
}

// ═══ 修正 2：append 失败 → fail-open（dream 响应仍 200 ok，audit 文件不动）═══

#[test]
fn dream_audit_append_failure_is_fail_open() {
    let _g = db_guard();
    let dir = fresh_dir("failopen");
    let mut store = OverGraphStore::open(dir.join("db")).expect("open");
    seed_episode(
        &mut store,
        "ep-old",
        "old content",
        -8000.0,
        Some("false"),
        None,
        None,
    );
    seed_episode(
        &mut store,
        "ep-young-1",
        "young one",
        0.0,
        Some("false"),
        None,
        None,
    );
    seed_episode(
        &mut store,
        "ep-young-2",
        "young two",
        0.0,
        Some("false"),
        None,
        None,
    );
    store.flush().expect("flush");

    // 坏 audit 文件 → append Err。
    let audit_path = dir.join("audit_chain.json");
    fs::write(&audit_path, "not json at all").unwrap();
    let before = fs::read(&audit_path).unwrap();
    let audit = Arc::new(AuditChainFile::new(&audit_path));

    let ctx = make_ctx(
        audit.clone(),
        Arc::new(FileDreamCandidateStore::new(dir.join("dream_candidates"))),
        store.clone(),
        store.clone(),
    );
    let resp = handle(post_trigger(), &admin_cfg(), &ctx);
    assert_eq!(
        resp.status, 200,
        "fail-open：dream 响应仍 200: {}",
        resp.body
    );
    let body: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(
        body["status"], "running",
        "fail-open：受理响应仍 status running"
    );
    assert_eq!(
        fs::read(&audit_path).unwrap(),
        before,
        "fail-open：audit 文件不得被改/截断"
    );
    assert!(ctx.candidates.get("dream_0_1").is_some(), "候选仍照常落盘");

    drop(ctx);
    let _ = fs::remove_dir_all(&dir);
}

// ═══ 修正 2：Err 分支不追加 audit 块 ═══

#[test]
fn dream_err_branch_does_not_append_audit() {
    let _g = db_guard();
    let dir = fresh_dir("err_no_audit");
    let audit_path = dir.join("audit_chain.json");
    let store = OverGraphStore::open(dir.join("db")).expect("open");
    let audit: Arc<dyn AuditBackend> = Arc::new(AuditChainFile::new(&audit_path));
    let backend = OverGraphStoreBackend::with_audit(Rc::new(RefCell::new(store)), audit);
    let shared = DreamShared::new(0.0);
    let candidates = InMemoryDreamCandidateStore::default();

    let audit_handle = backend.audit_backend();
    let resp = finalize_dream_run(
        Err(DreamError::StepFailed(DreamStep::Persist)),
        &shared,
        0,
        0.0,
        &candidates,
        audit_handle.as_deref(),
        0,
        "dream_0_0",
    );
    assert_eq!(resp.status, 200);
    assert_eq!(
        resp.body,
        "{\"dream_id\":\"dream_0_0\",\"status\":\"error\",\"error\":\"pipeline_failed\"}"
    );
    assert_eq!(
        shared.last_error().as_deref(),
        Some("pipeline_failed"),
        "Err 分支必须记录 last_error"
    );
    assert!(
        !audit_path.exists(),
        "Err 分支不得追加 audit 块（文件不应被创建）"
    );
    assert_eq!(shared.snapshot().run_count, 0);

    let _ = fs::remove_dir_all(&dir);
}
