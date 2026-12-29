//! TASK-20261228-16 — R4 `DELETE /memories/namespace/{ns}` + `POST /batch/relations` +
//! `POST /episodes/{id}/restore`（真实 unarchive）+ `working-memory` ×3 断言。
//!
//! 断言清单：design §7 #1–#21（含 #10b/#17b 与 store 关闭 503 真触发）。
//! hermetic：`OverGraphStore` 落 tmp 目录（硬拒绝生产 `data/shm_overgraph_db`）；不联网、
//! 不起 socket（直接 `handle()` + 注入 `FixedClock`）。DB 打开用全局 Mutex 串行化。

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use serde_json::Value;
use shm_http::{
    AppContext, Clock, EMBED_DIM, Embed, EmbedError, FixedClock, HttpConfig, HttpRequest,
    InMemoryRetrievalBackend, InMemoryStoreBackend, InMemoryWriterBackend, OverGraphWriterBackend,
    RateLimitConfig, RateLimiter, TokenInfo, WorkingMemory, WriterBackend, WriterOptions, handle,
};
use shm_store::{
    EdgeLabel, EdgeRef, NodeLabel, NodeRef, PropValue, Props, Query, QueryResult, Store, StoreError,
};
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
    let dir = std::env::temp_dir().join(format!("shm_r4_16_{}_{}_{}", std::process::id(), name, n));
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
        "测试目录必须落在 tmp，不得指向生产 data/"
    );
    dir
}

fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

fn admin_cfg() -> HttpConfig {
    let mut cfg = HttpConfig::default();
    cfg.auth.tokens.insert(
        "secret".to_string(),
        TokenInfo {
            scope: "admin".to_string(),
        },
    );
    // 工作记忆 105 条测试会发 >100 请求，放宽限流（限流行为非本任务断言）。
    cfg.rate_limit = RateLimitConfig {
        window: 60,
        max: 100_000,
        retry_after: 60,
    };
    cfg
}

fn clock() -> Rc<dyn Clock> {
    Rc::new(FixedClock::new(0))
}

fn make_ctx(writer: Box<dyn WriterBackend>) -> AppContext {
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer,
        rate_limiter: RateLimiter::new(admin_cfg().rate_limit, clock()),
        working_memory: WorkingMemory::new(),
        dream: shm_http::DreamShared::default(),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
    }
}

fn req(method: &str, path: &str) -> HttpRequest {
    HttpRequest::new(method, path).header("Authorization", "Bearer secret")
}

fn post(path: &str, body: &str) -> HttpRequest {
    req("POST", path).json(body)
}

fn json(resp: &shm_http::HttpResponse) -> Value {
    serde_json::from_str(&resp.body)
        .unwrap_or_else(|e| panic!("body is not JSON ({e}): {}", resp.body))
}

fn body_keys(v: &Value) -> BTreeSet<String> {
    v.as_object()
        .expect("response body should be JSON object")
        .keys()
        .cloned()
        .collect()
}

fn assert_detail_only(v: &Value) {
    assert_eq!(
        body_keys(v),
        BTreeSet::from(["detail".to_string()]),
        "error body must be exactly {{\"detail\"}}: {v}"
    );
    assert!(v["detail"].is_string(), "detail must be string: {v}");
    assert!(v.get("error").is_none(), "must not mix {{\"error\"}}: {v}");
}

// ── 存储辅助 ────────────────────────────────────────────────────────────────

/// 常量向量 embed（R8W-2 P3：restore 必须 re-embed，未注入 embed 会 fail-closed 503）。
struct ConstEmbed;

impl Embed for ConstEmbed {
    fn embed(&self, _key: &str) -> Result<Vec<f32>, EmbedError> {
        Ok(vec![0.0f32; EMBED_DIM])
    }
}

fn open_backend(name: &str) -> (OverGraphWriterBackend, Rc<RefCell<OverGraphStore>>, PathBuf) {
    let dir = fresh_dir(name);
    let store = OverGraphStore::open(&dir).expect("open tmp OverGraphStore");
    let writer = OverGraphWriterBackend::with_options(
        store,
        WriterOptions {
            embed: Some(Rc::new(ConstEmbed)),
            ..WriterOptions::default()
        },
    );
    let handle_store = writer.store();
    (writer, handle_store, dir)
}

fn props(pairs: &[(&str, PropValue)]) -> Props {
    let mut p = Props::new();
    for (k, v) in pairs {
        p.insert((*k).to_string(), v.clone());
    }
    p
}

fn upsert_node(
    store: &Rc<RefCell<OverGraphStore>>,
    label: NodeLabel,
    key: &str,
    p: Props,
) -> Result<(), StoreError> {
    store.borrow_mut().execute(&Query::UpsertNode {
        label,
        key: key.to_string(),
        props: p,
        dense_vector: None,
    })?;
    Ok(())
}

fn upsert_edge(
    store: &Rc<RefCell<OverGraphStore>>,
    from: (NodeLabel, &str),
    to: (NodeLabel, &str),
    label: EdgeLabel,
    p: Props,
) -> Result<(), StoreError> {
    store.borrow_mut().execute(&Query::UpsertEdge {
        from: NodeRef {
            label: from.0,
            key: from.1.to_string(),
        },
        to: NodeRef {
            label: to.0,
            key: to.1.to_string(),
        },
        label,
        props: p,
    })?;
    Ok(())
}

fn get_node_props(
    store: &Rc<RefCell<OverGraphStore>>,
    label: NodeLabel,
    key: &str,
) -> Option<Props> {
    let mut s = store.borrow_mut();
    match s
        .execute(&Query::GetNode {
            label,
            key: key.to_string(),
        })
        .expect("GetNode")
    {
        QueryResult::Nodes(rows) => rows.into_iter().next().map(|(_, p)| p),
        QueryResult::Empty => None,
        other => panic!("unexpected GetNode result: {other:?}"),
    }
}

fn get_edges(
    store: &Rc<RefCell<OverGraphStore>>,
    label: NodeLabel,
    key: &str,
    filter: Option<EdgeLabel>,
) -> Vec<EdgeRef> {
    let mut s = store.borrow_mut();
    match s
        .execute(&Query::GetEdges {
            node: NodeRef {
                label,
                key: key.to_string(),
            },
            label: filter,
        })
        .expect("GetEdges")
    {
        QueryResult::Edges(edges) => edges,
        QueryResult::Empty => Vec::new(),
        other => panic!("unexpected GetEdges result: {other:?}"),
    }
}

fn count_nodes(store: &Rc<RefCell<OverGraphStore>>, label: NodeLabel) -> usize {
    let mut s = store.borrow_mut();
    match s
        .execute(&Query::CountNodes { label: Some(label) })
        .expect("CountNodes")
    {
        QueryResult::Count(n) => n,
        other => panic!("unexpected CountNodes result: {other:?}"),
    }
}

fn prop_str<'a>(p: &'a Props, key: &str) -> Option<&'a str> {
    match p.get(key) {
        Some(PropValue::Str(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// 递归找目录树中名字含 "audit" 的文件（P4 断言：本任务不触审计链/sidecar）。
fn find_audit_files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&cur) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path
                .file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|n| n.to_ascii_lowercase().contains("audit"))
            {
                found.push(path);
            }
        }
    }
    found
}

// ═══════════════════════════════════════════════════════════════════════════
// restore（#1–#4）
// ═══════════════════════════════════════════════════════════════════════════

// ── #1：不存在 id → 404 {"detail":"Episode X not found"} ────────────────────
#[test]
fn restore_missing_episode_404() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("restore_404");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let resp = handle(req("POST", "/episodes/ghost-1/restore"), &cfg, &ctx);
    assert_eq!(resp.status, 404, "{}", resp.body);
    let v = json(&resp);
    assert_detail_only(&v);
    assert_eq!(v["detail"], "Episode ghost-1 not found");

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #2–#4：存在 → 200 golden 形状；archived="false"；其余 props 不丢 ──────────
#[test]
fn restore_existing_unarchives_and_preserves_props() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("restore_ok");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    upsert_node(
        &store,
        NodeLabel::EpisodeNode,
        "ep-r1",
        props(&[
            ("id", PropValue::Str("ep-r1".to_string())),
            ("content", PropValue::Str("hello world".to_string())),
            ("source", PropValue::Str("user".to_string())),
            ("archived", PropValue::Str("true".to_string())),
            ("custom", PropValue::Str("keep-me".to_string())),
        ]),
    )
    .expect("seed episode");

    let resp = handle(req("POST", "/episodes/ep-r1/restore"), &cfg, &ctx);
    // #2：响应恰为 golden 口径 {episode_id, status:"ok", error:null}。
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        resp.body, "{\"episode_id\":\"ep-r1\",\"status\":\"ok\",\"error\":null}",
        "restore response must match golden shape"
    );
    let v = json(&resp);
    assert_eq!(
        body_keys(&v),
        BTreeSet::from([
            "episode_id".to_string(),
            "status".to_string(),
            "error".to_string()
        ])
    );
    assert_eq!(v["error"], Value::Null);

    // #3：读回 archived == "false"（真正 unarchive）。
    let after = get_node_props(&store, NodeLabel::EpisodeNode, "ep-r1").expect("episode exists");
    assert_eq!(prop_str(&after, "archived"), Some("false"));
    // #4：content / source / 额外 props 全部保留（全文读改写不丢字段）。
    assert_eq!(prop_str(&after, "content"), Some("hello world"));
    assert_eq!(prop_str(&after, "source"), Some("user"));
    assert_eq!(prop_str(&after, "custom"), Some("keep-me"));
    assert_eq!(count_nodes(&store, NodeLabel::EpisodeNode), 1);

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

#[test]
fn restore_store_closed_503() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("restore_503");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    upsert_node(
        &store,
        NodeLabel::EpisodeNode,
        "ep-closed",
        props(&[("id", PropValue::Str("ep-closed".to_string()))]),
    )
    .expect("seed episode");
    store.borrow_mut().close().expect("close tmp store");

    let resp = handle(req("POST", "/episodes/ep-closed/restore"), &cfg, &ctx);
    assert_eq!(resp.status, 503, "{}", resp.body);
    let v = json(&resp);
    assert_detail_only(&v);
    assert!(
        v["detail"].as_str().unwrap().contains("closed"),
        "detail: {}",
        v["detail"]
    );

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// delete_namespace（#5–#9）
// ═══════════════════════════════════════════════════════════════════════════

// ── #5：空 ns → 200 deleted:0（无 404） ──────────────────────────────────────
#[test]
fn delete_namespace_empty_returns_zero() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("ns_empty");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let resp = handle(req("DELETE", "/memories/namespace/ghost-ns"), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        resp.body, "{\"deleted\":0,\"namespace\":\"ghost-ns\",\"status\":\"ok\"}",
        "empty namespace must return deleted:0 (no 404)"
    );

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #6/#7：SessionNode + 2 Episode（SESSION_MEMBER）→ DETACH DELETE ──────────
#[test]
fn delete_namespace_detach_deletes_episodes_and_edges() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("ns_detach");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let ns = "ns-del";
    upsert_node(
        &store,
        NodeLabel::SessionNode,
        ns,
        props(&[("id", PropValue::Str(ns.to_string()))]),
    )
    .unwrap();
    for ep in ["ep-a", "ep-b", "ep-other"] {
        upsert_node(
            &store,
            NodeLabel::EpisodeNode,
            ep,
            props(&[("id", PropValue::Str(ep.to_string()))]),
        )
        .unwrap();
    }
    // 存活父节点 + 指向两待删 Episode 的关联边（观测 DETACH 是否删边）。
    upsert_node(
        &store,
        NodeLabel::OntologyEntity,
        "parent",
        props(&[("name", PropValue::Str("parent".to_string()))]),
    )
    .unwrap();
    for ep in ["ep-a", "ep-b"] {
        upsert_edge(
            &store,
            (NodeLabel::SessionNode, ns),
            (NodeLabel::EpisodeNode, ep),
            EdgeLabel::SessionMember,
            Props::new(),
        )
        .unwrap();
        upsert_edge(
            &store,
            (NodeLabel::OntologyEntity, "parent"),
            (NodeLabel::EpisodeNode, ep),
            EdgeLabel::Mentions,
            Props::new(),
        )
        .unwrap();
    }
    assert_eq!(
        get_edges(&store, NodeLabel::OntologyEntity, "parent", None).len(),
        2,
        "precondition: parent has 2 edges to episodes"
    );
    let before = count_nodes(&store, NodeLabel::EpisodeNode);
    assert_eq!(before, 3, "precondition: 3 episodes");

    let resp = handle(req("DELETE", "/memories/namespace/ns-del"), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp);
    assert_eq!(v["deleted"], 2);
    assert_eq!(v["namespace"], "ns-del");
    assert_eq!(v["status"], "ok");

    // #6：三节点均 Empty；关联边（DETACH）亦被删。
    assert!(
        get_node_props(&store, NodeLabel::EpisodeNode, "ep-a").is_none(),
        "ep-a must be deleted"
    );
    assert!(
        get_node_props(&store, NodeLabel::EpisodeNode, "ep-b").is_none(),
        "ep-b must be deleted"
    );
    assert!(
        get_node_props(&store, NodeLabel::SessionNode, ns).is_none(),
        "SessionNode must be deleted"
    );
    assert!(
        get_edges(&store, NodeLabel::OntologyEntity, "parent", None).is_empty(),
        "DETACH must delete edges incident to deleted episodes"
    );
    // 不属于该 ns 的 episode 仍在。
    assert!(get_node_props(&store, NodeLabel::EpisodeNode, "ep-other").is_some());
    // #7：EpisodeNode 计数减少 2。
    assert_eq!(count_nodes(&store, NodeLabel::EpisodeNode), before - 2);

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #8：无关联 Episode 的 Session → deleted:0 但仍删 SessionNode ─────────────
#[test]
fn delete_namespace_session_without_episodes() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("ns_no_ep");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    upsert_node(
        &store,
        NodeLabel::SessionNode,
        "ns-sole",
        props(&[("id", PropValue::Str("ns-sole".to_string()))]),
    )
    .unwrap();

    let resp = handle(req("DELETE", "/memories/namespace/ns-sole"), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp);
    assert_eq!(v["deleted"], 0);
    assert!(
        get_node_props(&store, NodeLabel::SessionNode, "ns-sole").is_none(),
        "SessionNode must still be deleted when it has no episodes"
    );

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #9：store 不可用（关闭）→ 503 {"detail":...} ────────────────────────────
#[test]
fn delete_namespace_store_closed_503() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("ns_closed");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    upsert_node(
        &store,
        NodeLabel::SessionNode,
        "ns-x",
        props(&[("id", PropValue::Str("ns-x".to_string()))]),
    )
    .unwrap();
    store.borrow_mut().close().expect("close tmp store");

    let resp = handle(req("DELETE", "/memories/namespace/ns-x"), &cfg, &ctx);
    assert_eq!(resp.status, 503, "{}", resp.body);
    let v = json(&resp);
    assert_detail_only(&v);
    assert!(
        v["detail"].as_str().unwrap().contains("closed"),
        "detail: {}",
        v["detail"]
    );

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// batch/relations（#10–#14 + 503）
// ═══════════════════════════════════════════════════════════════════════════

// ── #10/#10b：缺 relations / 元素非对象 → 422 ───────────────────────────────
#[test]
fn batch_relations_missing_or_non_object_422() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("rel_422");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    for body in ["{}", "{\"relations\":null}", "{\"relations\":\"nope\"}"] {
        let resp = handle(post("/batch/relations", body), &cfg, &ctx);
        assert_eq!(resp.status, 422, "body={body} resp={}", resp.body);
        let v = json(&resp);
        assert_detail_only(&v);
        assert_eq!(v["detail"], "relations field required");
    }
    // #10b：元素非对象 → 422（对齐 Pydantic BatchRelationInput）。
    for body in [
        "{\"relations\":[\"not-object\"]}",
        "{\"relations\":[{\"subject\":\"a\",\"relation\":\"r\",\"object\":\"b\"}, 5]}",
    ] {
        let resp = handle(post("/batch/relations", body), &cfg, &ctx);
        assert_eq!(resp.status, 422, "body={body} resp={}", resp.body);
        let v = json(&resp);
        assert_detail_only(&v);
    }
    // 校验失败不得落任何节点。
    assert_eq!(count_nodes(&store, NodeLabel::OntologyEntity), 0);

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #11：edge_type 非法 → 400（非 422；detail 与 Python 一致） ───────────────
#[test]
fn batch_relations_invalid_edge_type_400() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("rel_400");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let resp = handle(
        post(
            "/batch/relations",
            r#"{"relations":[{"subject":"a","relation":"r","object":"b","edge_type":"bad-type"}]}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 400, "{}", resp.body);
    let v = json(&resp);
    assert_detail_only(&v);
    assert_eq!(
        v["detail"],
        "relations[0].edge_type='bad-type' invalid; expected [A-Z][A-Z0-9_]{0,63}"
    );

    // 索引对齐 + 非字符串 edge_type 用 Python repr（null → None）。
    let resp = handle(
        post(
            "/batch/relations",
            r#"{"relations":[{"subject":"a","relation":"r","object":"b"},{"subject":"c","relation":"r","object":"d","edge_type":null}]}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 400, "{}", resp.body);
    let v = json(&resp);
    assert_eq!(
        v["detail"],
        "relations[1].edge_type=None invalid; expected [A-Z][A-Z0-9_]{0,63}"
    );

    // 首字符非 A-Z / 超 64 字符 → 400。
    for bad in ["_X", "a1", "A-B", &"A".repeat(65)] {
        let body = format!(
            r#"{{"relations":[{{"subject":"a","relation":"r","object":"b","edge_type":"{bad}"}}]}}"#
        );
        let resp = handle(post("/batch/relations", &body), &cfg, &ctx);
        assert_eq!(resp.status, 400, "bad={bad} resp={}", resp.body);
    }
    // 整请求 400 时不落节点（校验先于写入）。
    assert_eq!(count_nodes(&store, NodeLabel::OntologyEntity), 0);

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #12：subject/relation/object 先 trim 再判空 → errors++ ─────────────────
#[test]
fn batch_relations_trims_and_counts_empty_as_errors() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("rel_trim");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let resp = handle(
        post(
            "/batch/relations",
            r#"{"relations":[{"subject":"   ","relation":"r","object":"b"},{"subject":"a","relation":"  ","object":"b"},{"subject":"a","relation":"r","object":""},{"subject":"  a  ","relation":"  rel  ","object":"  b  "}]}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp);
    assert_eq!(v["total"], 4);
    assert_eq!(v["created"], 1, "only the trimmed-valid triple is created");
    assert_eq!(
        v["errors"], 3,
        "blank/empty fields count as errors (not written)"
    );
    assert_eq!(v["error_details"].as_array().unwrap().len(), 0);

    // 空白被 trim：节点 key 为 "a" / "b"（非 "  a  "）。
    assert!(get_node_props(&store, NodeLabel::OntologyEntity, "a").is_some());
    assert!(get_node_props(&store, NodeLabel::OntologyEntity, "b").is_some());
    assert!(get_node_props(&store, NodeLabel::OntologyEntity, "  a  ").is_none());

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #13：合法三元组 → 200 + 节点/边读回（默认 RELATES_TO） ─────────────────────
#[test]
fn batch_relations_creates_nodes_and_relates_to_edge() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("rel_ok");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let resp = handle(
        post(
            "/batch/relations",
            r#"{"relations":[{"subject":"Alice","relation":"knows","object":"Bob"}]}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        resp.body,
        "{\"total\":1,\"created\":1,\"errors\":0,\"error_details\":[]}"
    );

    let alice = get_node_props(&store, NodeLabel::OntologyEntity, "Alice").expect("Alice node");
    assert_eq!(prop_str(&alice, "name"), Some("Alice"));
    let bob = get_node_props(&store, NodeLabel::OntologyEntity, "Bob").expect("Bob node");
    assert_eq!(prop_str(&bob, "name"), Some("Bob"));

    let edges = get_edges(&store, NodeLabel::OntologyEntity, "Alice", None);
    assert_eq!(edges.len(), 1, "one RELATES_TO edge expected");
    let edge = &edges[0];
    assert_eq!(edge.label, EdgeLabel::RelatesTo);
    assert_eq!(edge.to.label, NodeLabel::OntologyEntity);
    assert_eq!(edge.to.key, "Bob");
    assert_eq!(prop_str(&edge.props, "relation"), Some("knows"));

    // label 过滤读回一致。
    let filtered = get_edges(
        &store,
        NodeLabel::OntologyEntity,
        "Alice",
        Some(EdgeLabel::RelatesTo),
    );
    assert_eq!(filtered.len(), 1);

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #14：edge_type="CAUSES" → EdgeLabel::Rel("CAUSES")（读回 "REL_CAUSES"） ──
#[test]
fn batch_relations_dynamic_edge_type() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("rel_dyn");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let resp = handle(
        post(
            "/batch/relations",
            r#"{"relations":[{"subject":"X","relation":"causes","object":"Y","edge_type":"CAUSES"}]}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp);
    assert_eq!(v["created"], 1);

    let edges = get_edges(&store, NodeLabel::OntologyEntity, "X", None);
    assert_eq!(edges.len(), 1);
    assert_eq!(edges[0].label, EdgeLabel::Rel("CAUSES".to_string()));
    assert_eq!(edges[0].label.as_str(), "REL_CAUSES");
    assert_eq!(prop_str(&edges[0].props, "relation"), Some("causes"));

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── 硬要求：batch/relations store 关闭 → 503 {"detail":...} ─────────────────
#[test]
fn batch_relations_store_closed_503() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("rel_503");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    store.borrow_mut().close().expect("close tmp store");
    let resp = handle(
        post(
            "/batch/relations",
            r#"{"relations":[{"subject":"a","relation":"r","object":"b"}]}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 503, "{}", resp.body);
    let v = json(&resp);
    assert_detail_only(&v);
    assert!(
        v["detail"].as_str().unwrap().contains("closed"),
        "detail: {}",
        v["detail"]
    );

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// working-memory（#15–#20）—— 进程内，不落 GraphLite
// ═══════════════════════════════════════════════════════════════════════════

fn wm_ctx() -> (HttpConfig, AppContext) {
    (
        admin_cfg(),
        make_ctx(Box::new(InMemoryWriterBackend::default())),
    )
}

// ── #15：content 空/缺失/非 str/超 50000 → 422 ───────────────────────────────
#[test]
fn working_memory_content_validation_422() {
    let (cfg, ctx) = wm_ctx();

    for body in [
        "{}",
        r#"{"content":""}"#,
        r#"{"content":123}"#,
        r#"{"content":null}"#,
        r#"{"content":["x"]}"#,
    ] {
        let resp = handle(post("/sessions/s-invalid/working-memory", body), &cfg, &ctx);
        assert_eq!(resp.status, 422, "body={body} resp={}", resp.body);
        let v = json(&resp);
        assert_detail_only(&v);
    }
    // 超 50000 字符 → 422。
    let too_long = format!(r#"{{"content":"{}"}}"#, "a".repeat(50_001));
    let resp = handle(
        post("/sessions/s-invalid/working-memory", &too_long),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 422, "{}", resp.body);
    assert_detail_only(&json(&resp));

    // metadata 非对象 → 422。
    let resp = handle(
        post(
            "/sessions/s-invalid/working-memory",
            r#"{"content":"ok","metadata":"not-object"}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 422, "{}", resp.body);

    // 恰好 50000 字符合法（边界）。
    let boundary = format!(r#"{{"content":"{}"}}"#, "a".repeat(50_000));
    let resp = handle(
        post("/sessions/s-boundary/working-memory", &boundary),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);

    // 失败请求未写入任何内容。
    let resp = handle(req("GET", "/sessions/s-invalid/working-memory"), &cfg, &ctx);
    let v = json(&resp);
    assert_eq!(v["total"], 0);
}

// ── #16：POST 合法 → 200；GET 读回一条（字段对齐 SessionMemoryItem）──────────
#[test]
fn working_memory_post_and_get() {
    let (cfg, ctx) = wm_ctx();
    let resp = handle(
        post(
            "/sessions/s1/working-memory",
            r#"{"content":"hello","metadata":{"agent_id":"a1"}}"#,
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp);
    assert_eq!(
        body_keys(&v),
        BTreeSet::from([
            "id".to_string(),
            "session_id".to_string(),
            "status".to_string()
        ])
    );
    assert_eq!(v["session_id"], "s1");
    assert_eq!(v["status"], "created");
    let id = v["id"].as_str().unwrap().to_string();
    assert!(!id.is_empty());

    let resp = handle(req("GET", "/sessions/s1/working-memory"), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp);
    assert_eq!(v["session_id"], "s1");
    assert_eq!(v["total"], 1);
    let results = v["results"].as_array().unwrap();
    assert_eq!(results.len(), 1);
    let item = &results[0];
    assert_eq!(
        body_keys(item),
        BTreeSet::from([
            "id".to_string(),
            "session_id".to_string(),
            "content".to_string(),
            "metadata".to_string(),
            "created_at".to_string()
        ]),
        "results item must match SessionMemoryItem fields"
    );
    assert_eq!(item["id"], id);
    assert_eq!(item["session_id"], "s1");
    assert_eq!(item["content"], "hello");
    assert_eq!(item["metadata"], serde_json::json!({"agent_id": "a1"}));
    assert!(item["created_at"].is_number());
}

// ── #17：POST 105 条 → trim 到 100（保留最新 100） ────────────────────────────
#[test]
fn working_memory_trims_to_100() {
    let (cfg, ctx) = wm_ctx();
    for i in 0..105 {
        let body = format!(r#"{{"content":"m{i}"}}"#);
        let resp = handle(post("/sessions/s-many/working-memory", &body), &cfg, &ctx);
        assert_eq!(resp.status, 200, "i={i} {}", resp.body);
    }
    // 缺省 limit=20：total 仍为 100，results 20 条倒序（最新在前）。
    let resp = handle(req("GET", "/sessions/s-many/working-memory"), &cfg, &ctx);
    let v = json(&resp);
    assert_eq!(v["total"], 100);
    let results = v["results"].as_array().unwrap();
    assert_eq!(results.len(), 20);
    assert_eq!(results[0]["content"], "m104");
    assert_eq!(results[19]["content"], "m85");

    // limit=100 → 全部 100 条，最旧保留 m5，m0..m4 已被 trim。
    let resp = handle(
        req("GET", "/sessions/s-many/working-memory").with_query("limit", "100"),
        &cfg,
        &ctx,
    );
    let v = json(&resp);
    let results = v["results"].as_array().unwrap();
    assert_eq!(results.len(), 100);
    assert_eq!(results[0]["content"], "m104");
    assert_eq!(results[99]["content"], "m5");
    assert!(
        results.iter().all(|r| r["content"] != "m0"
            && r["content"] != "m1"
            && r["content"] != "m2"
            && r["content"] != "m3"
            && r["content"] != "m4"),
        "trim must drop the 5 oldest"
    );
}

// ── #17b：limit=0 → results:[] 但 total 仍为 len；非法 limit → 422 ───────────
#[test]
fn working_memory_limit_semantics() {
    let (cfg, ctx) = wm_ctx();
    for i in 0..3 {
        let body = format!(r#"{{"content":"x{i}"}}"#);
        assert_eq!(
            handle(post("/sessions/s-lim/working-memory", &body), &cfg, &ctx).status,
            200
        );
    }

    let resp = handle(
        req("GET", "/sessions/s-lim/working-memory").with_query("limit", "0"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp);
    assert_eq!(
        v["results"].as_array().unwrap().len(),
        0,
        "limit=0 → results []"
    );
    assert_eq!(v["total"], 3, "limit=0 must still report total = len");

    for bad in ["-1", "abc", "", "1.5"] {
        let resp = handle(
            req("GET", "/sessions/s-lim/working-memory").with_query("limit", bad),
            &cfg,
            &ctx,
        );
        assert_eq!(resp.status, 422, "limit={bad:?} resp={}", resp.body);
        let v = json(&resp);
        assert_detail_only(&v);
    }

    // 合法 limit=2 → 2 条 倒序。
    let resp = handle(
        req("GET", "/sessions/s-lim/working-memory").with_query("limit", "2"),
        &cfg,
        &ctx,
    );
    let v = json(&resp);
    let results = v["results"].as_array().unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["content"], "x2");
    assert_eq!(results[1]["content"], "x1");
    assert_eq!(v["total"], 3);
}

// ── #18：GET 多条 → results 时间倒序（后写在前） ────────────────────────────
#[test]
fn working_memory_results_reverse_order() {
    let (cfg, ctx) = wm_ctx();
    for c in ["a", "b", "c"] {
        let body = format!(r#"{{"content":"{c}"}}"#);
        assert_eq!(
            handle(post("/sessions/s-order/working-memory", &body), &cfg, &ctx).status,
            200
        );
    }
    let resp = handle(req("GET", "/sessions/s-order/working-memory"), &cfg, &ctx);
    let v = json(&resp);
    let results = v["results"].as_array().unwrap();
    let contents: Vec<&str> = results
        .iter()
        .map(|r| r["content"].as_str().unwrap())
        .collect();
    assert_eq!(
        contents,
        vec!["c", "b", "a"],
        "results must be newest-first"
    );
}

// ── #19：DELETE 无 memory_id → 清整 session ─────────────────────────────────
#[test]
fn working_memory_delete_clears_session() {
    let (cfg, ctx) = wm_ctx();
    for c in ["a", "b"] {
        let body = format!(r#"{{"content":"{c}"}}"#);
        assert_eq!(
            handle(post("/sessions/s-clear/working-memory", &body), &cfg, &ctx).status,
            200
        );
    }
    let resp = handle(
        req("DELETE", "/sessions/s-clear/working-memory"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp);
    assert_eq!(v["status"], "cleared");
    assert_eq!(v["session_id"], "s-clear");

    let resp = handle(req("GET", "/sessions/s-clear/working-memory"), &cfg, &ctx);
    let v = json(&resp);
    assert_eq!(v["total"], 0);
    assert_eq!(v["results"].as_array().unwrap().len(), 0);
}

// ── #20：DELETE 指定 memory_id → 只删该条；不存在 id 仍 deleted ──────────────
#[test]
fn working_memory_delete_single_and_unknown() {
    let (cfg, ctx) = wm_ctx();
    let mut ids = Vec::new();
    for c in ["a", "b", "c"] {
        let body = format!(r#"{{"content":"{c}"}}"#);
        let resp = handle(post("/sessions/s-one/working-memory", &body), &cfg, &ctx);
        let v = json(&resp);
        ids.push(v["id"].as_str().unwrap().to_string());
    }
    // 删中间一条。
    let resp = handle(
        req("DELETE", "/sessions/s-one/working-memory").with_query("memory_id", &ids[1]),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp);
    assert_eq!(v["status"], "deleted");
    assert_eq!(v["session_id"], "s-one");
    assert_eq!(v["memory_id"], ids[1]);

    let resp = handle(req("GET", "/sessions/s-one/working-memory"), &cfg, &ctx);
    let v = json(&resp);
    let results = v["results"].as_array().unwrap();
    let contents: Vec<&str> = results
        .iter()
        .map(|r| r["content"].as_str().unwrap())
        .collect();
    assert_eq!(contents, vec!["c", "a"], "only the middle item is removed");
    assert_eq!(v["total"], 2);

    // 删不存在的 memory_id → 仍返回 deleted（对齐 Python）。
    let resp = handle(
        req("DELETE", "/sessions/s-one/working-memory").with_query("memory_id", "no-such-id"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp);
    assert_eq!(v["status"], "deleted");
    assert_eq!(v["memory_id"], "no-such-id");

    // 其余条仍保留。
    let resp = handle(req("GET", "/sessions/s-one/working-memory"), &cfg, &ctx);
    assert_eq!(json(&resp)["total"], 2);
}

// ═══════════════════════════════════════════════════════════════════════════
// #21（P4：不追加 audit）+ #22 的 query 通道（handler 侧）
// ═══════════════════════════════════════════════════════════════════════════

// ── #21：restore/delete_namespace/batch_relations 不产生任何审计文件/副作用 ──
#[test]
fn p4_operations_do_not_write_audit_files() {
    let _g = db_guard();
    let (writer, store, dir) = open_backend("no_audit");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    upsert_node(
        &store,
        NodeLabel::EpisodeNode,
        "ep-audit",
        props(&[
            ("id", PropValue::Str("ep-audit".to_string())),
            ("archived", PropValue::Str("true".to_string())),
        ]),
    )
    .unwrap();
    upsert_node(
        &store,
        NodeLabel::SessionNode,
        "ns-audit",
        props(&[("id", PropValue::Str("ns-audit".to_string()))]),
    )
    .unwrap();
    upsert_edge(
        &store,
        (NodeLabel::SessionNode, "ns-audit"),
        (NodeLabel::EpisodeNode, "ep-audit"),
        EdgeLabel::SessionMember,
        Props::new(),
    )
    .unwrap();

    assert_eq!(
        handle(req("POST", "/episodes/ep-audit/restore"), &cfg, &ctx).status,
        200
    );
    assert_eq!(
        handle(
            post(
                "/batch/relations",
                r#"{"relations":[{"subject":"a","relation":"r","object":"b"}]}"#,
            ),
            &cfg,
            &ctx
        )
        .status,
        200
    );
    assert_eq!(
        handle(req("DELETE", "/memories/namespace/ns-audit"), &cfg, &ctx).status,
        200
    );

    let audit_files = find_audit_files(&dir);
    assert!(
        audit_files.is_empty(),
        "P4: operations must not touch audit chain/sidecar; found: {audit_files:?}"
    );

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #22（handler 侧）：query 参数驱动 limit/memory_id（HttpRequest::with_query）──
#[test]
fn query_params_drive_working_memory() {
    let (cfg, ctx) = wm_ctx();
    let body = r#"{"content":"q1"}"#;
    handle(post("/sessions/s-q/working-memory", body), &cfg, &ctx);
    let body = r#"{"content":"q2"}"#;
    handle(post("/sessions/s-q/working-memory", body), &cfg, &ctx);

    // path 不带 query（Router 按 path 匹配），但 query 字段被 handler 读到。
    let request = req("GET", "/sessions/s-q/working-memory").with_query("limit", "1");
    assert_eq!(request.path, "/sessions/s-q/working-memory");
    assert_eq!(request.query_param("limit"), Some("1"));
    let resp = handle(request, &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp);
    assert_eq!(
        v["results"].as_array().unwrap().len(),
        1,
        "limit=1 via query"
    );
    assert_eq!(v["total"], 2);

    // 无 query 的未知路由仍 404（不被 query 影响）。
    let resp = handle(req("GET", "/nope").with_query("x", "1"), &cfg, &ctx);
    assert_eq!(resp.status, 404);
}
