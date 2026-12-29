//! TASK-20261229-01（R8W-1）— `OverGraphStoreBackend` 真实 store 适配（T1/T2/T7 + 映射 + 默认口径）。
//!
//! hermetic：DB 落 `temp_dir()`（`fresh_dir` 硬拒绝生产 `data/` 路径）；不联网、不起 socket。
//! overgraph 全局参与者池 + 异步 drop → 本文件 DB 打开测试用全局 Mutex 串行化。

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use shm_http::{
    Clock, FixedClock, HttpConfig, HttpRequest, InMemoryStoreBackend, OverGraphStoreBackend,
    StoreBackend, handle, test_context,
};
use shm_store::{EdgeLabel, NodeLabel, NodeRef, PropValue, Props, Query, Store};
use shm_store_overgraph::OverGraphStore;

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);
static DB_SERIAL: Mutex<()> = Mutex::new(());

fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

/// 唯一 tmp 目录（pre-created；`open_locked` 需父目录存在）。
fn fresh_dir(name: &str) -> PathBuf {
    let n = DIR_SEQ.fetch_add(1, Ordering::SeqCst);
    let dir =
        std::env::temp_dir().join(format!("shm_r8w1_sb_{}_{}_{}", std::process::id(), name, n));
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
        "store_backend 测试目录必须落在 tmp，不得指向生产 data/"
    );
    std::fs::create_dir_all(&dir).expect("create tmp dir");
    dir
}

fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

fn props(pairs: &[(&str, PropValue)]) -> Props {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

/// 打开 tmp DB（`open`；store 后端不要求 dense 配置）并包成 backend。
fn open_backend(name: &str) -> (Rc<RefCell<OverGraphStore>>, OverGraphStoreBackend, PathBuf) {
    let dir = fresh_dir(name);
    let path = dir.join("shm_overgraph_db");
    let store = OverGraphStore::open(&path).expect("open tmp store");
    let rc = Rc::new(RefCell::new(store));
    let backend = OverGraphStoreBackend::new(Rc::clone(&rc));
    (rc, backend, dir)
}

fn upsert(store: &Rc<RefCell<OverGraphStore>>, label: NodeLabel, key: &str, p: Props) {
    store
        .borrow_mut()
        .execute(&Query::UpsertNode {
            label,
            key: key.to_string(),
            props: p,
            dense_vector: None,
        })
        .expect("UpsertNode");
}

fn close_store(store: &Rc<RefCell<OverGraphStore>>) {
    let _ = store.borrow_mut().close();
}

// ── T1：写入 EpisodeNode → get_episode 读回 ─────────────────────────────────

#[test]
fn t1_get_episode_reads_written_episode() {
    let _g = db_guard();
    let (store, backend, dir) = open_backend("t1");
    upsert(
        &store,
        NodeLabel::EpisodeNode,
        "ep1",
        props(&[
            ("id", PropValue::Str("ep1".to_string())),
            ("content", PropValue::Str("hello".to_string())),
            ("source", PropValue::Str("user".to_string())),
            ("tau_initial", PropValue::Float(0.42)),
            ("tau_decay_seconds", PropValue::Float(1800.0)),
            ("created_at", PropValue::Float(1234.5)),
        ]),
    );

    let got = backend.get_episode("ep1").expect("backend supported");
    let ep = got.expect("ep1 must be found");
    assert_eq!(ep.episode_id, "ep1");
    assert_eq!(ep.content, "hello");
    assert_eq!(ep.source, "user");
    assert_eq!(ep.tau_initial, 0.42);
    assert_eq!(ep.tau_decay_seconds, 1800.0);
    assert_eq!(ep.created_at, 1234.5);
    assert_eq!(ep.status, "created");
    assert!(ep.error.is_none());

    // 缺失 → Some(None)（404）而非 None（503）。
    assert_eq!(backend.get_episode("nope"), Some(None));
    close_store(&store);
    cleanup(&dir);
}

// ── T1b：缺省口径（孔明修正 3）────────────────────────────────────────────

#[test]
fn episode_missing_props_use_python_defaults() {
    let _g = db_guard();
    let (store, backend, dir) = open_backend("defaults");
    // 只写 content，其余 props 缺失（id 也未写 → episode_id 取请求 key）。
    upsert(
        &store,
        NodeLabel::EpisodeNode,
        "ep-min",
        props(&[("content", PropValue::Str("c".to_string()))]),
    );
    let ep = backend
        .get_episode("ep-min")
        .expect("supported")
        .expect("found");
    assert_eq!(ep.episode_id, "ep-min");
    assert_eq!(ep.content, "c");
    assert_eq!(ep.tau_initial, 1.0, "缺省 tau_initial = 1.0");
    assert_eq!(ep.tau_decay_seconds, 1800.0);
    assert_eq!(ep.created_at, 0.0);
    assert_eq!(ep.source, "unknown", "缺省 source = unknown");
    assert_eq!(ep.status, "created");
    assert!(ep.error.is_none());
    close_store(&store);
    cleanup(&dir);
}

// ── T2：同一路径第二次 open_locked → Err(locked) ───────────────────────────

#[test]
fn t2_second_open_locked_same_path_is_error() {
    let _g = db_guard();
    let dir = fresh_dir("t2");
    let path = dir.join("shm_overgraph_db");
    let first = OverGraphStore::open_locked(&path).expect("first open_locked");
    let err = OverGraphStore::open_locked(&path).err();
    assert!(err.is_some(), "持锁期间第二次 open_locked 必须失败");
    let msg = format!("{:?}", err.unwrap()).to_lowercase();
    assert!(msg.contains("locked"), "错误应明确说明 locked：{msg}");
    drop(first);
    cleanup(&dir);
}

// ── T7：health_stats 真实计数 ──────────────────────────────────────────────

#[test]
fn t7_health_stats_tracks_real_counts() {
    let _g = db_guard();
    let (store, backend, dir) = open_backend("t7");
    // R9-3（P6）：语义更新——由「每次调用都重算」→「5s TTL 后重算」。
    // 注入 FixedClock 并在写后 advance(5) 强制过期（不是放宽断言）。
    let clock = Rc::new(FixedClock::new(1000));
    let backend = backend.with_clock(Rc::clone(&clock) as Rc<dyn Clock>);
    // 占位后端（in-memory）→ None（硬编码 0 保留）。
    assert_eq!(InMemoryStoreBackend::default().health_stats(), None);

    let before = backend.health_stats().expect("real backend Some");
    assert_eq!(before.node_count, 0);
    assert_eq!(before.hyperedge_count, 0);
    assert_eq!(before.vector_index_size, 0, "D7: 恒 0");

    upsert(
        &store,
        NodeLabel::EpisodeNode,
        "e1",
        props(&[("content", PropValue::Str("a".to_string()))]),
    );
    upsert(
        &store,
        NodeLabel::HyperedgeNode,
        "h1",
        props(&[("members", PropValue::Int(2))]),
    );
    clock.advance(5); // R9-3：TTL 到期（差恰 5，不 < 5）→ 重算
    let after = backend.health_stats().expect("real backend Some");
    assert_eq!(after.node_count, before.node_count + 2);
    assert_eq!(
        after.hyperedge_count, 1,
        "hyperedge_count = 精确 CountNodes"
    );
    assert_eq!(after.vector_index_size, 0);

    upsert(
        &store,
        NodeLabel::EpisodeNode,
        "e2",
        props(&[("content", PropValue::Str("b".to_string()))]),
    );
    clock.advance(5); // R9-3：再次过期 → 重算
    let after2 = backend.health_stats().expect("real backend Some");
    assert_eq!(after2.node_count, after.node_count + 1);
    assert_eq!(after2.hyperedge_count, 1);
    close_store(&store);
    cleanup(&dir);
}

// ── R9-3：/health 5s TTL 缓存（hermetic：注入 FixedClock，零真实时间/sleep）───

/// T1（首次必算）+ 边界：4s 命中不重算（返回陈旧值）、恰 5s 重算。
#[test]
fn ttl_health_stats_hits_within_ttl_and_recomputes_at_exactly_5s() {
    let _g = db_guard();
    let (store, backend, dir) = open_backend("ttl_hit");
    let clock = Rc::new(FixedClock::new(100));
    let backend = backend.with_clock(Rc::clone(&clock) as Rc<dyn Clock>);

    // (a) 首次必算：cached=None 短路 → 真实计数。
    let first = backend.health_stats().expect("first Some");
    assert_eq!(first.node_count, 0);
    assert_eq!(first.hyperedge_count, 0);

    // (b) DB 实际 +2；推进 4s（差 4 < 5）→ 命中旧缓存（不 borrow store、不重算）。
    upsert(&store, NodeLabel::EpisodeNode, "e1", props(&[]));
    upsert(&store, NodeLabel::EpisodeNode, "e2", props(&[]));
    clock.advance(4);
    let hit = backend.health_stats().expect("hit Some");
    assert_eq!(hit.node_count, 0, "TTL 内应返回缓存陈旧值，不重算");
    assert_eq!(hit.hyperedge_count, 0);

    // (c)(d) 恰 5s（t=105，差 5 不 < 5）→ 重算得到新计数。
    clock.advance(1);
    let fresh = backend.health_stats().expect("expired Some");
    assert_eq!(fresh.node_count, 2, "满 5s 必须重算");
    close_store(&store);
    cleanup(&dir);
}

/// T4：时钟起点为 0 时也能命中缓存（不得把 `last_refresh != 0` 当「从未计算」哨兵）。
#[test]
fn ttl_health_stats_hits_when_clock_starts_at_zero() {
    let _g = db_guard();
    let (store, backend, dir) = open_backend("ttl_zero");
    let clock = Rc::new(FixedClock::new(0));
    let backend = backend.with_clock(Rc::clone(&clock) as Rc<dyn Clock>);

    let first = backend.health_stats().expect("first Some");
    assert_eq!(first.node_count, 0);
    upsert(&store, NodeLabel::EpisodeNode, "e1", props(&[]));
    clock.advance(4); // t=4，差 4 < 5 → 命中（cached 为 Some，不靠 last_refresh 非 0）
    let hit = backend.health_stats().expect("hit Some");
    assert_eq!(hit.node_count, 0, "t=0 起点也应命中缓存（cached 判首算）");
    clock.advance(1); // t=5 → 重算
    let fresh = backend.health_stats().expect("expired Some");
    assert_eq!(fresh.node_count, 1);
    close_store(&store);
    cleanup(&dir);
}

/// T2：失败不缓存、不返回旧缓存、下次调用重试（不因失败写入 last_refresh/cached）。
#[test]
fn ttl_health_stats_failure_is_not_cached_and_old_cache_is_not_returned() {
    let _g = db_guard();
    let (store, backend, dir) = open_backend("ttl_fail");
    let clock = Rc::new(FixedClock::new(100));
    let backend = backend.with_clock(Rc::clone(&clock) as Rc<dyn Clock>);

    let first = backend.health_stats().expect("first Some");
    assert_eq!(first.node_count, 0);

    // TTL 内关闭 store：命中缓存（零 DB）仍返回旧成功值。
    close_store(&store);
    clock.advance(4);
    assert_eq!(
        backend.health_stats(),
        Some(first),
        "TTL 内命中缓存（不触碰已关闭 store）"
    );

    // 过期 → 重算失败：None（不返回旧缓存）。
    clock.advance(1);
    assert_eq!(backend.health_stats(), None, "失败必须返回 None");
    // 失败不写缓存：再次调用仍走重算路径 → 仍 None（若误缓存旧值会返回 Some）。
    assert_eq!(backend.health_stats(), None, "失败不缓存，下次仍重试");
    cleanup(&dir);
}

/// T3（f）：handler 层 `timestamp`/`dream_*` 实时，而 `node_count` 在 TTL 内可陈旧；
/// cache 时钟过期后 `node_count` 重算。健康 21 键集由既有 golden 测试覆盖（零改动）。
#[test]
fn health_handler_realtime_fields_while_counts_cached() {
    let _g = db_guard();
    let (store, backend, dir) = open_backend("ttl_handler");
    let cache_clock = Rc::new(FixedClock::new(100));
    let backend = backend.with_clock(Rc::clone(&cache_clock) as Rc<dyn Clock>);

    let ctx_clock = Rc::new(FixedClock::new(100));
    let mut ctx = test_context(Rc::clone(&ctx_clock) as Rc<dyn Clock>);
    ctx.store = Box::new(backend);
    let cfg = HttpConfig::default();

    let r1 = handle(HttpRequest::new("GET", "/health"), &cfg, &ctx);
    assert_eq!(r1.status, 200, "{}", r1.body);
    assert!(r1.body.contains("\"timestamp\":100,"), "{}", r1.body);
    assert!(r1.body.contains("\"dream_run_count\":0,"), "{}", r1.body);
    assert!(r1.body.contains("\"node_count\":0,"), "{}", r1.body);

    // 写 1 个节点；推进 ctx 时钟与 dream 快照，但不推进 cache 时钟（TTL 内）。
    upsert(&store, NodeLabel::EpisodeNode, "e1", props(&[]));
    ctx_clock.advance(3);
    ctx.dream.complete(103.0);

    let r2 = handle(HttpRequest::new("GET", "/health"), &cfg, &ctx);
    assert_eq!(r2.status, 200, "{}", r2.body);
    assert!(r2.body.contains("\"timestamp\":103,"), "{}", r2.body);
    assert!(r2.body.contains("\"dream_run_count\":1,"), "{}", r2.body);
    assert!(
        r2.body.contains("\"node_count\":0,"),
        "TTL 内 node_count 可陈旧：{}",
        r2.body
    );

    // cache 时钟过期（差 5）→ node_count 重算；realtime 字段继续实时。
    cache_clock.advance(5);
    let r3 = handle(HttpRequest::new("GET", "/health"), &cfg, &ctx);
    assert_eq!(r3.status, 200, "{}", r3.body);
    assert!(r3.body.contains("\"node_count\":1,"), "{}", r3.body);
    assert!(r3.body.contains("\"timestamp\":103,"), "{}", r3.body);
    close_store(&store);
    cleanup(&dir);
}

// ── node_exists + VisualNode / CommunityNode / SessionNode 读侧 ─────────────

#[test]
fn node_exists_checks_episode_node() {
    let _g = db_guard();
    let (store, backend, dir) = open_backend("exists");
    assert!(!backend.node_exists("ep1"));
    upsert(&store, NodeLabel::EpisodeNode, "ep1", props(&[]));
    assert!(backend.node_exists("ep1"));
    assert!(!backend.node_exists("other"));
    close_store(&store);
    cleanup(&dir);
}

#[test]
fn visual_nodes_list_and_get_map_props() {
    let _g = db_guard();
    let (store, backend, dir) = open_backend("visual");
    upsert(
        &store,
        NodeLabel::VisualNode,
        "v1",
        props(&[
            ("id", PropValue::Str("v1".to_string())),
            ("caption", PropValue::Str("a cat".to_string())),
            ("image_path", PropValue::Str("/img/v1.png".to_string())),
            ("source", PropValue::Str("user".to_string())),
            ("created_at", PropValue::Float(42.0)),
        ]),
    );
    upsert(
        &store,
        NodeLabel::VisualNode,
        "v2",
        props(&[("caption", PropValue::Str("a dog".to_string()))]),
    );
    upsert(&store, NodeLabel::EpisodeNode, "e1", props(&[]));

    let list = backend.get_visual_nodes(10).expect("supported");
    assert_eq!(list.len(), 2, "只枚举 VisualNode");
    let v1 = list.iter().find(|v| v.id == "v1").expect("v1 present");
    assert_eq!(v1.caption, "a cat");
    assert_eq!(v1.image_path, "/img/v1.png");
    assert_eq!(v1.source, "user");
    assert_eq!(v1.created_at, 42.0);
    let v2 = list.iter().find(|v| v.id == "v2").expect("v2 present");
    assert_eq!(v2.caption, "a dog");
    assert_eq!(v2.image_path, "");
    assert_eq!(v2.created_at, 0.0);

    assert_eq!(backend.get_visual_nodes(1).expect("supported").len(), 1);

    let got = backend
        .get_visual_node("v1")
        .expect("supported")
        .expect("found");
    assert_eq!(got.id, "v1");
    assert_eq!(got.caption, "a cat");
    assert_eq!(backend.get_visual_node("missing"), Some(None));
    close_store(&store);
    cleanup(&dir);
}

#[test]
fn community_nodes_listed_with_keywords() {
    let _g = db_guard();
    let (store, backend, dir) = open_backend("community");
    upsert(
        &store,
        NodeLabel::CommunityNode,
        "c1",
        props(&[
            ("id", PropValue::Str("c1".to_string())),
            ("name", PropValue::Str("dream_1".to_string())),
            ("summary", PropValue::Str("about cats".to_string())),
            ("keywords", PropValue::Str("[\"cat\",\"pet\"]".to_string())),
        ]),
    );
    upsert(
        &store,
        NodeLabel::CommunityNode,
        "c2",
        props(&[("name", PropValue::Str("dream_2".to_string()))]),
    );
    let list = backend.get_community_nodes().expect("supported");
    assert_eq!(list.len(), 2);
    let c1 = list.iter().find(|c| c.id == "c1").expect("c1");
    assert_eq!(c1.name, "dream_1");
    assert_eq!(c1.summary, "about cats");
    assert_eq!(c1.keywords, vec!["cat".to_string(), "pet".to_string()]);
    let c2 = list.iter().find(|c| c.id == "c2").expect("c2");
    assert!(c2.keywords.is_empty(), "无 keywords → 空 Vec");
    close_store(&store);
    cleanup(&dir);
}

#[test]
fn session_memories_follow_session_member_edges() {
    let _g = db_guard();
    let (store, backend, dir) = open_backend("session");
    upsert(&store, NodeLabel::SessionNode, "sess1", props(&[]));
    upsert(
        &store,
        NodeLabel::EpisodeNode,
        "e1",
        props(&[
            ("content", PropValue::Str("first".to_string())),
            ("source", PropValue::Str("user".to_string())),
            ("created_at", PropValue::Float(10.0)),
        ]),
    );
    upsert(
        &store,
        NodeLabel::EpisodeNode,
        "e2",
        props(&[("content", PropValue::Str("second".to_string()))]),
    );
    {
        let mut s = store.borrow_mut();
        for ep in ["e1", "e2"] {
            s.execute(&Query::UpsertEdge {
                from: NodeRef {
                    label: NodeLabel::SessionNode,
                    key: "sess1".to_string(),
                },
                to: NodeRef {
                    label: NodeLabel::EpisodeNode,
                    key: ep.to_string(),
                },
                label: EdgeLabel::SessionMember,
                props: Props::new(),
            })
            .expect("UpsertEdge");
        }
    }

    let rows = backend
        .get_session_memories("sess1", 10)
        .expect("supported");
    let mut ids: Vec<String> = rows.iter().map(|m| m.id.clone()).collect();
    ids.sort();
    assert_eq!(ids, vec!["e1", "e2"]);
    let e1 = rows.iter().find(|m| m.id == "e1").expect("e1");
    assert_eq!(e1.content, "first");
    assert_eq!(e1.source, "user");
    assert_eq!(e1.created_at, 10.0);
    let e2 = rows.iter().find(|m| m.id == "e2").expect("e2");
    assert_eq!(e2.source, "", "缺省 source = 空串");
    assert_eq!(e2.created_at, 0.0);

    assert_eq!(
        backend
            .get_session_memories("sess1", 1)
            .expect("supported")
            .len(),
        1,
        "limit 截断"
    );
    assert!(
        backend
            .get_session_memories("no-such-session", 10)
            .expect("supported")
            .is_empty(),
        "无会话 → 200 空"
    );
    close_store(&store);
    cleanup(&dir);
}

#[test]
fn entity_relations_and_neighbors_reuse_store_reads() {
    let _g = db_guard();
    let (store, backend, dir) = open_backend("relations");
    upsert(&store, NodeLabel::EntityNode, "a", props(&[]));
    upsert(&store, NodeLabel::EntityNode, "b", props(&[]));
    store
        .borrow_mut()
        .execute(&Query::UpsertEdge {
            from: NodeRef {
                label: NodeLabel::EntityNode,
                key: "a".to_string(),
            },
            to: NodeRef {
                label: NodeLabel::EntityNode,
                key: "b".to_string(),
            },
            label: EdgeLabel::Rel("CAUSES".to_string()),
            props: props(&[
                ("predicate", PropValue::Str("CAUSES".to_string())),
                ("confidence", PropValue::Float(0.9)),
            ]),
        })
        .expect("UpsertEdge");

    let rels = backend.get_entity_relations("a").expect("supported");
    let slot = rels
        .get("CAUSES")
        .and_then(|m| m.get("b"))
        .expect("CAUSES→b 槽位");
    assert_eq!(slot.confidence, 0.9);

    let neighbors = backend.get_rel_neighbors("a", None).expect("supported");
    assert_eq!(neighbors.len(), 1);
    assert_eq!(neighbors[0].dst_id, "b");
    assert_eq!(neighbors[0].predicate, "CAUSES");
    close_store(&store);
    cleanup(&dir);
}
