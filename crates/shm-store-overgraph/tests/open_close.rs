//! open/close 语义：open/drop pristine + close flush + 重启持久（design §5 #1/#9）。

mod common;

use common::{db_guard, fingerprint, fresh_dir, get_node, node_op, props, reopen_after_drop};
use shm_store::{NodeLabel, Store};
use shm_store_overgraph::OverGraphStore;

/// #1 open 空 DB → stats.node_count == 0；drop（不 close）后副本仍可再次 open（pristine）。
#[test]
fn open_empty_drop_reopen_pristine() {
    let _g = db_guard();
    let dir = fresh_dir("open_empty");

    // ① open 空 DB → node_count == 0；close 建稳定基线（同步 finalize manifest）。
    let mut store = OverGraphStore::open(&dir).expect("open 空 DB");
    assert_eq!(store.stats().expect("stats").node_count, 0);
    store.close().expect("close 建基线");
    let fp_base = fingerprint(&dir);

    // ② open + 读 + drop（不 close）→ 副本 pristine（内容 + segment 段数不变）。
    let store2 = OverGraphStore::open(&dir).expect("reopen");
    assert_eq!(store2.stats().expect("stats").node_count, 0);
    drop(store2);
    // drop 是异步 best_effort_shutdown：轮询重开确认「drop 后仍可再次 open」并让 finalize 完成。
    let mut store3 = reopen_after_drop(&dir);
    assert_eq!(store3.stats().expect("stats").node_count, 0);
    store3.close().expect("close");

    let fp_after = fingerprint(&dir);
    assert_eq!(
        fp_base, fp_after,
        "open + 读 + drop 不得改写副本（内容哈希 + segment 段数，非 mtime）"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// #9 close() 后 reopen → 数据仍在（重启持久）。
#[test]
fn close_reopen_persists() {
    let _g = db_guard();
    let dir = fresh_dir("close_reopen");
    let mut store = OverGraphStore::open(&dir).expect("open");
    store
        .execute(&node_op(NodeLabel::EntityNode, "k1", props(7)))
        .expect("upsert");
    store.close().expect("close flush 落盘");

    let mut store2 = OverGraphStore::open(&dir).expect("reopen");
    let (nref, p) =
        get_node(&mut store2, NodeLabel::EntityNode, "k1").expect("close+reopen 后 GetNode 应命中");
    assert_eq!(nref.key, "k1");
    assert_eq!(
        p.get("v"),
        Some(&shm_store::PropValue::Int(7)),
        "close 后 reopen 数据仍在（重启持久）"
    );
    store2.close().expect("close");
    let _ = std::fs::remove_dir_all(&dir);
}
