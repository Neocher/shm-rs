//! flush/sync 持久语义 + pristine 回归（design §5 #1-#4）。
//!
//! - flush：强制 memtable → 新 segment（段数 +1），drop（不 close）后重开持久。
//! - sync：fsync 不新建段，drop 后重开持久。
//! - close：回归（R1-01）。
//! - pristine：open+读+drop 不改内容指纹/段数（与 flush 测试用不同 tmp dir）。

mod common;

use std::path::Path;

use common::{db_guard, fingerprint, fresh_dir, get_node, node_op, props, reopen_after_drop};
use shm_store::{NodeLabel, Query, Store};
use shm_store_overgraph::OverGraphStore;

/// 段数（`load_manifest_readonly` 的 `segments.len()`；manifest 未写入时计 0）。
fn segment_count(dir: &Path) -> usize {
    match overgraph::manifest::load_manifest_readonly(dir) {
        Ok(Some(m)) => m.segments.len(),
        _ => 0,
    }
}

/// #1 写 + `flush()` + drop（不 close）→ 重开 `GetNode` 命中，段数比 flush 前 +1。
#[test]
fn flush_persists_and_adds_segment() {
    let _g = db_guard();
    let dir = fresh_dir("flush_persist");
    let mut store = OverGraphStore::open(&dir).expect("open");
    let before = segment_count(&dir);
    store
        .execute(&node_op(NodeLabel::EntityNode, "k1", props(1)))
        .unwrap();
    // flush 非空 memtable → 返回新段（Some）。
    let seg = store.flush().unwrap();
    assert!(seg.is_some(), "flush 非空 memtable 应返回新段（Some）");
    let after = segment_count(&dir);
    assert_eq!(after, before + 1, "flush 后段数应 +1");

    drop(store); // 不 close（验证 flush 已落段，非依赖 close flush）
    let mut s2 = reopen_after_drop(&dir);
    assert!(
        get_node(&mut s2, NodeLabel::EntityNode, "k1").is_some(),
        "flush + drop（不 close）后重开命中"
    );
    s2.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #2 写 + `sync()` + drop → 重开命中（sync 落 WAL/段，不新建段）。
#[test]
fn sync_persists_without_new_segment() {
    let _g = db_guard();
    let dir = fresh_dir("sync_persist");
    let mut store = OverGraphStore::open(&dir).expect("open");
    let before = segment_count(&dir);
    store
        .execute(&node_op(NodeLabel::EntityNode, "k1", props(1)))
        .unwrap();
    store.sync().unwrap();
    let after = segment_count(&dir);
    // sync 不新建段（段数不变；数据仍在 WAL，drop 后重开由 WAL 回放持久）。
    assert_eq!(after, before, "sync 不应新建 segment");

    drop(store);
    let mut s2 = reopen_after_drop(&dir);
    assert!(
        get_node(&mut s2, NodeLabel::EntityNode, "k1").is_some(),
        "sync + drop 后重开命中（WAL 回放）"
    );
    s2.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #3 写 + `close()` + 重开命中（R1-01 回归）。
#[test]
fn close_persists_and_reopens() {
    let _g = db_guard();
    let dir = fresh_dir("close_persist");
    let mut store = OverGraphStore::open(&dir).expect("open");
    store
        .execute(&node_op(NodeLabel::EntityNode, "k1", props(1)))
        .unwrap();
    store.close().unwrap();

    let mut s2 = OverGraphStore::open(&dir).expect("reopen");
    assert!(
        get_node(&mut s2, NodeLabel::EntityNode, "k1").is_some(),
        "close 后重开命中"
    );
    s2.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #4 open+读+drop → 内容指纹（哈希+段数）不变（pristine 回归，不写不 flush）。
#[test]
fn open_read_drop_is_pristine() {
    let _g = db_guard();
    let dir = fresh_dir("pristine");
    {
        let mut store = OverGraphStore::open(&dir).expect("open");
        store
            .execute(&node_op(NodeLabel::EntityNode, "k1", props(1)))
            .unwrap();
        // 先 close 一次建立稳定基线（首开 drop 异步 finalize 会写 manifest.prev，见 R1-01）。
        store.close().unwrap();
    }
    let base = fingerprint(&dir);

    let mut store = OverGraphStore::open(&dir).expect("reopen");
    // 只读：GetNode / CountNodes。
    let _ = store
        .execute(&Query::GetNode {
            label: NodeLabel::EntityNode,
            key: "k1".to_string(),
        })
        .unwrap();
    let _ = store
        .execute(&Query::CountNodes {
            label: Some(NodeLabel::EntityNode),
        })
        .unwrap();
    drop(store); // 不 close、不 flush、不写

    let after = fingerprint(&dir);
    assert_eq!(
        base, after,
        "open+读+drop 不得改写内容指纹/段数（pristine）"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
