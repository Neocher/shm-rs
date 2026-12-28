//! SingleWriter 接线：`WriterQueue` → `OverGraphStore` 写闭环（design §5 #5/#6/#14）。

mod common;

use std::time::Duration;

use common::{db_guard, fresh_dir, get_node, node_op, props};
use shm_store::{NodeLabel, Priority, QueryResult, QueueError, Store, WriteOp};
use shm_store_overgraph::StoreWriter;

fn write_op(key: &str) -> WriteOp {
    WriteOp {
        query: node_op(NodeLabel::EntityNode, key, props(0)),
    }
}

/// #5 `WriterQueue` submit 满 → `QueueError::Full`（不静默丢）。
#[test]
fn submit_full_returns_full() {
    let _g = db_guard();
    let dir = fresh_dir("sw_full");
    let store = shm_store_overgraph::OverGraphStore::open(&dir).expect("open");
    let w = StoreWriter::new(2, 1, Duration::from_millis(100), store);
    w.submit(write_op("a"), Priority::High).unwrap();
    w.submit(write_op("b"), Priority::High).unwrap();
    assert_eq!(w.size(), 2);
    let err = w.submit(write_op("c"), Priority::High).unwrap_err();
    assert_eq!(err, QueueError::Full, "满队列入队必须返回 Full");
    assert_eq!(w.size(), 2, "满时未吞掉新 op");

    let mut store = w.into_store();
    store.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #6 `drain_and_apply` 后 `GetNode`/`CountNodes` 可见（写闭环）。
#[test]
fn drain_and_apply_makes_writes_visible() {
    let _g = db_guard();
    let dir = fresh_dir("sw_apply");
    let store = shm_store_overgraph::OverGraphStore::open(&dir).expect("open");
    let mut w = StoreWriter::new(4, 2, Duration::from_millis(100), store);
    w.submit(write_op("a"), Priority::High).unwrap();
    w.submit(write_op("b"), Priority::Low).unwrap();
    assert_eq!(w.size(), 2);

    let n = w.drain_and_apply().unwrap();
    assert_eq!(n, 2, "drain 应取出并执行 2 条");
    assert_eq!(w.size(), 0, "drain 后队列空");

    let mut store = w.into_store();
    assert!(get_node(&mut store, NodeLabel::EntityNode, "a").is_some());
    assert!(get_node(&mut store, NodeLabel::EntityNode, "b").is_some());
    let cnt = store
        .execute(&shm_store::Query::CountNodes {
            label: Some(NodeLabel::EntityNode),
        })
        .unwrap();
    assert_eq!(cnt, QueryResult::Count(2), "写闭环后计数 2");
    store.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #14 `shutdown` 后 `enqueue` → `QueueError::Closed`；`shutdown(true)` 保留残留、drain 后队列空。
#[test]
fn shutdown_then_enqueue_is_closed_and_drainable() {
    let _g = db_guard();
    let dir = fresh_dir("sw_shutdown");
    let store = shm_store_overgraph::OverGraphStore::open(&dir).expect("open");
    let mut w = StoreWriter::new(4, 2, Duration::from_millis(100), store);
    w.submit(write_op("a"), Priority::High).unwrap();
    w.shutdown(true); // 保留残留

    let err = w.submit(write_op("b"), Priority::High).unwrap_err();
    assert_eq!(err, QueueError::Closed, "关闭后入队必须返回 Closed");
    assert_eq!(w.size(), 1, "shutdown(true) 保留残留 1 条");

    let n = w.drain_and_apply().unwrap();
    assert_eq!(n, 1, "关闭后仍可 drain 残留");
    assert_eq!(w.size(), 0, "drain 后队列空");

    let mut store = w.into_store();
    assert!(get_node(&mut store, NodeLabel::EntityNode, "a").is_some());
    store.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
