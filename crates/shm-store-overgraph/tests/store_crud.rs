//! 节点/边/属性/标签 upsert/读/计数 + txn + 边界错误（design §5 #2-#8/#10-#12）。

mod common;

use common::{
    db_guard, edge_op, fresh_dir, get_node, is_production_path, node_op, node_ref, props,
};
use shm_store::{
    EdgeLabel, NodeLabel, PropValue, Props, Query, QueryResult, Store, StoreError, Transaction,
    TxState,
};

/// #2 UpsertNode 后 GetNode 返回同 label/key + props（round-trip）。
#[test]
fn upsert_get_roundtrip() {
    let _g = db_guard();
    let (mut store, dir) = common::fresh_store("roundtrip");
    let mut p: Props = std::collections::BTreeMap::new();
    p.insert("a".to_string(), PropValue::Int(1));
    p.insert("b".to_string(), PropValue::Str("x".to_string()));
    p.insert("c".to_string(), PropValue::Float(2.5));
    p.insert("d".to_string(), PropValue::Bool(true));
    store
        .execute(&node_op(NodeLabel::EntityNode, "k1", p.clone()))
        .unwrap();

    let (nref, got) = get_node(&mut store, NodeLabel::EntityNode, "k1").unwrap();
    assert_eq!(nref.label, NodeLabel::EntityNode);
    assert_eq!(nref.key, "k1");
    assert_eq!(got, p, "props round-trip 一致");
    store.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #3 UpsertNode 同 key 两次 → CountNodes 不增（upsert 幂等，非 insert 重复）。
#[test]
fn upsert_same_key_is_idempotent() {
    let _g = db_guard();
    let (mut store, dir) = common::fresh_store("idempotent");
    store
        .execute(&node_op(NodeLabel::EntityNode, "k1", props(1)))
        .unwrap();
    store
        .execute(&node_op(NodeLabel::EntityNode, "k1", props(2)))
        .unwrap();
    let n = store
        .execute(&Query::CountNodes {
            label: Some(NodeLabel::EntityNode),
        })
        .unwrap();
    assert_eq!(n, QueryResult::Count(1), "同 key 两次 upsert 不增计数");
    store.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #4 UpsertNode 带 Null prop → 读回该键缺失（对齐 Python 剔 None）。
#[test]
fn null_prop_is_stripped() {
    let _g = db_guard();
    let (mut store, dir) = common::fresh_store("null_strip");
    let mut p: Props = std::collections::BTreeMap::new();
    p.insert("keep".to_string(), PropValue::Int(1));
    p.insert("drop".to_string(), PropValue::Null);
    store
        .execute(&node_op(NodeLabel::EntityNode, "k1", p))
        .unwrap();

    let (_, got) = get_node(&mut store, NodeLabel::EntityNode, "k1").unwrap();
    assert!(got.contains_key("keep"), "非 Null 键保留");
    assert!(!got.contains_key("drop"), "Null prop 必须被剔除（不落库）");
    store.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #5 UpsertEdge 后 GetEdges 返回该边（from/to/label 正确）。
#[test]
fn edge_roundtrip() {
    let _g = db_guard();
    let (mut store, dir) = common::fresh_store("edge_roundtrip");
    store
        .execute(&node_op(NodeLabel::EntityNode, "a", props(1)))
        .unwrap();
    store
        .execute(&node_op(NodeLabel::EntityNode, "b", props(2)))
        .unwrap();
    store
        .execute(&edge_op(
            node_ref(NodeLabel::EntityNode, "a"),
            node_ref(NodeLabel::EntityNode, "b"),
            EdgeLabel::Mentions,
            props(3),
        ))
        .unwrap();

    let edges = store
        .execute(&Query::GetEdges {
            node: node_ref(NodeLabel::EntityNode, "a"),
            label: Some(EdgeLabel::Mentions),
        })
        .unwrap();
    match edges {
        QueryResult::Edges(e) => {
            assert_eq!(e.len(), 1, "应返回 1 条边");
            assert_eq!(e[0].from.key, "a");
            assert_eq!(e[0].to.key, "b");
            assert_eq!(e[0].label, EdgeLabel::Mentions);
            assert_eq!(e[0].props.get("v"), Some(&PropValue::Int(3)));
        }
        other => panic!("GetEdges 期望 Edges，得 {other:?}"),
    }
    store.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #6 UpsertEdge 端点缺失 → StoreError::NotFound。
#[test]
fn edge_missing_endpoint_is_not_found() {
    let _g = db_guard();
    let (mut store, dir) = common::fresh_store("edge_missing");
    store
        .execute(&node_op(NodeLabel::EntityNode, "a", props(1)))
        .unwrap();
    let err = store
        .execute(&edge_op(
            node_ref(NodeLabel::EntityNode, "a"),
            node_ref(NodeLabel::EntityNode, "missing"),
            EdgeLabel::Mentions,
            props(0),
        ))
        .unwrap_err();
    assert!(
        matches!(err, StoreError::NotFound(_)),
        "端点缺失必须 NotFound，得 {err:?}"
    );
    store.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #7 GetNode 未知 key → Empty（非 panic / 非 NotFound）。
#[test]
fn get_unknown_key_is_empty() {
    let _g = db_guard();
    let (mut store, dir) = common::fresh_store("get_unknown");
    let res = store
        .execute(&Query::GetNode {
            label: NodeLabel::EntityNode,
            key: "nope".to_string(),
        })
        .unwrap();
    assert_eq!(res, QueryResult::Empty, "未知 key → Empty");
    store.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #8 CountNodes{Some(label)} == 该 label 实际 upsert 数。
#[test]
fn per_label_count_is_exact() {
    let _g = db_guard();
    let (mut store, dir) = common::fresh_store("per_label_count");
    for i in 0..3 {
        store
            .execute(&node_op(NodeLabel::EntityNode, &format!("e{i}"), props(i)))
            .unwrap();
    }
    for i in 0..2 {
        store
            .execute(&node_op(NodeLabel::SessionNode, &format!("s{i}"), props(i)))
            .unwrap();
    }
    let ne = store
        .execute(&Query::CountNodes {
            label: Some(NodeLabel::EntityNode),
        })
        .unwrap();
    let ns = store
        .execute(&Query::CountNodes {
            label: Some(NodeLabel::SessionNode),
        })
        .unwrap();
    assert_eq!(ne, QueryResult::Count(3), "EntityNode 精确计数 3");
    assert_eq!(ns, QueryResult::Count(2), "SessionNode 精确计数 2");
    store.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #10 stage+commit（多 op）→ 可见；stage+rollback → 不可见（txn 原子性）。
#[test]
fn tx_atomic_commit_and_rollback() {
    let _g = db_guard();
    let (mut store, dir) = common::fresh_store("tx_atomic");
    let mut tx = store.begin_tx().unwrap();
    tx.stage(vec![
        node_op(NodeLabel::EntityNode, "a", props(1)),
        node_op(NodeLabel::EntityNode, "b", props(2)),
        edge_op(
            node_ref(NodeLabel::EntityNode, "a"),
            node_ref(NodeLabel::EntityNode, "b"),
            EdgeLabel::Mentions,
            props(0),
        ),
    ])
    .unwrap();
    tx.commit().unwrap();

    assert!(get_node(&mut store, NodeLabel::EntityNode, "a").is_some());
    assert!(get_node(&mut store, NodeLabel::EntityNode, "b").is_some());
    match store
        .execute(&Query::GetEdges {
            node: node_ref(NodeLabel::EntityNode, "a"),
            label: None,
        })
        .unwrap()
    {
        QueryResult::Edges(e) => assert_eq!(e.len(), 1, "commit 后边可见"),
        other => panic!("期望 Edges，得 {other:?}"),
    }

    let mut tx2 = store.begin_tx().unwrap();
    tx2.stage(vec![node_op(NodeLabel::EntityNode, "c", props(3))])
        .unwrap();
    tx2.rollback().unwrap();
    assert!(
        get_node(&mut store, NodeLabel::EntityNode, "c").is_none(),
        "rollback 后不可见"
    );
    store.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #11 事务状态机：stage 只在 Staging 态累加；commit/rollback 消费 handle 后不可再 stage
/// （`AlreadyFinished` 守卫见 `src/tx.rs` 单元测试——`commit(self)` 按值消费，
///  对同一 handle 二次 stage 在类型层面即不可能，与既有 `InMemoryTx` 同构）。
#[test]
fn tx_state_machine() {
    let _g = db_guard();
    let (mut store, dir) = common::fresh_store("tx_state");
    let mut tx = store.begin_tx().unwrap();
    assert_eq!(tx.state(), TxState::Staging);
    tx.stage(vec![node_op(NodeLabel::EntityNode, "a", props(1))])
        .unwrap();
    assert_eq!(tx.staged_len(), 1);
    tx.commit().unwrap();

    let mut tx2 = store.begin_tx().unwrap();
    tx2.stage(vec![node_op(NodeLabel::EntityNode, "b", props(2))])
        .unwrap();
    tx2.rollback().unwrap();
    assert!(
        get_node(&mut store, NodeLabel::EntityNode, "b").is_none(),
        "rollback 丢弃 staged"
    );
    store.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #12 未知 label → StoreError::UnknownLabel 不静默丢（读侧映射 helper）。
#[test]
fn unknown_label_is_rejected() {
    // edge_label/node_label 即 GetEdges 读侧映射（`NeighborEntry.label`/`NodeView.labels`）。
    assert_eq!(
        shm_store_overgraph::error::edge_label("MENTIONS").unwrap(),
        EdgeLabel::Mentions
    );
    assert_eq!(
        shm_store_overgraph::error::edge_label("REL_x").unwrap(),
        EdgeLabel::Rel("x".to_string())
    );
    assert_eq!(
        shm_store_overgraph::error::edge_label("BOGUS"),
        Err(StoreError::UnknownLabel("BOGUS".to_string()))
    );
    assert_eq!(
        shm_store_overgraph::error::node_label("EntityNode").unwrap(),
        NodeLabel::EntityNode
    );
    assert_eq!(
        shm_store_overgraph::error::node_label("BOGUS"),
        Err(StoreError::UnknownLabel("BOGUS".to_string()))
    );
}

/// 硬要求 #1：生产 `data/shm_overgraph_db` 路径硬拒绝（带测试）。
#[test]
fn production_path_is_hard_rejected() {
    assert!(is_production_path(std::path::Path::new(
        "/x/data/shm_overgraph_db/y"
    )));
    assert!(is_production_path(std::path::Path::new(
        "/a/b/data/shm_overgraph_db"
    )));
    assert!(!is_production_path(&fresh_dir("not_prod")));
    assert!(!is_production_path(std::env::temp_dir().as_path()));
}
