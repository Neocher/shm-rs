//! R8W-3（孔明裁定 A）— `impl Clone for OverGraphStore` 共享句柄语义。
//!
//! 断言：
//! 1. clone 后两个句柄都能读同一节点；
//! 2. clone 写入后原句柄可见（共享同一 `DatabaseEngine` 引擎句柄）；
//! 3. drop clone 不影响原句柄（原实例仍可读写；`close` 只由原实例调用）。

mod common;

use common::{db_guard, fresh_store};
use shm_store::{NodeLabel, PropValue, Props, Query, QueryResult, Store};

fn upsert(node_label: NodeLabel, key: &str, content: &str) -> Query {
    let mut props = Props::new();
    props.insert("id".to_string(), PropValue::Str(key.to_string()));
    props.insert("content".to_string(), PropValue::Str(content.to_string()));
    Query::UpsertNode {
        label: node_label,
        key: key.to_string(),
        props,
        dense_vector: None,
    }
}

fn read_content(store: &mut shm_store_overgraph::OverGraphStore, key: &str) -> Option<String> {
    match store.execute(&Query::GetNode {
        label: NodeLabel::EpisodeNode,
        key: key.to_string(),
    }) {
        Ok(QueryResult::Nodes(rows)) => {
            rows.into_iter()
                .next()
                .and_then(|(_, p)| match p.get("content") {
                    Some(PropValue::Str(s)) => Some(s.clone()),
                    _ => None,
                })
        }
        _ => None,
    }
}

#[test]
fn clone_shares_engine_read_write_and_drop_is_safe() {
    let _guard = db_guard();
    let (mut original, dir) = fresh_store("clone_handle");

    // 原句柄写节点。
    original
        .execute(&upsert(NodeLabel::EpisodeNode, "ep-1", "hello"))
        .expect("original upsert");
    original.flush().expect("flush");

    // 1) clone 后两个句柄都能读同一节点。
    let mut clone = original.clone();
    assert_eq!(
        read_content(&mut original, "ep-1").as_deref(),
        Some("hello")
    );
    assert_eq!(read_content(&mut clone, "ep-1").as_deref(), Some("hello"));

    // 2) clone 写入后原句柄可见（共享同一引擎句柄）。
    clone
        .execute(&upsert(NodeLabel::EpisodeNode, "ep-2", "from-clone"))
        .expect("clone upsert");
    assert_eq!(
        read_content(&mut original, "ep-2").as_deref(),
        Some("from-clone"),
        "clone 写入必须对原句柄可见（证明共享 DatabaseEngine 句柄）"
    );

    // 3) drop clone 不影响原句柄。
    drop(clone);
    original
        .execute(&upsert(NodeLabel::EpisodeNode, "ep-3", "after-drop"))
        .expect("original upsert after clone drop");
    assert_eq!(
        read_content(&mut original, "ep-3").as_deref(),
        Some("after-drop")
    );
    assert_eq!(
        read_content(&mut original, "ep-2").as_deref(),
        Some("from-clone")
    );

    // 清理：close 只由原实例调用。
    let _ = original.close();
    let _ = std::fs::remove_dir_all(&dir);
}
