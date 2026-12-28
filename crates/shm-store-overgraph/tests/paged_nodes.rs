//! TASK-20261229-01（R8W-1）— 分页枚举 helper + T11（dense 持久化 reopen） + T3（open_locked 父目录缺失）。
//!
//! hermetic：全部落 `temp_dir()`（`common::fresh_dir` 硬拒绝生产 `data/` 路径）；不联网。

mod common;

use common::{db_guard, fresh_dir, is_production_path};
use shm_store::{NodeLabel, PropValue, Props, Query, Store};
use shm_store_overgraph::{DENSE_DIM, OverGraphStore};

fn props_with(pairs: &[(&str, PropValue)]) -> Props {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

/// `get_nodes_by_label_paged`：按 label 限页枚举（key + props），`limit=0` → 空；
/// 其它 label 不混入。
#[test]
fn node_label_paged_helper_returns_limited_rows() {
    let _g = db_guard();
    let dir = fresh_dir("paged_helper");
    assert!(!is_production_path(&dir));
    let mut store = OverGraphStore::open(&dir).expect("open tmp store");
    for i in 0..3 {
        let key = format!("vis{i}");
        store
            .execute(&Query::UpsertNode {
                label: NodeLabel::VisualNode,
                key,
                props: props_with(&[
                    ("caption", PropValue::Str(format!("cap {i}"))),
                    ("source", PropValue::Str("user".to_string())),
                ]),
                dense_vector: None,
            })
            .expect("upsert visual");
    }
    store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: "ep-other".to_string(),
            props: props_with(&[("content", PropValue::Str("x".to_string()))]),
            dense_vector: None,
        })
        .expect("upsert episode");

    let rows = store
        .get_nodes_by_label_paged(NodeLabel::VisualNode, 2)
        .expect("paged helper");
    assert_eq!(rows.len(), 2, "limit=2 必须截页（3 个 VisualNode 只取 2）");
    for (key, p) in &rows {
        assert!(key.starts_with("vis"), "只枚举 VisualNode，混入 {key}");
        assert!(
            matches!(p.get("caption"), Some(PropValue::Str(_))),
            "props 必须随行返回: {p:?}"
        );
    }

    assert!(
        store
            .get_nodes_by_label_paged(NodeLabel::VisualNode, 0)
            .expect("limit 0")
            .is_empty(),
        "limit=0 → 空（不触发 engine Some(0) 的 all 语义）"
    );
    assert!(
        store
            .get_nodes_by_label_paged(NodeLabel::CommunityNode, 10)
            .expect("empty label")
            .is_empty(),
        "无 CommunityNode → 空"
    );

    store.close().expect("close");
    let _ = std::fs::remove_dir_all(&dir);
}

/// T11：`open_dense` 建库写 dense 向量 → `close` → `open_locked`（默认 `DbOptions`）打开：
/// - `vector_search_dense` 能命中（persisted manifest 的 dense 配置被默认 DbOptions 读回）；
/// - `UpsertNode{dense_vector: Some}` 成功（写向量路径可行）或给出明确错误。
#[test]
fn t11_dense_persisted_manifest_reopen_by_open_locked() {
    let _g = db_guard();
    let dir = fresh_dir("t11_dense");
    let db_path = dir.join("shm_overgraph_db");
    assert!(!is_production_path(&db_path));

    let mut vec: Vec<f32> = vec![0.0; DENSE_DIM];
    vec[0] = 1.0;
    let key = "ep-dense-1";
    {
        let mut store = OverGraphStore::open_dense(&db_path).expect("open_dense");
        store
            .execute(&Query::UpsertNode {
                label: NodeLabel::EpisodeNode,
                key: key.to_string(),
                props: props_with(&[("content", PropValue::Str("dense".to_string()))]),
                dense_vector: Some(vec.clone()),
            })
            .expect("write dense vector");
        store.close().expect("close dense store");
    }

    let mut store = OverGraphStore::open_locked(&db_path).expect("open_locked after close");
    let hits = store
        .vector_search_dense(&vec, 5, None)
        .expect("vector_search_dense on reopened store");
    assert!(
        hits.iter().any(|(k, _)| k == key),
        "T11: persisted dense 向量在 open_locked 后应可检索到 {key}，hits={hits:?}"
    );

    // 写向量路径：成功则新向量可检索；失败给出明确错误（结论写入漂移表 D8/T11）。
    let mut vec2: Vec<f32> = vec![0.0; DENSE_DIM];
    vec2[1] = 1.0;
    let write_res = store.execute(&Query::UpsertNode {
        label: NodeLabel::EpisodeNode,
        key: "ep-dense-2".to_string(),
        props: props_with(&[("content", PropValue::Str("dense2".to_string()))]),
        dense_vector: Some(vec2.clone()),
    });
    match write_res {
        Ok(_) => {
            eprintln!("T11: open_locked -> UpsertNode{{dense_vector:Some}} = Ok (writable)");
            let hits2 = store
                .vector_search_dense(&vec2, 5, None)
                .expect("vector_search_dense after dense write");
            assert!(
                hits2.iter().any(|(k, _)| k == "ep-dense-2"),
                "T11: open_locked 后 UpsertNode{{dense_vector:Some}} 成功应可检索，hits={hits2:?}"
            );
        }
        Err(e) => {
            eprintln!("T11: open_locked -> UpsertNode{{dense_vector:Some}} = Err({e})");
            let msg = e.to_string().to_lowercase();
            assert!(
                msg.contains("dense") || msg.contains("vector"),
                "T11: dense 写入失败必须是明确错误，实际 {e}"
            );
        }
    }

    store.close().expect("close");
    let _ = std::fs::remove_dir_all(&dir);
}

/// T3（前半）：`open_locked` 不存在的父目录 → `Err`（不静默建库）。
#[test]
fn t3_open_locked_missing_parent_dir_is_error() {
    let _g = db_guard();
    let base = fresh_dir("t3_missing_parent");
    let db_path = base.join("no-such-dir").join("shm_overgraph_db");
    let err = OverGraphStore::open_locked(&db_path).err();
    assert!(
        err.is_some(),
        "open_locked 不应为不存在的父目录静默建库/建锁"
    );
    let _ = std::fs::remove_dir_all(&base);
}

/// T11 对照（D8）：`open_locked` 打开**全新**库（`DbOptions::default()`，无 dense 配置）时
/// `UpsertNode{dense_vector:Some}` 的结果（明确 Err 或 Ok）——决定「新建库需 open_dense」。
#[test]
fn t11b_open_locked_fresh_db_dense_write() {
    let _g = db_guard();
    let dir = fresh_dir("t11b_fresh");
    std::fs::create_dir_all(&dir).expect("create parent");
    let db_path = dir.join("shm_overgraph_db");
    let mut store = OverGraphStore::open_locked(&db_path).expect("open_locked fresh");
    let mut vec: Vec<f32> = vec![0.0; DENSE_DIM];
    vec[0] = 1.0;
    let res = store.execute(&Query::UpsertNode {
        label: NodeLabel::EpisodeNode,
        key: "ep".to_string(),
        props: props_with(&[("content", PropValue::Str("x".to_string()))]),
        dense_vector: Some(vec),
    });
    eprintln!(
        "T11b: open_locked(fresh) -> dense write = {:?}",
        res.as_ref().map(|_| "Ok").map_err(|e| e.to_string())
    );
    // 只记录结论（不锁死行为）：Ok 或 Err 都允许，但 Err 必须明确提到 dense/vector。
    if let Err(e) = res {
        let msg = e.to_string().to_lowercase();
        assert!(
            msg.contains("dense") || msg.contains("vector"),
            "unexpected error: {e}"
        );
    }
    let _ = store.close();
    let _ = std::fs::remove_dir_all(&dir);
}
