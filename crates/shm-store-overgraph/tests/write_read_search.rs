//! 向量写 → 读 → 搜闭环 + 维度/有限性校验（design §5 #7/#8/#13）。

mod common;

use common::{db_guard, fresh_dir, props, reopen_dense_after_drop};
use shm_store::{IndexId, NodeLabel, PropValue, Query, QueryResult, Store, StoreError};
use shm_store_overgraph::{DENSE_DIM, OverGraphStore};

/// 生成 512 维有限向量（确定性，第 i 维 = i/512）。
fn vec512(seed_offset: f32) -> Vec<f32> {
    (0..DENSE_DIM)
        .map(|i| ((i as f32) / (DENSE_DIM as f32)) + seed_offset)
        .collect()
}

/// #7 upsert 节点带向量 + flush + 重开 → `VectorSearch(k=1)` 命中该节点（key 正确、score≈1）。
#[test]
fn vector_write_flush_search_roundtrip() {
    let _g = db_guard();
    let dir = fresh_dir("vec_roundtrip");
    let v = vec512(0.0);
    {
        let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");
        let mut p = props(1);
        p.insert("name".to_string(), PropValue::Str("vecnode".to_string()));
        store
            .execute(&Query::UpsertNode {
                label: NodeLabel::EntityNode,
                key: "vecnode".to_string(),
                props: p,
                dense_vector: Some(v.clone()),
            })
            .unwrap();
        store.flush().unwrap();
        drop(store); // 不 close（flush 已落段）
    }

    let mut s2 = reopen_dense_after_drop(&dir);
    let hits = s2
        .execute(&Query::VectorSearch {
            index: IndexId("dense".to_string()),
            query: v.clone(),
            k: 1,
        })
        .unwrap();
    match hits {
        QueryResult::VectorHits(h) => {
            assert_eq!(h.len(), 1, "k=1 应返回 1 个命中");
            assert_eq!(h[0].0, "vecnode", "命中 key 应为写回的节点");
            assert!(
                (h[0].1 - 1.0).abs() < 0.05,
                "同向量余弦相似度应≈1，得 {}",
                h[0].1
            );
        }
        other => panic!("VectorSearch 期望 VectorHits，得 {other:?}"),
    }
    s2.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #8 `VectorSearch` 用 512 维之外向量 → `StoreError::Other`（含 overgraph 维度错误文本）。
#[test]
fn vector_search_wrong_dimension_is_error() {
    let _g = db_guard();
    let dir = fresh_dir("vec_dim");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");
    let wrong = vec![0.0f32; 128]; // 维度不匹配
    let err = store
        .execute(&Query::VectorSearch {
            index: IndexId("dense".to_string()),
            query: wrong,
            k: 1,
        })
        .unwrap_err();
    match err {
        StoreError::Other(msg) => {
            assert!(
                msg.to_lowercase().contains("dimension")
                    || msg.to_lowercase().contains("mismatch")
                    || msg.contains("128"),
                "错误文本应含维度信息（overgraph 原始文本透传），得：{msg}"
            );
        }
        other => panic!("期望 StoreError::Other（维度不匹配），得 {other:?}"),
    }
    store.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// #13 向量写 `dense_vector.len()!=512` 或含 `NaN`/`inf` → 显式 `Err`，不静默丢弃/截断。
#[test]
fn vector_write_invalid_is_rejected() {
    let _g = db_guard();
    let dir = fresh_dir("vec_invalid");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");

    // 维度不匹配（100 != 512）。
    let err = store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EntityNode,
            key: "bad_dim".to_string(),
            props: props(1),
            dense_vector: Some(vec![0.0f32; 100]),
        })
        .unwrap_err();
    assert!(
        matches!(err, StoreError::Other(_)),
        "维度不匹配必须显式 Err，得 {err:?}"
    );

    // 含 NaN。
    let mut nan = vec512(0.0);
    nan[0] = f32::NAN;
    let err = store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EntityNode,
            key: "bad_nan".to_string(),
            props: props(1),
            dense_vector: Some(nan),
        })
        .unwrap_err();
    assert!(
        matches!(err, StoreError::Other(_)),
        "NaN 分量必须显式 Err，得 {err:?}"
    );

    // 含 +inf。
    let mut inf = vec512(0.0);
    inf[5] = f32::INFINITY;
    let err = store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EntityNode,
            key: "bad_inf".to_string(),
            props: props(1),
            dense_vector: Some(inf),
        })
        .unwrap_err();
    assert!(
        matches!(err, StoreError::Other(_)),
        "+inf 分量必须显式 Err，得 {err:?}"
    );

    // 三个非法写均未落库（CountNodes == 0，证明未静默丢弃/截断为合法写）。
    let n = store
        .execute(&Query::CountNodes {
            label: Some(NodeLabel::EntityNode),
        })
        .unwrap();
    assert_eq!(
        n,
        QueryResult::Count(0),
        "非法向量写不得落库（未静默丢弃/截断）"
    );
    store.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
