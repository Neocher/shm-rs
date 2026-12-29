//! TASK-20261229-09（R9-2）— `map_hits_batched` / `get_nodes_batch` / `read_counts` 断言（M1–M5）。
//!
//! hermetic：只在 tmp 目录 `open_dense`（`fresh_dir` 硬拒绝生产 `data/shm_overgraph_db`）；
//! 不联网、不起 socket；DB 打开/关闭用全局 `db_guard()` 串行化（overgraph 参与者池）。

mod common;

use common::{db_guard, fresh_dir};
use overgraph::VectorHit;
use shm_store::{NodeLabel, PropValue, Props, Query, Store};
use shm_store_overgraph::{DENSE_DIM, OverGraphStore};

/// 写入一个带 512 维向量的 EpisodeNode（props: id/content）。
fn upsert_node(store: &mut OverGraphStore, key: &str, content: &str, vec: Vec<f32>) {
    let mut p = Props::new();
    p.insert("id".to_string(), PropValue::Str(key.to_string()));
    p.insert("content".to_string(), PropValue::Str(content.to_string()));
    store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: key.to_string(),
            props: p,
            dense_vector: Some(vec),
        })
        .expect("UpsertNode");
}

/// M1：N=120 带向量语料 `vector_search_dense(k=100)` 返回 100 hits；
/// 每项 `(key, score)` 必须对齐（score == 该 key 节点的独立余弦 oracle），分数单调不增。
/// 抓到：`get_nodes` 结果与 ids 未对齐 / zip 错位（key 会配到别的节点的 score）。
#[test]
fn m1_vector_search_dense_batch_maps_keys_in_hit_order() {
    let _g = db_guard();
    let dir = fresh_dir("mh1");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");

    // 节点 i（1..=120）：v_i = i*e0 + e_i；查询 q = e0 → cosine = i / sqrt(i^2+1)，两两不同。
    for i in 1usize..=120 {
        let mut v = vec![0.0f32; DENSE_DIM];
        v[0] = i as f32;
        v[i] = 1.0;
        upsert_node(&mut store, &format!("n{i}"), &format!("c{i}"), v);
    }
    store.flush().expect("flush");

    let mut q = vec![0.0f32; DENSE_DIM];
    q[0] = 1.0;
    let hits = store
        .vector_search_dense(&q, 100, None)
        .expect("vector_search_dense");
    assert_eq!(
        hits.len(),
        100,
        "k=100 应返回 100 个命中，得 {}",
        hits.len()
    );

    for w in hits.windows(2) {
        assert!(w[0].1 >= w[1].1, "分数应单调不增：{} < {}", w[0].1, w[1].1);
    }
    for (key, score) in &hits {
        let idx: usize = key
            .strip_prefix('n')
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| panic!("未知 key: {key}"));
        assert!((1..=120).contains(&idx), "key 越界: {key}");
        let expected = idx as f32 / ((idx * idx) as f32 + 1.0).sqrt();
        assert!(
            (score - expected).abs() < 1e-4,
            "key/score 错位：key={key} score={score} expected={expected}"
        );
    }
    assert_eq!(
        store.read_counts(),
        1,
        "vector_search_dense 应只发 1 次批量读（非每 hit 一次）"
    );

    let _ = store.close();
    let _ = std::fs::remove_dir_all(&dir);
}

/// M2：命中不存在节点 → key == `str(node_id)`，分数保真（Python
/// `keys.get(node_id, str(node_id))` 兜底）。
#[test]
fn m2_missing_node_falls_back_to_node_id_string() {
    let _g = db_guard();
    let dir = fresh_dir("mh2");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");
    upsert_node(&mut store, "real", "x", vec![0.0f32; DENSE_DIM]);
    store.flush().expect("flush");

    let out = store
        .map_hits(vec![VectorHit {
            node_id: 999_999_999,
            score: 0.5,
        }])
        .expect("map_hits 不因缺失节点失败");
    assert_eq!(out, vec![("999999999".to_string(), 0.5)]);

    let _ = store.close();
    let _ = std::fs::remove_dir_all(&dir);
}

/// M3：`read_counts()` 计批量读调用次数：`vector_search_dense` 后 == 1，
/// 再接 `get_nodes_batch` 后 == 2（不是逐 hit 计数）。
#[test]
fn m3_read_counts_tracks_batch_calls() {
    let _g = db_guard();
    let dir = fresh_dir("mh3");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");
    for i in 0..3usize {
        let mut v = vec![0.0f32; DENSE_DIM];
        v[0] = 1.0;
        v[i + 1] = 0.01 * (i + 1) as f32;
        upsert_node(&mut store, &format!("n{i}"), "c", v);
    }
    store.flush().expect("flush");
    assert_eq!(store.read_counts(), 0, "初始计数为 0");

    let mut q = vec![0.0f32; DENSE_DIM];
    q[0] = 1.0;
    let hits = store.vector_search_dense(&q, 3, None).expect("search");
    assert_eq!(hits.len(), 3);
    assert_eq!(
        store.read_counts(),
        1,
        "vector_search_dense 一次批量读应只 +1（非每 hit +1）"
    );

    let keys: Vec<String> = (0..20).map(|i| format!("x{i}")).collect();
    let _ = store
        .get_nodes_batch(NodeLabel::EpisodeNode, &keys)
        .expect("get_nodes_batch");
    assert_eq!(store.read_counts(), 2, "再接 get_nodes_batch 后应为 2");

    let _ = store.close();
    let _ = std::fs::remove_dir_all(&dir);
}

/// M4：空 hits / 空 keys 直接短路：`Ok(vec![])`，不调引擎、不计数。
#[test]
fn m4_empty_inputs_short_circuit() {
    let _g = db_guard();
    let dir = fresh_dir("mh4");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");

    assert!(
        store.map_hits(Vec::new()).expect("empty hits").is_empty(),
        "空 hits → Ok(vec![])"
    );
    assert!(
        store
            .get_nodes_batch(NodeLabel::EpisodeNode, &[])
            .expect("empty keys")
            .is_empty(),
        "空 keys → Ok(vec![])"
    );
    assert_eq!(store.read_counts(), 0, "空输入短路不得计数（不得调引擎）");

    let _ = store.close();
    let _ = std::fs::remove_dir_all(&dir);
}

/// M5：`get_nodes_batch` 按入参 keys 位置对齐：缺失 key → `None`，命中 → `(key, Props)`。
/// 抓到：`get_nodes_by_keys` 顺序/缺省语义理解错误（错位或丢项）。
#[test]
fn m5_get_nodes_batch_aligns_positions_and_missing() {
    let _g = db_guard();
    let dir = fresh_dir("mh5");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");
    upsert_node(&mut store, "a", "ca", vec![0.0f32; DENSE_DIM]);
    upsert_node(&mut store, "b", "cb", vec![0.0f32; DENSE_DIM]);
    store.flush().expect("flush");

    let keys = vec!["a".to_string(), "missing".to_string(), "b".to_string()];
    let got = store
        .get_nodes_batch(NodeLabel::EpisodeNode, &keys)
        .expect("get_nodes_batch");
    assert_eq!(got.len(), 3, "返回长度必须与 keys 一致（不静默截断）");

    let (k0, p0) = got[0].as_ref().expect("a 命中");
    assert_eq!(k0, "a");
    assert_eq!(p0.get("content"), Some(&PropValue::Str("ca".to_string())));
    assert!(got[1].is_none(), "缺失 key 必须是 None（位置 1）");
    let (k2, p2) = got[2].as_ref().expect("b 命中");
    assert_eq!(k2, "b");
    assert_eq!(p2.get("content"), Some(&PropValue::Str("cb".to_string())));
    assert_eq!(store.read_counts(), 1, "get_nodes_batch 应计 1 次批量读");

    let _ = store.close();
    let _ = std::fs::remove_dir_all(&dir);
}
