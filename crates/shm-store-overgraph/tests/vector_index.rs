//! `OverGraphVectorIndex` 测试：design §5 的 12 条断言 + 生产路径硬拒（孔明硬要求②）。
//!
//! hermetic：只在 tmp 目录 `open_dense`，`is_production_path` 硬拒；R0-01 `target/fixtures`
//! 缺失则 skip（本文件不依赖 R0-01 fixture）。每条断言标注「抓到什么 bug」。

mod common;

use std::path::Path;
use std::time::{Duration, Instant};

use common::{db_guard, fresh_dir, is_production_path};
use shm_store::{IndexError, NodeLabel, PropValue, Query, Store, StoreError, VectorIndex};
use shm_store_overgraph::{DENSE_DIM, OverGraphStore, OverGraphVectorIndex};

/// 构造 512 维向量：仅指定下标分量非零，其余为 0。
fn vec_with(components: &[(usize, f32)]) -> Vec<f32> {
    let mut v = vec![0.0f32; DENSE_DIM];
    for &(i, x) in components {
        v[i] = x;
    }
    v
}

/// stdlib 独立余弦 oracle（不调被测实现，孔明硬要求①）。
fn cosine(a: &[f32], b: &[f32]) -> f32 {
    let (mut dot, mut na, mut nb) = (0.0f64, 0.0f64, 0.0f64);
    for (x, y) in a.iter().zip(b.iter()) {
        let (x, y) = (*x as f64, *y as f64);
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    (dot / (na.sqrt() * nb.sqrt())) as f32
}

/// `drop` 后轮询重开向量索引（overgraph `drop` 异步释放会话，立即 reopen 会 ActiveSession）。
fn reopen_index(dir: &Path) -> OverGraphVectorIndex {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match OverGraphVectorIndex::open_dense(dir) {
            Ok(i) => return i,
            Err(StoreError::Other(msg))
                if msg.contains("ActiveSession")
                    || msg.contains("Busy")
                    || msg.contains("retryable") =>
            {
                assert!(
                    Instant::now() < deadline,
                    "reopen 超时（会话未释放）：{msg}"
                );
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(e) => panic!("reopen 非重试类失败：{e:?}"),
        }
    }
}

/// #1：`insert(v)` 后 `search(v, 1)` 返回 `[(id, s≈1.0)]`（抓到：insert/search 未接线）。
#[test]
fn insert_then_search_self_similarity() {
    let _g = db_guard();
    let dir = fresh_dir("vi_self");
    let v = vec_with(&[(0, 1.0)]);
    let mut idx = OverGraphVectorIndex::open_dense(&dir).expect("open_dense");
    idx.insert("n1".to_string(), &v).expect("insert");
    let hits = idx.search(&v, 1).expect("search");
    assert_eq!(hits.len(), 1, "k=1 应返回 1 个命中，得 {hits:?}");
    assert_eq!(hits[0].0, "n1", "命中 key 应为写回 id");
    assert!(
        (hits[0].1 - 1.0).abs() < 1e-3,
        "同向量余弦应≈1.0，得 {}",
        hits[0].1
    );
    drop(idx);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #2：互异分数 N 向量，`search(q, k)` 按 cosine 降序（抓到：排序方向错）。
#[test]
fn search_orders_by_cosine_desc() {
    let _g = db_guard();
    let dir = fresh_dir("vi_order");
    let q = vec_with(&[(0, 1.0)]);
    // 与 q 的余弦互异且严格递减：1.0, 1/√2, 1/√5, 1/√10。
    let nodes = [
        ("a", vec_with(&[(0, 1.0)])),
        ("b", vec_with(&[(0, 1.0), (1, 1.0)])),
        ("c", vec_with(&[(0, 1.0), (1, 2.0)])),
        ("d", vec_with(&[(0, 1.0), (1, 3.0)])),
    ];
    let mut idx = OverGraphVectorIndex::open_dense(&dir).expect("open_dense");
    for (id, v) in &nodes {
        idx.insert(id.to_string(), v).expect("insert");
    }
    let hits = idx.search(&q, 4).expect("search");
    assert_eq!(hits.len(), 4, "k=4 应返回 4 个命中，得 {hits:?}");
    let ids: Vec<&str> = hits.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(ids, ["a", "b", "c", "d"], "应按余弦降序 a,b,c,d");
    for w in hits.windows(2) {
        assert!(
            w[0].1 > w[1].1,
            "分数应严格递减，得 {} >= {}",
            w[0].1,
            w[1].1
        );
    }
    drop(idx);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #3：score 与手算 cosine（stdlib oracle）≤1e-6，且 ∈[-1,1]（抓到：metric 错 L2 vs cosine）。
#[test]
fn score_matches_stdlib_cosine_oracle() {
    let _g = db_guard();
    let dir = fresh_dir("vi_oracle");
    // node 与 query 的余弦 = 7/(5·√2) ≈ 0.98994949。
    let node = vec_with(&[(0, 3.0), (1, 4.0)]);
    let q = vec_with(&[(0, 1.0), (1, 1.0)]);
    let mut idx = OverGraphVectorIndex::open_dense(&dir).expect("open_dense");
    idx.insert("o".to_string(), &node).expect("insert");
    let hits = idx.search(&q, 1).expect("search");
    assert_eq!(hits.len(), 1);
    let score = hits[0].1;
    let expected = cosine(&node, &q);
    assert!(
        (score - expected).abs() <= 1e-6,
        "score={score} 应≈stdlib cosine={expected}（≤1e-6）"
    );
    assert!(
        (-1.0..=1.0).contains(&score),
        "cosine score 应 ∈[-1,1]，得 {score}"
    );
    drop(idx);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #4：`k==0` → 空（抓到：k=0 未处理）。
#[test]
fn k_zero_returns_empty() {
    let _g = db_guard();
    let dir = fresh_dir("vi_k0");
    let v = vec_with(&[(0, 1.0)]);
    let mut idx = OverGraphVectorIndex::open_dense(&dir).expect("open_dense");
    idx.insert("n1".to_string(), &v).expect("insert");
    let hits = idx.search(&v, 0).expect("search");
    assert!(hits.is_empty(), "k=0 应返回空，得 {hits:?}");
    drop(idx);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #5：`k > 命中数` → 全返、不补位（抓到：补 inf/-1 兜底）。
#[test]
fn k_exceeds_hits_returns_all_no_padding() {
    let _g = db_guard();
    let dir = fresh_dir("vi_kbig");
    let v = vec_with(&[(0, 1.0)]);
    let mut idx = OverGraphVectorIndex::open_dense(&dir).expect("open_dense");
    idx.insert("n1".to_string(), &v).expect("insert");
    idx.insert("n2".to_string(), &vec_with(&[(0, 1.0), (1, 1.0)]))
        .expect("insert");
    let hits = idx.search(&v, 10).expect("search");
    assert_eq!(
        hits.len(),
        2,
        "只有 2 个节点，k=10 应全返不补位，得 {hits:?}"
    );
    for (_, s) in &hits {
        assert!(s.is_finite(), "分数不得为 inf/-1 补位，得 {s}");
    }
    drop(idx);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #6：`query.len()!=512` → `Err(DimensionMismatch)`（抓到：无维度校验）。
#[test]
fn query_wrong_dimension_is_error() {
    let _g = db_guard();
    let dir = fresh_dir("vi_qdim");
    let idx = OverGraphVectorIndex::open_dense(&dir).expect("open_dense");
    let wrong = vec![0.0f32; 128];
    let err = idx.search(&wrong, 1).expect_err("维度不匹配应 Err");
    assert!(
        matches!(
            err,
            IndexError::DimensionMismatch {
                expected: 512,
                got: 128
            }
        ),
        "期望 DimensionMismatch{{512,128}}，得 {err:?}"
    );
    drop(idx);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #7：`query` 含 NaN/±inf → `Err(InvalidVector)`（抓到：无有限校验）。
#[test]
fn query_nonfinite_is_error() {
    let _g = db_guard();
    let dir = fresh_dir("vi_qnonfinite");
    let idx = OverGraphVectorIndex::open_dense(&dir).expect("open_dense");
    for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        let mut q = vec_with(&[(0, 1.0)]);
        q[0] = bad;
        let err = idx.search(&q, 1).expect_err("非有限分量应 Err");
        assert!(
            matches!(err, IndexError::InvalidVector(_)),
            "期望 InvalidVector，得 {err:?}"
        );
    }
    drop(idx);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #8：`insert` 向量 `len()!=512` → `Err`（抓到：写入维度未校验）。
#[test]
fn insert_wrong_dimension_is_error() {
    let _g = db_guard();
    let dir = fresh_dir("vi_idim");
    let mut idx = OverGraphVectorIndex::open_dense(&dir).expect("open_dense");
    let err = idx
        .insert("bad".to_string(), &vec![0.0f32; 100])
        .expect_err("维度不匹配应 Err");
    assert!(
        matches!(
            err,
            IndexError::DimensionMismatch {
                expected: 512,
                got: 100
            }
        ),
        "期望 DimensionMismatch{{512,100}}，得 {err:?}"
    );
    drop(idx);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #9：`insert` 向量含 NaN → `Err`，`size()` 不 +1（抓到：校验失败仍计数）。
#[test]
fn insert_nonfinite_is_error_and_size_unchanged() {
    let _g = db_guard();
    let dir = fresh_dir("vi_inonfinite");
    let mut idx = OverGraphVectorIndex::open_dense(&dir).expect("open_dense");
    let v = vec_with(&[(0, 1.0)]);
    idx.insert("ok".to_string(), &v).expect("insert");
    assert_eq!(idx.size(), 1, "合法 insert 后 size=1");

    let mut bad = vec_with(&[(0, 1.0)]);
    bad[7] = f32::NAN;
    let err = idx
        .insert("bad".to_string(), &bad)
        .expect_err("NaN 分量应 Err");
    assert!(matches!(err, IndexError::InvalidVector(_)));
    assert_eq!(idx.size(), 1, "校验失败的 insert 不得计数（仍为 1）");
    drop(idx);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #10：同向量两个节点，`label_filter=[EpisodeNode]` 只命中 Episode（Community 被排除）
/// （抓到：label_filter 未生效）。
#[test]
fn label_filter_excludes_other_labels() {
    let _g = db_guard();
    let dir = fresh_dir("vi_labelfilter");
    let v = vec_with(&[(0, 1.0)]);
    // 用 OverGraphStore 落两个同向量节点（Episode + Community）并 flush，保证重开后向量可搜。
    {
        let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");
        let ep = std::collections::BTreeMap::from([(
            "id".to_string(),
            PropValue::Str("ep".to_string()),
        )]);
        let comm = std::collections::BTreeMap::from([(
            "id".to_string(),
            PropValue::Str("comm".to_string()),
        )]);
        store
            .execute(&Query::UpsertNode {
                label: NodeLabel::EpisodeNode,
                key: "ep".to_string(),
                props: ep,
                dense_vector: Some(v.clone()),
            })
            .expect("upsert ep");
        store
            .execute(&Query::UpsertNode {
                label: NodeLabel::CommunityNode,
                key: "comm".to_string(),
                props: comm,
                dense_vector: Some(v.clone()),
            })
            .expect("upsert comm");
        store.flush().expect("flush");
        drop(store);
    }
    // 重开为向量索引（默认 label_filter=[EpisodeNode]），搜索应只命中 ep。
    let idx = reopen_index(&dir);
    let hits = idx.search(&v, 10).expect("search");
    let keys: Vec<&str> = hits.iter().map(|(k, _)| k.as_str()).collect();
    assert!(keys.contains(&"ep"), "Episode 节点应命中，得 {keys:?}");
    assert!(
        !keys.contains(&"comm"),
        "Community 节点应被 label_filter 排除，得 {keys:?}"
    );
    drop(idx);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #11：同 query 连续两次 `search` 结果逐位一致（抓到：非确定性）。
#[test]
fn search_is_deterministic() {
    let _g = db_guard();
    let dir = fresh_dir("vi_deterministic");
    let q = vec_with(&[(0, 1.0)]);
    let mut idx = OverGraphVectorIndex::open_dense(&dir).expect("open_dense");
    for i in 0..6 {
        let v = vec_with(&[(0, 1.0), (1, i as f32 + 0.5)]);
        idx.insert(format!("n{i}"), &v).expect("insert");
    }
    let a = idx.search(&q, 6).expect("search");
    let b = idx.search(&q, 6).expect("search");
    assert_eq!(a, b, "两次 search 应逐位一致");
    drop(idx);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #12：`size()` 随 insert 递增（抓到：计数器未接线）。
#[test]
fn size_increments_with_insert() {
    let _g = db_guard();
    let dir = fresh_dir("vi_size");
    let mut idx = OverGraphVectorIndex::open_dense(&dir).expect("open_dense");
    assert_eq!(idx.size(), 0, "初始 size=0");
    for i in 0..5 {
        idx.insert(format!("n{i}"), &vec_with(&[(0, 1.0), (1, i as f32 + 0.5)]))
            .expect("insert");
    }
    assert_eq!(idx.size(), 5, "5 次 insert 后 size=5");
    drop(idx);
    let _ = std::fs::remove_dir_all(&dir);
}

/// 生产路径硬拒（孔明硬要求②：一条失败断言）。
#[test]
fn production_path_guard_rejects_production() {
    assert!(
        is_production_path(Path::new("/var/data/shm_overgraph_db/mem.db")),
        "含相邻组件 data/shm_overgraph_db 的路径必须判生产"
    );
    assert!(
        !is_production_path(Path::new("/tmp/shm_og_x/test_0")),
        "tmp 路径不得判生产"
    );
}
