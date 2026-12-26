//! `FlatVectorIndex` 语义 + 确定性测试（TASK-20261226-02）。
//!
//! A 组（语义对齐，§6 #1-#8b）：固定小语料，每条写清「抓到什么 bug」。
//! B 组（top-k 与确定性 tie-break，§6 #9-#12）：固定向量 + numpy 手算 oracle
//! （oracle 值在开发期用独立 numpy 现算，硬编码进本文件，不调用被测代码）。

use shm_store::index::VectorIndex;
use shm_store::{FlatVectorIndex, IndexError};

/// 构造 dim 维索引并插入 (id, vec) 列表。
fn build(dim: usize, items: &[(&str, &[f32])]) -> FlatVectorIndex {
    let mut idx = FlatVectorIndex::new(dim);
    for (id, v) in items {
        idx.insert((*id).to_string(), v).unwrap();
    }
    idx
}

fn ids(res: &[(String, f32)]) -> Vec<&str> {
    res.iter().map(|(id, _)| id.as_str()).collect()
}

// ─────────────────────────── A 组：语义对齐 ───────────────────────────

#[test]
fn orthogonal_vectors_excluded() {
    // 抓到「s>0 过滤写成 s>=0」：cos==0 应被剔除。
    let idx = build(2, &[("a", &[1.0, 0.0]), ("b", &[-1.0, 0.0])]);
    let res = idx.search(&[0.0, 1.0], 10).unwrap();
    assert!(res.is_empty(), "cos==0 的正交向量应被剔除，got {res:?}");
}

#[test]
fn identical_vector_scores_one() {
    // 抓到「归一化/clamp 失效」：相同向量 cos 应≈1.0。
    let idx = build(3, &[("a", &[1.0, 2.0, 3.0])]);
    let res = idx.search(&[1.0, 2.0, 3.0], 1).unwrap();
    assert_eq!(res.len(), 1);
    assert_eq!(res[0].0, "a");
    assert!(
        (res[0].1 - 1.0).abs() < 1e-6,
        "相同向量 cos 应≈1.0，got {}",
        res[0].1
    );
}

#[test]
fn opposite_vector_excluded() {
    // 抓到「负 cos 未剔除」：cos==-1 应被剔除。
    let idx = build(2, &[("a", &[1.0, 0.0])]);
    let res = idx.search(&[-1.0, 0.0], 10).unwrap();
    assert!(res.is_empty(), "cos==-1 应被剔除，got {res:?}");
}

#[test]
fn f32_rounding_clamped_to_one() {
    // 抓到「合法输入的正常 clamp 缺失」：[2,3] 自 cos 在 f32 下 = 1.0000001…，
    // 应 clamp 到 1.0，不 panic、不越 (0,1]。
    let idx = build(2, &[("v", &[2.0, 3.0])]);
    let res = idx.search(&[2.0, 3.0], 1).unwrap();
    assert_eq!(res.len(), 1);
    // clamp 守卫：合法输入下 f32 舍入可使 cosine 略 >1（此处 [2,3] 自 cos 在 f32 下
    // = 1.0000001…），normalize 后的 `search` 必须 clamp 到 1.0，score 不得越出 (0,1]。
    assert!(
        res[0].1 <= 1.0 && res[0].1 > 0.0,
        "clamp 后 score 应在 (0,1]，got {}",
        res[0].1
    );
    assert!(
        (res[0].1 - 1.0).abs() < 1e-6,
        "clamp 后 score 应≈1.0，got {}",
        res[0].1
    );
}

#[test]
fn query_non_finite_is_err() {
    // 抓到「非有限输入被静默处理」：query 含 NaN/±inf 必须 Err，非剔除、非 clamp。
    let idx = build(2, &[("a", &[1.0, 0.0])]);
    assert!(matches!(
        idx.search(&[f32::NAN, 0.0], 1),
        Err(IndexError::InvalidVector(_))
    ));
    assert!(matches!(
        idx.search(&[f32::INFINITY, 0.0], 1),
        Err(IndexError::InvalidVector(_))
    ));
    assert!(matches!(
        idx.search(&[f32::NEG_INFINITY, 0.0], 1),
        Err(IndexError::InvalidVector(_))
    ));
}

#[test]
fn k_zero_and_k_overflow() {
    // 抓到「边界处理」：k=0 → 空；k>命中数 → 全部命中（不补位、不 panic）。
    let idx = build(2, &[("a", &[1.0, 0.0]), ("b", &[0.0, 1.0])]);
    let q = [1.0, 0.0];
    assert!(idx.search(&q, 0).unwrap().is_empty(), "k=0 应返回空");
    let res = idx.search(&q, 100).unwrap();
    assert_eq!(
        res.len(),
        1,
        "k>命中数应返回全部命中（1 条），got {}",
        res.len()
    );
}

#[test]
fn dimension_mismatch_is_err() {
    // 抓到「维度校验缺失」：insert/search 传错 dim → Err(DimensionMismatch)。
    let mut idx = FlatVectorIndex::new(2);
    let e = idx.insert("a".to_string(), &[1.0, 0.0, 0.0]).unwrap_err();
    assert_eq!(
        e,
        IndexError::DimensionMismatch {
            expected: 2,
            got: 3
        }
    );
    let e = idx.search(&[1.0, 0.0, 0.0], 1).unwrap_err();
    assert_eq!(
        e,
        IndexError::DimensionMismatch {
            expected: 2,
            got: 3
        }
    );
}

#[test]
fn empty_index_search_empty() {
    // 抓到「空索引 panic/误返」。
    let idx = FlatVectorIndex::new(2);
    assert!(idx.search(&[1.0, 0.0], 5).unwrap().is_empty());
}

#[test]
fn insert_non_finite_or_zero_norm_is_err() {
    // 抓到「非有限/零范数被静默吞」。
    let mut idx = FlatVectorIndex::new(2);
    assert!(matches!(
        idx.insert("a".to_string(), &[f32::NAN, 0.0]),
        Err(IndexError::InvalidVector(_))
    ));
    assert!(matches!(
        idx.insert("b".to_string(), &[f32::INFINITY, 0.0]),
        Err(IndexError::InvalidVector(_))
    ));
    assert!(matches!(
        idx.insert("c".to_string(), &[f32::NEG_INFINITY, 0.0]),
        Err(IndexError::InvalidVector(_))
    ));
    assert!(matches!(
        idx.insert("d".to_string(), &[0.0, 0.0]),
        Err(IndexError::InvalidVector(_))
    ));
    assert_eq!(idx.size(), 0, "非法插入不得污染索引");
}

#[test]
fn norm_overflow_not_silently_zeroed() {
    // 抓到「f32 范数平方溢出 → 静默零向量」：[f32::MAX, 0] 在 f32 下 norm=inf、
    // x/inf==0 会静默产出零向量；f64 累加后应正确归一化为 [1,0]（cos 与 [1,0] 恒为 1.0），
    // 非 Err、非静默零向量。
    let mut idx = FlatVectorIndex::new(2);
    assert!(
        idx.insert("big".to_string(), &[f32::MAX, 0.0]).is_ok(),
        "[f32::MAX, 0] 是有限非零向量，应正常插入（f64 累加不溢出）"
    );
    // 归一化后应为 [1,0]：query [1,0] 应命中 score≈1.0（若被静默变 [0,0]，cos==0 被剔除为空）。
    let res = idx.search(&[1.0, 0.0], 1).unwrap();
    assert_eq!(
        ids(&res),
        vec!["big"],
        "归一化结果应为 [1,0] 方向，非零向量"
    );
    assert!(
        (res[0].1 - 1.0).abs() < 1e-6,
        "cos 应≈1.0，got {}",
        res[0].1
    );
    // search 侧同样：超大 query 应正确归一化（非 Err、非静默零）。
    let q = idx.search(&[f32::MAX, 0.0], 1).unwrap();
    assert_eq!(ids(&q), vec!["big"]);
    assert!(
        (q[0].1 - 1.0).abs() < 1e-6,
        "query cos 应≈1.0，got {}",
        q[0].1
    );
}

#[test]
fn normal_vector_control_ok() {
    // 对照：正常有限非零向量 insert + search 仍 Ok（确保新校验不误伤合法输入）。
    let mut idx = FlatVectorIndex::new(2);
    assert!(idx.insert("n".to_string(), &[3.0, 4.0]).is_ok());
    let res = idx.search(&[3.0, 4.0], 1).unwrap();
    assert_eq!(ids(&res), vec!["n"]);
    assert!(
        (res[0].1 - 1.0).abs() < 1e-6,
        "相同向量 cos 应≈1.0，got {}",
        res[0].1
    );
}

#[test]
fn max_max_vector_normalizes_to_unit_diagonal() {
    // 抓到「norm as f32 饱和为 +inf → 静默零向量」：[f32::MAX, f32::MAX] 的真实 L2 范数
    // ≈4.81e38 > f32::MAX≈3.40e38，`norm as f32` 饱和为 inf，x/inf==0 静默产 [0,0]，
    // 之后 cos==0 被所有 search 永久剔除。正确行为：f64 范数直接除法，归一化为
    // [0.70710677, 0.70710677]，自 cos≈1.0（非空、非 0）。
    let mut idx = FlatVectorIndex::new(2);
    assert!(idx.insert("big".to_string(), &[f32::MAX, f32::MAX]).is_ok());
    // 自身检索：归一化后应为 [0.70710677, 0.70710677]，自 cos≈1.0。
    let res = idx.search(&[f32::MAX, f32::MAX], 1).unwrap();
    assert_eq!(
        ids(&res),
        vec!["big"],
        "[f32::MAX,f32::MAX] 归一化不应产零向量（否则被 s>0 剔除为空）"
    );
    assert!(
        (res[0].1 - 1.0).abs() < 1e-6,
        "自 cos 应≈1.0，got {}",
        res[0].1
    );
    // 直接断言归一化方向 ≈ [0.70710677, 0.70710677]：以 [0.70710677, 0.70710677] 作 query
    // 应命中同一向量且 cos≈1.0。
    let probe = idx.search(&[0.70710677, 0.70710677], 1).unwrap();
    assert_eq!(ids(&probe), vec!["big"]);
    assert!(
        (probe[0].1 - 1.0).abs() < 1e-6,
        "归一化结果应≈[0.70710677,0.70710677]，cos≈1.0，got {}",
        probe[0].1
    );
}

// ─────────────────────────── B 组：top-k 与确定性 tie-break ───────────────────────────

#[test]
fn topk_id_sequence_matches_oracle() {
    // 抓到「top-k 排序/截断错」：8 向量 + 1 query，id 序列须 == numpy 手算 cos 降序。
    let corpus: [(&str, &[f32]); 8] = [
        ("a", &[1.0, 0.0, 0.0, 0.0]),
        ("b", &[0.0, 1.0, 0.0, 0.0]),
        ("c", &[0.0, 0.0, 1.0, 0.0]),
        ("d", &[0.0, 0.0, 0.0, 1.0]),
        ("e", &[1.0, 1.0, 0.0, 0.0]),
        ("f", &[1.0, 0.0, 1.0, 0.0]),
        ("g", &[1.0, 1.0, 1.0, 1.0]),
        ("h", &[0.6, 0.8, 0.0, 0.0]),
    ];
    let idx = build(4, &corpus);
    let res = idx.search(&[1.0, 1.0, 1.0, 1.0], 8).unwrap();
    // numpy oracle：cos 降序 → g(1.0) > e==f(0.7071) > h(0.7) > a==b==c==d(0.5)，
    // tie-break id 字典序升序。
    assert_eq!(ids(&res), vec!["g", "e", "f", "h", "a", "b", "c", "d"]);
}

#[test]
fn tied_scores_tiebreak_by_id_asc() {
    // 抓到「tie-break 非确定/顺序错」：3 条 cos 全等，须按 id 字典序升序。
    let idx = build(
        3,
        &[
            ("r", &[0.0, 0.0, 1.0]),
            ("p", &[1.0, 0.0, 0.0]),
            ("q", &[0.0, 1.0, 0.0]),
        ],
    );
    let res = idx.search(&[1.0, 1.0, 1.0], 3).unwrap();
    // 三条 cos 均 = 1/√3 ≈ 0.5773503，tie-break → p < q < r。
    assert_eq!(ids(&res), vec!["p", "q", "r"]);
}

#[test]
fn deterministic_across_repeated_calls() {
    // 抓到「非确定性（HashMap 遍历序）」：同 corpus 重复 search 100 次结果逐位一致。
    let corpus: [(&str, &[f32]); 8] = [
        ("a", &[1.0, 0.0, 0.0, 0.0]),
        ("b", &[0.0, 1.0, 0.0, 0.0]),
        ("c", &[0.0, 0.0, 1.0, 0.0]),
        ("d", &[0.0, 0.0, 0.0, 1.0]),
        ("e", &[1.0, 1.0, 0.0, 0.0]),
        ("f", &[1.0, 0.0, 1.0, 0.0]),
        ("g", &[1.0, 1.0, 1.0, 1.0]),
        ("h", &[0.6, 0.8, 0.0, 0.0]),
    ];
    let idx = build(4, &corpus);
    let q = [1.0, 1.0, 1.0, 1.0];
    let first = idx.search(&q, 8).unwrap();
    for _ in 0..100 {
        assert_eq!(
            idx.search(&q, 8).unwrap(),
            first,
            "重复 search 结果须逐位一致"
        );
    }
}

#[test]
fn score_exact_values_match_oracle() {
    // 抓到「归一化公式错（dot 缺除范数）」：score 精确值须 == 手算 cosine（容差 1e-6）。
    let idx = build(
        3,
        &[
            ("m", &[1.0, 0.0, 0.0]),
            ("n", &[0.6, 0.8, 0.0]),
            ("o", &[0.0, 0.0, 1.0]),
        ],
    );
    let res = idx.search(&[1.0, 0.0, 0.0], 3).unwrap();
    // numpy oracle：m=1.0、n=0.6、o=0.0（被 s>0 剔除）。
    assert_eq!(ids(&res), vec!["m", "n"]);
    assert!((res[0].1 - 1.0).abs() < 1e-6, "m 应≈1.0，got {}", res[0].1);
    assert!((res[1].1 - 0.6).abs() < 1e-6, "n 应≈0.6，got {}", res[1].1);
}

#[test]
fn default_dimension_is_512() {
    // 抓到「默认维度不 1:1 对齐 config」。
    assert_eq!(FlatVectorIndex::default().dimension(), 512);
}
