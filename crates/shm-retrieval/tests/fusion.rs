//! TASK-20261224-17 FUSION 融合/归一测试：16 组断言（A 权重 2 / B 归一 4 / C 融合 6 / D property 4）。

use shm_retrieval::{
    Candidate, Channel, FusedItem, FusionError, FusionWeights, SRC_BM25, SRC_ENTITY, SRC_VECTOR,
    fuse, normalize,
};

// ── 固定 seed xorshift32（零 proptest） ──────────────────────────

fn xorshift32(state: &mut u32) -> u32 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    *state = x;
    x
}

/// [0,1) 均匀。
fn rnd_unit(state: &mut u32) -> f64 {
    (xorshift32(state) as f64) / (u32::MAX as f64)
}

/// [lo, hi) 均匀。
fn rnd_range(state: &mut u32, lo: f64, hi: f64) -> f64 {
    lo + rnd_unit(state) * (hi - lo)
}

fn cand(id: &str, score: f64) -> Candidate {
    Candidate {
        node_id: id.to_string(),
        score,
    }
}

/// 将候选路由到指定通道（其余两通道置空）。
fn fuse_channel(
    ch: Channel,
    cands: &[Candidate],
    w: &FusionWeights,
) -> Result<Vec<FusedItem>, FusionError> {
    match ch {
        Channel::Vector => fuse(cands, &[], &[], w),
        Channel::Bm25 => fuse(&[], cands, &[], w),
        Channel::Entity => fuse(&[], &[], cands, w),
    }
}

fn approx(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-12
}

// ── A 组：权重固定 ───────────────────────────────────────────────

#[test]
fn a1_default_weights() {
    let w = FusionWeights::default();
    assert!(approx(w.vector, 0.35));
    assert!(approx(w.bm25, 0.40));
    assert!(approx(w.entity, 0.25));
}

#[test]
fn a2_weights_sum_to_one() {
    let w = FusionWeights::default();
    assert!(approx(w.vector + w.bm25 + w.entity, 1.0));
}

// ── B 组：固定尺度归一 ───────────────────────────────────────────

#[test]
fn b3_normalize_bm25_saturating() {
    assert!(approx(normalize(Channel::Bm25, 0.0).unwrap(), 0.0));
    assert!(approx(normalize(Channel::Bm25, 1.0).unwrap(), 0.5));
    assert!(approx(normalize(Channel::Bm25, 99.0).unwrap(), 0.99));
}

#[test]
fn b4_normalize_vector_clamp() {
    assert!(approx(normalize(Channel::Vector, -0.5).unwrap(), 0.0));
    assert!(approx(normalize(Channel::Vector, 0.7).unwrap(), 0.7));
    assert!(approx(normalize(Channel::Vector, 1.3).unwrap(), 1.0));
}

#[test]
fn b5_normalize_entity_clamp() {
    assert!(approx(normalize(Channel::Entity, -0.5).unwrap(), 0.0));
    assert!(approx(normalize(Channel::Entity, 0.7).unwrap(), 0.7));
    assert!(approx(normalize(Channel::Entity, 1.3).unwrap(), 1.0));
}

#[test]
fn b6_nonfinite_rejected() {
    for ch in [Channel::Vector, Channel::Bm25, Channel::Entity] {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(normalize(ch, bad), Err(FusionError::NonFinite));
        }
    }
}

// ── C 组：融合 ───────────────────────────────────────────────────

#[test]
fn c7_single_channel_hit() {
    let w = FusionWeights::default();
    let out = fuse(&[cand("a", 1.0)], &[], &[], &w).unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].node_id, "a");
    assert!(approx(out[0].score, 1.0 * 0.35));
    assert_eq!(out[0].sources, SRC_VECTOR);
    assert!(!out[0].multi);
}

#[test]
fn c8_three_channel_same_node_accumulates() {
    let w = FusionWeights::default();
    let out = fuse(&[cand("a", 1.0)], &[cand("a", 1.0)], &[cand("a", 1.0)], &w).unwrap();
    assert_eq!(out.len(), 1);
    // vector 1.0*0.35 + bm25 (1/2)*0.40 + entity 1.0*0.25
    let expected = 1.0 * 0.35 + 0.5 * 0.40 + 1.0 * 0.25;
    assert!(approx(out[0].score, expected));
    assert_eq!(out[0].sources, SRC_VECTOR | SRC_BM25 | SRC_ENTITY);
    assert!(out[0].multi);
}

#[test]
fn c10_empty_node_id_skipped() {
    let w = FusionWeights::default();
    let out = fuse(&[cand("", 1.0), cand("a", 1.0)], &[], &[], &w).unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].node_id, "a");
}

#[test]
fn c11_sort_score_desc_then_node_id_asc() {
    let w = FusionWeights::default();
    // vector 通道同分 b/a；c 高分。bm25=1.0 → 0.5、vector=1.0 → 1.0。
    let out = fuse(
        &[cand("b", 0.5), cand("a", 0.5), cand("c", 0.9)],
        &[],
        &[],
        &w,
    )
    .unwrap();
    let ids: Vec<&str> = out.iter().map(|i| i.node_id.as_str()).collect();
    assert_eq!(ids, vec!["c", "a", "b"]);
}

#[test]
fn c9_score_domain_bounded() {
    // 任意合法有限输入融合分 ∈ [0,1]（权重和 1 + 各通道归一 ∈[0,1]）。
    let w = FusionWeights::default();
    let mut state: u32 = 0x55AA_55AA;
    for _ in 0..500 {
        let nv = (rnd_unit(&mut state) * 50.0) as usize;
        let nb = (rnd_unit(&mut state) * 50.0) as usize;
        let ne = (rnd_unit(&mut state) * 50.0) as usize;
        let v: Vec<Candidate> = (0..nv)
            .map(|i| cand(&format!("n{}", i), rnd_range(&mut state, 0.0, 10.0)))
            .collect();
        let b: Vec<Candidate> = (0..nb)
            .map(|i| cand(&format!("n{}", i), rnd_range(&mut state, 0.0, 10.0)))
            .collect();
        let e: Vec<Candidate> = (0..ne)
            .map(|i| cand(&format!("n{}", i), rnd_range(&mut state, 0.0, 10.0)))
            .collect();
        for item in fuse(&v, &b, &e, &w).unwrap() {
            assert!(
                item.score >= 0.0 && item.score <= 1.0,
                "融合分越界 {}",
                item.score
            );
        }
    }
}

#[test]
fn c12_all_empty() {
    let w = FusionWeights::default();
    assert_eq!(fuse(&[], &[], &[], &w).unwrap(), vec![]);
}

// ── D 组：尺度稳定 / property（固定 seed） ───────────────────────

#[test]
fn d13_per_item_invariance_under_siblings() {
    // 固定候选 x 的归一化分不随同通道其它候选增/删/改而变（弃 min-max 的数学本质）。
    let w = FusionWeights::default();
    let mut state: u32 = 0x1234_5678;
    // bm25（s/(s+1)）与 vector（clamp）各 1000 组。
    for (channel, lo, hi) in [(Channel::Bm25, 0.0, 10.0), (Channel::Vector, -1.0, 2.0)] {
        for _ in 0..1000 {
            let t = rnd_range(&mut state, lo, hi);
            let expected = normalize(channel, t).unwrap();
            // 单候选 → 该候选贡献 = expected * weight。
            let wch = match channel {
                Channel::Vector => w.vector,
                Channel::Bm25 => w.bm25,
                Channel::Entity => w.entity,
            };
            let solo = fuse_channel(channel, &[cand("x", t)], &w).unwrap();
            assert!(approx(solo[0].score, expected * wch));
            // 加入若干 sibling 后，x 的融合分不变（per-item 不变性）。
            let mut xs = vec![cand("x", t)];
            let n_sib = (rnd_unit(&mut state) * 20.0) as usize;
            for i in 0..n_sib {
                xs.push(cand(&format!("sib{i}"), rnd_range(&mut state, lo, hi)));
            }
            let with_sibs = fuse_channel(channel, &xs, &w).unwrap();
            let x = with_sibs
                .iter()
                .find(|f| f.node_id == "x")
                .expect("x present");
            assert!(approx(x.score, expected * wch));
        }
    }
}

#[test]
fn d14_deterministic_output() {
    let w = FusionWeights::default();
    let mut state: u32 = 0xDEAD_BEEF;
    let mut mk = |n: usize, lo: f64, hi: f64| -> Vec<Candidate> {
        (0..n)
            .map(|i| cand(&format!("n{}", i % 7), rnd_range(&mut state, lo, hi)))
            .collect()
    };
    let v = mk(40, -0.5, 1.5);
    let b = mk(40, 0.0, 5.0);
    let e = mk(40, -0.5, 1.5);
    let a = fuse(&v, &b, &e, &w).unwrap();
    let b2 = fuse(&v, &b, &e, &w).unwrap();
    assert_eq!(a, b2, "同一输入两次 fuse 输出须逐项一致（含 tie-break）");
}

#[test]
fn d15_score_bounded_and_sources_consistent() {
    let w = FusionWeights::default();
    let mut state: u32 = 0x0BAD_CAFE;
    for _ in 0..1000 {
        let nv = (rnd_unit(&mut state) * 100.0) as usize;
        let nb = (rnd_unit(&mut state) * 100.0) as usize;
        let ne = (rnd_unit(&mut state) * 100.0) as usize;
        // 通道内 id 唯一（`i` 非 `i%50`），跨通道共享 `n{0..}` 前缀以触发跨通道累加。
        let v: Vec<Candidate> = (0..nv)
            .map(|i| cand(&format!("n{}", i), rnd_range(&mut state, 0.0, 10.0)))
            .collect();
        let b: Vec<Candidate> = (0..nb)
            .map(|i| cand(&format!("n{}", i), rnd_range(&mut state, 0.0, 10.0)))
            .collect();
        let e: Vec<Candidate> = (0..ne)
            .map(|i| cand(&format!("n{}", i), rnd_range(&mut state, 0.0, 10.0)))
            .collect();
        let out = fuse(&v, &b, &e, &w).unwrap();
        for item in &out {
            assert!(
                item.score >= 0.0 && item.score <= 1.0,
                "融合分越界 {}",
                item.score
            );
            // sources 位掩码只含已知三位。
            assert_eq!(
                item.sources & !(SRC_VECTOR | SRC_BM25 | SRC_ENTITY),
                0,
                "非法来源位"
            );
            // multi 与 sources 一致。
            assert_eq!(item.multi, item.sources.count_ones() >= 2);
        }
    }
}

#[test]
fn d16_weight_permutation_invariance() {
    // 全通道归一化分相同（vector/entity=0.5 clamp、bm25=1.0 → 0.5）时，
    // 交换 vector/bm25 权重（和仍 1.0）融合分不变。
    let wa = FusionWeights {
        vector: 0.35,
        bm25: 0.40,
        entity: 0.25,
    };
    let wb = FusionWeights {
        vector: 0.40,
        bm25: 0.35,
        entity: 0.25,
    };
    let v = vec![cand("a", 0.5)];
    let b = vec![cand("a", 1.0)];
    let e = vec![cand("a", 0.5)];
    let ra = fuse(&v, &b, &e, &wa).unwrap();
    let rb = fuse(&v, &b, &e, &wb).unwrap();
    assert_eq!(ra.len(), 1);
    assert_eq!(rb.len(), 1);
    assert_eq!(ra[0].node_id, rb[0].node_id);
    assert_eq!(ra[0].sources, rb[0].sources);
    assert!(approx(ra[0].score, rb[0].score));
    assert!(
        approx(ra[0].score, 0.5),
        "全通道归一 0.5、权重和 1 → 融合分 0.5"
    );
}
// ── D 组（18 回写）：17 fusion.rs 缺口修复（孔明已批） ─────────────

#[test]
fn d20_fuse_rejects_weights_not_summing_to_one() {
    let w = FusionWeights {
        vector: 0.35,
        bm25: 0.40,
        entity: 0.30,
    };
    assert!(matches!(
        fuse(&[cand("a", 1.0)], &[], &[], &w),
        Err(FusionError::InvalidWeights(_))
    ));
}

#[test]
fn d21_fuse_rejects_nonfinite_weights() {
    for w in [
        FusionWeights {
            vector: f64::NAN,
            bm25: 0.40,
            entity: 0.25,
        },
        FusionWeights {
            vector: f64::INFINITY,
            bm25: 0.40,
            entity: 0.25,
        },
    ] {
        assert!(matches!(
            fuse(&[cand("a", 1.0)], &[], &[], &w),
            Err(FusionError::InvalidWeights(_))
        ));
    }
}

#[test]
fn d22_fuse_accepts_valid_weights() {
    let w = FusionWeights::default();
    assert!(fuse(&[cand("a", 1.0)], &[], &[], &w).is_ok());
}

#[test]
fn d23_normalize_bm25_rejects_negative() {
    assert_eq!(
        normalize(Channel::Bm25, -0.5),
        Err(FusionError::InvalidScore)
    );
}

#[test]
fn d24_normalize_bm25_rejects_nonfinite() {
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert_eq!(normalize(Channel::Bm25, bad), Err(FusionError::NonFinite));
    }
}

#[test]
fn d25_normalize_boundary_unaffected() {
    assert_eq!(normalize(Channel::Bm25, 0.0), Ok(0.0));
    assert_eq!(normalize(Channel::Vector, 1.3), Ok(1.0));
}
