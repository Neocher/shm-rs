//! TASK-20261224-28 — EvolutionGuard 演化门裁决（TDD）。
//!
//! golden 向量均由 CPython `core/validation_gate.py::held_out_paired_gate`
//! 现算（seed=0 为主），逐位对拍。
//!
//! 关键语义（与设计 §4 逐位对拍为准，理由排序以 Python 真值源为准）：
//!   1. accept  = (lo > 0) && (n_dn <= reg_cap)
//!   2. elif lo <= 0            → "CI includes 0: not significant"
//!   3. else (lo>0 && n_dn>cap) → "N regressed items exceeds the cap of M"

use shm_governance::evolution_guard::{
    BootstrapRng, GateConfig, GateReason, GuardDecision, Mt19937, RollbackConfig, evaluate,
    held_out_paired_gate,
};

fn cfg_default() -> GateConfig {
    GateConfig::default()
}

fn rollback_default() -> RollbackConfig {
    RollbackConfig::default()
}

// 三 item 基底（§4 表）
fn base3() -> std::collections::BTreeMap<String, Vec<f64>> {
    let mut m = std::collections::BTreeMap::new();
    m.insert("a".to_string(), vec![0.2, 0.3]);
    m.insert("b".to_string(), vec![0.1, 0.2]);
    m.insert("c".to_string(), vec![0.3, 0.4]);
    m
}

#[test]
fn all_improve_accepts() {
    let base = base3();
    let mut cand = std::collections::BTreeMap::new();
    cand.insert("a".to_string(), vec![0.7, 0.8]);
    cand.insert("b".to_string(), vec![0.6, 0.7]);
    cand.insert("c".to_string(), vec![0.8, 0.9]);
    let v = held_out_paired_gate(&base, &cand, &cfg_default(), &mut Mt19937::new(0));
    assert!(v.accept);
    assert_eq!(v.net, 0.5);
    assert_eq!(v.ci, (0.5, 0.5));
    assert_eq!(v.n_improved, 3);
    assert_eq!(v.n_regressed, 0);
    assert_eq!(v.reason, GateReason::NetImprovement);
}

#[test]
fn no_diff_rejects_ci_includes_zero() {
    let base = base3();
    let v = held_out_paired_gate(&base, &base, &cfg_default(), &mut Mt19937::new(0));
    assert!(!v.accept);
    assert_eq!(v.net, 0.0);
    assert_eq!(v.ci, (0.0, 0.0));
    assert_eq!(v.n_improved, 0);
    assert_eq!(v.n_regressed, 0);
    assert_eq!(v.reason.to_string(), "CI includes 0: not significant");
}

#[test]
fn all_regress_rejects() {
    let base = base3();
    let mut cand = std::collections::BTreeMap::new();
    cand.insert("a".to_string(), vec![0.1, 0.2]);
    cand.insert("b".to_string(), vec![0.0, 0.1]);
    cand.insert("c".to_string(), vec![0.1, 0.2]);
    let v = held_out_paired_gate(&base, &cand, &cfg_default(), &mut Mt19937::new(0));
    assert!(!v.accept);
    assert_eq!(v.net, -0.1333);
    assert_eq!(v.ci, (-0.2, -0.1));
    assert_eq!(v.n_improved, 0);
    assert_eq!(v.n_regressed, 3);
    assert_eq!(v.reason.to_string(), "CI includes 0: not significant");
}

#[test]
fn empty_and_no_intersection() {
    let empty = std::collections::BTreeMap::new();
    let v = held_out_paired_gate(&empty, &empty, &cfg_default(), &mut Mt19937::new(0));
    assert!(!v.accept);
    assert_eq!(v.net, 0.0);
    assert_eq!(v.ci, (0.0, 0.0));
    assert_eq!(v.n_improved, 0);
    assert_eq!(v.n_regressed, 0);
    assert_eq!(v.reason.to_string(), "no comparable items");

    let mut b = std::collections::BTreeMap::new();
    b.insert("a".to_string(), vec![1.0]);
    let mut c = std::collections::BTreeMap::new();
    c.insert("b".to_string(), vec![1.0]);
    let v = held_out_paired_gate(&b, &c, &cfg_default(), &mut Mt19937::new(0));
    assert!(!v.accept);
    assert_eq!(v.reason.to_string(), "no comparable items");
}

#[test]
fn reg_cap_gate() {
    // 20 items：19 个 +0.2、1 个 -0.2（lo=0.14 > 0，n_dn=1）
    let items: Vec<String> = (0..20).map(|i| format!("item{i}")).collect();
    let mut base = std::collections::BTreeMap::new();
    let mut cand = std::collections::BTreeMap::new();
    for it in &items {
        base.insert(it.clone(), vec![0.5]);
        cand.insert(it.clone(), vec![0.7]);
    }
    cand.insert("item0".to_string(), vec![0.3]); // regression

    // reg_cap=0 → 拒绝，reason = 超 cap
    let mut cfg = cfg_default();
    cfg.reg_cap = 0;
    let v = held_out_paired_gate(&base, &cand, &cfg, &mut Mt19937::new(0));
    assert!(!v.accept);
    assert_eq!(v.net, 0.18);
    assert_eq!(v.ci, (0.14, 0.2));
    assert_eq!(v.n_improved, 19);
    assert_eq!(v.n_regressed, 1);
    assert_eq!(
        v.reason.to_string(),
        "1 regressed items exceeds the cap of 0"
    );

    // reg_cap=1 → accept
    let mut cfg1 = cfg_default();
    cfg1.reg_cap = 1;
    let v = held_out_paired_gate(&base, &cand, &cfg1, &mut Mt19937::new(0));
    assert!(v.accept);
    assert_eq!(v.reason, GateReason::NetImprovement);
}

#[test]
fn material_threshold() {
    let mut base = std::collections::BTreeMap::new();
    base.insert("a".to_string(), vec![0.5]);
    base.insert("b".to_string(), vec![0.5]);
    let mut cand = std::collections::BTreeMap::new();
    cand.insert("a".to_string(), vec![0.5001]);
    cand.insert("b".to_string(), vec![0.4999]);
    let mut cfg = cfg_default();
    cfg.material = 0.01;
    let v = held_out_paired_gate(&base, &cand, &cfg, &mut Mt19937::new(0));
    assert!(!v.accept);
    assert_eq!(v.n_improved, 0);
    assert_eq!(v.n_regressed, 0);
}

#[test]
fn byte_exact_bootstrap_nonidentical() {
    // §4-7 非全同 diffs，n_boot=3000, seed=0，逐位对拍
    let mut base = std::collections::BTreeMap::new();
    base.insert("a".to_string(), vec![0.5]);
    base.insert("b".to_string(), vec![0.4]);
    base.insert("c".to_string(), vec![0.6]);
    base.insert("d".to_string(), vec![0.3]);
    base.insert("e".to_string(), vec![0.55]);
    let mut cand = std::collections::BTreeMap::new();
    cand.insert("a".to_string(), vec![0.7]);
    cand.insert("b".to_string(), vec![0.5]);
    cand.insert("c".to_string(), vec![0.4]);
    cand.insert("d".to_string(), vec![0.6]);
    cand.insert("e".to_string(), vec![0.9]);
    let v = held_out_paired_gate(&base, &cand, &cfg_default(), &mut Mt19937::new(0));
    assert!(!v.accept);
    assert_eq!(v.net, 0.15);
    assert_eq!(v.ci, (-0.03, 0.29));
    assert_eq!(v.n_improved, 4);
    assert_eq!(v.n_regressed, 1);
    assert_eq!(v.reason.to_string(), "CI includes 0: not significant");
}

#[test]
fn deterministic_and_seed_driven() {
    let mut base = std::collections::BTreeMap::new();
    base.insert("a".to_string(), vec![0.5]);
    base.insert("b".to_string(), vec![0.4]);
    base.insert("c".to_string(), vec![0.6]);
    base.insert("d".to_string(), vec![0.3]);
    base.insert("e".to_string(), vec![0.55]);
    let mut cand = std::collections::BTreeMap::new();
    cand.insert("a".to_string(), vec![0.7]);
    cand.insert("b".to_string(), vec![0.5]);
    cand.insert("c".to_string(), vec![0.4]);
    cand.insert("d".to_string(), vec![0.6]);
    cand.insert("e".to_string(), vec![0.9]);

    let v1 = held_out_paired_gate(&base, &cand, &cfg_default(), &mut Mt19937::new(0));
    let v2 = held_out_paired_gate(&base, &cand, &cfg_default(), &mut Mt19937::new(0));
    assert_eq!(v1, v2);

    // 不同 seed → 不同 ci（Python 现算 seed=1 → ci=(-0.04,0.3)）
    let v3 = held_out_paired_gate(&base, &cand, &cfg_default(), &mut Mt19937::new(1));
    assert_eq!(v3.ci, (-0.04, 0.3));
    assert_ne!(v1.ci, v3.ci);
}

#[test]
fn prng_stream_matches_cpython() {
    // 独立 PRNG 测试向量（CPython random.Random 现算）
    let mut r = Mt19937::new(0);
    let gb32: Vec<usize> = (0..8).map(|_| r.getrandbits(32) as usize).collect();
    assert_eq!(
        gb32,
        vec![
            3626764237, 1654615998, 3255389356, 3823568514, 1806341205, 173879092, 1112038970,
            4146640122
        ]
    );

    let mut r = Mt19937::new(0);
    let rr5: Vec<usize> = (0..20).map(|_| r.randrange(5)).collect();
    assert_eq!(
        rr5,
        vec![3, 3, 0, 2, 4, 3, 3, 2, 3, 2, 4, 1, 4, 1, 2, 1, 0, 4, 2, 4]
    );

    let mut r = Mt19937::new(0);
    let rr20: Vec<usize> = (0..20).map(|_| r.randrange(20)).collect();
    assert_eq!(
        rr20,
        vec![
            12, 13, 1, 8, 16, 15, 12, 9, 15, 11, 18, 6, 16, 4, 9, 4, 3, 19, 8, 17
        ]
    );

    let mut r = Mt19937::new(1);
    let gb32_1: Vec<usize> = (0..8).map(|_| r.getrandbits(32) as usize).collect();
    assert_eq!(
        gb32_1,
        vec![
            577090037, 2444712010, 3639700191, 3445702192, 3280387012, 271041745, 1095513148,
            506456969
        ]
    );
}

#[test]
fn rollback_threshold_control_flow() {
    // diffs 全为 -0.2 → net=-0.2 < -0.15 → Rollback
    let mut base = std::collections::BTreeMap::new();
    base.insert("a".to_string(), vec![0.5]);
    base.insert("b".to_string(), vec![0.5]);
    base.insert("c".to_string(), vec![0.5]);
    let mut cand = std::collections::BTreeMap::new();
    cand.insert("a".to_string(), vec![0.3]);
    cand.insert("b".to_string(), vec![0.3]);
    cand.insert("c".to_string(), vec![0.3]);
    let d = evaluate(
        &base,
        &cand,
        &cfg_default(),
        &rollback_default(),
        &mut Mt19937::new(0),
    );
    match d {
        GuardDecision::Rollback { net, reason } => {
            assert_eq!(net, -0.2);
            assert_eq!(reason.to_string(), "CI includes 0: not significant");
        }
        _ => panic!("expected Rollback"),
    }

    // net=-0.15 == 阈值 → Reject（严格 <）
    let mut cand_eq = std::collections::BTreeMap::new();
    cand_eq.insert("a".to_string(), vec![0.35]);
    cand_eq.insert("b".to_string(), vec![0.35]);
    cand_eq.insert("c".to_string(), vec![0.35]);
    let d = evaluate(
        &base,
        &cand_eq,
        &cfg_default(),
        &rollback_default(),
        &mut Mt19937::new(0),
    );
    assert!(matches!(d, GuardDecision::Reject { .. }));

    // net=-0.1501 → Rollback
    let mut cand_gt = std::collections::BTreeMap::new();
    cand_gt.insert("a".to_string(), vec![0.3499]);
    cand_gt.insert("b".to_string(), vec![0.3499]);
    cand_gt.insert("c".to_string(), vec![0.3499]);
    let d = evaluate(
        &base,
        &cand_gt,
        &cfg_default(),
        &rollback_default(),
        &mut Mt19937::new(0),
    );
    assert!(matches!(d, GuardDecision::Rollback { .. }));

    // net=-0.1499 → Reject（< 阈值，不超阈）
    let mut cand_lt = std::collections::BTreeMap::new();
    cand_lt.insert("a".to_string(), vec![0.3501]);
    cand_lt.insert("b".to_string(), vec![0.3501]);
    cand_lt.insert("c".to_string(), vec![0.3501]);
    let d = evaluate(
        &base,
        &cand_lt,
        &cfg_default(),
        &rollback_default(),
        &mut Mt19937::new(0),
    );
    assert!(matches!(d, GuardDecision::Reject { .. }));
}

#[test]
fn rollback_unreachable_when_accept() {
    // gate accept（net>0）→ Accept，回滚分支不可达
    let base = base3();
    let mut cand = std::collections::BTreeMap::new();
    cand.insert("a".to_string(), vec![0.7, 0.8]);
    cand.insert("b".to_string(), vec![0.6, 0.7]);
    cand.insert("c".to_string(), vec![0.8, 0.9]);
    let d = evaluate(
        &base,
        &cand,
        &cfg_default(),
        &rollback_default(),
        &mut Mt19937::new(0),
    );
    assert!(matches!(d, GuardDecision::Accept));
}

#[test]
fn prng_equivalence_getrandbits_small_k() {
    // getrandbits(3) / getrandbits(5) 与 randrange 拒绝采样一致（CPython 现算）
    let mut r3 = Mt19937::new(0);
    let gb3: Vec<usize> = (0..8).map(|_| r3.getrandbits(3) as usize).collect();
    assert_eq!(gb3, vec![6, 3, 6, 7, 3, 0, 2, 7]);

    let mut r5 = Mt19937::new(0);
    let gb5: Vec<usize> = (0..8).map(|_| r5.getrandbits(5) as usize).collect();
    assert_eq!(gb5, vec![27, 12, 24, 28, 13, 1, 8, 30]);
}
