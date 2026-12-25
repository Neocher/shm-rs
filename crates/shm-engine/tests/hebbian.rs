//! Hebbian 共激活边权更新测试（TASK-20261224-23）。
//!
//! 4 golden 向量 + 12 组断言（容差 ≤1e-12）。无 Verus（shm-engine test-backed）。

use shm_engine::{
    HebbianConfig, HebbianError, compute_connection_strength, hebbian_update, prune_connections,
    tau_decay_connections,
};
use std::collections::BTreeMap;

const EPS: f64 = 1e-12;

fn cfg() -> HebbianConfig {
    HebbianConfig::new(8, 0.1, 0.01, 0.3).expect("合法配置")
}

fn bmap<K: Ord, V>(items: Vec<(K, V)>) -> BTreeMap<K, V> {
    items.into_iter().collect()
}

/// 固定 seed xorshift64（确定性 property）。
fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

#[test]
fn golden_delta_new_connection() {
    let c = cfg();
    // ai=1.0, aj=0.8, d=1.0, w=0.0 → delta 0.08, new_w 0.08
    let mut conns: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    let active = bmap(vec![("a".to_string(), 1.0), ("b".to_string(), 0.8)]);
    let updates = hebbian_update(&active, &mut conns, None, &c);
    let w = conns["a"]["b"];
    assert!((w - 0.08).abs() < EPS, "new_w={w}");
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0], ("a".to_string(), "b".to_string(), w));
}

#[test]
fn golden_delta_existing_connection() {
    let c = cfg();
    // ai=1.0, aj=0.8, d=0.7, w=0.5 → delta 0.0555, new_w 0.5555
    let mut conns = bmap(vec![("a".to_string(), bmap(vec![("b".to_string(), 0.5)]))]);
    let active = bmap(vec![("a".to_string(), 1.0), ("b".to_string(), 0.8)]);
    let mut ont = BTreeMap::new();
    ont.insert(("a".to_string(), "b".to_string()), 0.7);
    hebbian_update(&active, &mut conns, Some(&ont), &c);
    let w = conns["a"]["b"];
    assert!((w - 0.5555).abs() < EPS, "new_w={w}");
}

#[test]
fn golden_compute_strength_no_d() {
    let c = cfg();
    // ai=1.0, aj=0.8, w=0.5 → 0.0795（无 d_ij，返回更新量）
    let s = compute_connection_strength(1.0, 0.8, 0.5, &c);
    assert!((s - 0.0795).abs() < EPS, "strength={s}");
}

#[test]
fn golden_tau_decay_linkage() {
    // tau=0.05, threshold=0.1, w=0.8 → factor 0.5 → w=0.4
    let mut conns = bmap(vec![("a".to_string(), bmap(vec![("b".to_string(), 0.8)]))]);
    let tau_map = bmap(vec![("a".to_string(), 0.05)]);
    tau_decay_connections(&mut conns, &tau_map, 0.1);
    let w = conns["a"]["b"];
    assert!((w - 0.4).abs() < EPS, "w={w}");
}

#[test]
fn symmetry_invariant() {
    let c = cfg();
    let mut conns: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    let active = bmap(vec![
        ("n0".to_string(), 1.0),
        ("n1".to_string(), 0.9),
        ("n2".to_string(), 0.8),
    ]);
    hebbian_update(&active, &mut conns, None, &c);
    for (ni, m) in &conns {
        for (nj, w) in m {
            let w_rev = conns[nj][ni];
            assert!((w - w_rev).abs() < EPS, "({ni},{nj}): {w} != {w_rev}");
        }
    }
}

#[test]
fn threshold_boundary_strict_less() {
    let c = cfg();
    // ai==0.3 不跳过（等于阈值）；ai==0.299999 跳过。
    // 跳过对：权重不变。
    let mut conns = bmap(vec![("a".to_string(), bmap(vec![("b".to_string(), 0.5)]))]);
    let active = bmap(vec![("a".to_string(), 0.3), ("b".to_string(), 0.8)]);
    hebbian_update(&active, &mut conns, None, &c);
    let w_updated = conns["a"]["b"];
    // 0.3 == threshold 不跳过 → 应更新（0.5 变化）
    let expected = 0.5 + 0.1 * (0.3 * 0.8 * 1.0 - 0.5 * 0.01);
    assert!((w_updated - expected).abs() < EPS);

    // < 0.3 跳过：权重不变
    let mut conns2 = bmap(vec![("a".to_string(), bmap(vec![("b".to_string(), 0.5)]))]);
    let active2 = bmap(vec![("a".to_string(), 0.299999), ("b".to_string(), 0.8)]);
    hebbian_update(&active2, &mut conns2, None, &c);
    assert_eq!(conns2["a"]["b"], 0.5);
}

#[test]
fn ont_dist_symmetric_lookup() {
    let c = cfg();
    // ont_dist 只给 (nj,ni) → (ni,nj) 也能查到同值。
    let mut ont = BTreeMap::new();
    ont.insert(("b".to_string(), "a".to_string()), 0.7);
    let mut conns: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    let active = bmap(vec![("a".to_string(), 1.0), ("b".to_string(), 1.0)]);
    hebbian_update(&active, &mut conns, Some(&ont), &c);
    // delta = 0.1*(1.0*1.0*0.7 - 0.0) = 0.07
    assert!((conns["a"]["b"] - 0.07).abs() < EPS);
    // 两方向都没给 → d=1.0
    let mut conns2: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    hebbian_update(&active, &mut conns2, Some(&ont), &c);
    // 但 b-a 在上面已给 0.7，这里换个新对
    let active3 = bmap(vec![("x".to_string(), 1.0), ("y".to_string(), 1.0)]);
    let mut conns3: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    hebbian_update(&active3, &mut conns3, Some(&ont), &c);
    assert!((conns3["x"]["y"] - 0.1).abs() < EPS); // d 缺省 1.0 → delta 0.1
}

#[test]
fn compute_strength_has_no_d_ij() {
    let c = cfg();
    // update 含 d_ij，compute_connection_strength 不含：同一对差一项 d。
    // strength = 0.1*(ai*aj - w*decay)；update delta = 0.1*(ai*aj*d - w*decay)。
    // ai=1,aj=1,w=0, d=0.5 → strength=0.1, update delta=0.05。
    let s = compute_connection_strength(1.0, 1.0, 0.0, &c);
    assert!((s - 0.1).abs() < EPS);
    let mut ont = BTreeMap::new();
    ont.insert(("a".to_string(), "b".to_string()), 0.5);
    let mut conns: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    let active = bmap(vec![("a".to_string(), 1.0), ("b".to_string(), 1.0)]);
    hebbian_update(&active, &mut conns, Some(&ont), &c);
    assert!((conns["a"]["b"] - 0.05).abs() < EPS);
    assert!(s != conns["a"]["b"]);
}

#[test]
fn prune_gt_k_keeps_top_k_tie_break() {
    let c = HebbianConfig::new(2, 0.1, 0.01, 0.3).unwrap();
    // 3 条连接，权重 tie 时 node_id 升序。
    let conns = bmap(vec![
        ("n0".to_string(), 0.9),
        ("n1".to_string(), 0.5),
        ("n2".to_string(), 0.5),
    ]);
    let pruned = prune_connections(&conns, &c);
    assert_eq!(pruned.len(), 2);
    // top-2: n0(0.9) + n1(0.5)（n1 < n2 tie → node_id 升序选 n1）
    assert!(pruned.contains_key("n0"));
    assert!(pruned.contains_key("n1"));
    assert!(!pruned.contains_key("n2"));
}

#[test]
fn prune_eq_k_no_prune() {
    let c = HebbianConfig::new(2, 0.1, 0.01, 0.3).unwrap();
    // 恰 2 条，即使有更弱项也不剪（对齐 Python 严格 >K）。
    let conns = bmap(vec![("n0".to_string(), 0.9), ("n1".to_string(), 0.1)]);
    let pruned = prune_connections(&conns, &c);
    assert_eq!(pruned, conns); // 原样返回（含弱项 n1）
}

#[test]
fn prune_len_le_k_unchanged() {
    let c = HebbianConfig::new(8, 0.1, 0.01, 0.3).unwrap();
    let conns = bmap(vec![("n0".to_string(), 0.9), ("n1".to_string(), 0.5)]);
    let pruned = prune_connections(&conns, &c);
    assert_eq!(pruned, conns);
}

#[test]
fn tau_decay_threshold_and_default() {
    // tau >= threshold 不变；tau < threshold 乘 tau/threshold；缺节点 → 0.5。
    let mut conns = bmap(vec![
        ("high".to_string(), bmap(vec![("x".to_string(), 0.8)])),
        ("low".to_string(), bmap(vec![("y".to_string(), 0.8)])),
        ("missing".to_string(), bmap(vec![("z".to_string(), 0.8)])),
    ]);
    let tau_map = bmap(vec![
        ("high".to_string(), 0.5), // >= 0.1 → 不变
        ("low".to_string(), 0.05), // < 0.1 → ×0.5
                                   // missing 不在 tau_map → 默认 0.5 → >= 0.1 不变
    ]);
    tau_decay_connections(&mut conns, &tau_map, 0.1);
    assert!((conns["high"]["x"] - 0.8).abs() < EPS);
    assert!((conns["low"]["y"] - 0.4).abs() < EPS);
    assert!((conns["missing"]["z"] - 0.8).abs() < EPS);
}

#[test]
fn empty_inputs_no_panic() {
    let c = cfg();
    // active_nodes 空
    let mut conns: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    let empty: BTreeMap<String, f64> = BTreeMap::new();
    let updates = hebbian_update(&empty, &mut conns, None, &c);
    assert!(updates.is_empty());
    assert!(conns.is_empty());
    // all_connections 空 + ont_dist=None
    let active = bmap(vec![("a".to_string(), 1.0), ("b".to_string(), 1.0)]);
    let mut conns2: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    hebbian_update(&active, &mut conns2, None, &c);
    // 正常更新（不 panic）
    assert!(!conns2.is_empty());
}

#[test]
fn invalid_config_returns_err() {
    assert_eq!(
        HebbianConfig::new(0, 0.1, 0.01, 0.3),
        Err(HebbianError::KsparsityZero)
    );
    assert_eq!(
        HebbianConfig::new(8, -0.1, 0.01, 0.3),
        Err(HebbianError::LearningRateNegative)
    );
    assert_eq!(
        HebbianConfig::new(8, 0.1, 0.01, 1.5),
        Err(HebbianError::ActivationThresholdOutOfRange)
    );
    assert_eq!(
        HebbianConfig::new(8, 0.1, 0.01, -0.1),
        Err(HebbianError::ActivationThresholdOutOfRange)
    );
    assert!(HebbianConfig::new(8, 0.1, 0.01, 0.3).is_ok());
}

#[test]
fn property_xorshift_2000() {
    let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
    let c = cfg();
    for _ in 0..2000 {
        // 随机合法 active_nodes（2..=5 节点，activation ∈ [0,1]）
        let n = 2 + (xorshift64(&mut seed) % 4) as usize;
        let mut active = BTreeMap::new();
        for i in 0..n {
            let a = xorshift64(&mut seed) as f64 / u64::MAX as f64;
            active.insert(format!("n{i}"), a);
        }
        let mut conns: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
        hebbian_update(&active, &mut conns, None, &c);
        // 对称性不变量
        for (ni, m) in &conns {
            for (nj, w) in m {
                let w_rev = conns[nj][ni];
                assert!((w - w_rev).abs() < EPS, "asym ({ni},{nj})");
                assert!(w.is_finite());
            }
        }
        // tau_decay 后权重非负（factor ∈ [0,1)）
        let tau_map: BTreeMap<String, f64> = active.keys().map(|k| (k.clone(), 0.5)).collect();
        tau_decay_connections(&mut conns, &tau_map, 0.1);
        for m in conns.values() {
            for w in m.values() {
                assert!(*w >= 0.0 && w.is_finite());
            }
        }
    }
}
