//! TASK-20261224-29 — versioning 行为测试（TDD，design §7 1-10 + 15-17）。
//!
//! 覆盖参数集版本链 / 回滚 / 内容哈希 / 审计条目 / f64 canonical。
//! 零 IO、零时钟（now 注入）、固定确定性。
//!
//! 注意：`param_hash` 是内容哈希，版本以它作 key。每次 supersede 必须传入与前置
//! 不同的内容（真实演化每轮改参数/证据），否则碰撞（同内容 = 同版本，幂等）。

use shm_governance::evolution_guard::{GateConfig, GateReason, GuardDecision, RollbackConfig};
use shm_governance::versioning::{
    EvidenceSnapshot, EvolutionParams, GENESIS_PREV_HASH, VersionRegistry, active_version,
    audit_entry, create, head, lineage, rollback_to, supersede,
};

fn params(schema_version: u32) -> EvolutionParams {
    EvolutionParams::new(
        GateConfig::default(),
        RollbackConfig::default(),
        schema_version,
    )
}

fn evidence(seed: i64) -> EvidenceSnapshot {
    // 故意传无序键，验证构造器排序冻结。
    EvidenceSnapshot::new(
        vec!["ent_b".into(), "ent_a".into()],
        vec!["ent_c".into()],
        seed,
    )
}

fn accept() -> GuardDecision {
    GuardDecision::Accept
}

/// 建一条 3 版本链（distinct seed → distinct param_hash），返回 (reg, h1, h2, h3)。
fn chain3() -> (VersionRegistry, String, String, String) {
    let (reg, v1) = create(params(1), evidence(1), accept(), 100.0);
    let h1 = v1.param_hash().to_string();
    let (reg, v2) = supersede(&reg, &h1, params(1), evidence(2), accept(), 200.0).unwrap();
    let h2 = v2.param_hash().to_string();
    let (reg, v3) = supersede(&reg, &h2, params(1), evidence(3), accept(), 300.0).unwrap();
    let h3 = v3.param_hash().to_string();
    (reg, h1, h2, h3)
}

// ── 1. create ───────────────────────────────────────────────────────────────
#[test]
fn create_yields_version_one_active() {
    let (reg, v1) = create(params(1), evidence(42), accept(), 100.0);
    assert_eq!(v1.version(), 1);
    assert!(v1.active());
    assert_eq!(v1.predecessor(), None);
    assert_eq!(v1.successor(), None);
    assert!(v1.param_hash().len() == 64);
    assert!(
        v1.param_hash()
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
    );
    assert_eq!(reg.head_hash(), Some(v1.param_hash()));
    // active_version 指向 v1
    assert_eq!(
        active_version(&reg).map(|v| v.param_hash().to_string()),
        Some(v1.param_hash().to_string())
    );
}

// ── 2. 内容哈希覆盖全字段 ──────────────────────────────────────────────────
#[test]
fn content_hash_covers_all_fields() {
    let (_, v1) = create(params(1), evidence(42), accept(), 100.0);
    let h0 = v1.param_hash().to_string();

    // 改 gate.alpha
    let gate = GateConfig {
        alpha: 0.06,
        ..GateConfig::default()
    };
    let (_, va) = create(
        EvolutionParams::new(gate, RollbackConfig::default(), 1),
        evidence(42),
        accept(),
        100.0,
    );
    assert_ne!(va.param_hash(), h0);

    // 改 seed
    let (_, vs) = create(params(1), evidence(43), accept(), 100.0);
    assert_ne!(vs.param_hash(), h0);

    // 改 verdict reason
    let rej = GuardDecision::Reject {
        reason: GateReason::CiIncludesZero,
    };
    let (_, vr) = create(params(1), evidence(42), rej, 100.0);
    assert_ne!(vr.param_hash(), h0);

    // 同参数/同证据/同裁决 → 同 hash
    let (_, v1_again) = create(params(1), evidence(42), accept(), 999.0);
    assert_eq!(v1_again.param_hash(), h0);
}

// ── 3. created_at 不进哈希 ──────────────────────────────────────────────────
#[test]
fn created_at_excluded_from_hash() {
    let (_, a) = create(params(1), evidence(42), accept(), 100.0);
    let (_, b) = create(params(1), evidence(42), accept(), 200.0);
    assert_eq!(a.param_hash(), b.param_hash());
    assert_ne!(a.created_at(), b.created_at());
}

// ── 4. supersede ────────────────────────────────────────────────────────────
#[test]
fn supersede_links_versions() {
    let (reg, v1) = create(params(1), evidence(1), accept(), 100.0);
    let h1 = v1.param_hash().to_string();
    let (reg2, v2) = supersede(&reg, &h1, params(1), evidence(2), accept(), 200.0).unwrap();

    assert_eq!(v2.version(), 2);
    assert_eq!(v2.predecessor(), Some(h1.as_str()));
    assert_eq!(v2.successor(), None);
    assert!(v2.active());

    let old = reg2.versions().get(&h1).unwrap();
    assert!(!old.active());
    assert_eq!(old.successor(), Some(v2.param_hash()));

    // 对非 active 版本 supersede → Err
    let err = supersede(&reg2, &h1, params(1), evidence(3), accept(), 300.0).unwrap_err();
    assert_eq!(
        err,
        shm_governance::GovernanceError::InvalidState { key: h1.clone() }
    );
}

// ── 5. lineage ──────────────────────────────────────────────────────────────
#[test]
fn lineage_orders_root_to_newest() {
    let (reg, _, _, h3) = chain3();
    // lineage 沿 predecessor 回到根再反序：从 head 出发 → [v1, v2, v3]
    let chain = lineage(&reg, &h3).unwrap();
    let versions: Vec<u64> = chain.iter().map(|v| v.version()).collect();
    assert_eq!(versions, vec![1, 2, 3]);
}

// ── 6. head ─────────────────────────────────────────────────────────────────
#[test]
fn head_follows_successor() {
    let (reg, h1, _, _) = chain3();
    let newest = head(&reg, &h1).unwrap();
    assert_eq!(newest.version(), 3);
    assert_eq!(newest.successor(), None);
}

// ── 7. rollback 幂等 ────────────────────────────────────────────────────────
#[test]
fn rollback_idempotent() {
    let (reg, h1, h2, h3) = chain3();

    let rolled = rollback_to(&reg, &h3, 1).unwrap();
    // 仅 v1 active
    for (hash, v) in rolled.versions() {
        let expected_active = *hash == h1;
        assert_eq!(
            v.active(),
            expected_active,
            "version {} active 期望 {}",
            v.version(),
            expected_active
        );
    }
    assert_eq!(active_version(&rolled).map(|v| v.version()), Some(1));
    // 其余 historical
    assert!(!rolled.versions().get(&h2).unwrap().active());
    assert!(!rolled.versions().get(&h3).unwrap().active());

    // 再回滚到 v1 → Ok 且结果一致
    let rolled_again = rollback_to(&rolled, &h3, 1).unwrap();
    assert_eq!(rolled_again, rolled);
}

// ── 7b. rollback 用中间 hash 仍唯一 active（B1 回归）─────────────────────────
#[test]
fn rollback_middle_hash_unique_active() {
    let (reg, h1, h2, h3) = chain3();

    // 用中间 hash h2 回滚到 v1：h2 的 successor 侧（v3）也必须 historical，
    // 否则 v1 与 v3 同时 active，破坏「唯一 active」不变量。
    let rolled = rollback_to(&reg, &h2, 1).unwrap();

    let active: Vec<String> = rolled
        .versions()
        .iter()
        .filter(|(_, v)| v.active())
        .map(|(h, _)| h.clone())
        .collect();
    assert_eq!(active, vec![h1.clone()]);
    assert_eq!(active_version(&rolled).map(|v| v.version()), Some(1));
    assert!(!rolled.versions().get(&h2).unwrap().active());
    assert!(!rolled.versions().get(&h3).unwrap().active());
}

// ── 7c. verdict net 先 round4 再进哈希（未 round4 的外部构造不漂移）───────────
#[test]
fn rollback_verdict_net_round4_hash_stable() {
    let reason = GateReason::CiIncludesZero;
    let (_, a) = create(
        params(1),
        evidence(42),
        GuardDecision::Rollback {
            net: 0.15,
            reason: reason.clone(),
        },
        100.0,
    );
    let (_, b) = create(
        params(1),
        evidence(42),
        GuardDecision::Rollback {
            net: 0.15000000000000002,
            reason,
        },
        100.0,
    );
    // 外部构造的未 round4 net 与 round4 后同串 → 同 param_hash
    assert_eq!(a.param_hash(), b.param_hash());
}

// ── 8. rollback 失败 ────────────────────────────────────────────────────────
#[test]
fn rollback_unknown_or_out_of_lineage_err() {
    let (reg, _, _, h3) = chain3();

    // 目标版本不存在于链 → VersionNotInLineage
    let err = rollback_to(&reg, &h3, 99).unwrap_err();
    match err {
        shm_governance::GovernanceError::VersionNotInLineage {
            hash,
            to_version,
            lineage,
        } => {
            assert_eq!(hash, h3);
            assert_eq!(to_version, 99);
            assert_eq!(lineage, vec![1, 2, 3]);
        }
        other => panic!("期望 VersionNotInLineage，得到 {other:?}"),
    }

    // 非本链 hash → VersionNotFound，且不改变 registry
    let err = rollback_to(&reg, "deadbeef", 1).unwrap_err();
    match err {
        shm_governance::GovernanceError::VersionNotFound { hash } => assert_eq!(hash, "deadbeef"),
        other => panic!("期望 VersionNotFound，得到 {other:?}"),
    }
    // registry 未被改变（纯函数，原 reg 仍完整，仍 active v3）
    assert_eq!(active_version(&reg).map(|v| v.version()), Some(3));
}

// ── 9. 确定性 ───────────────────────────────────────────────────────────────
#[test]
fn deterministic_given_same_inputs() {
    let run = chain3;
    assert_eq!(run(), run());
}

// ── 10. 空 registry / 不存在 hash ──────────────────────────────────────────
#[test]
fn missing_hash_errors_no_panic() {
    let (reg, _) = create(params(1), evidence(42), accept(), 100.0);
    assert!(lineage(&reg, "nope").is_err());
    assert!(head(&reg, "nope").is_err());
    assert!(rollback_to(&reg, "nope", 1).is_err());
    assert!(supersede(&reg, "nope", params(1), evidence(42), accept(), 200.0).is_err());
}

// ── 15. 审计条目链接 ────────────────────────────────────────────────────────
#[test]
fn audit_entries_link() {
    let (reg, h1, h2, _) = chain3();

    let e1 = audit_entry("create", 1, GENESIS_PREV_HASH, &h1);
    let e2 = audit_entry("supersede", 2, &e1.hash, &h2);
    let e3 = audit_entry("rollback", 1, &e2.hash, &h1);

    // prev_hash 链接：首条全零，后续链上前一条 hash
    assert_eq!(e1.prev_hash, GENESIS_PREV_HASH);
    assert_eq!(e2.prev_hash, e1.hash);
    assert_eq!(e3.prev_hash, e2.hash);

    // 篡改任一字段 → hash 变
    let tampered = audit_entry("create", 2, GENESIS_PREV_HASH, &h1);
    assert_ne!(tampered.hash, e1.hash);

    // 校验链完整性（reg 仍含 3 版本，无副作用）
    assert_eq!(reg.versions().len(), 3);
}

// ── 16. 审计确定性 ──────────────────────────────────────────────────────────
#[test]
fn audit_deterministic() {
    let run = || {
        let (_, h1, h2, _) = chain3();
        let e1 = audit_entry("create", 1, GENESIS_PREV_HASH, &h1);
        let e2 = audit_entry("supersede", 2, &e1.hash, &h2);
        (e1.hash, e2.hash)
    };
    assert_eq!(run(), run());
}

// ── 17. f64 canonical 锁定 ──────────────────────────────────────────────────
#[test]
fn f64_canonical_locked() {
    // Debug 最短往返表示固定
    assert_eq!(format!("{:?}", 0.1_f64), "0.1");
    assert_eq!(format!("{:?}", 1.0_f64), "1.0");
    assert_eq!(format!("{:?}", -0.15_f64), "-0.15");
    // 可 parse 往返
    for s in ["0.1", "1.0", "-0.15"] {
        let v: f64 = s.parse().unwrap();
        assert_eq!(format!("{v:?}"), s);
    }

    // 语义等价的 alpha（0.05 与 0.0500 同为 f64 0.05）→ 同 hash
    let g1 = GateConfig {
        alpha: 0.05,
        ..GateConfig::default()
    };
    let g2 = GateConfig {
        alpha: 0.0500,
        ..GateConfig::default()
    };
    let (_, a) = create(
        EvolutionParams::new(g1, RollbackConfig::default(), 1),
        evidence(42),
        accept(),
        100.0,
    );
    let (_, b) = create(
        EvolutionParams::new(g2, RollbackConfig::default(), 1),
        evidence(42),
        accept(),
        100.0,
    );
    assert_eq!(a.param_hash(), b.param_hash());

    // 不同 alpha → 不同 hash（确保 alpha 真参与 canonical）
    let g3 = GateConfig {
        alpha: 0.06,
        ..GateConfig::default()
    };
    let (_, c) = create(
        EvolutionParams::new(g3, RollbackConfig::default(), 1),
        evidence(42),
        accept(),
        100.0,
    );
    assert_ne!(c.param_hash(), a.param_hash());
}
