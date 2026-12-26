//! TASK-20261224-29 — migration 行为测试（TDD，design §7 11-14）。

use shm_governance::GovernanceError;
use shm_governance::migration::{MigrationOp, MigrationStep, build_plan, invert, is_reversible};

// ── 11. build_plan 相邻 / 未知 ──────────────────────────────────────────────
#[test]
fn build_plan_adjacent_and_unknown() {
    let p = build_plan(1, 2).unwrap();
    assert_eq!(p.from_version, 1);
    assert_eq!(p.to_version, 2);
    assert_eq!(p.steps.len(), 1);

    let err = build_plan(1, 99).unwrap_err();
    assert_eq!(err, GovernanceError::UnknownSchemaVersion(99));

    let err = build_plan(99, 1).unwrap_err();
    assert_eq!(err, GovernanceError::UnknownSchemaVersion(99));

    // 非相邻但均为已知版本（1→3）→ 只支持相邻，复用 UnknownSchemaVersion(to)。
    // 锁住该行为（design 未为非相邻分配专属变体）。
    let err = build_plan(1, 3).unwrap_err();
    assert_eq!(err, GovernanceError::UnknownSchemaVersion(3));
}

// ── 12. is_reversible ───────────────────────────────────────────────────────
#[test]
fn is_reversible_flags() {
    let rev = MigrationStep::new(1, "a".into(), MigrationOp::Noop, Some(MigrationOp::Noop));
    let irrev = MigrationStep::new(2, "b".into(), MigrationOp::Noop, None);
    let plan = shm_governance::migration::MigrationPlan {
        from_version: 1,
        to_version: 2,
        steps: vec![rev],
    };
    assert!(is_reversible(&plan));

    let plan2 = shm_governance::migration::MigrationPlan {
        from_version: 1,
        to_version: 2,
        steps: vec![irrev],
    };
    assert!(!is_reversible(&plan2));
}

// ── 13. invert 往返 ─────────────────────────────────────────────────────────
#[test]
fn invert_roundtrip() {
    let p = build_plan(1, 2).unwrap();
    assert!(is_reversible(&p));

    let inv = invert(&p).unwrap();
    assert_eq!(inv.from_version, 2);
    assert_eq!(inv.to_version, 1);
    assert_eq!(inv.steps.len(), 1);

    // 往返恢复
    let back = invert(&inv).unwrap();
    assert_eq!(back, p);

    // 含不可逆 step → Err
    let irrev = shm_governance::migration::MigrationPlan {
        from_version: 1,
        to_version: 2,
        steps: vec![MigrationStep::new(1, "x".into(), MigrationOp::Noop, None)],
    };
    assert!(invert(&irrev).is_err());
}

// ── 14. 空 steps 计划 ───────────────────────────────────────────────────────
#[test]
fn empty_plan() {
    let p = build_plan(1, 1).unwrap();
    assert_eq!(p.steps.len(), 0);
    assert_eq!(p.from_version, 1);
    assert_eq!(p.to_version, 1);
    assert!(is_reversible(&p));

    let inv = invert(&p).unwrap();
    assert_eq!(inv.steps.len(), 0);
    assert_eq!(inv, p);
}
