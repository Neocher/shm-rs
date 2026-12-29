//! M3 冲突撤销测试（TASK-20261224-15 §4-A：8 组）。

use shm_engine::{
    ConflictRevokeStep, PipelineStep, Record, Strategy, WriteContext, check, resolve_additive,
    resolve_lww, resolve_merge,
};

fn rec(id: &str, version: u64, created_at: f64, props: Vec<(&str, &str)>) -> Record {
    Record {
        id: id.to_string(),
        version,
        created_at,
        props: props
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
    }
}

fn ctx() -> WriteContext {
    WriteContext {
        episode_id: "ep:x".into(),
        tau_initial: 0.0,
        filtered: false,
        content: "c".into(),
        source: "s".into(),
        force_promote: false,
        entities: Vec::new(),
    }
}

/// 1. `check(v, v) == true`；`check(v, v+1) == false`。
#[test]
fn check_equality() {
    assert!(check(1, 1));
    assert!(check(0, 0));
    assert!(!check(1, 2));
    assert!(!check(0, 1));
}

/// 2. LWW：`>` → incoming（id/version 保留）；`<` → current；`==` → incoming。
#[test]
fn lww_created_at_compare() {
    let current = rec("cur", 5, 1.0, vec![("a", "old")]);
    let incoming = rec("inc", 2, 2.0, vec![("a", "new")]);

    // incoming 更新 → 返回 incoming 原样（id/version 保留）
    let r = resolve_lww(&current, &incoming);
    assert_eq!(r, incoming);

    // current 更新 → 返回 current
    let older = rec("inc", 2, 0.5, vec![("a", "new")]);
    let r = resolve_lww(&current, &older);
    assert_eq!(r, current);

    // == 边界 → incoming（对齐 >=）
    let same_ts = rec("inc", 2, 1.0, vec![("a", "new")]);
    let r = resolve_lww(&current, &same_ts);
    assert_eq!(r, same_ts);
}

/// 3. Merge：同名取 incoming、异名叠加、id/version 不覆盖、created_at 取较早。
#[test]
fn merge_props() {
    let current = rec("cur", 5, 3.0, vec![("a", "old_a"), ("b", "old_b")]);
    // incoming 更新（created_at 4.0 > 3.0）：同名 a 取 new，异名 c 叠加
    let incoming = rec("inc", 2, 4.0, vec![("a", "new_a"), ("c", "new_c")]);

    let m = resolve_merge(&current, &incoming);
    assert_eq!(m.id, "cur"); // id 保留 current
    assert_eq!(m.version, 5); // version 保留 current
    assert_eq!(m.created_at, 3.0); // created_at = min(3.0, 4.0)
    assert_eq!(
        m.props,
        vec![
            ("a".to_string(), "new_a".to_string()), // 同名取 incoming
            ("b".to_string(), "old_b".to_string()), // 异名保留
            ("c".to_string(), "new_c".to_string()), // 异名叠加
        ]
    );
}

/// 4. Additive：返回 2 条版本（current+incoming），顺序稳定。
#[test]
fn additive_two_versions() {
    let current = rec("cur", 5, 1.0, vec![("a", "old")]);
    let incoming = rec("inc", 2, 2.0, vec![("a", "new")]);
    let vs = resolve_additive(&current, &incoming);
    assert_eq!(vs.len(), 2);
    assert_eq!(vs[0], current);
    assert_eq!(vs[1], incoming);
}

/// 5. `ConflictRevokeStep` 无冲突 → 透传（conflict=false, resolved=false）。
#[test]
fn step_no_conflict_passes_through() {
    let current = rec("cur", 3, 1.0, vec![]);
    let incoming = rec("inc", 2, 2.0, vec![]);
    let step = ConflictRevokeStep::new(Some(current), 3, incoming.clone(), Strategy::Lww);
    step.run(&mut ctx()).unwrap();
    let o = step.outcome().unwrap();
    assert!(!o.conflict);
    assert!(!o.resolved);
    assert_eq!(o.winner_id, "inc"); // 透传 incoming
}

/// 6. `ConflictRevokeStep` 有冲突 + Lww → resolved=true, conflict=true，winner_id 正确。
#[test]
fn step_conflict_lww_winner() {
    let current = rec("cur", 3, 1.0, vec![]);
    let incoming = rec("inc", 2, 2.0, vec![]);
    // expected_version=4 != current.version=3 → 冲突；incoming.created_at 更新 → 赢家 incoming
    let step = ConflictRevokeStep::new(Some(current), 4, incoming.clone(), Strategy::Lww);
    step.run(&mut ctx()).unwrap();
    let o = step.outcome().unwrap();
    assert!(o.conflict);
    assert!(o.resolved);
    assert_eq!(o.winner_id, "inc");

    // incoming.created_at 更旧 → 赢家 current
    let old_incoming = rec("inc", 2, 0.5, vec![]);
    let step = ConflictRevokeStep::new(
        Some(rec("cur", 3, 1.0, vec![])),
        4,
        old_incoming,
        Strategy::Lww,
    );
    step.run(&mut ctx()).unwrap();
    let o = step.outcome().unwrap();
    assert!(o.conflict);
    assert!(o.resolved);
    assert_eq!(o.winner_id, "cur");
}

/// 7. 确定性：同一输入两次调用输出逐字节一致。
#[test]
fn deterministic() {
    let current = rec("cur", 3, 1.0, vec![("a", "old")]);
    let incoming = rec("inc", 2, 2.0, vec![("a", "new")]);
    let a = resolve_merge(&current, &incoming);
    let b = resolve_merge(&current, &incoming);
    assert_eq!(a, b);
    let a = resolve_lww(&current, &incoming);
    let b = resolve_lww(&current, &incoming);
    assert_eq!(a, b);
    let a = resolve_additive(&current, &incoming);
    let b = resolve_additive(&current, &incoming);
    assert_eq!(a, b);
}

/// 8. 边界：空 props / created_at=0 / 节点不存在（`None`）→ 不冲突。
#[test]
fn boundary_cases() {
    // 空 props + created_at=0 → LWW 仍确定性
    let current = rec("cur", 1, 0.0, vec![]);
    let incoming = rec("inc", 1, 0.0, vec![]);
    let r = resolve_lww(&current, &incoming);
    assert_eq!(r, incoming); // == 边界 → incoming

    // 节点不存在（current=None）→ 不冲突、透传
    let step = ConflictRevokeStep::new(None, 0, rec("inc", 1, 0.0, vec![]), Strategy::Lww);
    step.run(&mut ctx()).unwrap();
    let o = step.outcome().unwrap();
    assert!(!o.conflict);
    assert!(!o.resolved);

    // expected_version=0 == current.version=0 → 不冲突
    let step = ConflictRevokeStep::new(
        Some(rec("cur", 0, 0.0, vec![])),
        0,
        rec("inc", 1, 0.0, vec![]),
        Strategy::Lww,
    );
    step.run(&mut ctx()).unwrap();
    let o = step.outcome().unwrap();
    assert!(!o.conflict);
}
