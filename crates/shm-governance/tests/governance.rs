//! TASK-20261224-26 governance 行为测试（TDD，design §4 17 组）。
//!
//! 覆盖 source 信任梯度 / quarantine / protected / approval 四个纯函数模块。
//! 零 IO、零时钟（now 注入）、固定确定性。

use shm_governance::approval::{Candidate, CandidateStatus, approve, reject};
use shm_governance::protected::{ProtFlag, is_protected, may_auto_archive, may_merge, may_prune};
use shm_governance::quarantine::QuarantineState;
use shm_governance::source_trust::{SourceType, resolve_source_type};
use std::str::FromStr;

// ── source 信任梯度 ─────────────────────────────────────────────────────────
#[test]
fn resolve_user_passthrough() {
    assert_eq!(
        resolve_source_type("user", SourceType::Direct),
        SourceType::Direct
    );
    assert_eq!(
        resolve_source_type("user", SourceType::Tool),
        SourceType::Tool
    );
    assert_eq!(
        resolve_source_type("user", SourceType::Inferred),
        SourceType::Inferred
    );
}

#[test]
fn resolve_non_user_direct_downgrades() {
    // 防洗白：非 user 不得 direct → 降级 inferred
    for source in ["hermes", "codex", "claude"] {
        assert_eq!(
            resolve_source_type(source, SourceType::Direct),
            SourceType::Inferred
        );
    }
}

#[test]
fn resolve_non_user_tool_inferred_unchanged() {
    assert_eq!(
        resolve_source_type("hermes", SourceType::Tool),
        SourceType::Tool
    );
    assert_eq!(
        resolve_source_type("hermes", SourceType::Inferred),
        SourceType::Inferred
    );
}

#[test]
fn source_type_from_str_closed_domain() {
    assert_eq!(SourceType::from_str("direct"), Ok(SourceType::Direct));
    assert_eq!(SourceType::from_str("tool"), Ok(SourceType::Tool));
    assert_eq!(SourceType::from_str("inferred"), Ok(SourceType::Inferred));
    // 闭域拒绝：大小写敏感、未知值、空串
    assert!(SourceType::from_str("Direct").is_err());
    assert!(SourceType::from_str("hearsay").is_err());
    assert!(SourceType::from_str("").is_err());
}

#[test]
fn trust_weight_values() {
    assert_eq!(SourceType::Direct.trust_weight(), 1.0);
    assert_eq!(SourceType::Tool.trust_weight(), 0.7);
    assert_eq!(SourceType::Inferred.trust_weight(), 0.5);
}

// ── quarantine ──────────────────────────────────────────────────────────────
#[test]
fn quarantine_marks_and_lists() {
    let mut q = QuarantineState::new();
    q.quarantine("n1", "defense", "defense", 100.0);
    assert!(q.is_quarantined("n1"));
    assert_eq!(q.ids(), vec!["n1".to_string()]);
}

#[test]
fn promote_clears() {
    let mut q = QuarantineState::new();
    q.quarantine("n1", "defense", "defense", 100.0);
    q.promote("n1");
    assert!(!q.is_quarantined("n1"));
    assert!(q.ids().is_empty());
}

#[test]
fn quarantine_overwrites_not_stacks() {
    let mut q = QuarantineState::new();
    q.quarantine("n1", "defense", "defense", 100.0);
    q.quarantine("n1", "defense_timeout", "defense", 200.0);
    assert!(q.is_quarantined("n1"));
    // 单条目（不堆叠）
    assert_eq!(q.ids(), vec!["n1".to_string()]);
    let entry = q.entry("n1").unwrap();
    assert_eq!(entry.reason, "defense_timeout");
    assert_eq!(entry.at, 200.0);
}

#[test]
fn promote_unknown_id_idempotent() {
    let mut q = QuarantineState::new();
    assert!(q.promote("ghost")); // 幂等 true
    assert!(!q.is_quarantined("ghost"));
    assert!(q.ids().is_empty());
}

#[test]
fn ids_ascending_snapshot() {
    let mut q = QuarantineState::new();
    q.quarantine("b", "r", "s", 1.0);
    q.quarantine("a", "r", "s", 2.0);
    q.quarantine("c", "r", "s", 3.0);
    assert_eq!(
        q.ids(),
        vec!["a".to_string(), "b".to_string(), "c".to_string()]
    );
    // 空状态 → 空向量
    let empty = QuarantineState::new();
    assert!(empty.ids().is_empty());
}

// ── protected ───────────────────────────────────────────────────────────────
#[test]
fn is_protected_truth_table() {
    // 三值真值：true / "true" / 1 → true；其余 false
    assert!(is_protected(Some(&ProtFlag::Bool(true))));
    assert!(is_protected(Some(&ProtFlag::Str("true".to_string()))));
    assert!(is_protected(Some(&ProtFlag::Int(1))));
    assert!(!is_protected(None));
    assert!(!is_protected(Some(&ProtFlag::Str("false".to_string()))));
    assert!(!is_protected(Some(&ProtFlag::Str("0".to_string()))));
    // Python `in (True,"true",1)` 中字符串 "1" 亦为 false（≠ 整数 1）
    assert!(!is_protected(Some(&ProtFlag::Str("1".to_string()))));
    assert!(!is_protected(Some(&ProtFlag::Bool(false))));
    assert!(!is_protected(Some(&ProtFlag::Int(0))));
}

#[test]
fn protected_predicates_false_when_protected() {
    // 受保护节点：不剪、不合并、不自动归档（三个谓词均 false）
    let protected = Some(ProtFlag::Bool(true));
    assert!(!may_prune(protected.as_ref()));
    assert!(!may_merge(protected.as_ref()));
    assert!(!may_auto_archive(protected.as_ref()));
    // 未受保护：允许（true）
    assert!(may_prune(None));
    assert!(may_merge(None));
    assert!(may_auto_archive(None));
}

// ── 候选审批 ───────────────────────────────────────────────────────────────
#[test]
fn approve_pending_to_approved() {
    let mut c = Candidate::new("key1");
    approve(&mut c, "OntologyType", 42.0).unwrap();
    assert_eq!(c.status(), CandidateStatus::Approved);
    assert_eq!(c.approved_to(), Some("OntologyType"));
    assert_eq!(c.decided_at(), Some(42.0));
}

#[test]
fn reject_pending_to_rejected() {
    let mut c = Candidate::new("key1");
    reject(&mut c, 7.0).unwrap();
    assert_eq!(c.status(), CandidateStatus::Rejected);
    assert_eq!(c.decided_at(), Some(7.0));
}

#[test]
fn approve_reject_non_pending_err() {
    // 终态不可再推进
    let mut a = Candidate::new("key1");
    approve(&mut a, "T", 1.0).unwrap();
    assert!(approve(&mut a, "T2", 2.0).is_err());
    assert!(reject(&mut a, 3.0).is_err());

    let mut r = Candidate::new("key2");
    reject(&mut r, 1.0).unwrap();
    assert!(reject(&mut r, 2.0).is_err());
    assert!(approve(&mut r, "T", 3.0).is_err());
}

#[test]
fn approved_collection_only_approved() {
    let mut c1 = Candidate::new("k1");
    let mut c2 = Candidate::new("k2");
    let c3 = Candidate::new("k3");
    approve(&mut c1, "T", 1.0).unwrap();
    reject(&mut c2, 2.0).unwrap();
    // k3 保持 pending
    let approved: Vec<_> = [&c1, &c2, &c3]
        .into_iter()
        .filter(|c| c.status() == CandidateStatus::Approved)
        .map(|c| c.key())
        .collect();
    assert_eq!(approved, vec!["k1"]);
}

// ── 确定性 ──────────────────────────────────────────────────────────────────
#[test]
fn deterministic_given_same_now() {
    let mut q1 = QuarantineState::new();
    let mut q2 = QuarantineState::new();
    for (id, ts) in [("b", 1.0), ("a", 2.0), ("c", 3.0)] {
        q1.quarantine(id, "defense", "defense", ts);
        q2.quarantine(id, "defense", "defense", ts);
    }
    assert_eq!(q1, q2);

    let mut c1 = Candidate::new("key");
    let mut c2 = Candidate::new("key");
    approve(&mut c1, "T", 9.0).unwrap();
    approve(&mut c2, "T", 9.0).unwrap();
    assert_eq!(c1, c2);
}
