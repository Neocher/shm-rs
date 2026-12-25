//! M3 版本链 / supersession 测试（TASK-20261224-15 §4-B：7 组 + §4-C：2 组）。

use shm_engine::{
    ConflictRevokeStep, DefenseChecker, DefensePrecheckStep, DefenseVerdict, NoopStep,
    PIPELINE_ORDER, PipelineOutcome, PipelineStep, Record, RpeGateStep, SsmClassifier, SsmGateStep,
    Strategy, TauRegisterStep, VersionChainStep, WritePipeline, WriteRequest, WriteStepId,
    append_property_version, plan_fact_supersession,
};
use shm_model::{AtomicFact, EntityId, PropertyVersion, PropertyVersionId, VersionChain};

fn fact(s: &str, p: &str, o: &str, created_at: f64) -> AtomicFact {
    AtomicFact::new(s, p, o, "2024-01-01", "ep", 1.0, created_at).unwrap()
}

fn pv(valid_from: f64) -> PropertyVersion {
    PropertyVersion::new(
        PropertyVersionId(format!("pv-{valid_from}")),
        EntityId("ent".to_string()),
        "attr".to_string(),
        format!("v{valid_from}"),
        valid_from,
    )
}

// ── B 组：版本链 / supersession ────────────────────────────────────

/// 9. 单条 active 旧 fact（object 不同）→ 1 条作废 + `new_supersedes` 指向它。
#[test]
fn plan_single_active_fact() {
    let old = fact("subj", "pred", "old", 1.0);
    let new = fact("subj", "pred", "new", 2.0);
    let plan = plan_fact_supersession(std::slice::from_ref(&old), &new, 100.0, true);
    assert_eq!(plan.superseded.len(), 1);
    assert_eq!(plan.superseded[0].0, old.id().clone());
    assert_eq!(plan.superseded[0].1, 100.0);
    assert_eq!(plan.superseded[0].2, new.id().clone());
    assert_eq!(plan.new_supersedes, Some(old.id().clone()));
}

/// 10. 多条旧 fact → 全部作废，`new_supersedes` = `created_at` 最大那条。
#[test]
fn plan_multiple_old_facts() {
    let old1 = fact("subj", "pred", "o1", 1.0);
    let old2 = fact("subj", "pred", "o2", 3.0);
    let new = fact("subj", "pred", "new", 5.0);
    let plan = plan_fact_supersession(&[old1.clone(), old2.clone()], &new, 100.0, true);
    assert_eq!(plan.superseded.len(), 2);
    assert_eq!(plan.new_supersedes, Some(old2.id().clone()));
}

/// 11. `object` 相同 → 空计划（幂等）。
#[test]
fn plan_idempotent_same_object() {
    let old = fact("subj", "pred", "same", 1.0);
    let new = fact("subj", "pred", "same", 2.0);
    let plan = plan_fact_supersession(std::slice::from_ref(&old), &new, 100.0, true);
    assert!(plan.superseded.is_empty());
    assert_eq!(plan.new_supersedes, None);
}

/// 12. `enabled=false` → 空计划。
#[test]
fn plan_disabled_empty() {
    let old = fact("subj", "pred", "old", 1.0);
    let new = fact("subj", "pred", "new", 2.0);
    let plan = plan_fact_supersession(std::slice::from_ref(&old), &new, 100.0, false);
    assert!(plan.superseded.is_empty());
    assert_eq!(plan.new_supersedes, None);
}

/// 13. `append_property_version` 连续 9 版 → `len()==8`，最旧 1 版被裁、最新 8 版保留。
#[test]
fn append_nine_versions_prunes_to_eight() {
    let mut chain = VersionChain::empty();
    for i in 0..9 {
        chain = append_property_version(&chain, pv(i as f64));
    }
    assert_eq!(chain.len(), 8);
    assert_eq!(chain.versions()[0].value, "v1");
    assert_eq!(chain.versions()[7].value, "v8");
}

/// 14. 0 / 1 / 8 / 9 版边界。
#[test]
fn version_chain_boundaries() {
    assert_eq!(VersionChain::empty().len(), 0);

    let mut c1 = VersionChain::empty();
    c1 = append_property_version(&c1, pv(0.0));
    assert_eq!(c1.len(), 1);

    let mut c8 = VersionChain::empty();
    for i in 0..8 {
        c8 = append_property_version(&c8, pv(i as f64));
    }
    assert_eq!(c8.len(), 8); // 未裁

    let c9 = append_property_version(&c8, pv(8.0));
    assert_eq!(c9.len(), 8); // 裁 1
    assert_eq!(c9.versions()[0].value, "v1");
    assert_eq!(c9.versions()[7].value, "v8");
}

/// 15. 链断裂：作废后 active 集不含被作废旧 fact（`object` 相同者仍在 active）。
#[test]
fn superseded_excludes_active_same_object() {
    let same_obj = fact("subj", "pred", "new", 1.0); // object == new.object → 不废
    let diff_obj = fact("subj", "pred", "diff", 2.0); // object != new.object → 废
    let new = fact("subj", "pred", "new", 3.0);
    let plan = plan_fact_supersession(&[same_obj.clone(), diff_obj.clone()], &new, 100.0, true);
    let ids: Vec<_> = plan
        .superseded
        .iter()
        .map(|(id, _, _)| id.clone())
        .collect();
    assert!(ids.contains(&diff_obj.id().clone())); // object 不同 → 作废
    assert!(!ids.contains(&same_obj.id().clone())); // object 相同 → 仍 active
}

// ── C 组：步骤接线 ────────────────────────────────────────────────

fn rec(id: &str) -> Record {
    Record {
        id: id.to_string(),
        version: 1,
        created_at: 0.0,
        props: Vec::new(),
    }
}

/// 16. 新增步骤 `id()` 正确注册（`PIPELINE_ORDER` 已锁，此处只确认 id）。
#[test]
fn step_ids_registered() {
    let c = ConflictRevokeStep::new(None, 0, rec("inc"), Strategy::Lww);
    assert_eq!(c.id(), WriteStepId::ConflictRevoke);
    assert_eq!(VersionChainStep::new().id(), WriteStepId::VersionChain);
}

struct Keep;
impl SsmClassifier for Keep {
    fn should_keep(&self, _len: usize, _fp: bool) -> bool {
        true
    }
}

struct Allow;
impl DefenseChecker for Allow {
    fn pre_check(&self, _c: &str, _s: &str) -> DefenseVerdict {
        DefenseVerdict::Allow
    }
}

/// 17. 全链路（14 门控 + 本任务两步）顺序执行不遗漏、不重复。
#[test]
fn full_pipeline_order() {
    let steps: Vec<Box<dyn PipelineStep>> = PIPELINE_ORDER
        .iter()
        .map(|&id| match id {
            WriteStepId::TauRegister => Box::new(TauRegisterStep::new()) as Box<dyn PipelineStep>,
            WriteStepId::SsmGate => {
                Box::new(SsmGateStep::new(Box::new(Keep))) as Box<dyn PipelineStep>
            }
            WriteStepId::RpeGate => {
                Box::new(RpeGateStep::with_enabled(true)) as Box<dyn PipelineStep>
            }
            WriteStepId::DefensePrecheck => {
                Box::new(DefensePrecheckStep::new(Box::new(Allow))) as Box<dyn PipelineStep>
            }
            WriteStepId::ConflictRevoke => {
                Box::new(ConflictRevokeStep::new(None, 0, rec("inc"), Strategy::Lww))
                    as Box<dyn PipelineStep>
            }
            WriteStepId::VersionChain => Box::new(VersionChainStep::new()) as Box<dyn PipelineStep>,
            _ => Box::new(NoopStep::new(id)) as Box<dyn PipelineStep>,
        })
        .collect();

    let p = WritePipeline::new(steps).unwrap();
    let req = WriteRequest {
        content: "c".to_string(),
        source: "s".to_string(),
        force_promote: false,
    };
    let out = p.run(&req).unwrap();
    assert_eq!(out, PipelineOutcome::Created);
    assert_eq!(p.sink().executed, PIPELINE_ORDER.to_vec());
}
