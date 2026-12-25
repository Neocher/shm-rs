//! M3 版本链：fact 双时态取代 + property 8 版链（复用 04 shm-model 公开类型）。

use shm_model::{AtomicFact, FactId, PropertyVersion, VersionChain, apply_supersession};

use crate::error::PipelineError;
use crate::pipeline::WriteContext;
use crate::step::{PipelineStep, StepOutcome, WriteStepId};

/// 双时态取代计划（纯函数产出，供后续写路径落库）。
#[derive(Debug, Clone, PartialEq)]
pub struct SupersessionPlan {
    /// `(旧 fact id, superseded_at, superseded_by = 新 fact id)`。
    pub superseded: Vec<(FactId, f64, FactId)>,
    /// 新 fact 记血缘（`created_at` 最大的被作废旧 fact id）。
    pub new_supersedes: Option<FactId>,
}

/// fact 双时态取代（对齐 `create_atomic_fact` L927-952，含 `_fact_supersede_enabled` 门）。
///
/// `enabled=false` → 空计划；`enabled=true` 时对同 `(subject, predicate)` 且
/// `object != new.object` 的 active 旧值打作废，新 fact 记 `supersedes = created_at 最大`。
/// 复用 04 `shm_model::fact::apply_supersession`（同逻辑，本函数仅加 enabled 门 + 计划形状）。
pub fn plan_fact_supersession(
    active_facts: &[AtomicFact],
    new_fact: &AtomicFact,
    now: f64,
    enabled: bool,
) -> SupersessionPlan {
    if !enabled {
        return SupersessionPlan {
            superseded: Vec::new(),
            new_supersedes: None,
        };
    }
    let outcome = apply_supersession(active_facts, new_fact, now);
    SupersessionPlan {
        superseded: outcome
            .to_mark_superseded
            .iter()
            .map(|(id, at)| (id.clone(), *at, new_fact.id().clone()))
            .collect(),
        new_supersedes: outcome.new_supersedes,
    }
}

/// 属性版本追加（复用 04 `VersionChain::push`，超过 8 版裁剪最旧、保留最新 8 版）。
pub fn append_property_version(chain: &VersionChain, pv: PropertyVersion) -> VersionChain {
    chain.push(pv)
}

/// 步骤 10：版本链（fact 分支 = `plan_fact_supersession`；property 分支 = `append_property_version`）。
///
/// 两个纯函数为公开 API，供后续存储写路径消费；本步骤为顺序接线（`Continue`），
/// 不 fail、不短路。
pub struct VersionChainStep;

impl VersionChainStep {
    pub fn new() -> Self {
        Self
    }
}

impl Default for VersionChainStep {
    fn default() -> Self {
        Self::new()
    }
}

impl PipelineStep for VersionChainStep {
    fn id(&self) -> WriteStepId {
        WriteStepId::VersionChain
    }
    fn run(&self, _ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        Ok(StepOutcome::Continue)
    }
}
