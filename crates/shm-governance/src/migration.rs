//! TASK-20261224-29 — SHM-RS M6 schema 迁移/回滚编排模型（只落编排，不做搬运）。
//!
//! `MigrationPlan`/`MigrationStep{ up, down, reversible }` 是可逆性标记 + 计划校验
//! 纯模型，供 M6/M8 接线。真实数据搬运（段/HNSW/manifest/WAL）是 SDD §170 内容，
//! 不在本 scope。

use crate::GovernanceError;

/// 迁移动作描述（真实 store 搬运留 M6/M8，不在此枚举内）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MigrationOp {
    Noop,
    Rewrite { from: String, to: String },
}

/// 迁移步骤。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationStep {
    pub step_id: u32,
    pub description: String,
    pub up: MigrationOp,
    /// 反向动作（`None` → 不可逆）。
    pub down: Option<MigrationOp>,
    pub reversible: bool,
}

impl MigrationStep {
    pub fn new(
        step_id: u32,
        description: String,
        up: MigrationOp,
        down: Option<MigrationOp>,
    ) -> Self {
        let reversible = down.is_some();
        Self {
            step_id,
            description,
            up,
            down,
            reversible,
        }
    }
}

/// 迁移计划。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationPlan {
    pub from_version: u32,
    pub to_version: u32,
    pub steps: Vec<MigrationStep>,
}

/// 已知 schema 版本号（序列化形状版本）。
pub const KNOWN_SCHEMA_VERSIONS: &[u32] = &[1, 2, 3];

/// 构建迁移计划：只支持相邻/已知版本区间；未知版本 → `Err(UnknownSchemaVersion)`；
/// 同版本 → 空计划（0 步）。
pub fn build_plan(from: u32, to: u32) -> Result<MigrationPlan, GovernanceError> {
    if from == to {
        return Ok(MigrationPlan {
            from_version: from,
            to_version: to,
            steps: Vec::new(),
        });
    }
    if !KNOWN_SCHEMA_VERSIONS.contains(&from) {
        return Err(GovernanceError::UnknownSchemaVersion(from));
    }
    if !KNOWN_SCHEMA_VERSIONS.contains(&to) {
        return Err(GovernanceError::UnknownSchemaVersion(to));
    }
    if from.abs_diff(to) == 1 {
        let step = MigrationStep::new(
            1,
            format!("schema v{from} → v{to}"),
            MigrationOp::Noop,
            Some(MigrationOp::Noop),
        );
        return Ok(MigrationPlan {
            from_version: from,
            to_version: to,
            steps: vec![step],
        });
    }
    // 非相邻（均为已知版本）——按「只支持相邻」拒绝；design 未为「非相邻」单独分配
    // 变体，复用 `UnknownSchemaVersion(to)`（§8 裁定仅 3 增量变体）。
    Err(GovernanceError::UnknownSchemaVersion(to))
}

/// 所有 step `reversible == true && down.is_some()`。
pub fn is_reversible(plan: &MigrationPlan) -> bool {
    plan.steps.iter().all(|s| s.reversible && s.down.is_some())
}

/// 反转方向（from↔to、steps 反序、up↔down）；任一不可逆 → `Err`。
pub fn invert(plan: &MigrationPlan) -> Result<MigrationPlan, GovernanceError> {
    if !is_reversible(plan) {
        return Err(GovernanceError::InvalidState {
            key: format!(
                "plan {} → {} 含不可逆 step",
                plan.from_version, plan.to_version
            ),
        });
    }
    let steps = plan
        .steps
        .iter()
        .rev()
        .map(|s| MigrationStep {
            step_id: s.step_id,
            description: s.description.clone(),
            up: s.down.clone().expect("is_reversible ⇒ down.is_some()"),
            down: Some(s.up.clone()),
            reversible: true,
        })
        .collect();
    Ok(MigrationPlan {
        from_version: plan.to_version,
        to_version: plan.from_version,
        steps,
    })
}
