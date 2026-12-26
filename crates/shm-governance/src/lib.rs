//! shm-governance — M6 治理纯函数/纯状态（TASK-20261224-26）。
//!
//! 零依赖叶子 crate（纯 std），零 IO、零时钟（`now` 注入），无 Verus、零 TRUSTED。
//! 4 个模块：`source_trust`（source_type 闭域 + direct 降级）、`quarantine`
//! （隔离状态）、`protected`（保护标志判定 + 三条保护不变量）、`approval`
//! （候选审批态机）。IO 接线（governance ↔ store/engine）留 M6 后续。
//!
//! 27 增 `audit`（BLAKE3 审计链校验纯核心）+ `stream`（流式读取 IO，与纯核心分离）。
//! 28 增 `evolution_guard`（bootstrap CI 门 + 0.15 回滚阈值，手写 MT19937）。
//! 29 增 `versioning`（参数集版本 + 回滚 = 配置切换）+ `migration`（schema 迁移编排模型）。

pub mod approval;
pub mod audit;
pub mod evolution_guard;
pub mod migration;
pub mod protected;
pub mod quarantine;
pub mod source_trust;
pub mod stream;
pub mod versioning;

/// 治理层错误（闭域/非法输入显式 Err，无静默收敛）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GovernanceError {
    /// `SourceType::from_str` 未知值（对齐 Pydantic 422）。
    UnknownSourceType(String),
    /// 候选态机非法推进（非 Pending 再 approve/reject）/ 非 active 版本 supersede。
    InvalidState { key: String },
    /// 参数集版本 `param_hash` 不在注册表中。
    VersionNotFound { hash: String },
    /// 回滚目标 `to_version` 不在 `hash` 的版本链中。
    VersionNotInLineage {
        hash: String,
        to_version: u64,
        lineage: Vec<u64>,
    },
    /// schema 版本号未知（迁移 `build_plan`）。
    UnknownSchemaVersion(u32),
}

pub use approval::{Candidate, CandidateStatus, approve, reject};
pub use migration::{MigrationOp, MigrationPlan, MigrationStep, build_plan, invert, is_reversible};
pub use protected::{ProtFlag, is_protected, may_auto_archive, may_merge, may_prune};
pub use quarantine::{QuarantineEntry, QuarantineState};
pub use source_trust::{SourceType, resolve_source_type};
pub use versioning::{
    EvidenceSnapshot, EvolutionParams, GovernanceAuditEntry, ParamVersion, VersionRegistry,
    active_version, audit_entry, create, head, lineage, rollback_to, supersede,
};
