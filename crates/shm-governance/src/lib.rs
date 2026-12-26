//! shm-governance — M6 治理纯函数/纯状态（TASK-20261224-26）。
//!
//! 零依赖叶子 crate（纯 std），零 IO、零时钟（`now` 注入），无 Verus、零 TRUSTED。
//! 4 个模块：`source_trust`（source_type 闭域 + direct 降级）、`quarantine`
//! （隔离状态）、`protected`（保护标志判定 + 三条保护不变量）、`approval`
//! （候选审批态机）。IO 接线（governance ↔ store/engine）留 M6 后续。
//!
//! 27 增 `audit`（BLAKE3 审计链校验纯核心）+ `stream`（流式读取 IO，与纯核心分离）。
//! 28 增 `evolution_guard`（bootstrap CI 门 + 0.15 回滚阈值，手写 MT19937）。

pub mod approval;
pub mod audit;
pub mod evolution_guard;
pub mod protected;
pub mod quarantine;
pub mod source_trust;
pub mod stream;

/// 治理层错误（闭域/非法输入显式 Err，无静默收敛）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GovernanceError {
    /// `SourceType::from_str` 未知值（对齐 Pydantic 422）。
    UnknownSourceType(String),
    /// 候选态机非法推进（非 Pending 再 approve/reject）。
    InvalidState { key: String },
}

pub use approval::{Candidate, CandidateStatus, approve, reject};
pub use protected::{ProtFlag, is_protected, may_auto_archive, may_merge, may_prune};
pub use quarantine::{QuarantineEntry, QuarantineState};
pub use source_trust::{SourceType, resolve_source_type};
