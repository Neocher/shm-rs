//! 候选审批态机：`Pending → Approved | Rejected`（终态），推进为显式调用。
//!
//! 对齐 Python `core/ontology_staging.py` 的 `StagedCandidate.status` /
//! `_decide` / `promote` / `reject`。漂移：Python 用 `promoted`（§7-3），任务单/SDD 用
//! `approved`，Rust 采用 `approved` 一套（`approved_to`/`Approved`）；Python 无自动
//! 推进条件（promote/reject 均外部/人工驱动），Rust 态机同，推进为显式调用、无自动阈值。

use crate::GovernanceError;

/// 候选状态：`pending | approved | rejected`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateStatus {
    Pending,
    Approved,
    Rejected,
}

/// 候选条目（字段私有，经 getter 访问）。
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    key: String,
    status: CandidateStatus,
    approved_to: Option<String>,
    decided_at: Option<f64>,
}

impl Candidate {
    pub fn new(key: &str) -> Self {
        Self {
            key: key.to_string(),
            status: CandidateStatus::Pending,
            approved_to: None,
            decided_at: None,
        }
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn status(&self) -> CandidateStatus {
        self.status
    }

    pub fn approved_to(&self) -> Option<&str> {
        self.approved_to.as_deref()
    }

    pub fn decided_at(&self) -> Option<f64> {
        self.decided_at
    }
}

/// `Pending → Approved`，记录 `approved_to=ontology_type`、`decided_at=now`。
/// 非 Pending 再推进 → `Err`（终态不可逆）。
pub fn approve(c: &mut Candidate, ontology_type: &str, now: f64) -> Result<(), GovernanceError> {
    if c.status != CandidateStatus::Pending {
        return Err(GovernanceError::InvalidState { key: c.key.clone() });
    }
    c.status = CandidateStatus::Approved;
    c.approved_to = Some(ontology_type.to_string());
    c.decided_at = Some(now);
    Ok(())
}

/// `Pending → Rejected`，记录 `decided_at=now`。非 Pending 再推进 → `Err`。
pub fn reject(c: &mut Candidate, now: f64) -> Result<(), GovernanceError> {
    if c.status != CandidateStatus::Pending {
        return Err(GovernanceError::InvalidState { key: c.key.clone() });
    }
    c.status = CandidateStatus::Rejected;
    c.decided_at = Some(now);
    Ok(())
}
