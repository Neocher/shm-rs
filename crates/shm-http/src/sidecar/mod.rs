//! R8W-3 sidecar 文件后端（TASK-20261229-03）。
//!
//! 三个 data_dir 派生的只读/追加侧车文件 + dream 真实数据源：
//! - [`audit`]：`audit_chain.json` 流式读 + O(1) 内存追加（governance BLAKE3 链）
//! - [`evidence`]：`evidence_tracker.json` 只读载入 → [`crate::EvidenceStats`]
//! - [`candidate`]：`dream_candidates/` 原子写候选（Python 字段名/格式对齐）
//! - [`dream_source`]：`OverGraphDreamDataSource`（GATHER 从 store 分页读非 archived EpisodeNode）
//!
//! 路径全部由 `data_dir` 派生（`shm-server::config::resolve_data_dir`），本模块不拼生产路径。

pub mod audit;
pub mod candidate;
pub mod dream_source;
pub mod evidence;

pub use audit::{AuditBackend, AuditChainFile, format_utc_timestamp, serialize_audit_block};
pub use candidate::FileDreamCandidateStore;
pub use dream_source::{DREAM_PAGE_LIMIT, DREAM_SCAN_LIMIT, OverGraphDreamDataSource};
pub use evidence::{EvidenceFile, EvidenceLoader};

use std::fmt;

/// sidecar IO/结构错误（`AuditBackend::append` 等返回）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SidecarError {
    /// 文件系统错误。
    Io(String),
    /// JSON 解析失败（如尾块损坏）。
    BadJson(String),
    /// 结构不合法（如不以 `]` 结尾 / 缺 `[`）。
    BadStructure(String),
}

impl fmt::Display for SidecarError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SidecarError::Io(s) => write!(f, "sidecar io error: {s}"),
            SidecarError::BadJson(s) => write!(f, "sidecar bad json: {s}"),
            SidecarError::BadStructure(s) => write!(f, "sidecar bad structure: {s}"),
        }
    }
}

impl std::error::Error for SidecarError {}
