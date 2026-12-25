//! 编排层错误（显式错误，无静默吞错）。

use std::fmt;

/// 管线错误。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipelineError {
    /// 步骤 id 序列非 `PIPELINE_ORDER`（缺步 / 重排 / 重复 / 长度不符）。
    OrderViolation(String),
    /// 写队列满（对齐 503「write queue busy」）。
    WriteQueueBusy,
    /// 底层存储错误（事务 stage/commit 失败等）。
    Store(String),
    /// 防御 block / 超时 fail-closed（403「blocked_by_defense」，不落库）。
    BlockedByDefense { reason: String },
}

impl fmt::Display for PipelineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PipelineError::OrderViolation(s) => write!(f, "pipeline order violation: {s}"),
            PipelineError::WriteQueueBusy => write!(f, "write queue busy"),
            PipelineError::Store(s) => write!(f, "store error: {s}"),
            PipelineError::BlockedByDefense { reason } => {
                write!(f, "blocked by defense: {reason}")
            }
        }
    }
}

impl std::error::Error for PipelineError {}
