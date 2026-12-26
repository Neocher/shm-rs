//! 存储层错误（显式错误，无静默降级）。

use std::fmt;

use shm_model::ModelError;

/// 图存储错误。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    /// 模型不变量违规（写操作会破坏 shm-model 不变量，显式拒绝）。
    Model(ModelError),
    /// 目标节点/边不存在。
    NotFound(String),
    /// 未知 label（label 字符串无法映射到 `NodeLabel`/`EdgeLabel`，显式报错不静默丢）。
    UnknownLabel(String),
    /// 其它存储错误（backend 专用）。
    Other(String),
}

/// 事务错误。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxError {
    /// 事务已提交/回滚，不可再 stage。
    AlreadyFinished,
    /// commit 底层失败。
    Commit(String),
    /// rollback 底层失败。
    Rollback(String),
}

/// 单写者队列错误。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueError {
    /// 队列满（对齐 `write.py` 503「write queue busy」，不静默丢）。
    Full,
    /// 入队超时。
    Timeout,
    /// 队列已关闭（shutdown 后入队，对齐 `WriteQueueClosedError`）。
    Closed,
}

/// 向量索引错误。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexError {
    /// 维度不匹配。
    DimensionMismatch { expected: usize, got: usize },
    /// 未找到。
    NotFound(String),
    /// 向量非法（非有限分量 / 零范数），带 id + 原因。
    InvalidVector(String),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::Model(e) => write!(f, "model invariant: {e}"),
            StoreError::NotFound(s) => write!(f, "not found: {s}"),
            StoreError::UnknownLabel(s) => write!(f, "unknown label: {s}"),
            StoreError::Other(s) => write!(f, "store error: {s}"),
        }
    }
}

impl fmt::Display for TxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TxError::AlreadyFinished => write!(f, "transaction already finished"),
            TxError::Commit(s) => write!(f, "commit failed: {s}"),
            TxError::Rollback(s) => write!(f, "rollback failed: {s}"),
        }
    }
}

impl fmt::Display for QueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueueError::Full => write!(f, "write queue full"),
            QueueError::Timeout => write!(f, "enqueue timed out"),
            QueueError::Closed => write!(f, "write queue closed"),
        }
    }
}

impl fmt::Display for IndexError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IndexError::DimensionMismatch { expected, got } => {
                write!(f, "dimension mismatch: expected {expected}, got {got}")
            }
            IndexError::NotFound(s) => write!(f, "index not found: {s}"),
            IndexError::InvalidVector(s) => write!(f, "invalid vector: {s}"),
        }
    }
}

impl std::error::Error for StoreError {}
impl std::error::Error for TxError {}
impl std::error::Error for QueueError {}
impl std::error::Error for IndexError {}
