//! 事务 trait：stage 批量编排 + commit/rollback（对齐 `WriteTxn.stage`/`commit`）。

use crate::error::TxError;
use crate::query::Query;

/// 事务：多语句原子编排；commit 原子生效，rollback 丢弃。
pub trait Transaction {
    /// 批量编排写操作（未 commit 前不可见）。
    fn stage(&mut self, ops: Vec<Query>) -> Result<(), TxError>;
    /// 原子提交全部 staged 操作。
    fn commit(self) -> Result<(), TxError>;
    /// 丢弃全部 staged 操作。
    fn rollback(self) -> Result<(), TxError>;
}

/// 事务状态（`InMemoryTx` 生命周期）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxState {
    /// 可 stage（未 commit/rollback）。
    Staging,
    /// 已 commit。
    Committed,
    /// 已 rollback。
    RolledBack,
}

/// 内存事务后端（测试 / 单写者联合断言用）。
///
/// `stage` 缓存 ops（不可见）；`commit` 一次性写入共享 sink（不可见→可见）；
/// `rollback` 丢弃。真实 OverGraph 事务属 M3，不复用也不冲突。
pub struct InMemoryTx {
    staged: Vec<Query>,
    state: TxState,
    sink: std::sync::Arc<std::sync::Mutex<Vec<Query>>>,
}

impl InMemoryTx {
    /// 绑定共享 sink 新建事务（sink 为 commit 后可见的「外部存储」）。
    pub fn new(sink: std::sync::Arc<std::sync::Mutex<Vec<Query>>>) -> Self {
        Self {
            staged: Vec::new(),
            state: TxState::Staging,
            sink,
        }
    }

    /// 当前状态。
    pub fn state(&self) -> TxState {
        self.state
    }

    /// 已 stage 的 op 数。
    pub fn staged_len(&self) -> usize {
        self.staged.len()
    }
}

impl Transaction for InMemoryTx {
    fn stage(&mut self, ops: Vec<Query>) -> Result<(), TxError> {
        if self.state != TxState::Staging {
            return Err(TxError::AlreadyFinished);
        }
        self.staged.extend(ops);
        Ok(())
    }

    fn commit(mut self) -> Result<(), TxError> {
        if self.state != TxState::Staging {
            return Err(TxError::AlreadyFinished);
        }
        let ops = std::mem::take(&mut self.staged);
        self.sink.lock().unwrap().extend(ops);
        self.state = TxState::Committed;
        Ok(())
    }

    fn rollback(mut self) -> Result<(), TxError> {
        if self.state != TxState::Staging {
            return Err(TxError::AlreadyFinished);
        }
        self.staged.clear();
        self.state = TxState::RolledBack;
        Ok(())
    }
}
