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
