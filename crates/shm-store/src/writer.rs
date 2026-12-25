//! 单写者队列 trait：背压 + FIFO（对齐 `WriteQueue` 单写线程 + 503）。

use crate::error::QueueError;
use crate::query::Query;

/// 队列中的一条写操作。
#[derive(Debug, Clone, PartialEq)]
pub struct WriteOp {
    /// 该写操作要执行的 typed query（backend 消费执行）。
    pub query: Query,
}

/// 单写者队列：`enqueue` 背压（满/超时显式 `Err`，503 语义）+ FIFO `drain`。
pub trait SingleWriter {
    /// 入队；满/超时 → 显式 `Err`（不静默丢）。
    fn enqueue(&self, op: WriteOp) -> Result<(), QueueError>;
    /// 队列容量。
    fn capacity(&self) -> usize;
    /// 当前长度。
    fn size(&self) -> usize;
    /// 按 FIFO 顺序取出全部待写操作。
    fn drain(&mut self) -> Vec<WriteOp>;
}
