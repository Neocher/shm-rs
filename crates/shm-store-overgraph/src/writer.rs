//! 单写者闭环：`WriterQueue`（task 12 冻结，双优先级+FIFO+背压+优雅关闭）
//! 包 `OverGraphStore`，形成「enqueue → drain → execute」写闭环。
//!
//! - `submit(op, prio)` → 入队（满/低准入/关闭 → `QueueError`，不静默丢）。
//! - `drain_and_apply()` → 按 FIFO 取出全部待写 op，逐 `WriteOp.query` 调
//!   `store.execute`（第一个失败即返回 `Err`，已执行的 op 保留（非原子批量））。
//! - `shutdown(drain)` → 透传队列优雅关闭；`shutdown(true)` 保留残留可排空。

use std::time::Duration;

use shm_store::{Priority, QueueError, Store, StoreError, WriteOp, WriterQueue};

use crate::store::OverGraphStore;

/// 单写者：队列 + 后端。`drain_and_apply` 是唯一写执行点（单写线程语义）。
pub struct StoreWriter {
    queue: WriterQueue,
    store: OverGraphStore,
}

impl StoreWriter {
    /// 新建（`low_max < capacity`）。
    pub fn new(
        capacity: usize,
        low_max: usize,
        probe_timeout: Duration,
        store: OverGraphStore,
    ) -> Self {
        Self {
            queue: WriterQueue::new(capacity, low_max, probe_timeout),
            store,
        }
    }

    /// 入队（带优先级）；满/低准入 → `QueueError::Full`，关闭 → `QueueError::Closed`。
    pub fn submit(&self, op: WriteOp, prio: Priority) -> Result<(), QueueError> {
        self.queue.enqueue_prio(op, prio)
    }

    /// 取出全部待写 op 并逐条执行；返回执行条数。首错即返回（不继续执行后续 op）。
    pub fn drain_and_apply(&mut self) -> Result<usize, StoreError> {
        let ops = self.queue.drain();
        let n = ops.len();
        for op in ops {
            self.store.execute(&op.query)?;
        }
        Ok(n)
    }

    /// 优雅关闭；`drain=true` 保留残留（可被最终 drain 排空），`false` 丢弃。
    pub fn shutdown(&self, drain: bool) {
        self.queue.shutdown(drain);
    }

    /// 队列容量。
    pub fn capacity(&self) -> usize {
        self.queue.capacity()
    }

    /// 队列当前长度。
    pub fn size(&self) -> usize {
        self.queue.size()
    }

    /// 探活：仅工作线程明确死亡返回 `Dead`。
    pub fn probe(&self) -> shm_store::WorkerHealth {
        self.queue.probe()
    }

    /// 取出后端（shutdown 后读取用）。
    pub fn into_store(self) -> OverGraphStore {
        self.store
    }

    /// 后端可变借用（读取/计数用）。
    pub fn store_mut(&mut self) -> &mut OverGraphStore {
        &mut self.store
    }
}
