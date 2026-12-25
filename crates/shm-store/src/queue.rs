//! 单写者队列：有界 + 双优先级 + FIFO(seq) + 低准入闸 + 探活 + 优雅关闭。
//!
//! 对齐 `core/write_queue.py` `WriteQueue`（不变量 1:1，机制规格性重写）：
//! - 有界 `size ≤ capacity`，满 / 低准入 → `Err(QueueError::Full)`（不静默丢、不越界）；
//! - 双优先级 High(0)/Low(1)，同优先级 FIFO（`VecDeque` 自然序），High 全先于 Low；
//! - 低准入闸：`Low && size ≥ low_max` → `Err`（`low_max < capacity` 为 High 预留）；
//! - 重入：写线程上下文内 `enqueue_prio` 同步直排（绕过满/低准入闸，防死锁）；
//! - 探活：`probe()` 仅在工作线程明确死亡（`mark_dead`）返回 `Dead`，空闲/慢写不误判；
//! - 优雅关闭：`shutdown(drain)` 关闭后 `enqueue` → `Err(Closed)`，drain 仍可取残留。

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::error::QueueError;
use crate::writer::WriteOp;

/// 入队优先级（对齐 v5.40 `priority`，High=0 / Low=1）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Priority {
    High,
    Low,
}

/// 工作线程健康状态（探活结果）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerHealth {
    Alive,
    Dead,
}

/// 队列内部状态。
struct QueueState {
    high: VecDeque<WriteOp>,
    low: VecDeque<WriteOp>,
    capacity: usize,
    low_max: usize,
    closed: bool,
}

impl QueueState {
    fn len(&self) -> usize {
        self.high.len() + self.low.len()
    }
}

/// 心跳（探活用：记录最近一次活动时间）。
struct Heartbeat {
    last: Instant,
}

thread_local! {
    /// 写线程上下文标记（`with_write_context` 期间为真，重入入队走同步直排）。
    static IN_WRITE_CONTEXT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// 单写者队列。
pub struct WriterQueue {
    state: Mutex<QueueState>,
    heartbeat: Mutex<Heartbeat>,
    worker_dead: AtomicBool,
    probe_timeout: Duration,
}

impl WriterQueue {
    /// 新建队列；`low_max < capacity`（为 High 预留容量）。
    pub fn new(capacity: usize, low_max: usize, probe_timeout: Duration) -> Self {
        assert!(low_max < capacity, "low_max must be < capacity");
        Self {
            state: Mutex::new(QueueState {
                high: VecDeque::new(),
                low: VecDeque::new(),
                capacity,
                low_max,
                closed: false,
            }),
            heartbeat: Mutex::new(Heartbeat {
                last: Instant::now(),
            }),
            worker_dead: AtomicBool::new(false),
            probe_timeout,
        }
    }

    /// 入队（带优先级）；满 / 低准入 → `Err(Full)`，关闭 → `Err(Closed)`。
    ///
    /// 写线程上下文内（`with_write_context`）同步直排，绕过满/低准入闸。
    pub fn enqueue_prio(&self, op: WriteOp, prio: Priority) -> Result<(), QueueError> {
        let reentrant = IN_WRITE_CONTEXT.with(|c| c.get());
        let mut st = self.state.lock().unwrap();
        if reentrant {
            self.push_locked(&mut st, op, prio);
            self.touch();
            return Ok(());
        }
        if st.closed {
            return Err(QueueError::Closed);
        }
        if st.len() >= st.capacity {
            return Err(QueueError::Full);
        }
        if prio == Priority::Low && st.len() >= st.low_max {
            return Err(QueueError::Full);
        }
        self.push_locked(&mut st, op, prio);
        self.touch();
        Ok(())
    }

    fn push_locked(&self, st: &mut QueueState, op: WriteOp, prio: Priority) {
        match prio {
            Priority::High => st.high.push_back(op),
            Priority::Low => st.low.push_back(op),
        }
    }

    /// 单消费者：High 全先、同优先级 FIFO（seq 即入队序）。
    pub fn drain(&mut self) -> Vec<WriteOp> {
        let mut st = self.state.lock().unwrap();
        let mut ops: Vec<WriteOp> = st.high.drain(..).collect();
        ops.extend(st.low.drain(..));
        self.touch();
        ops
    }

    /// 队列容量。
    pub fn capacity(&self) -> usize {
        self.state.lock().unwrap().capacity
    }

    /// 当前长度（≤ capacity 恒成立）。
    pub fn size(&self) -> usize {
        self.state.lock().unwrap().len()
    }

    /// 探活：仅当工作线程明确死亡（`mark_dead`）返回 `Dead`；空闲/慢写（心跳停滞）→ `Alive`（不误判）。
    pub fn probe(&self) -> WorkerHealth {
        if self.worker_dead.load(Ordering::SeqCst) {
            WorkerHealth::Dead
        } else {
            WorkerHealth::Alive
        }
    }

    /// 优雅关闭；`drain=true` 保留残留（可被最终 `drain` 排空），`false` 直接丢弃。
    ///
    /// 关闭后 `enqueue_prio` → `Err(Closed)`。
    pub fn shutdown(&self, drain: bool) {
        let mut st = self.state.lock().unwrap();
        st.closed = true;
        if !drain {
            st.high.clear();
            st.low.clear();
        }
    }

    /// 显式进入写线程上下文执行闭包（单写者消费循环用；测试重入路径用）。
    ///
    /// 期间 `enqueue_prio` 同步直排（绕过满/低准入闸）。
    pub fn with_write_context<F, R>(&self, f: F) -> R
    where
        F: FnOnce() -> R,
    {
        IN_WRITE_CONTEXT.with(|c| {
            let old = c.get();
            c.set(true);
            let r = f();
            c.set(old);
            r
        })
    }

    /// 更新心跳（producer 入队 / 消费者 drain / 显式探活 `heartbeat`）。
    fn touch(&self) {
        self.heartbeat.lock().unwrap().last = Instant::now();
    }

    /// 显式探活：真实 worker 周期调用记录活动；空闲队列不探活也不判死。
    pub fn heartbeat(&self) {
        self.touch();
    }

    /// 标记工作线程明确死亡（真实 worker 退出时调用；测试钩子模拟线程死亡）。
    ///
    /// 仅在 `mark_dead` 之后 `probe()` 才返回 `Dead`。
    pub fn mark_dead(&self) {
        self.worker_dead.store(true, Ordering::SeqCst);
    }

    /// 心跳是否停滞（距上次活动超过 `probe_timeout`）——「慢」观测，不参与死亡判定。
    pub fn heartbeat_stale(&self) -> bool {
        self.heartbeat.lock().unwrap().last.elapsed() > self.probe_timeout
    }
}

impl crate::writer::SingleWriter for WriterQueue {
    fn enqueue(&self, op: WriteOp) -> Result<(), QueueError> {
        self.enqueue_prio(op, Priority::High)
    }

    fn capacity(&self) -> usize {
        self.capacity()
    }

    fn size(&self) -> usize {
        self.size()
    }

    fn drain(&mut self) -> Vec<WriteOp> {
        self.drain()
    }
}
