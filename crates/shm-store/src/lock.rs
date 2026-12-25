//! 写优先公平锁（对齐 `overgraph_store.py:560 _WriterPriorityLock`）。
//!
//! 不变量（写优先）：
//! - RLock 重入：同线程 owner + depth 嵌套 acquire 不死锁；
//! - `bind_writer(ident)` 绑定写线程 ident，`acquire` 按调用线程自动判定读写者；
//! - 空闲 + 写者 → 无条件入场；读者仅当 `writers_waiting == 0` 才入场（让行等待中的写者）；
//! - 非持有者 `release` → panic（对齐 Python `RuntimeError`）。

use std::collections::HashSet;
use std::sync::{Condvar, Mutex};
use std::thread::ThreadId;
use std::time::Duration;

/// 锁内部状态（单 `Mutex` + `Condvar` 保护）。
#[derive(Default)]
struct LockState {
    /// 当前持有线程（重入时同一线程）。
    owner: Option<ThreadId>,
    /// 重入深度。
    depth: u32,
    /// 正在等待的写者数（读者据此让行）。
    writers_waiting: u32,
    /// 绑定的写线程 ident 集合。
    writers: HashSet<ThreadId>,
}

/// 写优先公平锁。
pub struct WriterPriorityLock {
    state: Mutex<LockState>,
    cond: Condvar,
}

impl Default for WriterPriorityLock {
    fn default() -> Self {
        Self::new()
    }
}

impl WriterPriorityLock {
    /// 新建空闲锁。
    pub fn new() -> Self {
        Self {
            state: Mutex::new(LockState::default()),
            cond: Condvar::new(),
        }
    }

    /// 绑定写线程 ident；`None` 时绑定当前线程（便捷默认）。
    ///
    /// 被绑定的线程在 `acquire` 时按写者处理（空闲时无条件入场）。
    pub fn bind_writer(&self, ident: Option<ThreadId>) {
        let tid = ident.unwrap_or_else(|| std::thread::current().id());
        self.state.lock().unwrap().writers.insert(tid);
    }

    /// 获取锁；返回是否成功（超时 false）。
    ///
    /// 同一线程重入直接 depth+1 成功；写者空闲无条件入场；
    /// 读者仅当 `writers_waiting == 0` 才入场。
    pub fn acquire(&self, timeout: Option<Duration>) -> bool {
        let tid = std::thread::current().id();
        let mut st = self.state.lock().unwrap();
        if st.owner == Some(tid) {
            st.depth += 1;
            return true;
        }
        let is_writer = st.writers.contains(&tid);
        loop {
            if st.owner.is_none() && (is_writer || st.writers_waiting == 0) {
                st.owner = Some(tid);
                st.depth = 1;
                return true;
            }
            if is_writer {
                st.writers_waiting += 1;
            }
            st = match timeout {
                Some(d) => {
                    let (mut guard, res) = self.cond.wait_timeout(st, d).unwrap();
                    if res.timed_out() {
                        if is_writer {
                            guard.writers_waiting -= 1;
                        }
                        return false;
                    }
                    guard
                }
                None => self.cond.wait(st).unwrap(),
            };
            if is_writer {
                st.writers_waiting -= 1;
            }
        }
    }

    /// 释放锁；非持有者调用 → panic。
    pub fn release(&self) {
        let tid = std::thread::current().id();
        let mut st = self.state.lock().unwrap();
        if st.owner != Some(tid) {
            panic!("WriterPriorityLock::release called by non-owner thread");
        }
        st.depth -= 1;
        if st.depth == 0 {
            st.owner = None;
            self.cond.notify_all();
        }
    }
}
