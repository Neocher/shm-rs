//! R6 — `/health` dream 字段的共享快照（调度线程写 ↔ `AppContext` 读）。
//!
//! `DreamShared` 内部是 `Arc<Mutex<DreamState>>`（`Clone` 即共享同一状态），可跨线程、
//! 跨 crate 传递（shm-server 的调度线程与 shm-http 的 `health()` 共用同一实例）。
//! 复用 `shm_engine::dream` 的纯函数 `check_and_trigger` / `finish`；零时钟、零 IO。
//!
//! 漂移（见 TASK-20261228-20 design §5）：D1 accum 触发休眠（无写路径调用
//! `record_new_nodes`）；D2 三项覆盖参数只记录不实现；D3「dream run」无 8 步业务；
//! D4 `write_queue` 恒 `{}`；D5 `last_dream_time`（f64）与 `timestamp`（u64）双时钟；
//! D6 初始 `last_run_time = last_activity_time = 启动时刻`（不实现 6h 启动兜底）。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use shm_engine::dream::{
    DreamSchedulerConfig, SchedulerState, TriggerMode, check_and_trigger, finish, trigger_explicit,
};

use crate::dream_run::{DreamDataSource, EmptyDreamDataSource};

/// 调度共享状态：engine 纯状态 + 成功运行计数 + 是否跑过（决定 `last_dream_time`
/// 输出 `null` 还是数字）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DreamState {
    pub scheduler: SchedulerState,
    pub run_count: u64,
    /// 是否至少完成过一轮 dream（`false` → `/health` 的 `last_dream_time` 为 `null`）。
    pub has_run: bool,
}

impl Default for DreamState {
    fn default() -> Self {
        Self {
            scheduler: SchedulerState {
                last_run_time: 0.0,
                last_activity_time: 0.0,
                new_node_count: 0,
                is_running: false,
            },
            run_count: 0,
            has_run: false,
        }
    }
}

/// `/health` 读取的快照（只暴露对外三键需要的值）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DreamSnapshot {
    pub running: bool,
    pub last_dream_time: Option<f64>,
    pub run_count: u64,
}

/// dream 共享状态（`Clone` 共享同一 `Arc<Mutex<_>>` 与同一 `Arc<dyn DreamDataSource>`）。
#[derive(Clone)]
pub struct DreamShared {
    inner: Arc<Mutex<DreamState>>,
    /// 调度器可用性（`false` → `/memories/dream/trigger`、`/dream/reset` 503）。
    /// 生产恒 `true`；`unavailable()` 仅测试/降级路径使用。
    available: Arc<AtomicBool>,
    /// R8W-3（孔明裁定 A）：dream 数据源（默认 `EmptyDreamDataSource`；生产为
    /// `OverGraphDreamDataSource`）。trigger/reset 与调度线程共用同一 source。
    source: Arc<dyn DreamDataSource>,
}

impl std::fmt::Debug for DreamShared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DreamShared")
            .field("available", &self.is_available())
            .field("state", &self.state())
            .finish()
    }
}

impl Default for DreamShared {
    fn default() -> Self {
        // 默认可用 + 零时钟起点（与 -20 的 `DreamState::default()` 数值一致）。
        Self::new(0.0)
    }
}

impl DreamShared {
    /// 以启动时刻初始化：`last_run_time = last_activity_time = start`
    /// （A2：首轮受 `min_interval` 门限，t+min_interval 才能首次 idle；D6）。
    pub fn new(start: f64) -> Self {
        Self {
            inner: Arc::new(Mutex::new(DreamState {
                scheduler: SchedulerState {
                    last_run_time: start,
                    last_activity_time: start,
                    new_node_count: 0,
                    is_running: false,
                },
                run_count: 0,
                has_run: false,
            })),
            available: Arc::new(AtomicBool::new(true)),
            source: Arc::new(EmptyDreamDataSource),
        }
    }

    /// 注入 dream 数据源（构造期 builder；默认 `EmptyDreamDataSource`）。
    pub fn with_source(mut self, source: Arc<dyn DreamDataSource>) -> Self {
        self.source = source;
        self
    }

    /// 设置 dream 数据源（就地替换本 `DreamShared` 句柄的 source）。
    pub fn set_source(&mut self, source: Arc<dyn DreamDataSource>) {
        self.source = source;
    }

    /// 当前 dream 数据源（`Arc` 克隆；trigger/reset 用）。
    pub fn source(&self) -> Arc<dyn DreamDataSource> {
        Arc::clone(&self.source)
    }

    /// 调度器不可用构造（`/health` 照常读快照；trigger/reset → 503）。
    pub fn unavailable() -> Self {
        let shared = Self::new(0.0);
        shared.available.store(false, Ordering::SeqCst);
        shared
    }

    /// 调度器是否可用（生产恒 `true`）。
    pub fn is_available(&self) -> bool {
        self.available.load(Ordering::SeqCst)
    }

    /// 显式触发（包 engine `trigger_explicit`）：`is_running=false` → 置位返
    /// `Some(Explicit)`；已运行 → `None`（拒绝，绝不并发重叠）。
    pub fn trigger_explicit(&self) -> Option<TriggerMode> {
        let mut s = self.lock();
        trigger_explicit(&mut s.scheduler)
    }

    /// 强制停止：只清 `is_running`（不碰 `last_run_time` / `new_node_count` /
    /// `last_activity_time`，区别于 `abort` 的 `finish` 全量重置）。
    pub fn force_stop(&self) {
        self.lock().scheduler.is_running = false;
    }

    /// 取锁（中毒 → `into_inner`，不 panic；硬要求 3）。
    fn lock(&self) -> MutexGuard<'_, DreamState> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// 触发判定（确定性纯调用，不起线程）：`Some(mode)` 时 `is_running` 已置 `true`。
    pub fn tick(&self, now: f64, cfg: &DreamSchedulerConfig) -> Option<TriggerMode> {
        let mut s = self.lock();
        check_and_trigger(&mut s.scheduler, now, cfg)
    }

    /// 一轮成功完成：`finish`（释放 `is_running` + Python `finally` 语义）+ 计数 + 记
    /// `has_run`。
    pub fn complete(&self, now: f64) {
        let mut s = self.lock();
        finish(&mut s.scheduler, now);
        s.run_count += 1;
        s.has_run = true;
    }

    /// 一轮失败/panic：只 `finish` 释放 `is_running` 与间隔门，不计数（线程存活）。
    pub fn abort(&self, now: f64) {
        let mut s = self.lock();
        finish(&mut s.scheduler, now);
    }

    /// 写路径累计新节点（`new_node_count += count`）；本任务无调用方（D1）。
    pub fn record_new_nodes(&self, count: usize) {
        let mut s = self.lock();
        s.scheduler.new_node_count += count;
    }

    /// 写/节点创建刷新最近活动时间（`SchedulerState.last_activity_time` 语义）；本任务
    /// 无调用方，R6 写路径接线后生效。
    pub fn record_activity(&self, now: f64) {
        let mut s = self.lock();
        s.scheduler.last_activity_time = now;
    }

    /// 当前是否正在运行。
    pub fn is_running(&self) -> bool {
        self.lock().scheduler.is_running
    }

    /// 状态副本（测试/诊断用）。
    pub fn state(&self) -> DreamState {
        *self.lock()
    }

    /// `/health` 快照。`last_dream_time` 仅在成功跑过一轮后为 `Some(last_run_time)`。
    pub fn snapshot(&self) -> DreamSnapshot {
        let s = self.lock();
        DreamSnapshot {
            running: s.scheduler.is_running,
            last_dream_time: if s.has_run {
                Some(s.scheduler.last_run_time)
            } else {
                None
            },
            run_count: s.run_count,
        }
    }
}
