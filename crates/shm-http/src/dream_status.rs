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

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::JoinHandle;

use shm_engine::dream::{
    DreamSchedulerConfig, SchedulerState, TriggerMode, check_and_trigger, finish, trigger_explicit,
};

use crate::dream_run::{DreamDataSource, EmptyDreamDataSource};
use crate::dream_summary::CommunitySummarizer;

/// 一个后台 dream job（可跨线程的一次性闭包）。
pub type DreamJob = Box<dyn FnOnce() + Send + 'static>;

/// 可注入的 spawn 抽象（默认 [`thread_spawner`]；测试注入同步/捕获 spawner）。
pub type DreamSpawner = Arc<dyn Fn(DreamJob) + Send + Sync>;

/// 默认生产 spawner：`std::thread::spawn`（detached）。
pub fn thread_spawner() -> DreamSpawner {
    Arc::new(|job| {
        std::thread::spawn(job);
    })
}

/// 测试用同步 spawner：在调用线程内立即执行（无真线程、无 sleep）。
pub fn sync_spawner() -> DreamSpawner {
    Arc::new(|job| job())
}

/// 生产用可 join 的 spawner：记录每个后台 job 的 `JoinHandle`，进程收尾时按序 join
/// （R9-4 硬要求 2：serve 退出后、close() 之前 join 显式 dream 后台 job）。
#[derive(Clone, Default)]
pub struct DreamBackground {
    handles: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl std::fmt::Debug for DreamBackground {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DreamBackground")
            .field("pending", &self.pending())
            .finish()
    }
}

impl DreamBackground {
    /// 新建空追踪器。
    pub fn new() -> Self {
        Self::default()
    }

    /// 返回追踪 spawner：每个 job 起独立线程并把 `JoinHandle` 记入共享表。
    pub fn spawner(&self) -> DreamSpawner {
        let handles = Arc::clone(&self.handles);
        Arc::new(move |job| {
            let handle = std::thread::spawn(job);
            handles
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(handle);
        })
    }

    /// 有界 join 全部已派发后台 job（按派发顺序 join；job 结束前阻塞）。
    pub fn join_all(&self) {
        let pending: Vec<JoinHandle<()>> = {
            let mut g = self.handles.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *g)
        };
        for handle in pending {
            let _ = handle.join();
        }
    }

    /// 已派发但尚未 join 的 job 数（观测/测试用）。
    pub fn pending(&self) -> usize {
        self.handles.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
}

/// 调度共享状态：engine 纯状态 + 成功运行计数 + 是否跑过（决定 `last_dream_time`
/// 输出 `null` 还是数字）+ 受理 epoch（stale-run 守卫）+ 最近后台错误（仅进程内观测）。
#[derive(Debug, Clone, PartialEq)]
pub struct DreamState {
    pub scheduler: SchedulerState,
    pub run_count: u64,
    /// 是否至少完成过一轮 dream（`false` → `/health` 的 `last_dream_time` 为 `null`）。
    pub has_run: bool,
    /// 受理计数：每次 `begin_explicit` 受理 +1、永不复用（dream_id 后缀 + stale 守卫）。
    pub run_epoch: u64,
    /// 最近一次后台失败原因（`complete` 清除；不暴露 /health 键）。
    pub last_error: Option<String>,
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
            run_epoch: 0,
            last_error: None,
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
    /// R9-4：后台 job 派发抽象（默认 `thread_spawner`；测试注入同步/捕获 spawner）。
    spawn: DreamSpawner,
    /// R9-5：生命周期状态的文件侧车（`None` → 不落盘；`with_state_file` 注入）。
    state_file: Option<PathBuf>,
    /// 分组摘要（默认 `None` = 不调用 LLM）。
    summarizer: Option<Arc<dyn CommunitySummarizer>>,
    /// 进程收尾：后台 job 不再发起新的 LLM 请求。
    stopping: Arc<AtomicBool>,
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
                run_epoch: 0,
                last_error: None,
            })),
            available: Arc::new(AtomicBool::new(true)),
            source: Arc::new(EmptyDreamDataSource),
            spawn: thread_spawner(),
            state_file: None,
            summarizer: None,
            stopping: Arc::new(AtomicBool::new(false)),
        }
    }

    /// R9-5：注入文件侧车路径并在构造期 `load_state`（fail-open）覆盖持久字段。
    ///
    /// 加载后硬置 `is_running=false`、`run_epoch=0`；`has_run=false` 时忽略文件
    /// `last_run_time` 用 `start`（见 [`crate::dream_persist::load_state`]）。
    pub fn with_state_file(mut self, path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        let start = self.lock().scheduler.last_run_time;
        let loaded = crate::dream_persist::load_state(&path, start);
        {
            let mut s = self.lock();
            s.run_count = loaded.run_count;
            s.has_run = loaded.has_run;
            s.scheduler.last_run_time = loaded.last_run_time;
            s.scheduler.last_activity_time = loaded.last_activity_time;
            s.scheduler.new_node_count = loaded.new_node_count;
            s.scheduler.is_running = false;
            s.run_epoch = 0;
            s.last_error = None;
        }
        self.state_file = Some(path);
        self
    }

    /// R9-5：锁内取持久字段快照（释放锁后由 [`Self::persist`] 做 IO）。
    fn snapshot_for_persist(&self) -> crate::dream_persist::DreamStateFile {
        let s = self.lock();
        crate::dream_persist::DreamStateFile {
            version: crate::dream_persist::DREAM_STATE_VERSION,
            run_count: s.run_count,
            last_run_time: s.scheduler.last_run_time,
            last_activity_time: s.scheduler.last_activity_time,
            has_run: s.has_run,
            new_node_count: s.scheduler.new_node_count,
        }
    }

    /// R9-5：锁外落盘（`state_file` 为 `None` 短路；失败只 `eprintln!`，fail-open，
    /// 不置 `last_error`、不阻塞 dream）。
    fn persist(&self) {
        let Some(path) = self.state_file.clone() else {
            return;
        };
        let state = self.snapshot_for_persist();
        if let Err(e) = crate::dream_persist::write_state_file(&path, &state) {
            eprintln!("dream state persist failed ({}): {e}", path.display());
        }
    }

    /// 注入后台 job spawner（构造期 builder；默认 [`thread_spawner`]）。
    pub fn with_spawner(mut self, spawn: DreamSpawner) -> Self {
        self.spawn = spawn;
        self
    }

    /// 派发一个后台 job（经注入 spawner）。
    pub fn spawn(&self, job: DreamJob) {
        (self.spawn)(job);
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

    /// 启用分组摘要（构造期 builder）。
    pub fn with_summarizer(mut self, summarizer: Arc<dyn CommunitySummarizer>) -> Self {
        self.summarizer = Some(summarizer);
        self
    }

    /// 已启用的分组摘要。
    pub fn summarizer(&self) -> Option<Arc<dyn CommunitySummarizer>> {
        self.summarizer.clone()
    }

    /// 进程收尾时调用：进行中的 job 尽快收口。
    pub fn begin_stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
    }

    /// 这一轮是否该提前收口（进程收尾，或已被 reset 取代）。
    pub fn is_cancelled(&self, epoch: u64) -> bool {
        self.stopping.load(Ordering::SeqCst) || self.current_epoch() != epoch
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
    /// 不 bump `run_epoch`（R9-4：受理计数只由 [`Self::begin_explicit`] 递增；测试预置用）。
    pub fn trigger_explicit(&self) -> Option<TriggerMode> {
        let mut s = self.lock();
        trigger_explicit(&mut s.scheduler)
    }

    /// 显式 trigger/reset 受理（R9-4）：**锁内原子**判 `is_running` → 置位 + `run_epoch += 1`
    /// → 返回 `Some(epoch)`；已运行 → `None`（不 bump、不置位）。
    pub fn begin_explicit(&self) -> Option<u64> {
        let mut s = self.lock();
        if s.scheduler.is_running {
            return None;
        }
        s.scheduler.is_running = true;
        s.run_epoch += 1;
        Some(s.run_epoch)
    }

    /// 当前受理 epoch（已运行拒绝分支的 dream_id 后缀；调度线程 idle 跑时可能为 0）。
    pub fn current_epoch(&self) -> u64 {
        self.lock().run_epoch
    }

    /// 强制停止：只清 `is_running`（不碰 `last_run_time` / `new_node_count` /
    /// `last_activity_time`，区别于 `abort` 的 `finish` 全量重置）。
    pub fn force_stop(&self) {
        self.lock().scheduler.is_running = false;
    }

    /// 后台 reset 的**锁内原子**受理（R9-4 返修 B2 / 孔明补充 1）：单次加锁内
    /// `{ 若 is_running → 清为 false；is_running = true；run_epoch += 1；返回新 epoch }`。
    ///
    /// 等价于 `force_stop()` + `begin_explicit()` 合并为同一把锁（两次加锁时调度线程
    /// `tick_with_epoch` 可在两锁之间抢到 `is_running` → `begin_explicit()` 返回 `None`
    /// → reset 不推进 epoch、不派发新 job）。不动 `last_run_time` / `last_error`。
    pub fn begin_reset(&self) -> u64 {
        let mut s = self.lock();
        if s.scheduler.is_running {
            s.scheduler.is_running = false;
        }
        s.scheduler.is_running = true;
        s.run_epoch += 1;
        s.run_epoch
    }

    /// 取锁（中毒 → `into_inner`，不 panic；硬要求 3）。
    fn lock(&self) -> MutexGuard<'_, DreamState> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// 触发判定（确定性纯调用，不起线程）：`Some(mode)` 时 `is_running` 已置 `true`。
    pub fn tick(&self, now: f64, cfg: &DreamSchedulerConfig) -> Option<TriggerMode> {
        self.tick_with_epoch(now, cfg).map(|(mode, _)| mode)
    }

    /// 同 [`Self::tick`]，但**同一把锁内**返回当前 `run_epoch`（R9-4 硬要求 3：调度线程
    /// idle dream 完成路径用捕获的 epoch 走 `complete_if_epoch`，被 reset 取代则 no-op）。
    pub fn tick_with_epoch(
        &self,
        now: f64,
        cfg: &DreamSchedulerConfig,
    ) -> Option<(TriggerMode, u64)> {
        let mut s = self.lock();
        let mode = check_and_trigger(&mut s.scheduler, now, cfg)?;
        Some((mode, s.run_epoch))
    }

    /// 一轮成功完成：`finish`（释放 `is_running` + Python `finally` 语义）+ 计数 + 记
    /// `has_run` + 清 `last_error`（不校验 epoch；调度线程/既有单测直用）。
    pub fn complete(&self, now: f64) {
        {
            let mut s = self.lock();
            finish(&mut s.scheduler, now);
            s.run_count += 1;
            s.has_run = true;
            s.last_error = None;
        }
        self.persist();
    }

    /// R9-4 硬要求 1/3：**锁内原子** epoch 守卫的 complete —— `run_epoch != epoch` →
    /// `false` 且零副作用（不 finish、不计数、不清 last_error）；相等 → complete 并返 `true`。
    pub fn complete_if_epoch(&self, epoch: u64, now: f64) -> bool {
        {
            let mut s = self.lock();
            if s.run_epoch != epoch {
                return false;
            }
            finish(&mut s.scheduler, now);
            s.run_count += 1;
            s.has_run = true;
            s.last_error = None;
        }
        self.persist();
        true
    }

    /// 一轮失败/panic：只 `finish` 释放 `is_running` 与间隔门，不计数（线程存活）。
    pub fn abort(&self, now: f64) {
        {
            let mut s = self.lock();
            finish(&mut s.scheduler, now);
        }
        self.persist();
    }

    /// R9-4 硬要求 1：**锁内原子** epoch 守卫的 abort —— epoch 不符 → `false` 零副作用。
    pub fn abort_if_epoch(&self, epoch: u64, now: f64) -> bool {
        {
            let mut s = self.lock();
            if s.run_epoch != epoch {
                return false;
            }
            finish(&mut s.scheduler, now);
        }
        self.persist();
        true
    }

    /// 记录最近后台错误（epoch 守卫版：旧 job 不得写新 epoch 的 `last_error`）。
    pub fn record_error_if_epoch(&self, epoch: u64, msg: &str) -> bool {
        let mut s = self.lock();
        if s.run_epoch != epoch {
            return false;
        }
        s.last_error = Some(msg.to_string());
        true
    }

    /// 记录最近后台错误（无 epoch 守卫；测试/诊断用）。
    pub fn record_error(&self, msg: &str) {
        self.lock().last_error = Some(msg.to_string());
    }

    /// 最近一次后台失败原因（`None` = 最近一轮成功或从未失败）。
    pub fn last_error(&self) -> Option<String> {
        self.lock().last_error.clone()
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
        self.lock().clone()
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
