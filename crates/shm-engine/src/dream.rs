//! TASK-20261224-24 — Dream 调度状态机纯函数。
//!
//! 触发判定（`check_and_trigger`）抽纯函数（`now` 注入），只做
//! idle/accum/explicit 三触发 + 间隔门，无并发重叠由 `is_running` Safety 保证。
//! 8 步顺序 `DREAM_ORDER` 固定。零 IO、零时钟、零外部依赖、test-backed。

/// 触发模式（本任务只落 idle/accum/explicit；冲突/候选/写压力/失败退避不纳入）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerMode {
    Idle,
    Accum,
    Explicit,
}

/// Dream 调度配置（对齐 config/defaults.yaml 与 SDD）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DreamSchedulerConfig {
    /// 空闲触发阈值（秒）：`idle_time > idle_timeout` 触发（严格 `>`）。
    pub idle_timeout_seconds: f64,
    /// 累积触发阈值（新节点数）：`new_node_count >= accum_threshold` 触发。
    pub accum_threshold: usize,
    /// 最小间隔（秒）：`now - last_run_time < min_interval` 时拒绝触发（严格 `<`）。
    pub min_interval_seconds: f64,
}

impl Default for DreamSchedulerConfig {
    fn default() -> Self {
        Self {
            idle_timeout_seconds: 300.0,
            accum_threshold: 200,
            min_interval_seconds: 600.0,
        }
    }
}

/// 调度状态机状态（纯数据，`now` 由调用方注入）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SchedulerState {
    /// 上次梦境运行完成时间（秒）；0.0 表示从未运行。
    pub last_run_time: f64,
    /// 最近活动时间戳（写/节点创建时刷新）。
    pub last_activity_time: f64,
    /// 累积新节点数。
    pub new_node_count: usize,
    /// 是否正在运行（无并发重叠 Safety 载体）。
    pub is_running: bool,
}

/// 纯触发判定：`now` 注入，不取系统时钟。返回触发模式或 None。
///
/// Safety：`is_running == true` 或间隔未到 → `None`（绝不并发重叠）。
/// 优先级：间隔门 → idle（严格 `>`）→ accum（`>=`）。
pub fn check_and_trigger(
    state: &mut SchedulerState,
    now: f64,
    cfg: &DreamSchedulerConfig,
) -> Option<TriggerMode> {
    if state.is_running {
        return None;
    }
    if now - state.last_run_time < cfg.min_interval_seconds {
        return None;
    }
    let idle_time = now - state.last_activity_time;
    if idle_time > cfg.idle_timeout_seconds {
        state.is_running = true;
        return Some(TriggerMode::Idle);
    }
    if state.new_node_count >= cfg.accum_threshold {
        state.is_running = true;
        return Some(TriggerMode::Accum);
    }
    None
}

/// 显式触发（API 调用）：`is_running` 时拒绝，否则置位并返回 `Some(Explicit)`。
pub fn trigger_explicit(state: &mut SchedulerState) -> Option<TriggerMode> {
    if state.is_running {
        return None;
    }
    state.is_running = true;
    Some(TriggerMode::Explicit)
}

/// 梦境完成：置 `is_running=false`、`last_run_time=now`、`new_node_count=0`、
/// `last_activity_time=now`（Python `finally` 语义）。
pub fn finish(state: &mut SchedulerState, now: f64) {
    state.is_running = false;
    state.last_run_time = now;
    state.new_node_count = 0;
    state.last_activity_time = now;
}

/// Dream 8 步（SDD §2.6），封闭枚举。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DreamStep {
    Gather,
    Cluster,
    Synthesize,
    OntologyEvolve,
    Prune,
    Resolve,
    Persist,
    Audit,
}

/// 固定 8 步顺序（GATHER → CLUSTER → SYNTHESIZE → 本体演化 → PRUNE → RESOLVE → PERSIST → AUDIT）。
pub const DREAM_ORDER: [DreamStep; 8] = [
    DreamStep::Gather,
    DreamStep::Cluster,
    DreamStep::Synthesize,
    DreamStep::OntologyEvolve,
    DreamStep::Prune,
    DreamStep::Resolve,
    DreamStep::Persist,
    DreamStep::Audit,
];
