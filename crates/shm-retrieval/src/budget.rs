//! SHM-RS M4 检索预算/降级编排（对齐 `api/routes/search.py` / `retrieval/query_router.py::_run_steps`）。
//!
//! 分阶段预算检查 + partial 截断 + `degraded` 降级。纯函数、零 IO、零外部依赖（仅 std）。
//!
//! - 预算默认 [`DEFAULT_RETRIEVE_BUDGET_S`] = 3.0（SDD/任务单权威；Python 现网 6.0 为漂移）。
//! - 时钟经 [`Clock`] trait 注入，测试用 [`ManualClock`]（`AtomicU64` 存 `f64::to_bits`，无真实 sleep）。
//! - `budget_s <= 0` → 关闭预算守卫，全部阶段照常执行、`degraded=false`。
//! - 预算耗尽 → 跳过剩余阶段、保留已得结果、`degraded=true`，**永不返回 Err**（不 5xx 的结构保证）。

use std::sync::atomic::{AtomicU64, Ordering};

use crate::fusion::FusedItem;

/// 检索预算默认值（秒）。任务单/SDD 权威 = 3.0；Python 现网 `_RETRIEVE_TIMEOUT=6.0` 为漂移。
pub const DEFAULT_RETRIEVE_BUDGET_S: f64 = 3.0;

/// 可注入时钟（单调秒）。测试用 [`ManualClock`]，避免真实 `sleep`、无 flaky。
pub trait Clock: Send + Sync {
    fn now_s(&self) -> f64;
}

/// 手动时钟（测试/确定性用）。`Clock: Send + Sync` 要求下不能用 `Cell<f64>`（非 `Sync`），
/// 改用 `AtomicU64`（`f64::to_bits`/`from_bits` 存读秒），语义不变。
pub struct ManualClock {
    t: AtomicU64,
}

impl ManualClock {
    pub fn new(t0: f64) -> Self {
        Self {
            t: AtomicU64::new(t0.to_bits()),
        }
    }

    pub fn set(&self, t: f64) {
        self.t.store(t.to_bits(), Ordering::Relaxed);
    }
}

impl Clock for ManualClock {
    fn now_s(&self) -> f64 {
        f64::from_bits(self.t.load(Ordering::Relaxed))
    }
}

/// `strategy_used` 闭域（对齐任务单「取值闭域」）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Strategy {
    Auto,
    TauFirst,
    VectorFirst,
    Hybrid,
}

impl Strategy {
    /// 原样值 → 闭域。空/`None`/`"auto"` → `Auto`；精确匹配 → 对应；其余（未知）→ `Auto`（不 Err）。
    /// 对齐 Python `_level_from_strategy`：未知策略静默回落、绝不 422。
    pub fn from_raw(s: Option<&str>) -> Strategy {
        match s {
            None => Strategy::Auto,
            Some("") => Strategy::Auto,
            Some("auto") => Strategy::Auto,
            Some("tau_first") => Strategy::TauFirst,
            Some("vector_first") => Strategy::VectorFirst,
            Some("hybrid") => Strategy::Hybrid,
            Some(_) => Strategy::Auto,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Strategy::Auto => "auto",
            Strategy::TauFirst => "tau_first",
            Strategy::VectorFirst => "vector_first",
            Strategy::Hybrid => "hybrid",
        }
    }
}

/// 检索阶段（分阶段预算检查的粒度）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetrievalStage {
    Fusion,
    Rerank,
    Expansion,
}

/// 检索阶段固定顺序（对齐 17/18 编排：fusion → rerank → expansion）。
const STAGE_ORDER: [RetrievalStage; 3] = [
    RetrievalStage::Fusion,
    RetrievalStage::Rerank,
    RetrievalStage::Expansion,
];

/// 固定六字段响应（成功形状，无状态码/无 Err——不 5xx 的结构保证）。
#[derive(Debug, Clone, PartialEq)]
pub struct RetrievalResponse {
    pub query: String,
    pub strategy_used: Strategy,
    pub results: Vec<FusedItem>,
    /// 恒 `== results.len()`（含 degraded 时）。
    pub total_found: usize,
    /// 毫秒，2 位小数（实际已消耗时间，非预算值）。
    pub latency_ms: f64,
    pub degraded: bool,
}

/// 分阶段执行 + 预算检查。`run_stage` 由调用方提供（本 crate 只编排、不重实现融合/rerank/扩展）。
///
/// - 每阶段执行前检查 `clock.now_s() - start < budget_s`；耗尽则跳过该阶段及后续全部，
///   `degraded=true`，返回已累积结果（partial）。
/// - `budget_s <= 0` → 守卫关闭（对齐 Python `total_step_budget_s <= 0`），全部阶段照常执行。
/// - 永不返回 `Err`（超时不构成错误；真正的 5xx 决策留给上层 HTTP 层）。
///
/// 单调时钟假设：不处理时间回退（回退由调用方保证不发生）。
pub fn retrieve_with_budget(
    query: &str,
    strategy: Strategy,
    budget_s: f64,
    clock: &dyn Clock,
    mut run_stage: impl FnMut(RetrievalStage) -> Vec<FusedItem>,
) -> RetrievalResponse {
    let start = clock.now_s();
    let guard_off = budget_s <= 0.0;

    let mut results: Vec<FusedItem> = Vec::new();
    let mut degraded = false;

    for stage in STAGE_ORDER {
        if !guard_off && clock.now_s() - start >= budget_s {
            // 预算耗尽（严格 `<` 语义：elapsed == budget_s 亦跳过），跳过本阶段及后续全部。
            degraded = true;
            break;
        }
        results.extend(run_stage(stage));
    }

    let elapsed = clock.now_s() - start;
    let latency_ms = (elapsed * 1000.0 * 100.0).round() / 100.0;

    RetrievalResponse {
        query: query.to_string(),
        strategy_used: strategy,
        total_found: results.len(),
        results,
        latency_ms,
        degraded,
    }
}
