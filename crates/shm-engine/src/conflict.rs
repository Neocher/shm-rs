//! M3 冲突撤销（OCC 乐观锁 + 三策略消解，对齐 `core/write_reconciler.py`）。
//!
//! 语义 1:1 对齐 `ConflictDetector.check` / `StrategyResolver.resolve_*`，机制规格性重写：
//! `detect` 的「从库读当前版本」抽象为 `expected_version` 入参 + `check` 纯比对；读库由
//! 后续存储写路径提供。分区计票 + 迟滞（`schema_evolver`）不在此（属 Dream RESOLVE）。

use std::sync::{Arc, Mutex};

use crate::error::PipelineError;
use crate::pipeline::WriteContext;
use crate::step::{PipelineStep, StepOutcome, WriteStepId};

/// 消解策略（对齐 `write_reconciler.py` `Strategy`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Strategy {
    /// 时间戳覆盖旧。
    Lww,
    /// 属性级合并：同名取新、异名叠加。
    Merge,
    /// 实体级叠加：保留所有版本。
    Additive,
}

/// OCC 消解所需的轻量记录（不引 04 `Conflict` 落库类型）。
#[derive(Debug, Clone, PartialEq)]
pub struct Record {
    pub id: String,
    pub version: u64,
    pub created_at: f64,
    pub props: Vec<(String, String)>,
}

/// 冲突消解结果（对齐 `WriteReconciler.resolve` 返回的 `{resolved, conflict}` 子集）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictOutcome {
    /// 是否有冲突被消解。
    pub resolved: bool,
    /// 是否检测到冲突。
    pub conflict: bool,
    /// 消解后保留的记录 id（无冲突 = 透传 incoming；冲突 = 消解后的赢家）。
    pub winner_id: String,
}

/// OCC 版本检查：`current == expected` 无冲突（对齐 `ConflictDetector.check`）。
pub fn check(current_version: u64, expected_version: u64) -> bool {
    current_version == expected_version
}

/// LWW：`incoming.created_at >= current.created_at` → incoming 覆盖（保留其 id/version），否则保留 current。
///
/// 对齐 `StrategyResolver.resolve_lww`（`write_reconciler.py:131`）。design §4-A-2 明确
/// 「返回 incoming（id/version 保留）」：incoming 胜出时**原样返回 incoming**（含边界 `>=`），
/// 不复刻 Python `resolved["id"] = current id` 的字段改写。
pub fn resolve_lww(current: &Record, incoming: &Record) -> Record {
    if incoming.created_at >= current.created_at {
        incoming.clone()
    } else {
        current.clone()
    }
}

/// Merge：属性级合并。同名取 incoming 值（`incoming.created_at >= current.created_at` 时），
/// 异名叠加；`id`/`version` 保留 current；`created_at` 取较早者（对齐 `resolve_merge`）。
pub fn resolve_merge(current: &Record, incoming: &Record) -> Record {
    let mut merged = current.clone();
    for (name, value) in &incoming.props {
        match merged.props.iter_mut().find(|(n, _)| n == name) {
            Some((_, existing)) => {
                if incoming.created_at >= current.created_at {
                    *existing = value.clone();
                }
            }
            None => merged.props.push((name.clone(), value.clone())),
        }
    }
    merged.created_at = current.created_at.min(incoming.created_at);
    merged
}

/// Additive：保留全部版本（`[current, incoming]`，顺序稳定）。
///
/// 对齐 `StrategyResolver.resolve_additive` 的「保留所有版本」语义；design §2.1 以
/// `Vec<Record>` 表达（替代 Python 的 `_additive_versions` 列表字段）。
pub fn resolve_additive(current: &Record, incoming: &Record) -> Vec<Record> {
    vec![current.clone(), incoming.clone()]
}

/// 步骤 7：冲突撤销。`run` 不 fail、不短路（短路线由 `WritePipeline` 编排）；
/// 消解结果写入 `sink` 供观测。
pub struct ConflictRevokeStep {
    /// `None` = 节点不存在 → 视为「新建」不冲突（对齐 `detect` 的 `node is None`）。
    current: Option<Record>,
    expected_version: u64,
    incoming: Record,
    strategy: Strategy,
    sink: Arc<Mutex<Option<ConflictOutcome>>>,
}

impl ConflictRevokeStep {
    pub fn new(
        current: Option<Record>,
        expected_version: u64,
        incoming: Record,
        strategy: Strategy,
    ) -> Self {
        Self {
            current,
            expected_version,
            incoming,
            strategy,
            sink: Arc::new(Mutex::new(None)),
        }
    }

    /// 最近一次 `run` 的消解结果（未运行则为 `None`）。
    pub fn outcome(&self) -> Option<ConflictOutcome> {
        self.sink.lock().unwrap().clone()
    }
}

impl PipelineStep for ConflictRevokeStep {
    fn id(&self) -> WriteStepId {
        WriteStepId::ConflictRevoke
    }
    fn run(&self, _ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        let conflict = match &self.current {
            None => false,
            Some(cur) => !check(cur.version, self.expected_version),
        };
        let outcome = if !conflict {
            ConflictOutcome {
                resolved: false,
                conflict: false,
                winner_id: self.incoming.id.clone(),
            }
        } else {
            let cur = self.current.as_ref().expect("conflict implies current");
            let winner_id = match self.strategy {
                Strategy::Lww => resolve_lww(cur, &self.incoming).id.clone(),
                Strategy::Merge => resolve_merge(cur, &self.incoming).id.clone(),
                Strategy::Additive => resolve_additive(cur, &self.incoming)[0].id.clone(),
            };
            ConflictOutcome {
                resolved: true,
                conflict: true,
                winner_id,
            }
        };
        *self.sink.lock().unwrap() = Some(outcome);
        Ok(StepOutcome::Continue)
    }
}
