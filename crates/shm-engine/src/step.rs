//! 步骤 id + 权威顺序常量 + 步骤 trait + 内置最小/占位步骤。

use std::sync::{Arc, Mutex};

use shm_store::{
    InMemoryTx, NodeLabel, Props, Query, QueueError, SingleWriter, Transaction, WriteOp,
    WriterQueue,
};

use crate::error::PipelineError;
use crate::pipeline::WriteContext;

/// 12 个原子步（封闭枚举，固定顺序）。
///
/// SDD §2.4 权威定序：双门控（τ 注册 + SSM）为 2 个原子步，
/// 抽取/消歧/版本链为 3 个原子步，合计 12 步。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum WriteStepId {
    TauRegister,
    SsmGate,
    RpeGate,
    DefensePrecheck,
    OntologyValidate,
    WriteQueue,
    ConflictRevoke,
    ExtractFacts,
    Disambiguate,
    VersionChain,
    AsyncEmbedding,
    HyperedgeCreate,
}

/// 权威顺序（`WritePipeline::new` 据此做构造期顺序强校验）。
pub const PIPELINE_ORDER: [WriteStepId; 12] = [
    WriteStepId::TauRegister,
    WriteStepId::SsmGate,
    WriteStepId::RpeGate,
    WriteStepId::DefensePrecheck,
    WriteStepId::OntologyValidate,
    WriteStepId::WriteQueue,
    WriteStepId::ConflictRevoke,
    WriteStepId::ExtractFacts,
    WriteStepId::Disambiguate,
    WriteStepId::VersionChain,
    WriteStepId::AsyncEmbedding,
    WriteStepId::HyperedgeCreate,
];

/// 单步产出：继续，或短路（后续步不执行）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepOutcome {
    Continue,
    ShortCircuit { reason: &'static str },
}

/// 可替换步骤（每步实现 `run`；步骤算法留 M3 后续子任务）。
pub trait PipelineStep: Send + Sync {
    /// 本步 id（须与 `PIPELINE_ORDER` 对应位置一致）。
    fn id(&self) -> WriteStepId;
    /// 是否启用（RPE 默认关；禁用步不执行、不计数）。
    fn enabled(&self) -> bool {
        true
    }
    /// 执行本步（对 `ctx` 就地更新）。
    fn run(&self, ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError>;
}

/// 占位步骤（返回 `Continue`；算法留后续任务，占位不短路）。
pub struct NoopStep {
    id: WriteStepId,
}

impl NoopStep {
    pub fn new(id: WriteStepId) -> Self {
        Self { id }
    }
}

impl PipelineStep for NoopStep {
    fn id(&self) -> WriteStepId {
        self.id
    }
    fn run(&self, _ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        Ok(StepOutcome::Continue)
    }
}

/// 门控步骤：`block=true` 时短路（`reason` 由 `WritePipeline::run` 映射到 `PipelineOutcome`），否则放行。
pub struct GateStep {
    id: WriteStepId,
    reason: &'static str,
    block: bool,
}

impl GateStep {
    /// 放行（不短路）。
    pub fn open(id: WriteStepId) -> Self {
        Self {
            id,
            reason: "",
            block: false,
        }
    }

    /// 短路（`reason` 由 `WritePipeline::run` 映射到 `PipelineOutcome`）。
    pub fn block(id: WriteStepId, reason: &'static str) -> Self {
        Self {
            id,
            reason,
            block: true,
        }
    }
}

impl PipelineStep for GateStep {
    fn id(&self) -> WriteStepId {
        self.id
    }
    fn run(&self, _ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        if self.block {
            Ok(StepOutcome::ShortCircuit {
                reason: self.reason,
            })
        } else {
            Ok(StepOutcome::Continue)
        }
    }
}

/// RPE 门控（默认关：`enabled=false` 时整步被跳过，其余步照跑）。
pub struct RpeGateStep {
    enabled: bool,
}

impl RpeGateStep {
    /// 默认关（对齐 `write.py` `write_gate.enabled=false` 零回归）。
    pub fn new() -> Self {
        Self { enabled: false }
    }

    pub fn with_enabled(enabled: bool) -> Self {
        Self { enabled }
    }
}

impl Default for RpeGateStep {
    fn default() -> Self {
        Self::new()
    }
}

impl PipelineStep for RpeGateStep {
    fn id(&self) -> WriteStepId {
        WriteStepId::RpeGate
    }
    fn enabled(&self) -> bool {
        self.enabled
    }
    fn run(&self, _ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        Ok(StepOutcome::Continue)
    }
}

/// 步骤 6 真实接：`WriterQueue`（单写）+ `InMemoryTx`（事务原子落库）。
///
/// 满 → `Err(PipelineError::WriteQueueBusy)`（503 语义），后续步不执行。
pub struct WriteQueueStep {
    queue: Arc<Mutex<WriterQueue>>,
    sink: Arc<Mutex<Vec<Query>>>,
}

impl WriteQueueStep {
    pub fn new(queue: Arc<Mutex<WriterQueue>>, sink: Arc<Mutex<Vec<Query>>>) -> Self {
        Self { queue, sink }
    }
}

impl PipelineStep for WriteQueueStep {
    fn id(&self) -> WriteStepId {
        WriteStepId::WriteQueue
    }
    fn run(&self, ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        // 对齐 `qsubmit(_write_episode_with_session)`：入 episode_data。
        let op = WriteOp {
            query: Query::UpsertNode {
                label: NodeLabel::EpisodeNode,
                key: ctx.episode_id.clone(),
                props: Props::new(),
                dense_vector: None,
            },
        };
        // 入队（满 → 503；closed/timeout → Store）。
        self.queue
            .lock()
            .unwrap()
            .enqueue(op)
            .map_err(|e| match e {
                QueueError::Full => PipelineError::WriteQueueBusy,
                QueueError::Closed => PipelineError::Store("write queue closed".to_string()),
                QueueError::Timeout => PipelineError::Store("write queue timeout".to_string()),
            })?;
        // drain + 事务原子落库（stage → commit 一次性可见）。
        let mut guard = self.queue.lock().unwrap();
        let ops: Vec<Query> = guard.drain().into_iter().map(|w| w.query).collect();
        drop(guard);
        let mut tx = InMemoryTx::new(self.sink.clone());
        tx.stage(ops)
            .map_err(|e| PipelineError::Store(e.to_string()))?;
        tx.commit()
            .map_err(|e| PipelineError::Store(e.to_string()))?;
        Ok(StepOutcome::Continue)
    }
}

/// 双门控 A：τ 注册（确定性，无 ML）。
///
/// `importance = min(1.0, content_len/1000)` → `ctx.tau_initial`。
pub struct TauRegisterStep;

impl TauRegisterStep {
    pub fn new() -> Self {
        Self
    }
}

impl Default for TauRegisterStep {
    fn default() -> Self {
        Self::new()
    }
}

impl PipelineStep for TauRegisterStep {
    fn id(&self) -> WriteStepId {
        WriteStepId::TauRegister
    }
    fn run(&self, ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        let importance = (ctx.content.len() as f64 / 1000.0).min(1.0);
        ctx.tau_initial = importance;
        Ok(StepOutcome::Continue)
    }
}

/// 可替换 SSM 分类器（默认确定性 keep；真实 ML 权重留后续）。
pub trait SsmClassifier: Send + Sync {
    /// `force_promote` 由调用方先行判定（绕过）；此处仅决定「keep 与否」。
    fn should_keep(&self, content_len: usize, force_promote: bool) -> bool;
}

/// 双门控 B：SSM 门控（`force_promote` 绕过；否则 `classifier.should_keep`；false → `ShortCircuit{"filtered"}`）。
pub struct SsmGateStep {
    classifier: Box<dyn SsmClassifier>,
}

impl SsmGateStep {
    pub fn new(classifier: Box<dyn SsmClassifier>) -> Self {
        Self { classifier }
    }
}

impl PipelineStep for SsmGateStep {
    fn id(&self) -> WriteStepId {
        WriteStepId::SsmGate
    }
    fn run(&self, ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        if ctx.force_promote
            || self
                .classifier
                .should_keep(ctx.content.len(), ctx.force_promote)
        {
            Ok(StepOutcome::Continue)
        } else {
            ctx.filtered = true;
            Ok(StepOutcome::ShortCircuit { reason: "filtered" })
        }
    }
}
