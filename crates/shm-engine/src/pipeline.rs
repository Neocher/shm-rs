//! 编排器：12 步顺序 + 构造期顺序强校验 + 短路/失败语义 + 可观测计数。

use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard};

use crate::error::PipelineError;
use crate::step::{EntityCandidate, PIPELINE_ORDER, PipelineStep, StepOutcome, WriteStepId};

/// 写请求（骨架级最小字段）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteRequest {
    pub content: String,
    pub source: String,
    pub force_promote: bool,
}

/// 写上下文（步骤间传递的骨架级状态）。
#[derive(Debug, Clone)]
pub struct WriteContext {
    pub episode_id: String,
    pub tau_initial: f64,
    pub filtered: bool,
    /// 入站原文（τ 注册 / SSM / 防御步读取）。
    pub content: String,
    /// 来源标识（防御步读取）。
    pub source: String,
    /// 强制提升（SSM 门控绕过）。
    pub force_promote: bool,
    /// R9-9：`ExtractFacts` 步骤写入的实体候选（capture buffer；写层据此落 EntityNode+MENTIONS）。
    pub entities: Vec<EntityCandidate>,
}

/// 管线最终结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipelineOutcome {
    Created,
    Filtered,
    RpeFiltered,
    RejectedCredential,
    /// 防御 block / 超时 fail-closed → 403 语义。
    BlockedByDefense {
        reason: String,
    },
    Error(String),
}

/// 步骤记录器（顺序契约测试观察实际执行序列 + 计数）。
#[derive(Debug, Default)]
pub struct StepSink {
    pub executed: Vec<WriteStepId>,
    pub counters: BTreeMap<WriteStepId, u64>,
}

/// 编排器：12 个可替换步骤 + 记录器。
pub struct WritePipeline {
    steps: Vec<(WriteStepId, Box<dyn PipelineStep>)>,
    sink: Mutex<StepSink>,
}

impl WritePipeline {
    /// 构造 + 校验：steps 的 id 序列必须 == `PIPELINE_ORDER`（缺步/重排/重复 → `OrderViolation`）。
    pub fn new(steps: Vec<Box<dyn PipelineStep>>) -> Result<Self, PipelineError> {
        let ids: Vec<WriteStepId> = steps.iter().map(|s| s.id()).collect();
        if ids.len() != PIPELINE_ORDER.len() {
            return Err(PipelineError::OrderViolation(format!(
                "expected {} steps, got {}",
                PIPELINE_ORDER.len(),
                ids.len()
            )));
        }
        for (i, (expected, actual)) in PIPELINE_ORDER.iter().zip(ids.iter()).enumerate() {
            if expected != actual {
                return Err(PipelineError::OrderViolation(format!(
                    "step {} expected {expected:?}, got {actual:?}",
                    i + 1
                )));
            }
        }
        Ok(Self {
            steps: steps.into_iter().map(|s| (s.id(), s)).collect(),
            sink: Mutex::new(StepSink::default()),
        })
    }

    /// 依序执行；禁用步跳过，短路/失败按语义映射。
    pub fn run(&self, req: &WriteRequest) -> Result<PipelineOutcome, PipelineError> {
        self.run_ctx(req).map(|(outcome, _)| outcome)
    }

    /// 依序执行并返回 `(outcome, ctx)`（R9-9：调用方可读 `ctx.entities` 等捕获结果）。
    pub fn run_ctx(
        &self,
        req: &WriteRequest,
    ) -> Result<(PipelineOutcome, WriteContext), PipelineError> {
        let mut ctx = WriteContext {
            episode_id: format!("ep:{}", req.source),
            tau_initial: 0.0,
            filtered: false,
            content: req.content.clone(),
            source: req.source.clone(),
            force_promote: req.force_promote,
            entities: Vec::new(),
        };
        for (id, step) in &self.steps {
            if !step.enabled() {
                continue;
            }
            self.record(*id);
            match step.run(&mut ctx) {
                Ok(StepOutcome::Continue) => {}
                Ok(StepOutcome::ShortCircuit { reason }) => {
                    return Ok((short_circuit_outcome(reason), ctx));
                }
                Err(PipelineError::WriteQueueBusy) => {
                    return Ok((PipelineOutcome::Error("write queue busy".to_string()), ctx));
                }
                Err(PipelineError::BlockedByDefense { reason }) => {
                    return Ok((PipelineOutcome::BlockedByDefense { reason }, ctx));
                }
                Err(e) => return Err(e),
            }
        }
        Ok((PipelineOutcome::Created, ctx))
    }

    /// 观察实际执行序列（顺序契约测试用）。
    pub fn sink(&self) -> MutexGuard<'_, StepSink> {
        self.sink.lock().unwrap()
    }

    fn record(&self, id: WriteStepId) {
        let mut sink = self.sink.lock().unwrap();
        sink.executed.push(id);
        *sink.counters.entry(id).or_insert(0) += 1;
    }
}

fn short_circuit_outcome(reason: &'static str) -> PipelineOutcome {
    match reason {
        "filtered" => PipelineOutcome::Filtered,
        "rpe" => PipelineOutcome::RpeFiltered,
        "block" => PipelineOutcome::RejectedCredential,
        other => PipelineOutcome::Error(other.to_string()),
    }
}
