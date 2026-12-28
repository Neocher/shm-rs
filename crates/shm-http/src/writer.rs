//! OverGraph 真实写后端（R4 / TASK-20261228-14）。
//!
//! `OverGraphWriterBackend` 持有 `OverGraphStore`（调用方给 tmp 路径）+ 12 步门控管线：
//! `TauRegister` / `SsmGate` / `RpeGate` / `DefensePrecheck` 真实，其余 7 步 `NoopStep`
//! 占位（真实化留 -15/-16）。`Created` 时 `UpsertNode{EpisodeNode}` + `flush`，同步落库
//! 保证「写完即可读」；`BlockedByDefense` / `Error` 不落库。
//!
//! 测试可经 [`OverGraphWriterBackend::store`] 取共享句柄读回（`Store::execute(GetNode)`）。

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use shm_engine::{
    DefenseChecker, DefensePrecheckStep, DefenseVerdict, NoopStep, PipelineError, PipelineOutcome,
    PipelineStep, RpeGateStep, SsmClassifier, SsmGateStep, StepOutcome, TauConfig, TauRegisterStep,
    WriteContext, WritePipeline, WriteRequest, WriteStepId,
};
use shm_store::{NodeLabel, PropValue, Props, Query, Store, StoreError};
use shm_store_overgraph::OverGraphStore;

use crate::{WriteInput, WriteResult, WriterBackend};

/// 默认 SSM 分类器：确定性全放行（真实 ML 权重留后续）。
struct KeepAll;

impl SsmClassifier for KeepAll {
    fn should_keep(&self, _content_len: usize, _force_promote: bool) -> bool {
        true
    }
}

/// 默认防御检查器：全放行。
struct AllowAll;

impl DefenseChecker for AllowAll {
    fn pre_check(&self, _content: &str, _source: &str) -> DefenseVerdict {
        DefenseVerdict::Allow
    }
}

/// 包一层真实 `TauRegisterStep` 并把管线的 `tau_initial` 抄给 [`WriteResult`]。
struct TauCaptureStep {
    inner: TauRegisterStep,
    out: Arc<Mutex<f64>>,
}

impl TauCaptureStep {
    fn new(out: Arc<Mutex<f64>>) -> Self {
        Self {
            inner: TauRegisterStep::new(),
            out,
        }
    }
}

impl PipelineStep for TauCaptureStep {
    fn id(&self) -> WriteStepId {
        self.inner.id()
    }

    fn run(&self, ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        let outcome = self.inner.run(ctx)?;
        *self.out.lock().unwrap() = ctx.tau_initial;
        Ok(outcome)
    }
}

/// 写管线可替换组件（默认：SSM 全放行 / 防御全放行 / RPE 关闭，零回归）。
pub struct WriterOptions {
    pub classifier: Box<dyn SsmClassifier>,
    pub defense: Box<dyn DefenseChecker>,
    pub rpe_enabled: bool,
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            classifier: Box::new(KeepAll),
            defense: Box::new(AllowAll),
            rpe_enabled: false,
        }
    }
}

/// 真实写后端：`OverGraphStore` + 12 步门控管线。
pub struct OverGraphWriterBackend {
    store: Rc<RefCell<OverGraphStore>>,
    pipeline: WritePipeline,
    tau_initial: Arc<Mutex<f64>>,
    seq: AtomicU64,
}

impl OverGraphWriterBackend {
    /// 用默认组件装配（SSM 全放行 / 防御全放行 / RPE 关闭）。
    pub fn new(store: OverGraphStore) -> Self {
        Self::with_options(store, WriterOptions::default())
    }

    /// 按给定组件装配（测试注入 SSM 拒 / 防御 block 等）。
    pub fn with_options(store: OverGraphStore, opts: WriterOptions) -> Self {
        let tau = Arc::new(Mutex::new(0.0));
        // 顺序 == 权威 PIPELINE_ORDER（TauRegister → SsmGate → RpeGate → DefensePrecheck →
        // OntologyValidate → WriteQueue → ConflictRevoke → ExtractFacts → Disambiguate →
        // VersionChain → AsyncEmbedding → HyperedgeCreate）。
        let steps: Vec<Box<dyn PipelineStep>> = vec![
            Box::new(TauCaptureStep::new(Arc::clone(&tau))),
            Box::new(SsmGateStep::new(opts.classifier)),
            Box::new(RpeGateStep::with_enabled(opts.rpe_enabled)),
            Box::new(DefensePrecheckStep::new(opts.defense)),
            Box::new(NoopStep::new(WriteStepId::OntologyValidate)),
            Box::new(NoopStep::new(WriteStepId::WriteQueue)),
            Box::new(NoopStep::new(WriteStepId::ConflictRevoke)),
            Box::new(NoopStep::new(WriteStepId::ExtractFacts)),
            Box::new(NoopStep::new(WriteStepId::Disambiguate)),
            Box::new(NoopStep::new(WriteStepId::VersionChain)),
            Box::new(NoopStep::new(WriteStepId::AsyncEmbedding)),
            Box::new(NoopStep::new(WriteStepId::HyperedgeCreate)),
        ];
        let pipeline = WritePipeline::new(steps).expect("R4 管线步骤序列必须是权威 PIPELINE_ORDER");
        Self {
            store: Rc::new(RefCell::new(store)),
            pipeline,
            tau_initial: tau,
            seq: AtomicU64::new(0),
        }
    }

    /// 共享底层 store 句柄（测试读回 / 关闭 store 触发 503）。
    pub fn store(&self) -> Rc<RefCell<OverGraphStore>> {
        Rc::clone(&self.store)
    }

    /// `Created` 落库：`UpsertNode{EpisodeNode}` + `flush`（props 含 namespace/visibility/
    /// metadata/source_type 等；响应不回显这些字段）。
    fn persist_episode(
        &self,
        episode_id: &str,
        input: &WriteInput,
        tau_initial: f64,
    ) -> Result<(), StoreError> {
        let mut props = Props::new();
        props.insert("id".to_string(), PropValue::Str(episode_id.to_string()));
        props.insert("content".to_string(), PropValue::Str(input.content.clone()));
        props.insert("source".to_string(), PropValue::Str(input.source.clone()));
        props.insert(
            "source_type".to_string(),
            PropValue::Str(input.source_type.as_str().to_string()),
        );
        props.insert(
            "namespace".to_string(),
            match &input.namespace {
                Some(n) => PropValue::Str(n.clone()),
                None => PropValue::Null,
            },
        );
        props.insert(
            "visibility".to_string(),
            PropValue::Str(input.visibility.clone()),
        );
        props.insert(
            "metadata".to_string(),
            match &input.metadata {
                Some(m) => PropValue::Str(m.clone()),
                None => PropValue::Null,
            },
        );
        props.insert("tau_initial".to_string(), PropValue::Float(tau_initial));
        props.insert(
            "tau_decay_seconds".to_string(),
            PropValue::Float(TauConfig::default().tau_decay_seconds),
        );
        props.insert("created_at".to_string(), PropValue::Float(input.created_at));
        let mut store = self.store.borrow_mut();
        store.execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: episode_id.to_string(),
            props,
            dense_vector: None,
        })?;
        let _ = store.flush()?;
        Ok(())
    }
}

impl WriterBackend for OverGraphWriterBackend {
    fn run_pipeline(&self, input: &WriteInput) -> WriteResult {
        let req = WriteRequest {
            content: input.content.clone(),
            source: input.source.clone(),
            force_promote: input.force_promote,
        };
        let mut outcome = match self.pipeline.run(&req) {
            Ok(o) => o,
            Err(e) => PipelineOutcome::Error(e.to_string()),
        };
        let tau_initial = *self.tau_initial.lock().unwrap();
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let episode_id = format!("ep:{}:{}", input.source, seq);
        if outcome == PipelineOutcome::Created
            && let Err(e) = self.persist_episode(&episode_id, input, tau_initial)
        {
            outcome = PipelineOutcome::Error(e.to_string());
        }
        WriteResult {
            outcome,
            episode_id,
            tau_initial,
        }
    }
}
