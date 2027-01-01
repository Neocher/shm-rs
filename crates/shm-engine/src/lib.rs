//! SHM-RS M3 12 步写入管线骨架（TASK-20261224-13）。
//!
//! 只做编排骨架 + 顺序契约：12 个 `WriteStepId` + `PipelineStep` trait +
//! `WritePipeline` 编排 + 构造期顺序强校验 + 短路/失败语义 + `StepSink`。
//! 步骤算法（SSM/RPE/defense/ontology/抽取/消歧/版本链/embedding/超边）留 M3 后续子任务。

pub mod conflict;
pub mod credential;
pub mod defense;
pub mod dream;
pub mod dream_steps;
pub mod error;
pub mod hebbian;
pub mod pipeline;
pub mod response;
pub mod schema_evolver;
pub mod step;
pub mod supersession;
pub mod tau;

pub use conflict::{
    ConflictOutcome, ConflictRevokeStep, Record, Strategy, check, resolve_additive, resolve_lww,
    resolve_merge,
};
pub use credential::scan_credentials;
pub use defense::{DefenseBlock, DefenseChecker, DefensePrecheckStep, DefenseVerdict};
pub use dream::{
    DREAM_ORDER, DreamSchedulerConfig, DreamStep, SchedulerState, TriggerMode, check_and_trigger,
    finish, trigger_explicit,
};
pub use dream_steps::{
    AuditBlock, AuditOp, AuditStage, AuditStats, CharNgramJaccard, ClusterStage, Community,
    CommunityDetector, ConnectedComponentsDetector, Containment, DreamCtx, DreamError,
    DreamPipeline, DreamReport, DreamSink, DreamStage, FallbackDetector, Fnv1aHasher, GatherStage,
    Hasher, MemberNode, NoopOntologyEvolver, OntologyEvolver, OntologyStage, OpType, PersistReport,
    PersistStage, PruneResult, PruneStage, ResolveStage, SEMANTIC_CLUSTER_MAX_NODES,
    SEMANTIC_CLUSTER_THRESHOLD, SemanticClusterStage, Similarity, SynthesizeStage, Synthesizer,
    TemplateSynthesizer, append_block, cluster, contains_whole, extract_keywords, gather, persist,
    prune, resolve, semantic_cluster, serialize_ops, truncate_500,
};
pub use error::PipelineError;
pub use hebbian::{
    HebbianConfig, HebbianError, compute_connection_strength, hebbian_update, prune_connections,
    tau_decay_connections,
};
pub use pipeline::{PipelineOutcome, StepSink, WriteContext, WritePipeline, WriteRequest};
pub use response::{
    ErrorBody, WriteResponse, WriteStatus, WriteStatusError, error_to_body, outcome_to_response,
};
pub use step::{
    EntityCandidate, ExtractFactsStep, GateStep, NoopStep, PIPELINE_ORDER, PipelineStep,
    RpeGateStep, SsmClassifier, SsmGateStep, StepOutcome, TauRegisterStep, WriteQueueStep,
    WriteStepId, extract_entity_candidates,
};
pub use supersession::{
    SupersessionPlan, VersionChainStep, append_property_version, plan_fact_supersession,
};
pub use tau::{TauConfig, TauError, TauForm, tau_value};
