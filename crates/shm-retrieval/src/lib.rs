//! SHM-RS M4 检索叶子 crate（TASK-20261224-17/18）。
//!
//! 纯函数模块（零 IO、零时钟、零外部依赖）：FUSION 三路融合 + 固定尺度归一（17）、
//! rerank 候选池 + 受控扩展通道（18）。预算/降级（19）；时序衰减留 M4 后续任务。

pub mod budget;
pub mod expansion;
pub mod fusion;
pub mod pipeline;
pub mod rerank;

pub use budget::{
    Clock, DEFAULT_RETRIEVE_BUDGET_S, ManualClock, RetrievalResponse, RetrievalStage, Strategy,
    retrieve_with_budget,
};
pub use expansion::{
    BOOST_ATTRIBUTE, BOOST_ENTITY, DEFAULT_MAX_APPEND, EXPANSION_ORDER, ExpansionCandidate,
    ExpansionChannel, ExpansionChannelFn, expand_controlled, expansion_score,
};
pub use fusion::{
    Candidate, Channel, FusedItem, FusionError, FusionWeights, SRC_BM25, SRC_ENTITY, SRC_EXPANSION,
    SRC_VECTOR, fuse, normalize,
};
pub use pipeline::{CandidateSource, RetrievePipeline, run_retrieve_pipeline};
pub use rerank::{IdentityReranker, RERANK_FUSED_HEAD_K, RERANK_INPUT_K, Reranker, rerank_head};
