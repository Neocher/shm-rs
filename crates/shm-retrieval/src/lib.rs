//! SHM-RS M4 检索叶子 crate（TASK-20261224-17）。
//!
//! 只落 FUSION 三路融合 + 固定尺度归一 这一小块纯函数（零 IO、零时钟、零外部依赖）。
//! 扩展/预算/降级/rerank/时序衰减留 M4 后续任务。

pub mod fusion;

pub use fusion::{
    Candidate, Channel, FusedItem, FusionError, FusionWeights, SRC_BM25, SRC_ENTITY, SRC_VECTOR,
    fuse, normalize,
};
