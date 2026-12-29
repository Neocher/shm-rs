//! SHM-RS R5 检索管线编排（fuse → rerank_head → expand_controlled + 分阶段预算 + top_k 截断）。
//!
//! 与 `budget.rs::retrieve_with_budget` 的差异（D10）：后者的阶段语义是 `extend` 追加，
//! 而真实管线里 rerank 是**变换**（头 15 重打分替换原头部、尾部保序），fusion 是基座、
//! expansion 才是追加。故本模块另写正确编排，`retrieve_with_budget` 保持冻结不删。
//!
//! - 纯函数、零 IO、零时钟（`Clock` 注入）、零外部依赖（仅 std）。
//! - 预算耗尽（`elapsed >= budget_s`）→ 跳过剩余阶段、保留已得 partial、`degraded=true`。
//! - `budget_s <= 0` → 守卫关闭，全阶段执行、`degraded=false`。
//! - 通道数据异常（非有限分 / 非法权重）→ 空结果 + `degraded=true`（软降级，不 panic、不 5xx）。

use crate::budget::{Clock, RetrievalResponse, Strategy};
use crate::expansion::{ExpansionChannelFn, expand_controlled};
use crate::fusion::{Candidate, FusedItem, FusionWeights, fuse};
use crate::rerank::{RERANK_INPUT_K, Reranker, rerank_head};

/// 三路候选来源（vector / bm25 / entity）。由调用方注入（测试可证伪地构造固定候选）。
///
/// 定义在本 crate 以让 [`run_retrieve_pipeline`] 的签名直接接收 `&dyn CandidateSource`；
/// shm-http 以其 `CandidateSource` 名义 re-export 并实现（crate 依赖方向：shm-http → shm-retrieval）。
pub trait CandidateSource: Send + Sync {
    /// L1 vector 通道（真实实现见 shm-http `VectorOnlyCandidateSource`）。
    fn vector(&self, query: &str) -> Vec<Candidate>;
    /// L2 BM25 通道（Rust 无 BM25 索引 → 默认空贡献，D2）。
    fn bm25(&self, query: &str) -> Vec<Candidate>;
    /// L3 entity 通道（`StoreBackend` 无读 API → 默认空贡献，D3）。
    fn entity(&self, query: &str) -> Vec<Candidate>;
    /// 本查询向量通道是否因上游不可用而空（软降级信号；默认 false）。
    ///
    /// 真实实现见 shm-http `OverGraphVectorCandidateSource`（sidecar 不可用 → true）；
    /// 其余实现用默认值，零改动。
    fn vector_unavailable(&self) -> bool {
        false
    }
}

/// 检索管线配置（融合权重 + rerank + 扩展通道 + 每通道上限）。
pub struct RetrievePipeline<'a> {
    pub weights: FusionWeights,
    pub reranker: &'a dyn Reranker,
    pub channels: &'a [ExpansionChannelFn<'a>],
    pub max_append: [usize; 4],
}

/// 编排执行：fusion → rerank（头 15 变换）→ expansion（受控追加）→ top_k 截断。
///
/// 分阶段预算检查与 `budget.rs` 同款 `elapsed < budget_s` 严格 `<` 语义。
/// `top_k` 只截断最终结果（`total_found == results.len()`）。
pub fn run_retrieve_pipeline(
    query: &str,
    strategy: Strategy,
    budget_s: f64,
    clock: &dyn Clock,
    top_k: usize,
    src: &dyn CandidateSource,
    pl: &RetrievePipeline<'_>,
) -> RetrievalResponse {
    let start = clock.now_s();
    let guard_off = budget_s <= 0.0;

    let mut results: Vec<FusedItem> = Vec::new();
    let mut degraded = false;

    // Stage 1: Fusion（三路取候选 + 权重融合）
    if !guard_off && clock.now_s() - start >= budget_s {
        degraded = true;
    } else {
        let vector = src.vector(query);
        let bm25 = src.bm25(query);
        let entity = src.entity(query);
        match fuse(&vector, &bm25, &entity, &pl.weights) {
            Ok(fused) => {
                results = fused;
                // Stage 2: Rerank（变换：头 15 重打分，尾部保序）
                if !guard_off && clock.now_s() - start >= budget_s {
                    degraded = true;
                } else {
                    results = rerank_head(results, query, pl.reranker, RERANK_INPUT_K);
                    // Stage 3: Expansion（受控追加）
                    if !guard_off && clock.now_s() - start >= budget_s {
                        degraded = true;
                    } else {
                        results = expand_controlled(&results, pl.channels, &pl.max_append);
                    }
                }
            }
            Err(_) => {
                // 非有限分 / 非法权重 → 软降级：空结果 + degraded，跳过剩余阶段。
                results = Vec::new();
                degraded = true;
            }
        }
    }

    results.truncate(top_k);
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
