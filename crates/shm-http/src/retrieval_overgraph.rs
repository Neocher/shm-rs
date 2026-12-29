//! OverGraph 真实检索后端（R8W-1）。
//!
//! - [`OverGraphVectorCandidateSource`]（`CandidateSource`）：vector 路真实
//!   （`embed(query)` → `OverGraphStore::vector_search_dense(100, None)`，默认
//!   label=[EpisodeNode]，对齐 Python `vector_search_dense`）；bm25 路可选注入
//!   （`with_bm25`；未注入 → 空，D2「无索引注入 / entity 空」）；entity 仍空。
//! - [`OverGraphRetrievalBackend`]（`RetrievalBackend`）：`retrieve` 委托
//!   `FusionRetrievalBackend`（三路 FUSION，vector 通道真实）；`search_vector` 直调
//!   `vector_search_dense`。
//! - embed 失败：`search_vector` → `SearchError::Embed`（HTTP 503）；`retrieve` →
//!   vector 通道空（软降级 200，`degraded` 由管线预算决定）。
//!
//! 漂移：D6 写路径 `AsyncEmbedding=NoopStep` → 写入的 `EpisodeNode` 不含 dense_vector，
//! 「写后立刻 retrieve 命中」只对预置 dense corpus 验证；D2 无索引注入时 bm25 空 / entity 空。

use std::sync::{Arc, Mutex, RwLock};

use shm_retrieval::budget::Clock as BudgetClock;
use shm_retrieval::{Candidate, FusedItem, SRC_VECTOR};
use shm_store::StoreError;
use shm_store_overgraph::OverGraphStore;

use crate::bm25::{Bm25Index, DEFAULT_BM25_TOPK};
use crate::vector_search::FUSION_VECTOR_TOPK;
use crate::{
    CandidateSource, Embed, FusionRetrievalBackend, RetrievalBackend, RetrieveRequest,
    RetrieveResult, SearchError, VectorResult,
};

/// 真实时钟（秒，UNIX 纪元；检索预算用，`Clock: Send + Sync`）。
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemBudgetClock;

impl BudgetClock for SystemBudgetClock {
    fn now_s(&self) -> f64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0)
    }
}

/// `StoreError` → `SearchError::Store`（HTTP 统一 503）。
fn map_store_error(e: StoreError) -> SearchError {
    SearchError::Store(e.to_string())
}

/// OverGraph 候选源（vector 路真实 + 可选 BM25 倒排索引；entity 恒空）。
pub struct OverGraphVectorCandidateSource {
    store: Arc<OverGraphStore>,
    embed: Arc<dyn Embed>,
    /// 最近一次 `vector()` 的上游失败原因（`None` = 通道可用）；与 backend 共享。
    last_vector_error: Arc<Mutex<Option<String>>>,
    /// R9-7：BM25 内存倒排索引（`None` → bm25 通道空，零回归）。
    bm25: Option<Arc<RwLock<Bm25Index>>>,
    /// R9-7：BM25 通道候选深度（`query` 截断；默认 [`DEFAULT_BM25_TOPK`] = 100）。
    bm25_topk: usize,
}

impl OverGraphVectorCandidateSource {
    /// 由共享 store 句柄 + 查询向量来源构造（无 BM25 索引 → bm25 通道空）。
    pub fn new(store: Arc<OverGraphStore>, embed: Arc<dyn Embed>) -> Self {
        Self::with_error_cell(store, embed, Arc::new(Mutex::new(None)))
    }

    /// 注入共享错误槽（backend 读同信号，`vector_unavailable()` 反映最近一次查询）。
    pub fn with_error_cell(
        store: Arc<OverGraphStore>,
        embed: Arc<dyn Embed>,
        last_vector_error: Arc<Mutex<Option<String>>>,
    ) -> Self {
        Self {
            store,
            embed,
            last_vector_error,
            bm25: None,
            bm25_topk: DEFAULT_BM25_TOPK,
        }
    }

    /// R9-7（P2/b）：注入 BM25 索引 + 候选深度（`top_k` 缺省/非正 → [`DEFAULT_BM25_TOPK`]）。
    pub fn with_bm25(
        store: Arc<OverGraphStore>,
        embed: Arc<dyn Embed>,
        index: Arc<RwLock<Bm25Index>>,
        top_k: usize,
    ) -> Self {
        let mut s = Self::new(store, embed);
        s.set_bm25_index(Some(index), top_k);
        s
    }

    /// 设置/清空 BM25 索引与候选深度（`top_k` 非正 → 默认 100）。
    pub fn set_bm25_index(&mut self, index: Option<Arc<RwLock<Bm25Index>>>, top_k: usize) {
        self.bm25 = index;
        self.bm25_topk = if top_k == 0 { DEFAULT_BM25_TOPK } else { top_k };
    }

    fn set_error(&self, e: Option<String>) {
        let mut slot = self
            .last_vector_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *slot = e;
    }
}

impl CandidateSource for OverGraphVectorCandidateSource {
    fn vector(&self, query: &str) -> Vec<Candidate> {
        self.set_error(None);
        let v = match self.embed.embed(query) {
            Ok(v) => v,
            Err(e) => {
                self.set_error(Some(e.to_string()));
                return Vec::new();
            }
        };
        match self.store.vector_search_dense(&v, FUSION_VECTOR_TOPK, None) {
            Ok(hits) => hits
                .into_iter()
                .map(|(node_id, score)| Candidate {
                    node_id,
                    score: score as f64,
                })
                .collect(),
            Err(e) => {
                self.set_error(Some(e.to_string()));
                Vec::new()
            }
        }
    }

    fn bm25(&self, query: &str) -> Vec<Candidate> {
        let Some(index) = &self.bm25 else {
            return Vec::new();
        };
        let guard = index
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.query(query, self.bm25_topk)
    }

    fn entity(&self, _query: &str) -> Vec<Candidate> {
        Vec::new()
    }

    fn vector_unavailable(&self) -> bool {
        self.last_vector_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_some()
    }
}

/// 真实检索后端：FUSION（vector 通道走 OverGraph）+ 向量搜索直通。
pub struct OverGraphRetrievalBackend {
    fusion: FusionRetrievalBackend,
    store: Arc<OverGraphStore>,
    embed: Arc<dyn Embed>,
    /// 与候选源共享的「最近一次 vector 通道不可用」信号。
    last_vector_error: Arc<Mutex<Option<String>>>,
}

impl OverGraphRetrievalBackend {
    /// 默认真实时钟的构造（`main.rs` 用）。
    pub fn new(store: Arc<OverGraphStore>, embed: Box<dyn Embed>) -> Self {
        Self::with_clock(store, embed, Arc::new(SystemBudgetClock))
    }

    /// 注入预算时钟（测试确定性用）。
    pub fn with_clock(
        store: Arc<OverGraphStore>,
        embed: Box<dyn Embed>,
        clock: Arc<dyn BudgetClock>,
    ) -> Self {
        Self::with_clock_and_bm25(store, embed, clock, None, DEFAULT_BM25_TOPK)
    }

    /// R9-7（P2/b）：注入 BM25 索引 + 候选深度（默认真实时钟）。
    ///
    /// `top_k` 透传至候选源（`bm25()` 截断深度 = `top_k`；0 → 默认 100）。
    pub fn with_bm25(
        store: Arc<OverGraphStore>,
        embed: Box<dyn Embed>,
        index: Arc<RwLock<Bm25Index>>,
        top_k: usize,
    ) -> Self {
        Self::with_clock_and_bm25(
            store,
            embed,
            Arc::new(SystemBudgetClock),
            Some(index),
            top_k,
        )
    }

    fn with_clock_and_bm25(
        store: Arc<OverGraphStore>,
        embed: Box<dyn Embed>,
        clock: Arc<dyn BudgetClock>,
        bm25: Option<Arc<RwLock<Bm25Index>>>,
        top_k: usize,
    ) -> Self {
        let embed: Arc<dyn Embed> = Arc::from(embed);
        let last_vector_error = Arc::new(Mutex::new(None));
        let mut source = OverGraphVectorCandidateSource::with_error_cell(
            Arc::clone(&store),
            Arc::clone(&embed),
            Arc::clone(&last_vector_error),
        );
        source.set_bm25_index(bm25, top_k);
        let fusion = FusionRetrievalBackend::new(Box::new(source), clock);
        Self {
            fusion,
            store,
            embed,
            last_vector_error,
        }
    }

    /// 最近一次 `retrieve`/`vector` 的向量通道上游失败原因（`None` = 可用）。
    pub fn last_vector_error(&self) -> Option<String> {
        self.last_vector_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
    }
}

impl RetrievalBackend for OverGraphRetrievalBackend {
    fn retrieve(&self, req: &RetrieveRequest) -> RetrieveResult {
        self.fusion.retrieve(req)
    }

    fn search_vector(&self, query: &str, limit: usize) -> Result<VectorResult, SearchError> {
        let v = self.embed.embed(query).map_err(SearchError::Embed)?;
        let hits = self
            .store
            .vector_search_dense(&v, limit, None)
            .map_err(map_store_error)?;
        let results = hits
            .into_iter()
            .map(|(node_id, score)| FusedItem {
                node_id,
                score: score as f64,
                sources: SRC_VECTOR,
                multi: false,
            })
            .collect();
        Ok(VectorResult {
            results,
            faiss_id: 0,
        })
    }
}
