//! OverGraph 真实检索后端（R8W-1）。
//!
//! - [`OverGraphVectorCandidateSource`]（`CandidateSource`）：vector 路真实
//!   （`embed(query)` → `OverGraphStore::vector_search_dense(100, None)`，默认
//!   label=[EpisodeNode]，对齐 Python `vector_search_dense`）；bm25/entity 空（D9：
//!   无 BM25 索引 / 实体检索）。
//! - [`OverGraphRetrievalBackend`]（`RetrievalBackend`）：`retrieve` 委托
//!   `FusionRetrievalBackend`（三路 FUSION，vector 通道真实）；`search_vector` 直调
//!   `vector_search_dense`。
//! - embed 失败：`search_vector` → `SearchError::Embed`（HTTP 503）；`retrieve` →
//!   vector 通道空（软降级 200，`degraded` 由管线预算决定）。
//!
//! 漂移：D6 写路径 `AsyncEmbedding=NoopStep` → 写入的 `EpisodeNode` 不含 dense_vector，
//! 「写后立刻 retrieve 命中」只对预置 dense corpus 验证；D9 bm25/entity 通道空。

use std::cell::RefCell;
use std::rc::Rc;

use shm_retrieval::budget::Clock as BudgetClock;
use shm_retrieval::{Candidate, FusedItem, SRC_VECTOR};
use shm_store::StoreError;
use shm_store_overgraph::OverGraphStore;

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

/// 仅 vector 通道真实的 OverGraph 候选源（embed → `vector_search_dense`）。
pub struct OverGraphVectorCandidateSource {
    store: Rc<RefCell<OverGraphStore>>,
    embed: Rc<dyn Embed>,
    /// 最近一次 `vector()` 的上游失败原因（`None` = 通道可用）；与 backend 共享。
    last_vector_error: Rc<RefCell<Option<String>>>,
}

impl OverGraphVectorCandidateSource {
    /// 由共享 store 句柄 + 查询向量来源构造。
    pub fn new(store: Rc<RefCell<OverGraphStore>>, embed: Rc<dyn Embed>) -> Self {
        Self::with_error_cell(store, embed, Rc::new(RefCell::new(None)))
    }

    /// 注入共享错误 cell（backend 读同信号，`vector_unavailable()` 反映最近一次查询）。
    pub fn with_error_cell(
        store: Rc<RefCell<OverGraphStore>>,
        embed: Rc<dyn Embed>,
        last_vector_error: Rc<RefCell<Option<String>>>,
    ) -> Self {
        Self {
            store,
            embed,
            last_vector_error,
        }
    }
}

impl CandidateSource for OverGraphVectorCandidateSource {
    fn vector(&self, query: &str) -> Vec<Candidate> {
        *self.last_vector_error.borrow_mut() = None;
        let v = match self.embed.embed(query) {
            Ok(v) => v,
            Err(e) => {
                *self.last_vector_error.borrow_mut() = Some(e.to_string());
                return Vec::new();
            }
        };
        match self
            .store
            .borrow()
            .vector_search_dense(&v, FUSION_VECTOR_TOPK, None)
        {
            Ok(hits) => hits
                .into_iter()
                .map(|(node_id, score)| Candidate {
                    node_id,
                    score: score as f64,
                })
                .collect(),
            Err(e) => {
                *self.last_vector_error.borrow_mut() = Some(e.to_string());
                Vec::new()
            }
        }
    }

    fn bm25(&self, _query: &str) -> Vec<Candidate> {
        Vec::new()
    }

    fn entity(&self, _query: &str) -> Vec<Candidate> {
        Vec::new()
    }

    fn vector_unavailable(&self) -> bool {
        self.last_vector_error.borrow().is_some()
    }
}

/// 真实检索后端：FUSION（vector 通道走 OverGraph）+ 向量搜索直通。
pub struct OverGraphRetrievalBackend {
    fusion: FusionRetrievalBackend,
    store: Rc<RefCell<OverGraphStore>>,
    embed: Rc<dyn Embed>,
    /// 与候选源共享的「最近一次 vector 通道不可用」信号。
    last_vector_error: Rc<RefCell<Option<String>>>,
}

impl OverGraphRetrievalBackend {
    /// 默认真实时钟的构造（`main.rs` 用）。
    pub fn new(store: Rc<RefCell<OverGraphStore>>, embed: Box<dyn Embed>) -> Self {
        Self::with_clock(store, embed, Rc::new(SystemBudgetClock))
    }

    /// 注入预算时钟（测试确定性用）。
    pub fn with_clock(
        store: Rc<RefCell<OverGraphStore>>,
        embed: Box<dyn Embed>,
        clock: Rc<dyn BudgetClock>,
    ) -> Self {
        let embed: Rc<dyn Embed> = Rc::from(embed);
        let last_vector_error = Rc::new(RefCell::new(None));
        let source = Box::new(OverGraphVectorCandidateSource::with_error_cell(
            Rc::clone(&store),
            Rc::clone(&embed),
            Rc::clone(&last_vector_error),
        ));
        let fusion = FusionRetrievalBackend::new(source, clock);
        Self {
            fusion,
            store,
            embed,
            last_vector_error,
        }
    }

    /// 最近一次 `retrieve`/`vector` 的向量通道上游失败原因（`None` = 可用）。
    pub fn last_vector_error(&self) -> Option<String> {
        self.last_vector_error.borrow_mut().take()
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
            .borrow()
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
