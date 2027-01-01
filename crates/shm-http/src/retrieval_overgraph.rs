//! OverGraph 真实检索后端（R8W-1）。
//!
//! - [`OverGraphVectorCandidateSource`]（`CandidateSource`）：vector 路真实
//!   （`embed(query)` → `OverGraphStore::vector_search_dense(100, None)`，默认
//!   label=[EpisodeNode]，对齐 Python `vector_search_dense`）；bm25 路可选注入
//!   （`with_bm25`；未注入 → 空，D2「无索引注入 / entity 空」）；entity 路可选注入
//!   （R9-16 `with_entity_index` / `set_entity_index`；未注入 → 空，零回归）。
//! - [`OverGraphRetrievalBackend`]（`RetrievalBackend`）：`retrieve` 委托
//!   `FusionRetrievalBackend`（三路 FUSION，vector 通道真实）；`search_vector` 直调
//!   `vector_search_dense`。
//! - embed 失败：`search_vector` → `SearchError::Embed`（HTTP 503）；`retrieve` →
//!   vector 通道空（软降级 200，`degraded` 由管线预算决定）。
//!
//! 隔离：`namespace` / `visibility` / `archived` 在**每一路召回内部**过滤（[`RetrieveScope`]），
//! 过滤后不足时加深召回，故不会因最后才过滤而凑不满 `top_k`；读属性失败 fail-closed（该路空）。
//!
//! 漂移：D6 写路径 `AsyncEmbedding=NoopStep` → 写入的 `EpisodeNode` 不含 dense_vector，
//! 「写后立刻 retrieve 命中」只对预置 dense corpus 验证；D2 无索引注入时 bm25 空 / entity 空。

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use shm_retrieval::budget::Clock as BudgetClock;
use shm_retrieval::{Candidate, FusedItem, RERANK_INPUT_K, SRC_VECTOR};
use shm_store::{EdgeLabel, NodeLabel, NodeRef, StoreError};
use shm_store_overgraph::OverGraphStore;

use crate::bm25::{Bm25Index, DEFAULT_BM25_TOPK};
use crate::entity_index::{DEFAULT_ENTITY_TOPK, EntityIndex, substring_eligible};
use crate::vector_search::FUSION_VECTOR_TOPK;
use crate::{
    CandidateSource, Embed, FusionRetrievalBackend, RetrievalBackend, RetrieveRequest,
    RetrieveResult, RetrieveScope, SearchError, VectorResult,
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

/// 召回加深倍数（过滤后不足时 `depth *= 8`，直到够数或该路取尽）。
const DEEPEN_FACTOR: usize = 8;

/// OverGraph 候选源（vector 路真实 + 可选 BM25 / 实体索引）。直接用作 [`CandidateSource`]
/// 时不过滤；按请求过滤见 [`ScopedSource`]。
pub struct OverGraphVectorCandidateSource {
    store: Arc<OverGraphStore>,
    embed: Arc<dyn Embed>,
    /// 最近一次 `vector()` 的上游失败原因（`None` = 通道可用）。
    last_vector_error: Mutex<Option<String>>,
    /// R9-7：BM25 内存倒排索引（`None` → bm25 通道空，零回归）。
    bm25: Option<Arc<RwLock<Bm25Index>>>,
    /// R9-7：BM25 通道候选深度（`query` 截断；默认 [`DEFAULT_BM25_TOPK`] = 100）。
    bm25_topk: usize,
    /// R9-16：实体内存索引（`None` → entity 通道空，零回归）。
    entities: Option<Arc<RwLock<EntityIndex>>>,
    /// R9-16：实体通道候选深度（默认复用 `fusion_entity_topk` = 100）。
    entity_topk: usize,
}

impl OverGraphVectorCandidateSource {
    /// 由共享 store 句柄 + 查询向量来源构造（无 BM25 索引 → bm25 通道空）。
    pub fn new(store: Arc<OverGraphStore>, embed: Arc<dyn Embed>) -> Self {
        Self {
            store,
            embed,
            last_vector_error: Mutex::new(None),
            bm25: None,
            bm25_topk: DEFAULT_BM25_TOPK,
            entities: None,
            entity_topk: DEFAULT_ENTITY_TOPK,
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

    /// R9-16：注入实体索引 + 候选深度（`top_k` 缺省/非正 → [`DEFAULT_ENTITY_TOPK`]）。
    pub fn with_entity_index(
        store: Arc<OverGraphStore>,
        embed: Arc<dyn Embed>,
        index: Arc<RwLock<EntityIndex>>,
        top_k: usize,
    ) -> Self {
        let mut s = Self::new(store, embed);
        s.set_entity_index(Some(index), top_k);
        s
    }

    /// R9-16：设置/清空实体索引与候选深度（`top_k` 非正 → 默认 100）。
    pub fn set_entity_index(&mut self, index: Option<Arc<RwLock<EntityIndex>>>, top_k: usize) {
        self.entities = index;
        self.entity_topk = if top_k == 0 {
            DEFAULT_ENTITY_TOPK
        } else {
            top_k
        };
    }

    fn set_error(&self, e: Option<String>) {
        let mut slot = self
            .last_vector_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *slot = e;
    }
}

impl OverGraphVectorCandidateSource {
    fn vector_hits(&self, v: &[f32], depth: usize) -> Result<Vec<Candidate>, StoreError> {
        let hits = self.store.vector_search_dense(v, depth, None)?;
        Ok(hits
            .into_iter()
            .map(|(node_id, score)| Candidate {
                node_id,
                score: score as f64,
            })
            .collect())
    }

    fn bm25_hits(&self, query: &str, depth: usize) -> Vec<Candidate> {
        let Some(index) = &self.bm25 else {
            return Vec::new();
        };
        let guard = index
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.query(query, depth)
    }

    /// R9-16：entity 通道（实体名匹配 → `MENTIONS` 出边 → `EpisodeNode`）。
    ///
    /// - 未注入索引 → `[]`（零回归）。
    /// - 候选 = 规则抽取精确查表 + 已知 `norm_name` 子串扫描（阈值 `>=2 CJK || >=3 ASCII`）。
    /// - 读 `EntityNode --MENTIONS--> EpisodeNode`（**出边**，D-direction）且只取目标为
    ///   `EpisodeNode` 的边；单实体读失败 fail-open（continue）。
    /// - `score = k / total`（k = 命中该 episode 的实体数，total = 本次命中实体总数），clamp [0,1]。
    fn entity_hits(&self, query: &str, depth: usize) -> Vec<Candidate> {
        let Some(index) = &self.entities else {
            return Vec::new();
        };
        let guard = index
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let mut matched: HashSet<String> = HashSet::new();
        // (1) 规则抽取（R9-9 纯函数）→ 精确 norm_name 查表。
        for c in shm_engine::extract_entity_candidates(query) {
            let norm = c.name.trim().to_lowercase();
            if let Some(id) = guard.get(&norm) {
                matched.insert(id.to_string());
            }
        }
        // (2) 已知 norm_name 子串扫描（阈值门控；query 与 norm 均小写后 contains）。
        let ql = query.to_lowercase();
        for norm in guard.norm_names() {
            if substring_eligible(norm)
                && ql.contains(norm.as_str())
                && let Some(id) = guard.get(norm)
            {
                matched.insert(id.to_string());
            }
        }
        if matched.is_empty() {
            return Vec::new();
        }

        // (3) entity_id → MENTIONS 出边 → EpisodeNode 集合（D-direction：出边非入边）。
        let mut episode_hits: HashMap<String, usize> = HashMap::new();
        for eid in &matched {
            let node = NodeRef {
                label: NodeLabel::EntityNode,
                key: eid.clone(),
            };
            let Ok(edges) = self.store.edges(&node, Some(EdgeLabel::Mentions)) else {
                continue; // fail-open：单实体读失败不影响其它实体
            };
            for e in edges {
                if e.to.label == NodeLabel::EpisodeNode {
                    *episode_hits.entry(e.to.key).or_insert(0) += 1;
                }
            }
        }

        // (4) score = 命中该 episode 的实体数 / 本次命中实体总数（clamp [0,1]）。
        let total = matched.len().max(1) as f64;
        let mut out: Vec<Candidate> = episode_hits
            .into_iter()
            .map(|(node_id, k)| Candidate {
                node_id,
                score: (k as f64 / total).clamp(0.0, 1.0),
            })
            .collect();
        // score 降序 + node_id 升序（确定性）。
        out.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| a.node_id.cmp(&b.node_id))
        });
        out.truncate(depth);
        out
    }

    /// 带过滤的一路召回：取 `depth` 条 → 按 `scope` 过滤 → 不足 `want` 且该路未取尽则加深重取。
    /// 结果保持原排序，至多 `depth` 条。
    fn recall(
        &self,
        scope: &RetrieveScope<'_>,
        want: usize,
        depth: usize,
        fetch: impl Fn(usize) -> Result<Vec<Candidate>, StoreError>,
    ) -> Result<Vec<Candidate>, StoreError> {
        if scope.is_unrestricted() {
            return fetch(depth);
        }
        let want = want.min(depth);
        let mut k = depth;
        loop {
            let hits = fetch(k)?;
            let exhausted = hits.len() < k;
            let keys: Vec<String> = hits.iter().map(|c| c.node_id.clone()).collect();
            let nodes = self.store.get_nodes_batch(NodeLabel::EpisodeNode, &keys)?;
            let mut kept: Vec<Candidate> = hits
                .into_iter()
                .zip(nodes)
                .filter(|(_, node)| node.as_ref().is_some_and(|(_, p)| scope.allows(p)))
                .map(|(c, _)| c)
                .collect();
            if kept.len() >= want || exhausted {
                kept.truncate(depth);
                return Ok(kept);
            }
            k = k.saturating_mul(DEEPEN_FACTOR);
        }
    }
}

impl CandidateSource for OverGraphVectorCandidateSource {
    fn vector(&self, query: &str) -> Vec<Candidate> {
        let result = self
            .embed
            .embed(query)
            .map_err(|e| e.to_string())
            .and_then(|v| {
                self.vector_hits(&v, FUSION_VECTOR_TOPK)
                    .map_err(|e| e.to_string())
            });
        self.set_error(result.as_ref().err().cloned());
        result.unwrap_or_default()
    }

    fn bm25(&self, query: &str) -> Vec<Candidate> {
        self.bm25_hits(query, self.bm25_topk)
    }

    fn entity(&self, query: &str) -> Vec<Candidate> {
        self.entity_hits(query, self.entity_topk)
    }

    fn vector_unavailable(&self) -> bool {
        self.last_vector_error
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_some()
    }
}

/// 单次请求的候选源：三路召回均按 `scope` 过滤；降级信号只属于本请求（并发请求互不串扰）。
struct ScopedSource<'a> {
    inner: &'a OverGraphVectorCandidateSource,
    scope: RetrieveScope<'a>,
    /// 每路过滤后至少要凑到的条数（受该路召回深度封顶）。
    want: usize,
    degraded: AtomicBool,
}

impl ScopedSource<'_> {
    /// 某一路失败 → 该路空 + 本请求降级（不放行未过滤的候选）。
    fn or_degrade<E: std::fmt::Display>(
        &self,
        channel: &str,
        result: Result<Vec<Candidate>, E>,
    ) -> Vec<Candidate> {
        result.unwrap_or_else(|e| {
            eprintln!("retrieve: {channel} channel unavailable: {e}");
            self.degraded.store(true, Ordering::Relaxed);
            Vec::new()
        })
    }
}

impl CandidateSource for ScopedSource<'_> {
    fn vector(&self, query: &str) -> Vec<Candidate> {
        let result = self
            .inner
            .embed
            .embed(query)
            .map_err(|e| e.to_string())
            .and_then(|v| {
                self.inner
                    .recall(&self.scope, self.want, FUSION_VECTOR_TOPK, |k| {
                        self.inner.vector_hits(&v, k)
                    })
                    .map_err(|e| e.to_string())
            });
        self.or_degrade("vector", result)
    }

    fn bm25(&self, query: &str) -> Vec<Candidate> {
        let result = self
            .inner
            .recall(&self.scope, self.want, self.inner.bm25_topk, |k| {
                Ok(self.inner.bm25_hits(query, k))
            });
        self.or_degrade("bm25", result)
    }

    fn entity(&self, query: &str) -> Vec<Candidate> {
        let result = self
            .inner
            .recall(&self.scope, self.want, self.inner.entity_topk, |k| {
                Ok(self.inner.entity_hits(query, k))
            });
        self.or_degrade("entity", result)
    }

    fn vector_unavailable(&self) -> bool {
        self.degraded.load(Ordering::Relaxed)
    }
}

/// 真实检索后端：FUSION（vector 通道走 OverGraph）+ 向量搜索直通。
pub struct OverGraphRetrievalBackend {
    /// 管线配置（自带候选源为空；候选由每次请求的 [`ScopedSource`] 提供）。
    fusion: FusionRetrievalBackend,
    source: OverGraphVectorCandidateSource,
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
        Self::with_clock_and_indexes(
            store,
            embed,
            clock,
            None,
            DEFAULT_BM25_TOPK,
            None,
            DEFAULT_ENTITY_TOPK,
        )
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
        Self::with_clock_and_indexes(
            store,
            embed,
            Arc::new(SystemBudgetClock),
            Some(index),
            top_k,
            None,
            DEFAULT_ENTITY_TOPK,
        )
    }

    /// R9-16：注入 BM25 + 实体索引（默认真实时钟；任一为 `None` → 该通道空）。
    pub fn with_bm25_and_entity(
        store: Arc<OverGraphStore>,
        embed: Box<dyn Embed>,
        bm25: Option<Arc<RwLock<Bm25Index>>>,
        bm25_topk: usize,
        entity: Option<Arc<RwLock<EntityIndex>>>,
        entity_topk: usize,
    ) -> Self {
        Self::with_clock_and_indexes(
            store,
            embed,
            Arc::new(SystemBudgetClock),
            bm25,
            bm25_topk,
            entity,
            entity_topk,
        )
    }

    /// R9-16：仅注入实体索引（无 BM25；默认真实时钟）。
    pub fn with_entity_index(
        store: Arc<OverGraphStore>,
        embed: Box<dyn Embed>,
        index: Arc<RwLock<EntityIndex>>,
        top_k: usize,
    ) -> Self {
        Self::with_clock_and_indexes(
            store,
            embed,
            Arc::new(SystemBudgetClock),
            None,
            DEFAULT_BM25_TOPK,
            Some(index),
            top_k,
        )
    }

    /// 启用重排（默认不重排）。
    pub fn with_reranker(mut self, reranker: Box<dyn shm_retrieval::Reranker>) -> Self {
        self.fusion = self.fusion.with_reranker(reranker);
        self
    }

    fn with_clock_and_indexes(
        store: Arc<OverGraphStore>,
        embed: Box<dyn Embed>,
        clock: Arc<dyn BudgetClock>,
        bm25: Option<Arc<RwLock<Bm25Index>>>,
        bm25_topk: usize,
        entity: Option<Arc<RwLock<EntityIndex>>>,
        entity_topk: usize,
    ) -> Self {
        let embed: Arc<dyn Embed> = Arc::from(embed);
        let mut source = OverGraphVectorCandidateSource::new(store, embed);
        source.set_bm25_index(bm25, bm25_topk);
        source.set_entity_index(entity, entity_topk);
        Self {
            fusion: FusionRetrievalBackend::empty(clock),
            source,
        }
    }
}

fn vector_result(hits: Vec<Candidate>) -> VectorResult {
    VectorResult {
        results: hits
            .into_iter()
            .map(|c| FusedItem {
                node_id: c.node_id,
                score: c.score,
                sources: SRC_VECTOR,
                multi: false,
            })
            .collect(),
        faiss_id: 0,
    }
}

impl RetrievalBackend for OverGraphRetrievalBackend {
    fn retrieve(&self, req: &RetrieveRequest) -> RetrieveResult {
        // 多取一倍：过时条目让位后仍能凑满 `top_k`。
        let wider = RetrieveRequest {
            top_k: req.top_k.saturating_mul(2),
            ..req.clone()
        };
        let source = ScopedSource {
            inner: &self.source,
            scope: req.scope(),
            // rerank 池要 RERANK_INPUT_K 条，至少凑满它。
            want: wider.top_k.max(RERANK_INPUT_K),
            degraded: AtomicBool::new(false),
        };
        let mut result = self.fusion.retrieve_from(&wider, &source);
        match crate::supersede::newest_first(
            &self.source.store,
            &source.scope,
            req.top_k,
            &result.results,
        ) {
            Ok((results, outdated)) => {
                result.results = results;
                result.outdated = outdated;
            }
            Err(e) => {
                eprintln!("retrieve: supersession lookup failed: {e}");
                result.results.truncate(req.top_k);
                result.degraded = true;
            }
        }
        let ids: Vec<String> = result.results.iter().map(|i| i.node_id.clone()).collect();
        match crate::supersede::amended(&self.source.store, &source.scope, &ids) {
            Ok(amended) => result.amended = amended,
            Err(e) => {
                eprintln!("retrieve: amendment lookup failed: {e}");
                result.degraded = true;
            }
        }
        result
    }

    fn search_vector(&self, query: &str, limit: usize) -> Result<VectorResult, SearchError> {
        self.search_vector_in(query, limit, &RetrieveScope::new(None, true, false))
    }

    fn search_vector_in(
        &self,
        query: &str,
        limit: usize,
        scope: &RetrieveScope<'_>,
    ) -> Result<VectorResult, SearchError> {
        let v = self.source.embed.embed(query).map_err(SearchError::Embed)?;
        self.source
            .recall(scope, limit, limit, |k| self.source.vector_hits(&v, k))
            .map(vector_result)
            .map_err(map_store_error)
    }
}
