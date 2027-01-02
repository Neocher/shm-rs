//! SHM-RS M7 HTTP :8000 兼容层（纯函数 handler，不绑 socket、无异步运行时）。
//!
//! 实现 golden `http_contracts.json` 冻结的 12 个契约端点（字段/状态码/错误体全绿）。
//! 真实 :8000 socket 传输层留 M7/M8 接线（`handle(req, cfg, ctx)` 是唯一入口）。
//!
//! 中间件顺序：BodySize → Auth → RateLimit → Router（4xx/5xx 短路）。

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use shm_engine::PipelineOutcome;
use shm_model::SourceType;
use shm_retrieval::Clock as BudgetClock;
pub use shm_retrieval::Strategy;
pub use shm_retrieval::pipeline::CandidateSource;
use shm_retrieval::{
    Candidate, DEFAULT_MAX_APPEND, DEFAULT_RETRIEVE_BUDGET_S, ExpansionCandidate, ExpansionChannel,
    ExpansionChannelFn, FusedItem, FusionWeights, IdentityReranker, Reranker, RetrievePipeline,
    run_retrieve_pipeline,
};
use shm_store::{
    EdgeLabel, EdgeRef, IndexError, NodeLabel, NodeRef, PropValue, Query, QueryResult, Store,
};

pub mod a2a_gateway;
pub mod admin;
pub mod backfill;
pub mod bm25;
pub mod conceptual;
pub mod conflicts;
pub mod dashboard;
pub mod dream_candidate;
pub mod dream_persist;
pub mod dream_run;
pub mod dream_status;
pub mod dream_summary;
pub mod embed;
pub mod entity_index;
pub mod fact_queue;
pub mod handlers;
pub mod hyperedge_create;
pub mod index_rebuild;
pub mod memory_reads;
pub mod middleware;
pub mod ontology;
pub mod ontology_tools;
pub mod passages;
pub mod procfs;
pub mod reconcile;
pub mod request;
pub mod rerank;
pub mod response;
pub mod retrieval_overgraph;
pub mod router;
pub mod sidecar;
pub mod store_backend;
mod supersede;
pub mod usage;
pub mod vector_search;
pub mod version;
pub mod whitelist;
pub mod working_memory;
pub mod writer;

pub use bm25::{
    BM25_MAX_DOC_TOKENS, Bm25Config, Bm25Index, Bm25Stats, DEFAULT_BM25_B, DEFAULT_BM25_K1,
    DEFAULT_BM25_TOPK, build_bm25_index, build_bm25_index_for_config, build_bm25_index_with,
    tokenize,
};
pub use dream_candidate::{
    CommunitySummary, CommunityText, DreamCandidateRecord, DreamCandidateStore,
    DreamCandidateSummary, InMemoryDreamCandidateStore, MergeOp, PruneOp,
};
pub use dream_persist::{DREAM_STATE_VERSION, DreamStateFile, load_state, write_state_file};
pub use dream_run::{
    DreamDataSource, DreamRun, EmptyDreamDataSource, candidate_record, dream_id,
    finalize_dream_run, run_dream_pipeline, run_dream_pipeline_default,
};
pub use dream_status::{
    DreamBackground, DreamJob, DreamShared, DreamSnapshot, DreamSpawner, DreamState, sync_spawner,
    thread_spawner,
};
pub use dream_summary::CommunitySummarizer;
pub use embed::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_EMBED_ENDPOINT, DEFAULT_READ_TIMEOUT, EMBED_DIM, Embed,
    EmbedError, FixedEmbedder, HttpEmbed,
};
pub use entity_index::{
    DEFAULT_ENTITY_TOPK, EntityConfig, EntityIndex, EntityIndexStats, build_entity_index,
    build_entity_index_for_config, substring_eligible,
};
pub use fact_queue::{
    DEFAULT_QUEUE_CAPACITY, DEFAULT_SHUTDOWN_TIMEOUT, FACT_AUDIT_REASON, FactExtractor, FactJob,
    FactQueue, FactQueueConfig, FactQueueCounters, FactQueueHandle, FactRecord, FactSink,
    MIN_CONTENT_CHARS, write_atomic_facts,
};
pub use vector_search::{
    FUSION_VECTOR_TOPK, FlatVectorRetrievalBackend, LoadError, VectorOnlyCandidateSource,
    load_fixed_embedder, load_flat_index,
};

pub use backfill::{BackfillReport, VectorBackfill};
pub use conceptual::{Analysis, AnalyzedConcept};
pub use conflicts::{ConflictView, ConflictWrite};
pub use hyperedge_create::{HyperedgeOutcome, HyperedgeSpec};
pub use index_rebuild::IndexRebuild;
pub use memory_reads::{
    conceptual_concepts, evidence_stats, procedural_patterns, session_memories,
};
pub use middleware::{
    AuthConfig, BodySizeLimit, Clock, FixedClock, OriginPolicy, RateLimitConfig, RateLimiter,
    TokenInfo,
};
pub use ontology::{AttributeDef, EdgeAttributeDef, EdgeTypeDef, EntityTypeDef, OntologyRegistry};
pub use passages::{
    Passage, PassageBackend, PassageIndex, PassageRequest, PassageResult, PassageSearch,
    PassageSync, RECALL_TOP_K, SyncReport, split,
};
pub use reconcile::{
    ConflictLog, ConflictRecord, ReconcileLog, ReconcileOutcome, ReconcileRequest, ReconcileResult,
    ReconcileStrategy,
};
pub use request::HttpRequest;
pub use rerank::SidecarReranker;
pub use response::HttpResponse;
pub use retrieval_overgraph::{
    OverGraphRetrievalBackend, OverGraphVectorCandidateSource, SystemBudgetClock,
};
pub use sidecar::{
    AuditBackend, AuditChainFile, DREAM_PAGE_LIMIT, DREAM_SCAN_LIMIT, EvidenceFile, EvidenceLoader,
    FileDreamCandidateStore, OverGraphDreamDataSource, SidecarError, format_utc_timestamp,
    serialize_audit_block,
};
pub use store_backend::OverGraphStoreBackend;
pub use version::{COMMIT, VERSION, VERSION_NAME};
pub use whitelist::{QueryBlock, validate_readonly_query};
pub use working_memory::{MemoryItem, WORKING_MEMORY_MAX, WorkingMemory};
pub use writer::{OverGraphWriterBackend, WriterOptions};

/// `/health` 真实存储统计（R8W-1；`StoreBackend::health_stats` 返回值）。
///
/// `node_count`：`store.stats().node_count`（overgraph `db.node_count()` 近似 live，
/// 漂移 D2）；`hyperedge_count`：精确 `CountNodes{Some(HyperedgeNode)}`；
/// `vector_index_size`：R8W-1 无直接 API → 0（漂移 D7）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HealthStats {
    pub node_count: usize,
    pub hyperedge_count: usize,
    pub vector_index_size: usize,
}

/// 实体关系槽位（`/ontology/entity/{id}/relations` 的 `{pred: {dst: slot}}` 内层值）。
#[derive(Debug, Clone, PartialEq)]
pub struct EntityRelationSlot {
    /// 固化 REL 边 props `confidence`（缺失/非数值 → 0.0）。
    pub confidence: f64,
    /// 入边标记：`Some("in")` = 槽位由入边填充；出边 `None`（不写 `direction` 键）。
    pub direction: Option<String>,
    /// 固化边（带 `predicate` 属性）为 `true`；`POST /batch/relations` 直接写入的为 `false`。
    pub solidified: bool,
}

/// 实体关系映射 `{predicate: {dst_id: slot}}`（对齐 Python `get_entity_relations` 固化子集）。
pub type EntityRelations = BTreeMap<String, BTreeMap<String, EntityRelationSlot>>;

/// 1 跳谓词邻居（`/relations/neighbors` 的 `neighbors[]` 元素）。
#[derive(Debug, Clone, PartialEq)]
pub struct RelNeighbor {
    pub dst_id: String,
    pub predicate: String,
    pub confidence: f64,
}

/// 会话记忆一行（`GET /sessions/{session_id}/memories` 的 `memories[]` 元素）。
#[derive(Debug, Clone, PartialEq)]
pub struct SessionMemory {
    pub id: String,
    pub content: String,
    pub created_at: f64,
    pub source: String,
}

/// 程序性模式（`GET /procedural/patterns` 的 `patterns[]` 元素）。
#[derive(Debug, Clone, PartialEq)]
pub struct ProceduralPattern {
    pub signature: String,
    pub confidence: f64,
    pub frequency: u64,
}

/// 概念（`GET /conceptual/concepts` 的 `concepts[]` 元素）。
#[derive(Debug, Clone, PartialEq)]
pub struct Concept {
    pub concept_name: String,
    pub abstraction_level: String,
    pub confidence: f64,
}

/// 社区节点（`POST /conceptual/analyze` 的输入单元）。
#[derive(Debug, Clone, PartialEq)]
pub struct CommunityNode {
    pub id: String,
    pub name: String,
    pub summary: String,
    pub keywords: Vec<String>,
    pub member_count: usize,
}

/// evidence `top_evidence[]` 元素（`GET /evidence/stats`）。
#[derive(Debug, Clone, PartialEq)]
pub struct EvidenceItem {
    pub content: String,
    pub count: u64,
    pub boost: f64,
    pub sources_agg: usize,
}

/// evidence 统计快照（`AppContext.evidence`；`None` = 追踪器未初始化）。
#[derive(Debug, Clone, PartialEq)]
pub struct EvidenceStats {
    pub total_records: usize,
    pub total_sources: usize,
    pub top_evidence: Vec<EvidenceItem>,
}

/// 视觉记忆节点（`GET /memories/visual` 的 `visuals[]` 元素 / 详情数据源）。
#[derive(Debug, Clone, PartialEq)]
pub struct VisualNode {
    pub id: String,
    pub caption: String,
    pub image_path: String,
    pub source: String,
    pub created_at: f64,
}

/// 情节读回（`GET /memories/episodes/{episode_id}`，字段对齐 Python `EpisodeResponse`）。
#[derive(Debug, Clone, PartialEq)]
pub struct EpisodeRead {
    pub episode_id: String,
    pub content: String,
    pub tau_initial: f64,
    pub tau_decay_seconds: f64,
    pub created_at: f64,
    pub source: String,
    pub status: String,
    pub error: Option<String>,
}

/// 超边读视图（R9-9；`/hyperedges*` 4 条只读路由；字段对齐 Python `HyperedgeResponse`）。
///
/// `hyperedge_type` = `"episode" | "temporal" | "semantic"`；`member_ids` 由
/// `HYPEREDGE_MEMBER` 边读出（HyperedgeNode → EpisodeNode）；`metadata` 为 JSON 对象
/// （存储 JSON 串解析失败/缺省 → `{}`）；`gate_value` 缺省 1.0。
#[derive(Debug, Clone, PartialEq)]
pub struct HyperedgeView {
    pub id: String,
    pub hyperedge_type: String,
    pub member_ids: Vec<String>,
    pub created_at: f64,
    pub gate_value: f64,
    pub metadata: serde_json::Value,
}

/// 检索结果项富化所需的节点元数据（R8W-4）。
///
/// 字段来源 = OverGraph `EpisodeNode` props（对齐 `episode_from_props` 缺省口径）。
/// 不含 `hyperedge_id/community_id/risk_level/modality`（enriched 序列化器内硬编码）。
#[derive(Debug, Clone, PartialEq)]
pub struct NodeSummary {
    pub content: String,
    pub source: String,
    pub created_at: f64,
    pub tau_value: f64,
}

/// 溯源操作（`GET /memories/audit/{node_id}` 的 `operations[]` 元素）。
#[derive(Debug, Clone, PartialEq)]
pub struct AuditOperation {
    pub op_type: String,
    pub node_id: String,
    pub old_value: Option<String>,
    pub new_value: Option<String>,
    pub reason: String,
}

/// 节点溯源链（`GET /memories/audit/{node_id}` 响应体）。
#[derive(Debug, Clone, PartialEq)]
pub struct AuditTrace {
    pub node_id: String,
    pub operations: Vec<AuditOperation>,
    pub chain_verified: bool,
    pub total_blocks: u64,
}

/// 节点存在性占位（restore/promote/audit 的 404 判定；真实 store 接 M7/M8）。
pub trait StoreBackend: Send + Sync {
    fn node_exists(&self, id: &str) -> bool;

    /// 读实体关系（R5-03 `/relations`）：固化 REL 边子集 `{pred: {dst: slot}}`。
    ///
    /// `None` = 后端不支持 → handler 返 503 `{"detail":"Not supported by backend"}`（P3）。
    fn get_entity_relations(&self, _id: &str) -> Option<EntityRelations> {
        None
    }

    /// 读实体 1 跳谓词邻居（R5-03 `/relations/neighbors`，只出边；`predicates: None` = 不过滤）。
    ///
    /// `None` = 后端不支持 → 503（P3）。
    fn get_rel_neighbors(
        &self,
        _id: &str,
        _predicates: Option<Vec<String>>,
    ) -> Option<Vec<RelNeighbor>> {
        None
    }

    /// 读会话记忆（R7-2 `GET /sessions/{session_id}/memories`）。
    ///
    /// `None` = 后端不支持 → 503 `{"detail":"GraphLite store not available"}`。
    fn get_session_memories(&self, _session_id: &str, _limit: usize) -> Option<Vec<SessionMemory>> {
        None
    }

    /// 读程序性模式（R7-2 `GET /procedural/patterns`）。
    ///
    /// `None` = 后端不支持 → 503。
    fn get_procedural_patterns(&self, _min_confidence: f64) -> Option<Vec<ProceduralPattern>> {
        None
    }

    /// 读概念（R7-2 `GET /conceptual/concepts`；`level: None` = 不过滤层）。
    ///
    /// `None` = 后端不支持 → 503。
    fn get_concepts(&self, _level: Option<&str>) -> Option<Vec<Concept>> {
        None
    }

    /// 读社区节点（R7-2 `POST /conceptual/analyze`）。
    ///
    /// `None` = 后端不支持 → 503 `{"detail":"GraphLite store not available"}`。
    fn get_community_nodes(&self) -> Option<Vec<CommunityNode>> {
        None
    }

    /// 按 `detected_at` 倒序的冲突（`GET /conflicts`）。`Err` = 后端不支持或读失败 → 503。
    fn list_conflicts(
        &self,
        _limit: usize,
        _include_resolved: bool,
    ) -> Result<Vec<ConflictView>, String> {
        Err("GraphLite store not available".to_string())
    }

    /// 分页读有关键词的社区，汇总跨社区概念（`POST /conceptual/analyze`）。
    fn analyze_concepts(&self) -> Result<Analysis, String> {
        Err("GraphLite store not available".to_string())
    }

    /// 只读 GQL（`POST /query`）。`None` = 后端不支持。
    fn query_read_only(
        &self,
        _query: &str,
        _params: &serde_json::Map<String, serde_json::Value>,
    ) -> Option<Result<shm_store_overgraph::QueryRows, shm_store_overgraph::QueryError>> {
        None
    }

    /// 社区列表的一页，新的在前（`GET /communities`）。`None` = 后端不支持或读失败 → 503。
    fn list_communities(&self, _offset: usize, _limit: usize) -> Option<Vec<CommunityNode>> {
        None
    }

    /// 读单个社区（`GET /communities/{id}`）：外层 `None` = 后端不支持或读失败 → 503；
    /// 内层 `None` → 404。
    fn get_community_node(&self, _id: &str) -> Option<Option<CommunityNode>> {
        None
    }

    /// 读视觉记忆节点（R7-25 `GET /memories/visual`）。
    ///
    /// `None` = 后端不支持 → 503 `{"detail":"GraphLite store not available"}`。
    fn get_visual_nodes(&self, _limit: usize) -> Option<Vec<VisualNode>> {
        None
    }

    /// 读单个视觉节点（R7-25 `GET /memories/visual/{visual_id}`，heatmap 亦复用）。
    ///
    /// 外层 `None` = 后端不支持 → 503；`Some(None)` = 缺失 → 404；`Some(Some(n))` = 命中。
    fn get_visual_node(&self, _id: &str) -> Option<Option<VisualNode>> {
        None
    }

    /// 列超边（R9-9 `GET /hyperedges?limit=`；按 `created_at DESC` 截断到 `limit`）。
    ///
    /// `None` = 后端不支持 → 503 `{"detail":"Hyperedge system not available"}`。
    fn list_hyperedges(&self, _limit: usize) -> Option<Vec<HyperedgeView>> {
        None
    }

    /// 读单个超边（R9-9 `GET /hyperedges/{hyperedge_id}`）。
    ///
    /// 外层 `None` = 后端不支持 → 503 `{"detail":"Hyperedge manager not available"}`；
    /// `Some(None)` = 缺失 → 404 `{"detail":"Hyperedge {id} not found"}`；`Some(Some(v))` = 命中。
    fn get_hyperedge(&self, _id: &str) -> Option<Option<HyperedgeView>> {
        None
    }

    /// 读包含指定节点的超边（R9-9 `GET /hyperedges/by-node/{node_id}`）。
    ///
    /// `None` = 后端不支持 → 503 `{"detail":"HyperedgeManager not available"}`；
    /// `Some(vec)` = 200 `{"hyperedges":[...], "total": N}`（无 → 空数组 total 0）。
    fn hyperedges_by_node(&self, _node_id: &str) -> Option<Vec<HyperedgeView>> {
        None
    }

    /// 读包含指定节点的超边（R9-9 `GET /nodes/{node_id}/hyperedges`；与 by-node 同源）。
    ///
    /// `None` = 后端不支持 → 503 `{"detail":"Hyperedge manager not available"}`。
    fn node_hyperedges(&self, _node_id: &str) -> Option<Vec<HyperedgeView>> {
        None
    }

    /// 读单个情节节点（R7-25 `GET /memories/episodes/{episode_id}`）。
    ///
    /// 外层 `None` = 后端不支持 → 503；`Some(None)` = 缺失 → 404；`Some(Some(e))` = 命中。
    fn get_episode(&self, _id: &str) -> Option<Option<EpisodeRead>> {
        None
    }

    /// 一条记忆的更正历史：外层 `None` = 后端不可用（503），`Some(None)` = 缺失或不可见（404）。
    fn memory_history(
        &self,
        _id: &str,
        _scope: &RetrieveScope<'_>,
    ) -> Option<Option<MemoryHistory>> {
        None
    }

    /// 检索结果项富化摘要（R8W-4）。
    ///
    /// `None` = 后端不支持（占位/内存后端）或节点缺失/读失败 → handler 该项回退 legacy
    /// 形状 `{node_id,score,sources,multi}`（既有 golden/单测零回归）。
    fn node_summary(&self, _id: &str) -> Option<NodeSummary> {
        None
    }

    /// 批量富化摘要（R9-2 消 N+1）：一次批量读全部 `ids`；返回与 `ids` 按位置对齐
    /// （缺失/读失败项 `None` → 序列化器逐项回退 legacy）。
    ///
    /// 默认实现逐条回落 [`Self::node_summary`]（`InMemoryStoreBackend` 等零改动）；
    /// 真实 OverGraph 后端覆写为一次 `get_nodes_batch`。
    fn node_summaries(&self, ids: &[String]) -> Vec<Option<NodeSummary>> {
        ids.iter().map(|id| self.node_summary(id)).collect()
    }

    /// 仪表盘计数（不含已归档）；`None` = 后端不支持或读失败 → 503。
    fn dashboard_counts(&self) -> Option<dashboard::Counts> {
        None
    }

    /// 仪表盘记忆页（新的在前，不含已归档）：`(未归档总数, 本页)`；`None` → 503。
    fn dashboard_memories(
        &self,
        _offset: usize,
        _limit: usize,
    ) -> Option<(usize, Vec<dashboard::MemoryRow>)> {
        None
    }

    /// 读节点溯源链（R7-25 `GET /memories/audit/{node_id}`）。
    ///
    /// `None` = 溯源链不可用 → 503 `{"detail":"Audit chain not available"}`；
    /// `Some(trace)` → 200（未知节点 → `operations:[]`，永不 404，D-audit-404）。
    fn get_audit_trace(&self, _node_id: &str) -> Option<AuditTrace> {
        None
    }

    /// 现行记忆正文（至多 `limit` 条，跳过归档/被取代/隔离）；`None` = 后端不支持或读库失败。
    fn episode_contents(&self, _limit: usize) -> Option<Vec<String>> {
        None
    }

    /// 实体 `attrs_json` 侧车原文：`None` = 后端不支持；`Some(None)` = 实体不存在。
    fn get_entity_attributes(&self, _id: &str) -> Option<Option<String>> {
        None
    }

    /// `/health` 真实存储统计（R8W-1，P3）。
    ///
    /// `None` = 占位/内存后端 → handler 保留硬编码 0（既有 `/health` 测试零回归）；
    /// `Some(stats)` = 真实后端（`OverGraphStoreBackend`）→ 逐次直查 DB（无缓存）。
    fn health_stats(&self) -> Option<HealthStats> {
        None
    }

    /// dream AUDIT 步追加一个 governance BLAKE3 块（R8W-3，孔明裁定 A）。
    ///
    /// 默认 `Err("audit backend not configured")`（占位/内存后端 → 既有测试零回归；
    /// dream 侧 fail-open：append 失败不改 dream 响应、不截断 audit 文件）。
    /// `OverGraphStoreBackend` 有 `audit: Some(_)` 时委托 [`AuditBackend::append`]。
    fn audit_append(
        &self,
        _ops: &[shm_governance::audit::AuditOperation],
        _stats: &shm_governance::audit::BlockStats,
    ) -> Result<String, String> {
        Err("audit backend not configured".to_string())
    }

    /// R9-4（P4）：取出可 `Send + Sync` 的审计后端句柄，供后台 dream job 追加审计块。
    ///
    /// 默认 `None`（占位/内存后端）；仅 `OverGraphStoreBackend` 覆写返回 `audit.clone()`。
    fn audit_backend(&self) -> Option<Arc<dyn AuditBackend>> {
        None
    }
}

/// 从 `Store` 读固化 REL 边并合并成 [`EntityRelations`]（出边先、入边后：入边覆盖同
/// `(pred, dst)` 槽位并标 `direction="in"` —— 对齐 Python `get_entity_relations`）。
///
/// 参考实现：本任务不把真实 OverGraph 接进 `AppContext`（P3，留 R6/R7）。节点不存在 /
/// 读失败 → 空映射（对齐 Python `except: pass` + 空侧车 → `200 {}`，不 404）。
pub fn read_entity_relations<S: Store>(store: &mut S, entity_id: &str) -> EntityRelations {
    let mut out_edges = Vec::new();
    let mut in_edges = Vec::new();
    for label in RELATION_NODE_LABELS {
        let node = NodeRef {
            label,
            key: entity_id.to_string(),
        };
        out_edges.extend(read_edges(
            store,
            &Query::GetEdges {
                node: node.clone(),
                label: None,
            },
        ));
        in_edges.extend(read_edges(
            store,
            &Query::IncomingEdges { node, label: None },
        ));
    }
    entity_relations_from_edges(&out_edges, &in_edges)
}

/// 纯函数（R9-6）：由出边/入边列表合并成 [`EntityRelations`]（入边覆盖同 `(pred, dst)`
/// 槽位并标 `direction="in"`；与 `read_entity_relations` 同一份逻辑，供无锁 `&self` 路径复用）。
pub fn entity_relations_from_edges(out_edges: &[EdgeRef], in_edges: &[EdgeRef]) -> EntityRelations {
    let mut rels: EntityRelations = BTreeMap::new();
    // 入边在后：dst = 源端点（`from`），覆盖同 (pred, dst) 槽位并标 direction="in"。
    let edges = out_edges
        .iter()
        .map(|e| (e, &e.to.key, None))
        .chain(in_edges.iter().map(|e| (e, &e.from.key, Some("in"))));
    for (edge, dst, direction) in edges {
        let Some((pred, confidence)) = rel_edge_pred_confidence(edge) else {
            continue;
        };
        let solidified =
            matches!(edge.props.get("predicate"), Some(PropValue::Str(s)) if !s.is_empty());
        let dsts = rels.entry(pred).or_default();
        // 未固化的同名关系不得盖掉固化槽位（会丢 confidence）。
        if !solidified && dsts.get(dst).is_some_and(|slot| slot.solidified) {
            continue;
        }
        dsts.insert(
            dst.clone(),
            EntityRelationSlot {
                confidence,
                direction: direction.map(str::to_string),
                solidified,
            },
        );
    }
    rels
}

/// 从 `Store` 读出边 REL 边并过滤成 [`RelNeighbor`]（只出边；定序 `(dst_id, predicate)` 升序）。
///
/// `predicates: None` 或空切片 = 不过滤（对齐 Python `if predicates and pred not in predicates`）；
/// 非空 = 精确匹配。`confidence` 缺失 → 0.0；`predicate` 缺失/空 → 跳过。
pub fn read_rel_neighbors<S: Store>(
    store: &mut S,
    entity_id: &str,
    predicates: Option<&[String]>,
) -> Vec<RelNeighbor> {
    let mut edges = Vec::new();
    for label in RELATION_NODE_LABELS {
        let node = NodeRef {
            label,
            key: entity_id.to_string(),
        };
        edges.extend(read_edges(store, &Query::GetEdges { node, label: None }));
    }
    rel_neighbors_from_edges(&edges, predicates)
}

/// 纯函数（R9-6）：由出边列表过滤成 [`RelNeighbor`]（定序 `(dst_id, predicate)` 升序）。
pub fn rel_neighbors_from_edges(
    edges: &[EdgeRef],
    predicates: Option<&[String]>,
) -> Vec<RelNeighbor> {
    let mut out: Vec<RelNeighbor> = Vec::new();
    for edge in edges {
        if let Some((pred, confidence)) = rel_edge_pred_confidence(edge) {
            if predicates.is_some_and(|ps| !ps.is_empty() && !ps.iter().any(|p| p == &pred)) {
                continue;
            }
            out.push(RelNeighbor {
                dst_id: edge.to.key.clone(),
                predicate: pred,
                confidence,
            });
        }
    }
    // D2：Python GQL 返回序非确定；Rust 定序 `(dst_id, predicate)` 升序（对拍两侧同排序）。
    out.sort_by(|a, b| {
        (a.dst_id.as_str(), a.predicate.as_str()).cmp(&(b.dst_id.as_str(), b.predicate.as_str()))
    });
    // 同一关系可能同时存在于两种实体节点或多种边类型下，对外只报一次。
    out.dedup();
    out
}

/// 实体关系所在的节点类型：`POST /batch/relations` 写 `OntologyEntity`，固化边在 `EntityNode`。
pub const RELATION_NODE_LABELS: [NodeLabel; 2] = [NodeLabel::EntityNode, NodeLabel::OntologyEntity];

/// 属于某命名空间的 Episode key（升序去重）：`namespace` 属性相等，或经旧数据的
/// `SessionNode{key=ns}-[:SESSION_MEMBER]->` 关联。
pub(crate) fn namespace_episode_ids(
    store: &shm_store_overgraph::OverGraphStore,
    namespace: &str,
) -> Result<std::collections::BTreeSet<String>, shm_store::StoreError> {
    const PAGE: usize = 500;
    let mut ids = std::collections::BTreeSet::new();
    let mut after = None;
    loop {
        let (nodes, next) = store.get_nodes_by_label_page(NodeLabel::EpisodeNode, PAGE, after)?;
        ids.extend(nodes.into_iter().filter_map(|(key, props)| {
            matches!(props.get("namespace"), Some(PropValue::Str(s)) if s == namespace)
                .then_some(key)
        }));
        if next.is_none() {
            break;
        }
        after = next;
    }
    let session = NodeRef {
        label: NodeLabel::SessionNode,
        key: namespace.to_string(),
    };
    match store.edges(&session, Some(EdgeLabel::SessionMember)) {
        Ok(edges) => ids.extend(
            edges
                .into_iter()
                .filter(|e| e.to.label == NodeLabel::EpisodeNode)
                .map(|e| e.to.key),
        ),
        Err(shm_store::StoreError::NotFound(_)) => {}
        Err(e) => return Err(e),
    }
    Ok(ids)
}

/// 每向读边上限（对齐 Python `get_entity_relations` 出/入各 `LIMIT 200`、
/// `get_rel_neighbors` 出边 `LIMIT 200`；design §1.1 / §1.2 / 硬要求 #2）。
pub const RELATION_EDGE_LIMIT: usize = 200;

/// 执行一条读边 query：`Edges` 截断到 [`RELATION_EDGE_LIMIT`]（先 LIMIT 再过滤——对齐
/// Python：GQL 先 `LIMIT 200`，Python 侧再按 `predicate`/谓词过滤）；NotFound/其他错误 → 空。
fn read_edges<S: Store>(store: &mut S, query: &Query) -> Vec<EdgeRef> {
    match store.execute(query) {
        Ok(QueryResult::Edges(edges)) => edges.into_iter().take(RELATION_EDGE_LIMIT).collect(),
        _ => Vec::new(),
    }
}

/// 关系边 → `(predicate, confidence)`：`REL_*` / `RELATES_TO` 边，谓词取 `predicate`（固化边）
/// 或 `relation`（`POST /batch/relations`），都为空则跳过；`confidence` 缺失/非数值 → 0.0。
fn rel_edge_pred_confidence(edge: &EdgeRef) -> Option<(String, f64)> {
    if !matches!(&edge.label, EdgeLabel::Rel(_) | EdgeLabel::RelatesTo) {
        return None;
    }
    let pred = ["predicate", "relation"]
        .iter()
        .find_map(|key| match edge.props.get(*key) {
            Some(PropValue::Str(s)) if !s.is_empty() => Some(s.clone()),
            _ => None,
        })?;
    let confidence = match edge.props.get("confidence") {
        Some(PropValue::Float(f)) => *f,
        Some(PropValue::Int(i)) => *i as f64,
        _ => 0.0,
    };
    Some((pred, confidence))
}

/// `POST /memories/retrieve` top_k 缺省值（SDD-001 §2.5 `top_k_fusion=30`）。
pub const DEFAULT_RETRIEVE_TOP_K: usize = 30;

/// 检索请求（8 字段对齐 golden `request_fields`；`strategy` 闭域，未知→`Auto`）。
#[derive(Debug, Clone, PartialEq)]
pub struct RetrieveRequest {
    pub query: String,
    pub top_k: usize,
    pub strategy: Strategy,
    pub include_shared: bool,
    pub include_archived: bool,
    pub namespace: Option<String>,
    pub session_ts: Option<f64>,
    pub include_audit: bool,
}

impl Default for RetrieveRequest {
    fn default() -> Self {
        Self {
            query: String::new(),
            top_k: DEFAULT_RETRIEVE_TOP_K,
            strategy: Strategy::Auto,
            include_shared: true,
            include_archived: false,
            namespace: None,
            session_ts: None,
            include_audit: false,
        }
    }
}

/// 检索可见范围（召回阶段过滤用；见 [`RetrieveScope::allows`]）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetrieveScope<'a> {
    /// `None` = 不限命名空间（MCP 契约「空 = 搜全部」；空串由 [`Self::new`] 归一为 `None`）。
    pub namespace: Option<&'a str>,
    pub include_shared: bool,
    pub include_archived: bool,
}

impl<'a> RetrieveScope<'a> {
    pub fn new(namespace: Option<&'a str>, include_shared: bool, include_archived: bool) -> Self {
        Self {
            namespace: namespace.filter(|n| !n.is_empty()),
            include_shared,
            include_archived,
        }
    }

    /// 不过滤任何节点（调用方可省去属性读取）。
    pub fn is_unrestricted(&self) -> bool {
        self.namespace.is_none() && self.include_shared && self.include_archived
    }

    /// 节点是否可见：归档默认排除；`shared` 对所有命名空间可见（`include_shared=false` 时
    /// 一律排除）；其余须 `namespace` 完全相同（无 `namespace` 的节点不属于任何命名空间）。
    pub fn allows(&self, props: &shm_store::Props) -> bool {
        let text = |key: &str| match props.get(key) {
            Some(PropValue::Str(s)) => s.as_str(),
            _ => "",
        };
        if !self.include_archived && sidecar::dream_source::prop_truthy(props, "archived") {
            return false;
        }
        if text("visibility").eq_ignore_ascii_case("shared") {
            return self.include_shared;
        }
        self.namespace.is_none_or(|ns| text("namespace") == ns)
    }
}

impl RetrieveRequest {
    /// 本请求的可见范围。
    pub fn scope(&self) -> RetrieveScope<'_> {
        RetrieveScope::new(
            self.namespace.as_deref(),
            self.include_shared,
            self.include_archived,
        )
    }
}

/// 检索后端（retrieve 接收全字段 [`RetrieveRequest`]；search_vector 走向量索引）。
pub trait RetrievalBackend: Send + Sync {
    fn retrieve(&self, req: &RetrieveRequest) -> RetrieveResult;
    fn search_vector(&self, query: &str, limit: usize) -> Result<VectorResult, SearchError>;

    /// 限定命名空间的向量搜索。默认实现 fail-closed 报错：不支持过滤的后端不得返回未过滤结果。
    fn search_vector_in(
        &self,
        _query: &str,
        _limit: usize,
        _scope: &RetrieveScope<'_>,
    ) -> Result<VectorResult, SearchError> {
        Err(SearchError::Store(
            "namespace filtering not supported by backend".to_string(),
        ))
    }
}

/// vector search 错误（embed 失败 / 索引错误 / 存储错误 → HTTP 503）。
#[derive(Debug)]
pub enum SearchError {
    /// query 向量来源失败（未知 key 等）。
    Embed(EmbedError),
    /// 索引错误（维度不匹配 / 非有限向量）。
    Index(IndexError),
    /// 存储错误（R8W-1：OverGraph 向量查询失败 / DB 已关闭）。
    Store(String),
}

impl fmt::Display for SearchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SearchError::Embed(e) => write!(f, "embed: {e}"),
            SearchError::Index(e) => write!(f, "index: {e}"),
            SearchError::Store(s) => write!(f, "store: {s}"),
        }
    }
}

impl std::error::Error for SearchError {}

/// 写请求输入（handler → writer；含落库 props 所需字段）。
#[derive(Debug, Clone, PartialEq)]
pub struct WriteInput {
    pub content: String,
    pub source: String,
    pub force_promote: bool,
    /// 解析后的来源类型（`shm_model::resolve_source_type` 结果；落库 props 用）。
    pub source_type: SourceType,
    /// 命名空间（缺省 `None` → props 落 `Null`）。
    pub namespace: Option<String>,
    /// 可见性（缺省 `"private"`，对齐 Python 默认）。
    pub visibility: String,
    /// metadata 原始 JSON 文本（缺省 `None` → props 落 `Null`）。
    pub metadata: Option<String>,
    /// 请求时间（`ctx.now()` 秒）。
    pub created_at: f64,
    /// 本条取代的旧记忆 node_id（旧记忆保留，只作标记）。
    pub supersedes: Vec<String>,
    /// 本条部分更正的旧记忆 node_id（旧记忆仍是现行记忆，只作标记）。
    pub amends: Vec<String>,
}

/// 写管线结果（handler 据此组装完整响应，不再硬编码 tau/ep_id）。
#[derive(Debug, Clone, PartialEq)]
pub struct WriteResult {
    pub outcome: PipelineOutcome,
    pub episode_id: String,
    pub tau_initial: f64,
    /// `WriteInput::supersedes` 逐条的处理结果。
    pub superseded: Vec<(String, SupersedeOutcome)>,
    /// `WriteInput::amends` 逐条的处理结果。
    pub amended: Vec<(String, SupersedeOutcome)>,
}

/// 更正历史里的一个版本（原文完整）。
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryVersion {
    pub node_id: String,
    pub content: String,
    pub source: String,
    pub created_at: f64,
    /// 直接取代本条的 node_id。
    pub superseded_by: Option<String>,
    /// 标记取代的时间（补标的会晚于新记忆的写入时间）。
    pub superseded_at: Option<f64>,
    /// 本条直接取代的 node_id。
    pub supersedes: Vec<String>,
    /// 部分更正了本条的 node_id。
    pub amended_by: Vec<String>,
    /// 本条部分更正的 node_id。
    pub amends: Vec<String>,
    pub archived: bool,
}

/// 一条记忆的全部版本。
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryHistory {
    /// 库中现存的最新一条；取代它的那条若已删除，则它的 `superseded_by` 会出现在 `missing` 里。
    pub current: String,
    /// 按写入时间从旧到新。
    pub versions: Vec<MemoryVersion>,
    /// 与上面各版本有部分更正关系的记忆（双向，一层；含取代了更正者的新记忆），从旧到新。
    pub amendments: Vec<MemoryVersion>,
    /// 关系里提到、但已不在库中的 node_id。
    pub missing: Vec<String>,
    /// 版本数超过上限，没有列全。
    pub truncated: bool,
}

/// 标记取代 / 部分更正关系的结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SupersedeOutcome {
    /// 已标记（或本来就是这个状态）。
    Done,
    /// 节点不存在。
    NotFound { id: String },
    /// 两条记忆不能建立这种关系。
    Refused { reason: String },
    /// store 错误 / backend 不支持。
    Unavailable { message: String },
}

/// promote 端点结果（`POST /memories/promote`；P1/P2 以 golden 为准）。
#[derive(Debug, Clone, PartialEq)]
pub enum PromoteOutcome {
    /// 新建 Layer2 节点成功（返回新 `episode_id`）。
    Created { episode_id: String },
    /// Layer1 记录不存在 → 404。
    NotFound,
    /// store 不可用 / backend 不支持 → 503。
    Unavailable { message: String },
}

/// 媒体种类（multimodal 落盘命名 / 扩展名）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaKind {
    Image,
    Audio,
    Video,
}

impl MediaKind {
    /// 文件名用短名（`image` / `audio` / `video`）。
    pub fn as_str(self) -> &'static str {
        match self {
            MediaKind::Image => "image",
            MediaKind::Audio => "audio",
            MediaKind::Video => "video",
        }
    }

    /// 缺省扩展名（`png` / `wav` / `mp4`）。
    pub fn extension(self) -> &'static str {
        match self {
            MediaKind::Image => "png",
            MediaKind::Audio => "wav",
            MediaKind::Video => "mp4",
        }
    }
}

/// 媒体落盘错误。
#[derive(Debug, Clone, PartialEq)]
pub enum MediaError {
    /// 未配置媒体目录（fail-closed → 503 `media store not configured`）。
    NotConfigured,
    /// 写文件失败（skip 该媒体）。
    Io(String),
}

/// multimodal 写输入（handler 落盘媒体后调 writer 持久化 episode；无媒体嵌入器）。
#[derive(Debug, Clone, PartialEq)]
pub struct MultimodalInput {
    pub text: String,
    pub source: String,
    pub source_type: SourceType,
    pub namespace: Option<String>,
    pub visibility: String,
    pub metadata: Option<String>,
    pub created_at: f64,
}

/// multimodal 写结果。
#[derive(Debug, Clone, PartialEq)]
pub struct MultimodalResult {
    /// 响应 `episode_id`（恒有值；空请求也生成但 `persisted == false`）。
    pub episode_id: String,
    /// 是否真的写了 `EpisodeNode`（`text` 非空才写）。
    pub persisted: bool,
    /// store 失败 → handler 503 `{"detail":...}`。
    pub error: Option<String>,
}

/// 归档端点结果（`POST /episodes/{id}/archive`）。
#[derive(Debug, Clone, PartialEq)]
pub enum ArchiveOutcome {
    Archived,
    AlreadyArchived,
    NotFound,
    Refused { reason: String },
    Unavailable { message: String },
}

/// restore 端点结果（`POST /episodes/{episode_id}/restore`；真实 unarchive）。
#[derive(Debug, Clone, PartialEq)]
pub enum RestoreOutcome {
    /// 读回 props 全文 + 置 `archived="false"` + flush 成功。
    Restored,
    /// Episode 不存在 → 404。
    NotFound,
    /// store 不可用 / backend 不支持 → 503。
    Unavailable { message: String },
}

/// delete_namespace 端点结果（`DELETE /memories/namespace/{namespace}`）。
#[derive(Debug, Clone, PartialEq)]
pub enum DeleteNamespaceOutcome {
    /// DETACH DELETE 完成；`count` = 删除的 EpisodeNode 数。
    Deleted { count: usize },
    /// store 不可用 / backend 不支持 → 503。
    Unavailable { message: String },
}

/// batch/relations 单项输入（handler 校验 edge_type 后传给 writer）。
#[derive(Debug, Clone, PartialEq)]
pub struct RelationItem {
    pub subject: String,
    pub relation: String,
    pub object: String,
    /// 已通过白名单校验的边类型（`"RELATES_TO"` 或动态谓词名，如 `"CAUSES"`）。
    pub edge_type: String,
}

/// batch/relations 结果。
#[derive(Debug, Clone, PartialEq)]
pub enum RelationsOutcome {
    /// 逐三元组执行完毕（部分失败计入 `errors` / `error_details`）。
    Applied {
        total: usize,
        created: usize,
        /// 库里已有完全相同的关系，未重复写入。
        existing: usize,
        errors: usize,
        error_details: Vec<String>,
    },
    /// store 不可用 / backend 不支持 → 503。
    Unavailable { message: String },
}

/// R9-10：`POST /dream/candidates/{id}/apply` 落库所需操作（从候选记录重建）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DreamApplyOps {
    /// 待删除的 `EpisodeNode` node_id。
    pub prune: Vec<String>,
    /// 待合并 `(source, target)`（`source` 是 `target` 的重复，归档后可恢复）。
    pub merge: Vec<(String, String)>,
    /// 待落库社区。
    pub communities: Vec<CommunitySummary>,
}

/// R9-10：`WriterBackend::apply_dream` 结果（handler 据此映射响应 / 标 applied / 追加审计）。
#[derive(Debug, Clone, PartialEq)]
pub enum DreamApplyOutcome {
    /// 已执行，审计块已先行写入。
    Applied,
    /// 审计写不进去 → 没有执行任何变更、不标 applied → 503。
    AuditFailed { message: String },
    /// prune 将删除 >50% EpisodeNode → 中止（零落库、不标 applied）。
    Aborted { prune: usize, total: usize },
    /// 干跑计划（零写、不标 applied）；`blocked` 为会被 protected/quarantine 跳过的
    /// node_id（去重排序）。
    ///
    /// 口径（X4/S5/S6）：`skipped_protected` 不另设字段——干跑时由 `blocked` 承载
    /// （即会被 skip 的 node_id 集合）；实执行时被 skip 的 op 不进 `audit_ops`（设计 §5
    /// 「不含 skipped」），故只能从 `Planned.blocked` 或重跑干跑观测。
    Planned {
        would_prune: usize,
        would_merge: usize,
        would_create_communities: usize,
        blocked: Vec<String>,
    },
    /// 执行中途存储出错：未执行的 op 已另记审计块；不标 applied → 503（重跑幂等）。
    Partial,
    /// 候选含删除，而删除被配置关闭（`dream.apply_enabled=false`，默认）；整个候选不执行。
    Disabled,
    /// 存储不可用 / 后端不支持 → 503 `{"detail":"GraphLite store not available"}`。
    Unavailable,
}

/// 写入后端（测试可注入占位；真实实现见 [`OverGraphWriterBackend`]）。
///
/// P4：除 `run_pipeline` 外新增 `promote` / `media_store_available` / `save_media` /
/// `visual_embed_available` / `write_multimodal`，均带默认实现（占位后端可直接继承或覆盖）。
pub trait WriterBackend: Send + Sync {
    fn run_pipeline(&self, input: &WriteInput) -> WriteResult;

    /// Layer1 → Layer2 提升（默认 `Unavailable` → 503）。
    fn promote(&self, _episode_id: &str, _created_at: f64) -> PromoteOutcome {
        PromoteOutcome::Unavailable {
            message: "promote not supported".to_string(),
        }
    }

    /// 手动创建超边（`POST /hyperedges`）；成员须全部存在。
    fn create_hyperedge_from(&self, _spec: &HyperedgeSpec, _now: f64) -> HyperedgeOutcome {
        HyperedgeOutcome::Unavailable("Hyperedge manager not available".to_string())
    }

    /// OCC 写入消解（`POST /conflicts/reconcile`）。
    fn reconcile(
        &self,
        _req: &ReconcileRequest,
        _audit: Option<&dyn crate::sidecar::audit::AuditBackend>,
    ) -> ReconcileOutcome {
        ReconcileOutcome::Unavailable {
            message: "Write reconciler not available".to_string(),
        }
    }

    /// 消解日志（`GET /conflicts/reconcile/log`）；`None` = 后端不支持。
    fn reconcile_log(&self, _limit: usize) -> Option<ReconcileLog> {
        None
    }

    /// 标记一条冲突已解决。
    fn resolve_conflict(&self, _id: &str) -> ConflictWrite {
        ConflictWrite::Unavailable("GraphLite store not available".to_string())
    }

    /// 标记全部未解决冲突。
    fn resolve_all_conflicts(&self) -> ConflictWrite {
        ConflictWrite::Unavailable("GraphLite store not available".to_string())
    }

    /// 补齐缺失向量（`POST /index/rebuild`）。
    fn rebuild_index(&self) -> IndexRebuild {
        IndexRebuild::Unavailable {
            message: "GraphLite store not available".to_string(),
        }
    }

    /// 标记 `old` 已被 `new` 取代；`new=None` 撤销标记（默认不支持 → 503）。
    fn supersede(&self, _old: &str, _new: Option<&str>, _now: f64) -> SupersedeOutcome {
        SupersedeOutcome::Unavailable {
            message: "supersede not supported".to_string(),
        }
    }

    /// 标记 `old` 被 `new` 部分更正；`remove` 撤销这一对（默认不支持 → 503）。
    fn amend(&self, _old: &str, _new: &str, _remove: bool) -> SupersedeOutcome {
        SupersedeOutcome::Unavailable {
            message: "amend not supported".to_string(),
        }
    }

    /// 媒体落盘目录是否已配置（默认否 → 携带媒体时 fail-closed 503）。
    fn media_store_available(&self) -> bool {
        false
    }

    /// 落盘一份媒体（默认未配置）。
    fn save_media(&self, _kind: MediaKind, _bytes: &[u8]) -> Result<String, MediaError> {
        Err(MediaError::NotConfigured)
    }

    /// CLIP 视觉嵌入是否可用（默认否 → `POST /memories/visual` 503）。
    fn visual_embed_available(&self) -> bool {
        false
    }

    /// multimodal episode 落库（默认不支持 → handler 503）。
    fn write_multimodal(&self, _input: &MultimodalInput) -> MultimodalResult {
        MultimodalResult {
            episode_id: String::new(),
            persisted: false,
            error: Some("multimodal not supported".to_string()),
        }
    }

    /// 归档一条记忆（只加标记，可用 `restore` 恢复；默认不支持 → 503）。
    fn archive(
        &self,
        _id: &str,
        _audit: Option<&dyn crate::sidecar::audit::AuditBackend>,
    ) -> ArchiveOutcome {
        ArchiveOutcome::Unavailable {
            message: "archive not supported".to_string(),
        }
    }

    /// Episode 恢复（真实 unarchive：`archived=false` 读改写；默认不支持 → 503）。
    fn restore(&self, _episode_id: &str) -> RestoreOutcome {
        RestoreOutcome::Unavailable {
            message: "restore not supported".to_string(),
        }
    }

    /// 按命名空间 DETACH DELETE（默认不支持 → 503）。
    fn delete_namespace(&self, _namespace: &str) -> DeleteNamespaceOutcome {
        DeleteNamespaceOutcome::Unavailable {
            message: "delete_namespace not supported".to_string(),
        }
    }

    /// 批量写关系三元组（默认不支持 → 503）。
    fn write_relations(&self, _items: &[RelationItem]) -> RelationsOutcome {
        RelationsOutcome::Unavailable {
            message: "relations not supported".to_string(),
        }
    }

    /// batch 末尾 flush（R9-1 P3；默认后端 no-op）。`flush_after_batch=true` 时 batch handler
    /// 在返回前调用一次；`false` 时后端实现内部不 flush。
    fn flush_after_batch(&self) {}

    /// R9-10：梦境候选 apply 真落库（守卫 + prune/merge/community；默认 `Unavailable` → 503）。
    fn apply_dream(
        &self,
        _ops: &DreamApplyOps,
        _dry_run: bool,
        _audit: Option<&dyn AuditBackend>,
    ) -> DreamApplyOutcome {
        DreamApplyOutcome::Unavailable
    }

    /// `POST /ontology/evolve`：属性/关系侧车演化（先审计后落库；默认不支持 → 503）。
    fn evolve(
        &self,
        _req: &ontology_tools::evolve::EvolveRequest,
        _audit: Option<&dyn AuditBackend>,
        _now: f64,
    ) -> ontology_tools::evolve::EvolveOutcome {
        ontology_tools::evolve::EvolveOutcome::Unavailable {
            message: "Schema evolution not supported by backend".to_string(),
        }
    }
}

/// retrieve 结果（`results` 复用 shm-retrieval `FusedItem` 类型）。
#[derive(Debug, Clone)]
pub struct RetrieveResult {
    pub results: Vec<FusedItem>,
    pub degraded: bool,
    pub strategy: String,
    /// `results` 中已过时的条目：node_id → 取代它的最新 node_id。
    pub outdated: std::collections::BTreeMap<String, String>,
    /// `results` 中被部分更正过的条目：node_id → 更正它的 node_id。
    pub amended: std::collections::BTreeMap<String, Vec<String>>,
}

/// vector search 结果。
#[derive(Debug, Clone)]
pub struct VectorResult {
    pub results: Vec<FusedItem>,
    pub faiss_id: u64,
}

/// 节点占位 store（`known` 集合内的 id 视为存在）。
#[derive(Debug, Default)]
pub struct InMemoryStoreBackend {
    pub known: BTreeSet<String>,
}

impl StoreBackend for InMemoryStoreBackend {
    fn node_exists(&self, id: &str) -> bool {
        self.known.contains(id)
    }
}

/// 检索占位（`results:[]`、`degraded:false`、`strategy:"auto"`、`faiss_id:0`）。
#[derive(Debug, Default)]
pub struct InMemoryRetrievalBackend;

impl RetrievalBackend for InMemoryRetrievalBackend {
    fn retrieve(&self, req: &RetrieveRequest) -> RetrieveResult {
        RetrieveResult {
            results: Vec::new(),
            degraded: false,
            strategy: req.strategy.as_str().to_string(),
            outdated: Default::default(),
            amended: Default::default(),
        }
    }

    fn search_vector(&self, _query: &str, _limit: usize) -> Result<VectorResult, SearchError> {
        Ok(VectorResult {
            results: Vec::new(),
            faiss_id: 0,
        })
    }
}

/// 扩展通道闭包（backend 持有所有权，调用时借出 [`ExpansionChannelFn`]）。
type ExpansionFn = Box<dyn Fn(&[FusedItem]) -> Vec<ExpansionCandidate> + Send + Sync>;

/// 三路全空的候选源（默认空检索语义）。
pub struct EmptyCandidateSource;

impl CandidateSource for EmptyCandidateSource {
    fn vector(&self, _q: &str) -> Vec<Candidate> {
        Vec::new()
    }
    fn bm25(&self, _q: &str) -> Vec<Candidate> {
        Vec::new()
    }
    fn entity(&self, _q: &str) -> Vec<Candidate> {
        Vec::new()
    }
}

/// 三路 FUSION 检索 backend：注入 [`CandidateSource`] + 管线配置（权重/rerank/扩展/预算）。
///
/// `bm25`/`entity` 两通道是否非空取决于注入的 `CandidateSource`；真实向量源见
/// [`vector_search::VectorOnlyCandidateSource`]（仅 vector 通道真实，D2/D3）。
pub struct FusionRetrievalBackend {
    source: Box<dyn CandidateSource>,
    weights: FusionWeights,
    reranker: Box<dyn Reranker>,
    channels: Vec<(ExpansionChannel, ExpansionFn)>,
    max_append: [usize; 4],
    budget_s: f64,
    clock: Arc<dyn BudgetClock>,
}

impl FusionRetrievalBackend {
    /// 由候选源 + 预算时钟构造（默认权重 / `IdentityReranker` / 空扩展通道 / 3.0s 预算）。
    pub fn new(source: Box<dyn CandidateSource>, clock: Arc<dyn BudgetClock>) -> Self {
        Self {
            source,
            weights: FusionWeights::default(),
            reranker: Box::new(IdentityReranker),
            channels: Vec::new(),
            max_append: [DEFAULT_MAX_APPEND; 4],
            budget_s: DEFAULT_RETRIEVE_BUDGET_S,
            clock,
        }
    }

    /// 空候选源（三路全空 → 空结果 200）。
    pub fn empty(clock: Arc<dyn BudgetClock>) -> Self {
        Self::new(Box::new(EmptyCandidateSource), clock)
    }

    /// 覆盖三路融合权重。
    pub fn with_weights(mut self, weights: FusionWeights) -> Self {
        self.weights = weights;
        self
    }

    /// 覆盖重排器（默认 `IdentityReranker`）。
    pub fn with_reranker(mut self, reranker: Box<dyn Reranker>) -> Self {
        self.reranker = reranker;
        self
    }

    /// 覆盖预算（秒）。
    pub fn with_budget_s(mut self, budget_s: f64) -> Self {
        self.budget_s = budget_s;
        self
    }

    /// 覆盖每扩展通道 `max_append` 上限。
    pub fn with_max_append(mut self, max_append: [usize; 4]) -> Self {
        self.max_append = max_append;
        self
    }

    /// 挂载一个受控扩展通道。
    pub fn with_channel(mut self, channel: ExpansionChannel, f: ExpansionFn) -> Self {
        self.channels.push((channel, f));
        self
    }
}

impl FusionRetrievalBackend {
    /// 用本 backend 的管线配置跑一次检索，候选取自 `source`（调用方可按请求构造）。
    pub(crate) fn retrieve_from(
        &self,
        req: &RetrieveRequest,
        source: &dyn CandidateSource,
    ) -> RetrieveResult {
        let chan_refs: Vec<ExpansionChannelFn<'_>> = self
            .channels
            .iter()
            .map(|(c, f)| (*c, &**f as &dyn Fn(&[FusedItem]) -> Vec<ExpansionCandidate>))
            .collect();
        let pl = RetrievePipeline {
            weights: self.weights,
            reranker: self.reranker.as_ref(),
            channels: &chan_refs,
            max_append: self.max_append,
        };
        let resp = run_retrieve_pipeline(
            &req.query,
            req.strategy,
            self.budget_s,
            self.clock.as_ref(),
            req.top_k,
            source,
            &pl,
        );
        RetrieveResult {
            results: resp.results,
            // P2：上游向量通道不可用（sidecar down / store 错）也是软降级信号。
            degraded: resp.degraded || source.vector_unavailable(),
            strategy: resp.strategy_used.as_str().to_string(),
            outdated: Default::default(),
            amended: Default::default(),
        }
    }
}

impl RetrievalBackend for FusionRetrievalBackend {
    /// 注意：注入的 [`CandidateSource`] 看不到 `namespace` 等可见范围；需要隔离的后端应像
    /// [`OverGraphRetrievalBackend`] 那样按请求构造候选源。
    fn retrieve(&self, req: &RetrieveRequest) -> RetrieveResult {
        self.retrieve_from(req, self.source.as_ref())
    }

    fn search_vector(&self, _query: &str, _limit: usize) -> Result<VectorResult, SearchError> {
        Ok(VectorResult {
            results: Vec::new(),
            faiss_id: 0,
        })
    }
}

/// 写入占位：`force_promote` → `Created`，否则注入的 `outcome`（默认 `Filtered`）。
/// 可注入 `BlockedByDefense{reason}` / `Error(...)` 触发 403/503。
///
/// `episode_id` 确定性单调（`ep:{source}:{seq}`）；`tau_initial` 与管线 `TauRegisterStep`
/// 同公式（`min(1.0, content_len/1000)`）。
#[derive(Debug)]
pub struct InMemoryWriterBackend {
    pub outcome: PipelineOutcome,
    counter: AtomicU64,
}

impl InMemoryWriterBackend {
    /// 指定默认 outcome（`force_promote` 仍会覆盖为 `Created`）。
    pub fn new(outcome: PipelineOutcome) -> Self {
        Self {
            outcome,
            counter: AtomicU64::new(0),
        }
    }
}

impl Default for InMemoryWriterBackend {
    fn default() -> Self {
        Self::new(PipelineOutcome::Filtered)
    }
}

impl WriterBackend for InMemoryWriterBackend {
    fn run_pipeline(&self, input: &WriteInput) -> WriteResult {
        let outcome = if input.force_promote {
            PipelineOutcome::Created
        } else {
            self.outcome.clone()
        };
        let seq = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
        WriteResult {
            outcome,
            episode_id: format!("ep:{}:{}", input.source, seq),
            tau_initial: (input.content.len() as f64 / 1000.0).min(1.0),
            superseded: Vec::new(),
            amended: Vec::new(),
        }
    }

    /// 占位后端：promote 恒成功（新 id 单调；真实 404/拷贝由 OverGraph 后端实现）。
    fn promote(&self, _episode_id: &str, _created_at: f64) -> PromoteOutcome {
        let seq = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
        PromoteOutcome::Created {
            episode_id: format!("promote:{seq}"),
        }
    }

    /// 占位后端（P6）：无 DB → 不落库。`dry_run=true` 返回纯计数 `Planned`（X3：与真实后端
    /// 干跑口径一致，零写、不标 applied）；否则 `Applied`（保既有
    /// `dream_candidates` #5/#6 零断言改动）。
    fn apply_dream(
        &self,
        ops: &DreamApplyOps,
        dry_run: bool,
        _audit: Option<&dyn AuditBackend>,
    ) -> DreamApplyOutcome {
        if dry_run {
            return DreamApplyOutcome::Planned {
                would_prune: ops.prune.len(),
                would_merge: ops.merge.iter().filter(|(s, t)| s != t).count(),
                would_create_communities: ops.communities.len(),
                blocked: Vec::new(),
            };
        }
        DreamApplyOutcome::Applied
    }

    /// 占位后端：无真实 store → 不持久化，仅返回确定性 episode_id。
    fn write_multimodal(&self, input: &MultimodalInput) -> MultimodalResult {
        let seq = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
        MultimodalResult {
            episode_id: format!("mm:{}:{}", input.source, seq),
            persisted: false,
            error: None,
        }
    }

    /// 占位后端：restore 恒成功（真实 404/读改写由 OverGraph 后端实现）。
    fn restore(&self, _episode_id: &str) -> RestoreOutcome {
        RestoreOutcome::Restored
    }

    /// 占位后端：无真实 store → 恒删除 0 条。
    fn delete_namespace(&self, _namespace: &str) -> DeleteNamespaceOutcome {
        DeleteNamespaceOutcome::Deleted { count: 0 }
    }

    /// 占位后端：按三元组计算 created/errors（空串 → errors++），不落库。
    fn write_relations(&self, items: &[RelationItem]) -> RelationsOutcome {
        let total = items.len();
        let mut created = 0usize;
        let mut errors = 0usize;
        for it in items {
            if it.subject.trim().is_empty()
                || it.relation.trim().is_empty()
                || it.object.trim().is_empty()
            {
                errors += 1;
            } else {
                created += 1;
            }
        }
        RelationsOutcome::Applied {
            total,
            created,
            existing: 0,
            errors,
            error_details: Vec::new(),
        }
    }
}

/// 应用上下文（占位 backend + 注入时钟 + 进程内工作记忆）。
pub struct AppContext {
    pub store: Box<dyn StoreBackend>,
    pub retrieval: Box<dyn RetrievalBackend>,
    pub writer: Box<dyn WriterBackend>,
    pub rate_limiter: RateLimiter,
    /// 会话级工作记忆（进程内，不落 GraphLite、不持久化、不审计；P3）。
    pub working_memory: WorkingMemory,
    /// R6 dream 调度共享快照（与 shm-server 调度线程共用；`/health` 读它）。
    pub dream: DreamShared,
    /// R6 梦境候选存储（显式 trigger/reset 写、`/dream/candidates*` 读/改；P1）。
    /// R9-4（P1）：`Arc`（后台线程须持 owned 句柄）。
    pub candidates: Arc<dyn DreamCandidateStore>,
    /// R7 本体注册表（进程内，带 11 实体 + 7 边基线；`/ontology/types|edges|stats` 与 503 组）。
    pub ontology: OntologyRegistry,
    /// R7-2 evidence 追踪器快照（`None` = 未初始化 → `GET /evidence/stats` 返 200 disabled）。
    pub evidence: Option<EvidenceStats>,
    /// 段落检索（`None` = 未注入 → `POST /memories/passages` 返 503）。
    pub passages: Option<Box<dyn PassageBackend>>,
    /// 使用记录（`None` = 不记录）。
    pub usage: Option<usage::UsageLog>,
}

impl AppContext {
    /// 当前时间（秒，来自注入时钟）。
    pub fn now(&self) -> u64 {
        self.rate_limiter.now()
    }

    /// 运行时长（秒；自 `RateLimiter` 构造时刻起，时钟回退钳 0；R9-11）。
    pub fn uptime(&self) -> u64 {
        self.rate_limiter.uptime()
    }
}

/// 默认 HTTP worker 数（R9-6 P2：`api.workers` 默认 4；合法域 `1..=64`，越界回退 4）。
pub const DEFAULT_HTTP_WORKERS: usize = 4;

/// HTTP 配置（认证 / 限流 / 大小限制 / R9-6 worker 池）。
pub struct HttpConfig {
    pub auth: AuthConfig,
    pub rate_limit: RateLimitConfig,
    pub body_size: BodySizeLimit,
    /// R9-6 P2：worker 线程数（默认 4；构造期不信任调用方，用 `workers.max(1)`）。
    pub workers: usize,
    /// R9-6 P2：有界连接队列容量（`0` = auto `workers * 256`；正数 = 固定容量）。
    pub request_queue: usize,
    /// 浏览器跨站请求防护（始终生效，与 `dev_mode` 无关）。
    pub origin: OriginPolicy,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            auth: AuthConfig {
                tokens: BTreeMap::new(),
                skip_paths: vec![
                    "/health".to_string(),
                    "/metrics".to_string(),
                    "/api/health".to_string(),
                    "/api/version".to_string(),
                ],
                dev_mode: false,
            },
            rate_limit: RateLimitConfig {
                window: 60,
                max: 100,
                retry_after: 60,
            },
            body_size: BodySizeLimit::default(),
            workers: DEFAULT_HTTP_WORKERS,
            request_queue: 0,
            origin: OriginPolicy::default(),
        }
    }
}

/// 纯函数入口：BodySize → Origin → Auth → RateLimit → Router。
pub fn handle(req: HttpRequest, cfg: &HttpConfig, ctx: &AppContext) -> HttpResponse {
    // 1. BodySize（始终执行；413 先于 401）
    if let Some(resp) = middleware::body_size_error(&req, &cfg.body_size) {
        return resp;
    }
    // 2. Origin/Host（dev_mode 与 skip_paths 都不豁免）
    if let Some(resp) = middleware::origin_error(&req, &cfg.origin) {
        return resp;
    }
    // 3. Auth + RateLimit（dev_mode / skip_paths → 跳过两者；401 先于 429）
    if !middleware::skip_auth(&req, &cfg.auth) {
        if let Some(resp) = middleware::auth_error(&req, &cfg.auth) {
            return resp;
        }
        if let Some(resp) = middleware::rate_limit_error(&req.client_ip, &ctx.rate_limiter) {
            return resp;
        }
    }
    // 4. Router
    router::dispatch(&req, ctx)
}

/// 便捷构造：单一 admin token + 默认配置 + 空后端 + 注入时钟。
pub fn test_context(clock: Arc<dyn Clock>) -> AppContext {
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(FlatVectorRetrievalBackend::empty(512)),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(
            RateLimitConfig {
                window: 60,
                max: 100,
                retry_after: 60,
            },
            clock,
        ),
        working_memory: WorkingMemory::new(),
        dream: DreamShared::default(),
        candidates: Arc::new(InMemoryDreamCandidateStore::default()),
        ontology: OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}
