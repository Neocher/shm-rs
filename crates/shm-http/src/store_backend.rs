//! OverGraph 真实 `StoreBackend`（R8W-1）。
//!
//! 共享 `Rc<RefCell<OverGraphStore>>`（与 `OverGraphWriterBackend` 同一实例，单线程
//! serve loop；借取不嵌套）。读侧直接 `Store::execute` / 分页 helper
//! （`get_nodes_by_label_paged`）。
//!
//! 不可用能力保持 trait 默认 `None`（→ handler 503 / 200 空表）：
//! - `get_procedural_patterns` / `get_concepts`：无 GraphLite/概念引擎（对齐 D4/D5）。
//! - `get_audit_trace`：audit 链未接真实 DB（D-audit → 503）。
//!
//! 漂移（design §10 + R8W-1 实况）：
//! - D2 `node_count` = `db.node_count()` 近似 live；`hyperedge_count` 精确 `CountNodes`。
//! - D7 `vector_index_size` 恒 0（无直接 API）。
//! - D-sensory：冻结 `NodeLabel` 12 类无 `SensoryNode`（Python 亦无该常量；`POST
//!   /memories/sensory` 经写管线落 `EpisodeNode`）→ `node_exists` 只查 `EpisodeNode`。
//! - D-community：`get_community_nodes` 用分页 helper 限页 [`COMMUNITY_SCAN_LIMIT`]
//!   （`POST /conceptual/analyze` 只判可达性、不消费列表；防 51k 社区全量拉取）。

use std::sync::{Arc, Mutex, MutexGuard};

use shm_store::{EdgeLabel, EdgeRef, NodeLabel, NodeRef, PropValue, Props, Store, StoreError};
use shm_store_overgraph::OverGraphStore;

use crate::middleware::{Clock, SystemClock};
use crate::sidecar::audit::AuditBackend;
use crate::{
    CommunityNode, EntityRelations, EpisodeRead, HealthStats, HyperedgeView, NodeSummary,
    RelNeighbor, SessionMemory, StoreBackend, VisualNode,
};

/// `get_community_nodes` 限页上限（防 CommunityNode 全量进内存）。
pub const COMMUNITY_SCAN_LIMIT: usize = 500;

/// `list_hyperedges` 扫描上界（R9-9：分页按 key 序 → 最多扫描 1000 个 HyperedgeNode，
/// 再按 `created_at DESC` 排序截断到 `limit`；超出上界的历史超边不会被列出）。
pub const HYPEREDGE_SCAN_LIMIT: usize = 1000;

/// `/health` 统计缓存 TTL（秒）；对齐 Python `_HEALTH_STATS_TTL = 5.0`（R9-3）。
/// 命中判定严格 `<`（4 秒命中、5 秒重算）。
pub const HEALTH_STATS_TTL: u64 = 5;

/// `/health` 缓存（R9-3，P1）：R9-6 迁移为 `Mutex`（多 worker 并发共享；语义不变）。
#[derive(Debug, Default)]
struct HealthStatsCache {
    /// 上次成功计算成功写入缓存的 unix 秒；0 仅作初值（`cached` 为 `None` 时短路首算）。
    last_refresh: u64,
    /// 成功计算的缓存值（`None` = 尚未缓存）。
    cached: Option<HealthStats>,
}

/// 真实 store 后端（共享 `Arc<OverGraphStore>` 句柄 + 可选 audit 侧车后端）。
///
/// R9-6：`Arc<OverGraphStore>`（无 `RefCell`；读键走 `&self` 固有 helper，多 worker 并发安全）。
pub struct OverGraphStoreBackend {
    store: Arc<OverGraphStore>,
    /// R8W-3：`audit_chain.json` 侧车（`None` → `get_audit_trace` 503 / `audit_append` Err）。
    audit: Option<Arc<dyn AuditBackend>>,
    /// R9-3：`health_stats()` 缓存时钟（默认 `SystemClock`；测试经 `with_clock` 注入）。
    clock: Arc<dyn Clock>,
    /// R9-3：`health_stats()` 5s TTL 缓存。
    cache: Mutex<HealthStatsCache>,
}

impl OverGraphStoreBackend {
    /// 由共享句柄构造（与 writer 同一 `Arc<OverGraphStore>`；无 audit 侧车）。
    pub fn new(store: Arc<OverGraphStore>) -> Self {
        Self {
            store,
            audit: None,
            clock: Arc::new(SystemClock),
            cache: Mutex::new(HealthStatsCache::default()),
        }
    }

    /// 带 audit 侧车后端构造（R8W-3，孔明裁定 A：零 AppContext 结构改动）。
    pub fn with_audit(store: Arc<OverGraphStore>, audit: Arc<dyn AuditBackend>) -> Self {
        Self {
            store,
            audit: Some(audit),
            clock: Arc::new(SystemClock),
            cache: Mutex::new(HealthStatsCache::default()),
        }
    }

    /// 注入 `health_stats()` 缓存时钟（R9-3，P4 消费式 builder；`new`/`with_audit` 签名不变）。
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// 共享句柄（测试/健康检查）。
    pub fn store(&self) -> Arc<OverGraphStore> {
        Arc::clone(&self.store)
    }

    fn lock_cache(&self) -> MutexGuard<'_, HealthStatsCache> {
        self.cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// audit 侧车后端（`None` = 未配置）。
    pub fn audit(&self) -> Option<Arc<dyn AuditBackend>> {
        self.audit.clone()
    }

    /// R9-9：读超边成员（`HyperedgeNode{id} -[:HYPEREDGE_MEMBER]-> EpisodeNode` 的 to.key）。
    fn hyperedge_member_ids(
        &self,
        hyperedge_id: &str,
    ) -> Result<Vec<String>, shm_store::StoreError> {
        let edges = self.store.edges(
            &NodeRef {
                label: NodeLabel::HyperedgeNode,
                key: hyperedge_id.to_string(),
            },
            Some(EdgeLabel::HyperedgeMember),
        )?;
        Ok(edges.into_iter().map(|e| e.to.key).collect())
    }

    /// R9-9：节点所属超边（`EpisodeNode{node_id} <-[:HYPEREDGE_MEMBER]- HyperedgeNode`）。
    ///
    /// 节点不存在 → `StoreError::NotFound` → 200 空表（对齐 Python GQL MATCH 无行 → `[]`）；
    /// 其他 store 错误 → `None`（503）。
    fn hyperedges_for_node(&self, node_id: &str) -> Option<Vec<HyperedgeView>> {
        let edges = match self.store.incoming_edges(
            &NodeRef {
                label: NodeLabel::EpisodeNode,
                key: node_id.to_string(),
            },
            Some(EdgeLabel::HyperedgeMember),
        ) {
            Ok(edges) => edges,
            Err(shm_store::StoreError::NotFound(_)) => return Some(Vec::new()),
            Err(_) => return None,
        };
        let mut seen = std::collections::BTreeSet::new();
        let mut out = Vec::new();
        for edge in edges {
            if edge.from.label != NodeLabel::HyperedgeNode {
                continue;
            }
            if !seen.insert(edge.from.key.clone()) {
                continue;
            }
            let props = match self
                .store
                .get_node(NodeLabel::HyperedgeNode, &edge.from.key)
            {
                Ok(Some((_, props))) => props,
                Ok(None) => continue,
                Err(_) => return None,
            };
            let mut view = hyperedge_from_props(&edge.from.key, &props);
            view.member_ids = self.hyperedge_member_ids(&view.id).ok()?;
            out.push(view);
        }
        Some(out)
    }
}

/// `HyperedgeNode` props → [`HyperedgeView`]（`member_ids` 由调用方补读）。
///
/// 缺省口径对齐 Python `HyperedgeResponse`：`type` 缺省 `"episode"`、`created_at` 0.0、
/// `gate_value` 1.0、`metadata` JSON 串解析失败/非对象 → `{}`。
fn hyperedge_from_props(key: &str, props: &Props) -> HyperedgeView {
    let metadata = match prop_str(props, "metadata") {
        Some(raw) => match serde_json::from_str::<serde_json::Value>(raw) {
            Ok(v @ serde_json::Value::Object(_)) => v,
            _ => serde_json::json!({}),
        },
        None => serde_json::json!({}),
    };
    HyperedgeView {
        id: prop_str(props, "id").unwrap_or(key).to_string(),
        hyperedge_type: prop_str(props, "type").unwrap_or("episode").to_string(),
        member_ids: Vec::new(),
        created_at: prop_f64(props, "created_at").unwrap_or(0.0),
        gate_value: prop_f64(props, "gate_value").unwrap_or(1.0),
        metadata,
    }
}

fn prop_str<'a>(props: &'a Props, key: &str) -> Option<&'a str> {
    match props.get(key) {
        Some(PropValue::Str(s)) => Some(s.as_str()),
        _ => None,
    }
}

fn prop_f64(props: &Props, key: &str) -> Option<f64> {
    match props.get(key) {
        Some(PropValue::Float(f)) => Some(*f),
        Some(PropValue::Int(i)) => Some(*i as f64),
        _ => None,
    }
}

/// `EpisodeNode` props → [`EpisodeRead`]（缺省口径对齐 Python：content ""
/// / tau_initial 1.0 / created_at 0.0 / source "unknown" / tau_decay_seconds 1800.0
/// / status "created" / error null；孔明修正 3）。
fn episode_from_props(key: &str, props: &Props) -> EpisodeRead {
    EpisodeRead {
        episode_id: prop_str(props, "id").unwrap_or(key).to_string(),
        content: prop_str(props, "content").unwrap_or("").to_string(),
        tau_initial: prop_f64(props, "tau_initial").unwrap_or(1.0),
        tau_decay_seconds: prop_f64(props, "tau_decay_seconds").unwrap_or(1800.0),
        created_at: prop_f64(props, "created_at").unwrap_or(0.0),
        source: prop_str(props, "source").unwrap_or("unknown").to_string(),
        status: "created".to_string(),
        error: None,
    }
}

/// `EpisodeNode` props → [`NodeSummary`]（R8W-4；复用 `episode_from_props` 缺省口径：
/// content "" / source "unknown" / created_at 0.0 / tau_value 0.0）。
fn summary_from_props(_key: &str, props: &Props) -> NodeSummary {
    NodeSummary {
        content: prop_str(props, "content").unwrap_or("").to_string(),
        source: prop_str(props, "source").unwrap_or("unknown").to_string(),
        created_at: prop_f64(props, "created_at").unwrap_or(0.0),
        tau_value: prop_f64(props, "tau_value").unwrap_or(0.0),
    }
}

fn visual_from_props(key: &str, props: &Props) -> VisualNode {
    VisualNode {
        id: prop_str(props, "id").unwrap_or(key).to_string(),
        caption: prop_str(props, "caption").unwrap_or("").to_string(),
        image_path: prop_str(props, "image_path").unwrap_or("").to_string(),
        source: prop_str(props, "source").unwrap_or("").to_string(),
        created_at: prop_f64(props, "created_at").unwrap_or(0.0),
    }
}

fn community_from_props(key: &str, props: &Props) -> CommunityNode {
    let keywords = match prop_str(props, "keywords") {
        Some(raw) => serde_json::from_str::<Vec<String>>(raw).unwrap_or_default(),
        None => Vec::new(),
    };
    CommunityNode {
        id: prop_str(props, "id").unwrap_or(key).to_string(),
        name: prop_str(props, "name").unwrap_or("").to_string(),
        summary: prop_str(props, "summary").unwrap_or("").to_string(),
        keywords,
        member_count: prop_str(props, "members")
            .map_or(0, |m| m.split(',').filter(|id| !id.is_empty()).count()),
    }
}

impl OverGraphStoreBackend {
    /// 读实体在两种节点类型下的边（各取前 `RELATION_EDGE_LIMIT` 条）；节点不存在 → 空，
    /// 其他存储错误 → `None`（503，不冒充「没有关系」）。
    fn relation_edges(
        &self,
        id: &str,
        read: impl Fn(&NodeRef) -> Result<Vec<EdgeRef>, StoreError>,
    ) -> Option<Vec<EdgeRef>> {
        let mut out = Vec::new();
        for label in crate::RELATION_NODE_LABELS {
            let node = NodeRef {
                label,
                key: id.to_string(),
            };
            match read(&node) {
                Ok(edges) => out.extend(edges.into_iter().take(crate::RELATION_EDGE_LIMIT)),
                Err(StoreError::NotFound(_)) => {}
                Err(_) => return None,
            }
        }
        Some(out)
    }
}

impl StoreBackend for OverGraphStoreBackend {
    /// 节点存在性：按 `EpisodeNode` 查（`node_exists` 当前无调用方；语义取真）。
    fn node_exists(&self, id: &str) -> bool {
        matches!(self.store.get_node(NodeLabel::EpisodeNode, id), Ok(Some(_)))
    }

    fn get_entity_relations(&self, id: &str) -> Option<EntityRelations> {
        let out_edges = self.relation_edges(id, |node| self.store.edges(node, None))?;
        let in_edges = self.relation_edges(id, |node| self.store.incoming_edges(node, None))?;
        Some(crate::entity_relations_from_edges(&out_edges, &in_edges))
    }

    fn episode_contents(&self, limit: usize) -> Option<Vec<String>> {
        let rows = self
            .store
            .get_nodes_by_label_paged(NodeLabel::EpisodeNode, limit)
            .ok()?;
        Some(
            rows.into_iter()
                .filter(|(_, p)| crate::ontology_tools::evolve_store::is_current(p))
                .filter_map(|(_, p)| match p.get("content") {
                    Some(PropValue::Str(s)) => Some(s.clone()),
                    _ => None,
                })
                .collect(),
        )
    }

    fn get_entity_attributes(&self, id: &str) -> Option<Option<String>> {
        self.store
            .get_prop_json(NodeLabel::EntityNode, id, "attrs_json")
            .ok()
            .map(|raw| raw.filter(|s| !s.is_empty()))
    }

    fn get_rel_neighbors(
        &self,
        id: &str,
        predicates: Option<Vec<String>>,
    ) -> Option<Vec<RelNeighbor>> {
        let edges = self.relation_edges(id, |node| self.store.edges(node, None))?;
        Some(crate::rel_neighbors_from_edges(
            &edges,
            predicates.as_deref(),
        ))
    }

    /// 会话记忆：`namespace` 属性等于 `session_id` 的 Episode，加上旧数据的 `SESSION_MEMBER` 关联。
    ///
    /// 没有 → `Some(vec![])`（200 空）；store 错误/已关闭 → `None`（503）。
    fn get_session_memories(&self, session_id: &str, limit: usize) -> Option<Vec<SessionMemory>> {
        let ids = crate::namespace_episode_ids(&self.store, session_id).ok()?;
        let mut out = Vec::new();
        for key in ids {
            if out.len() >= limit {
                break;
            }
            if let Some((_, props)) = self.store.get_node(NodeLabel::EpisodeNode, &key).ok()? {
                out.push(SessionMemory {
                    id: prop_str(&props, "id").unwrap_or(&key).to_string(),
                    content: prop_str(&props, "content").unwrap_or("").to_string(),
                    created_at: prop_f64(&props, "created_at").unwrap_or(0.0),
                    source: prop_str(&props, "source").unwrap_or("").to_string(),
                });
            }
        }
        Some(out)
    }

    fn list_conflicts(
        &self,
        limit: usize,
        include_resolved: bool,
    ) -> Result<Vec<crate::ConflictView>, String> {
        crate::conflicts::list(&self.store, limit, include_resolved).map_err(|e| e.to_string())
    }

    fn analyze_concepts(&self) -> Result<crate::Analysis, String> {
        let mut collector = crate::conceptual::Collector::default();
        let mut after = None;
        loop {
            let (rows, next) = self
                .store
                .get_nodes_by_label_page(NodeLabel::CommunityNode, 1_000, after)
                .map_err(|e| e.to_string())?;
            for (key, props) in &rows {
                let c = community_from_props(key, props);
                collector.add(&c.id, &c.keywords);
            }
            match next {
                Some(cursor) => after = Some(cursor),
                None => return Ok(collector.finish()),
            }
        }
    }

    fn query_read_only(
        &self,
        query: &str,
        params: &serde_json::Map<String, serde_json::Value>,
    ) -> Option<Result<shm_store_overgraph::QueryRows, shm_store_overgraph::QueryError>> {
        Some(self.store.query_read_only(query, params))
    }

    fn get_community_nodes(&self) -> Option<Vec<CommunityNode>> {
        match self
            .store
            .get_nodes_by_label_paged(NodeLabel::CommunityNode, COMMUNITY_SCAN_LIMIT)
        {
            Ok(rows) => Some(
                rows.iter()
                    .map(|(k, p)| community_from_props(k, p))
                    .collect(),
            ),
            Err(_) => None,
        }
    }

    /// 要按 `created_at` 排序只能全扫（现网 8 万条约 0.2 秒），但只留排序键，再读本页的内容。
    fn list_communities(&self, offset: usize, limit: usize) -> Option<Vec<CommunityNode>> {
        let mut keys: Vec<(f64, String)> = Vec::new();
        let mut after = None;
        loop {
            let (rows, next) = self
                .store
                .get_nodes_by_label_page(NodeLabel::CommunityNode, 1_000, after)
                .ok()?;
            keys.extend(
                rows.into_iter()
                    .map(|(k, p)| (prop_f64(&p, "created_at").unwrap_or(0.0), k)),
            );
            match next {
                Some(cursor) => after = Some(cursor),
                None => break,
            }
        }
        keys.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        let page: Vec<String> = keys
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|(_, k)| k)
            .collect();
        let nodes = self
            .store
            .get_nodes_batch(NodeLabel::CommunityNode, &page)
            .ok()?;
        Some(
            page.iter()
                .zip(nodes)
                .filter_map(|(k, node)| node.map(|(_, p)| community_from_props(k, &p)))
                .collect(),
        )
    }

    fn get_community_node(&self, id: &str) -> Option<Option<CommunityNode>> {
        let node = self.store.get_node(NodeLabel::CommunityNode, id).ok()?;
        Some(node.map(|(_, p)| community_from_props(id, &p)))
    }

    fn get_visual_nodes(&self, limit: usize) -> Option<Vec<VisualNode>> {
        match self
            .store
            .get_nodes_by_label_paged(NodeLabel::VisualNode, limit)
        {
            Ok(rows) => Some(rows.iter().map(|(k, p)| visual_from_props(k, p)).collect()),
            Err(_) => None,
        }
    }

    fn get_visual_node(&self, id: &str) -> Option<Option<VisualNode>> {
        match self.store.get_node(NodeLabel::VisualNode, id) {
            Ok(Some((_, p))) => Some(Some(visual_from_props(id, &p))),
            Ok(None) => Some(None),
            Err(_) => None,
        }
    }

    fn get_episode(&self, id: &str) -> Option<Option<EpisodeRead>> {
        match self.store.get_node(NodeLabel::EpisodeNode, id) {
            Ok(Some((_, p))) => Some(Some(episode_from_props(id, &p))),
            Ok(None) => Some(None),
            Err(_) => None,
        }
    }

    fn dashboard_counts(&self) -> Option<crate::dashboard::Counts> {
        crate::dashboard::store_counts(&self.store).ok()
    }

    fn dashboard_memories(
        &self,
        offset: usize,
        limit: usize,
    ) -> Option<(usize, Vec<crate::dashboard::MemoryRow>)> {
        crate::dashboard::store_memories(&self.store, offset, limit).ok()
    }

    fn memory_history(
        &self,
        id: &str,
        scope: &crate::RetrieveScope<'_>,
    ) -> Option<Option<crate::MemoryHistory>> {
        crate::supersede::history(&self.store, id, scope).ok()
    }

    /// 列超边（R9-9 `GET /hyperedges?limit=`）：扫描上界 [`HYPEREDGE_SCAN_LIMIT`] →
    /// 按 `created_at DESC`（同刻 `id DESC`）排序 → 截断到 `limit`。
    ///
    /// 读失败 → `None`（503）；无超边 → `Some(vec![])`（200 空表）。
    fn list_hyperedges(&self, limit: usize) -> Option<Vec<HyperedgeView>> {
        let rows = self
            .store
            .get_nodes_by_label_paged(NodeLabel::HyperedgeNode, HYPEREDGE_SCAN_LIMIT)
            .ok()?;
        let mut views: Vec<HyperedgeView> = rows
            .iter()
            .map(|(key, props)| hyperedge_from_props(key, props))
            .collect();
        views.sort_by(|a, b| {
            b.created_at
                .partial_cmp(&a.created_at)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| b.id.cmp(&a.id))
        });
        views.truncate(limit);
        // 补读成员（HyperedgeNode → HYPEREDGE_MEMBER → EpisodeNode）。
        for view in &mut views {
            view.member_ids = self.hyperedge_member_ids(&view.id).ok()?;
        }
        Some(views)
    }

    /// 读单个超边（R9-9 `GET /hyperedges/{hyperedge_id}`）：外层 `None` = 后端不可用（503），
    /// `Some(None)` = 缺失（404），`Some(Some(v))` = 命中。
    fn get_hyperedge(&self, id: &str) -> Option<Option<HyperedgeView>> {
        match self.store.get_node(NodeLabel::HyperedgeNode, id) {
            Ok(Some((key, props))) => {
                let mut view = hyperedge_from_props(&key, &props);
                view.member_ids = self.hyperedge_member_ids(&view.id).ok()?;
                Some(Some(view))
            }
            Ok(None) => Some(None),
            Err(_) => None,
        }
    }

    /// 读包含指定节点的超边（R9-9 `GET /hyperedges/by-node/{node_id}`）。
    fn hyperedges_by_node(&self, node_id: &str) -> Option<Vec<HyperedgeView>> {
        self.hyperedges_for_node(node_id)
    }

    /// 读包含指定节点的超边（R9-9 `GET /nodes/{node_id}/hyperedges`；与 by-node 同源）。
    fn node_hyperedges(&self, node_id: &str) -> Option<Vec<HyperedgeView>> {
        self.hyperedges_for_node(node_id)
    }

    /// 检索结果项富化摘要（R8W-4）：`GetNode{EpisodeNode}` 读 props；
    /// 节点缺失（空 rows）/ store 错误（含已关闭）→ `None`（该项回退 legacy，不 5xx）。
    fn node_summary(&self, id: &str) -> Option<NodeSummary> {
        match self.store.get_node(NodeLabel::EpisodeNode, id) {
            Ok(Some((_, p))) => Some(summary_from_props(id, &p)),
            _ => None,
        }
    }

    /// 批量富化摘要（R9-2）：一次 `get_nodes_batch(EpisodeNode, ids)` 反查全部 key；
    /// 返回与 `ids` 按位置对齐（缺失 = `None` → 序列化器逐项回退 legacy）。
    ///
    /// P3：批量读 `Err`（含已关闭）或长度不齐 → 回落逐条 [`Self::node_summary`]，
    /// 保持 legacy 语义（单读失败同样 `None`，不 5xx）。
    fn node_summaries(&self, ids: &[String]) -> Vec<Option<NodeSummary>> {
        if ids.is_empty() {
            return Vec::new();
        }
        let res = self.store.get_nodes_batch(NodeLabel::EpisodeNode, ids);
        match res {
            Ok(views) if views.len() == ids.len() => views
                .into_iter()
                .map(|v| v.map(|(key, props)| summary_from_props(&key, &props)))
                .collect(),
            _ => ids.iter().map(|id| self.node_summary(id)).collect(),
        }
    }

    /// 读节点溯源链（R7-25 / R8W-3）：有 audit 侧车 → 委托 [`AuditBackend::trace`]；
    /// 未配置 / 缺文件 / IO 失败 → `None`（handler 503 `Audit chain not available`）。
    fn get_audit_trace(&self, node_id: &str) -> Option<crate::AuditTrace> {
        let audit = self.audit.as_ref()?;
        let trace = audit.trace(node_id)?;
        Some(crate::AuditTrace {
            node_id: trace.node_id,
            operations: trace
                .operations
                .into_iter()
                .map(|op| crate::AuditOperation {
                    op_type: op.op_type.as_str().to_string(),
                    node_id: op.node_id,
                    old_value: op.old_value,
                    new_value: op.new_value,
                    reason: op.reason,
                })
                .collect(),
            chain_verified: trace.chain_verified,
            total_blocks: trace.total_blocks as u64,
        })
    }

    /// dream AUDIT 步追加块（R8W-3，孔明裁定 A）：有 audit 侧车 → 委托 `append`。
    fn audit_append(
        &self,
        ops: &[shm_governance::audit::AuditOperation],
        stats: &shm_governance::audit::BlockStats,
    ) -> Result<String, String> {
        match &self.audit {
            Some(a) => a.append(ops, stats).map_err(|e| e.to_string()),
            None => Err("audit backend not configured".to_string()),
        }
    }

    /// R9-4（P4）：后台 dream job 用 `Arc<dyn AuditBackend>`（`AuditBackend: Send + Sync`）。
    fn audit_backend(&self) -> Option<Arc<dyn AuditBackend>> {
        self.audit.clone()
    }

    /// `/health` 真实统计（R9-3：5s TTL 缓存，P1）：`node_count` 近似 live、
    /// `hyperedge_count` 精确 `CountNodes{HyperedgeNode}`、`vector_index_size` 恒 0（D7）。
    ///
    /// - 命中：`now.saturating_sub(last_refresh) < HEALTH_STATS_TTL`（严格 `<`，
    ///   4s 命中、5s 重算）且 `cached` 有值 → 返缓存，**不 borrow store、不查 DB**。
    /// - 首次：`cached == None` 短路 → 重算并写缓存。
    /// - 失败（`stats()`/`CountNodes` Err）：返 `None`，**不写缓存、不返回旧缓存**
    ///   （对齐旧 `unwrap_or_default()`；下次调用按 `last_refresh` 是否过期重算）。
    fn health_stats(&self) -> Option<HealthStats> {
        let now = self.clock.now();
        // 命中：`cached` 只在成功计算后 Some，天然区分首算（不用 last_refresh != 0 哨兵）。
        {
            let cache = self.lock_cache();
            if let Some(cached) = cache.cached
                && now.saturating_sub(cache.last_refresh) < HEALTH_STATS_TTL
            {
                return Some(cached);
            }
        }
        let stats = Store::stats(self.store.as_ref()).ok()?;
        let hyperedge_count = match self.store.count_nodes(Some(NodeLabel::HyperedgeNode)) {
            Ok(n) => n,
            Err(_) => return None,
        };
        let h = HealthStats {
            node_count: stats.node_count,
            hyperedge_count,
            vector_index_size: 0,
        };
        // 仅在成功写入缓存时推进 last_refresh；失败路径不动 cached/last_refresh。
        {
            let mut cache = self.lock_cache();
            cache.last_refresh = now;
            cache.cached = Some(h);
        }
        Some(h)
    }
}
