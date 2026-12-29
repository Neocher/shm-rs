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

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;

use shm_store::{EdgeLabel, NodeLabel, NodeRef, PropValue, Props, Query, QueryResult, Store};
use shm_store_overgraph::OverGraphStore;

use crate::middleware::{Clock, SystemClock};
use crate::sidecar::audit::AuditBackend;
use crate::{
    CommunityNode, EntityRelations, EpisodeRead, HealthStats, NodeSummary, RelNeighbor,
    SessionMemory, StoreBackend, VisualNode,
};

/// `get_community_nodes` 限页上限（防 CommunityNode 全量进内存）。
pub const COMMUNITY_SCAN_LIMIT: usize = 500;

/// `/health` 统计缓存 TTL（秒）；对齐 Python `_HEALTH_STATS_TTL = 5.0`（R9-3）。
/// 命中判定严格 `<`（4 秒命中、5 秒重算）。
pub const HEALTH_STATS_TTL: u64 = 5;

/// `/health` 缓存（R9-3，P1）：`Cell` 内部可变性（单线程 serve，无 `RefCell` 嵌套）。
///
/// R-06 迁移路径：`Rc`→`Arc` 时改 `AtomicU64`（秒）+ `AtomicU64` 计数快照或
/// `Arc<Mutex<HealthStatsCache>>`；`Clock` trait 届时加 `Send + Sync`。
#[derive(Debug, Default)]
struct HealthStatsCache {
    /// 上次成功计算成功写入缓存的 unix 秒；0 仅作初值（`cached` 为 `None` 时短路首算）。
    last_refresh: Cell<u64>,
    /// 成功计算的缓存值（`None` = 尚未缓存）。
    cached: Cell<Option<HealthStats>>,
}

/// 真实 store 后端（共享 `OverGraphStore` 句柄 + 可选 audit 侧车后端）。
pub struct OverGraphStoreBackend {
    store: Rc<RefCell<OverGraphStore>>,
    /// R8W-3：`audit_chain.json` 侧车（`None` → `get_audit_trace` 503 / `audit_append` Err）。
    audit: Option<Arc<dyn AuditBackend>>,
    /// R9-3：`health_stats()` 缓存时钟（默认 `SystemClock`；测试经 `with_clock` 注入）。
    clock: Rc<dyn Clock>,
    /// R9-3：`health_stats()` 5s TTL 缓存。
    cache: HealthStatsCache,
}

impl OverGraphStoreBackend {
    /// 由共享句柄构造（与 writer 同一 `Rc<RefCell<..>>`；无 audit 侧车）。
    pub fn new(store: Rc<RefCell<OverGraphStore>>) -> Self {
        Self {
            store,
            audit: None,
            clock: Rc::new(SystemClock),
            cache: HealthStatsCache::default(),
        }
    }

    /// 带 audit 侧车后端构造（R8W-3，孔明裁定 A：零 AppContext 结构改动）。
    pub fn with_audit(store: Rc<RefCell<OverGraphStore>>, audit: Arc<dyn AuditBackend>) -> Self {
        Self {
            store,
            audit: Some(audit),
            clock: Rc::new(SystemClock),
            cache: HealthStatsCache::default(),
        }
    }

    /// 注入 `health_stats()` 缓存时钟（R9-3，P4 消费式 builder；`new`/`with_audit` 签名不变）。
    pub fn with_clock(mut self, clock: Rc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// 共享句柄（测试/健康检查）。
    pub fn store(&self) -> Rc<RefCell<OverGraphStore>> {
        Rc::clone(&self.store)
    }

    /// audit 侧车后端（`None` = 未配置）。
    pub fn audit(&self) -> Option<Arc<dyn AuditBackend>> {
        self.audit.clone()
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
    }
}

impl StoreBackend for OverGraphStoreBackend {
    /// 节点存在性：按 `EpisodeNode` 查（`node_exists` 当前无调用方；语义取真）。
    fn node_exists(&self, id: &str) -> bool {
        let mut store = self.store.borrow_mut();
        matches!(
            store.execute(&Query::GetNode {
                label: NodeLabel::EpisodeNode,
                key: id.to_string(),
            }),
            Ok(QueryResult::Nodes(rows)) if !rows.is_empty()
        )
    }

    fn get_entity_relations(&self, id: &str) -> Option<EntityRelations> {
        let mut store = self.store.borrow_mut();
        Some(crate::read_entity_relations(&mut *store, id))
    }

    fn get_rel_neighbors(
        &self,
        id: &str,
        predicates: Option<Vec<String>>,
    ) -> Option<Vec<RelNeighbor>> {
        let mut store = self.store.borrow_mut();
        Some(crate::read_rel_neighbors(
            &mut *store,
            id,
            predicates.as_deref(),
        ))
    }

    /// 会话记忆：`(SessionNode{key=session_id})-[:SESSION_MEMBER]->(EpisodeNode)`（孔明修正 1）。
    ///
    /// 无边/无节点 → `Some(vec![])`（200 空）；store 错误/已关闭 → `None`（503）。
    fn get_session_memories(&self, session_id: &str, limit: usize) -> Option<Vec<SessionMemory>> {
        let mut store = self.store.borrow_mut();
        let edges = match store.execute(&Query::GetEdges {
            node: NodeRef {
                label: NodeLabel::SessionNode,
                key: session_id.to_string(),
            },
            label: Some(EdgeLabel::SessionMember),
        }) {
            Ok(QueryResult::Edges(edges)) => edges,
            Ok(_) => return Some(Vec::new()),
            // 会话节点不存在 → Python MATCH 无行 → []（200 空），不是 503。
            Err(shm_store::StoreError::NotFound(_)) => return Some(Vec::new()),
            Err(_) => return None,
        };
        let mut out = Vec::new();
        for edge in edges {
            if out.len() >= limit {
                break;
            }
            match store.execute(&Query::GetNode {
                label: NodeLabel::EpisodeNode,
                key: edge.to.key.clone(),
            }) {
                Ok(QueryResult::Nodes(rows)) => {
                    if let Some((_, props)) = rows.into_iter().next() {
                        out.push(SessionMemory {
                            id: prop_str(&props, "id")
                                .unwrap_or(edge.to.key.as_str())
                                .to_string(),
                            content: prop_str(&props, "content").unwrap_or("").to_string(),
                            created_at: prop_f64(&props, "created_at").unwrap_or(0.0),
                            source: prop_str(&props, "source").unwrap_or("").to_string(),
                        });
                    }
                }
                Ok(_) => {}
                Err(_) => return None,
            }
        }
        Some(out)
    }

    fn get_community_nodes(&self) -> Option<Vec<CommunityNode>> {
        let store = self.store.borrow();
        match store.get_nodes_by_label_paged(NodeLabel::CommunityNode, COMMUNITY_SCAN_LIMIT) {
            Ok(rows) => Some(
                rows.iter()
                    .map(|(k, p)| community_from_props(k, p))
                    .collect(),
            ),
            Err(_) => None,
        }
    }

    fn get_visual_nodes(&self, limit: usize) -> Option<Vec<VisualNode>> {
        let store = self.store.borrow();
        match store.get_nodes_by_label_paged(NodeLabel::VisualNode, limit) {
            Ok(rows) => Some(rows.iter().map(|(k, p)| visual_from_props(k, p)).collect()),
            Err(_) => None,
        }
    }

    fn get_visual_node(&self, id: &str) -> Option<Option<VisualNode>> {
        let mut store = self.store.borrow_mut();
        match store.execute(&Query::GetNode {
            label: NodeLabel::VisualNode,
            key: id.to_string(),
        }) {
            Ok(QueryResult::Nodes(rows)) => Some(
                rows.into_iter()
                    .next()
                    .map(|(_, p)| visual_from_props(id, &p)),
            ),
            Ok(_) => Some(None),
            Err(_) => None,
        }
    }

    fn get_episode(&self, id: &str) -> Option<Option<EpisodeRead>> {
        let mut store = self.store.borrow_mut();
        match store.execute(&Query::GetNode {
            label: NodeLabel::EpisodeNode,
            key: id.to_string(),
        }) {
            Ok(QueryResult::Nodes(rows)) => Some(
                rows.into_iter()
                    .next()
                    .map(|(_, p)| episode_from_props(id, &p)),
            ),
            Ok(_) => Some(None),
            Err(_) => None,
        }
    }

    /// 检索结果项富化摘要（R8W-4）：`GetNode{EpisodeNode}` 读 props；
    /// 节点缺失（空 rows）/ store 错误（含已关闭）→ `None`（该项回退 legacy，不 5xx）。
    fn node_summary(&self, id: &str) -> Option<NodeSummary> {
        let mut store = self.store.borrow_mut();
        match store.execute(&Query::GetNode {
            label: NodeLabel::EpisodeNode,
            key: id.to_string(),
        }) {
            Ok(QueryResult::Nodes(rows)) => rows
                .into_iter()
                .next()
                .map(|(_, p)| summary_from_props(id, &p)),
            Ok(_) => None,
            Err(_) => None,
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
        let res = self
            .store
            .borrow()
            .get_nodes_batch(NodeLabel::EpisodeNode, ids);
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
        if let Some(cached) = self.cache.cached.get()
            && now.saturating_sub(self.cache.last_refresh.get()) < HEALTH_STATS_TTL
        {
            return Some(cached);
        }
        let mut store = self.store.borrow_mut();
        let stats = store.stats().ok()?;
        let hyperedge_count = match store.execute(&Query::CountNodes {
            label: Some(NodeLabel::HyperedgeNode),
        }) {
            Ok(QueryResult::Count(n)) => n,
            Ok(_) => 0,
            Err(_) => return None,
        };
        let h = HealthStats {
            node_count: stats.node_count,
            hyperedge_count,
            vector_index_size: 0,
        };
        // 仅在成功写入缓存时推进 last_refresh；失败路径不动 cached/last_refresh。
        self.cache.last_refresh.set(now);
        self.cache.cached.set(Some(h));
        Some(h)
    }
}
