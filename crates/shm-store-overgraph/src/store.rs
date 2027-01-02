//! OverGraph 后端：`Store` trait 实现（open/close/connect + execute/stats/begin_tx）。

use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use overgraph::{
    DatabaseEngine, DbOptions, DenseMetric, DenseVectorConfig, Direction, HnswConfig,
    NeighborOptions, NodeKeyQuery, PageRequest, PropValue as OgProp, VectorHit,
};
use shm_store::query::{EdgeRef, NodeRef, PropValue, Props, Query, QueryResult, ReturnExpr};
use shm_store::{EdgeLabel, NodeLabel, Store, StoreError, StoreStats};

use crate::dense::{
    DENSE_DIM, DENSE_EF_SEARCH, build_vector_search_request, map_hits_batched,
    validate_dense_vector,
};
use crate::error::{edge_label, node_label, to_store_error};
use crate::tx::OverGraphTx;
use crate::value::{props_from_overgraph, props_to_overgraph};

/// [`OverGraphStore::patch_node_props_dense`] 对节点向量的处理。
#[derive(Debug, Clone, Copy)]
pub enum DensePatch<'a> {
    Keep,
    Set(&'a [f32]),
    Clear,
}

/// OverGraph `Store` 后端（持 `Option<DatabaseEngine>` + 可选侧车锁文件）。
pub struct OverGraphStore {
    db: Option<DatabaseEngine>,
    /// 单进程 advisory 锁文件（`open_locked` 时持有；drop 释放 flock）。
    ///
    /// 该字段仅用于「持锁即持有 `File`」的 RAII 语义——字段值本身从不被读取，
    /// 其生命周期决定 flock 释放时机，故显式豁免 dead_code。
    #[allow(dead_code)]
    lock_file: Option<File>,
    /// 批量读调用计数（R9-2，P1：instrumentation，测试与观测用）。
    ///
    /// 只在真正发出批量读时 +1：`map_hits`（一次 `get_nodes`）与 `get_nodes_batch`
    /// （一次 `get_nodes_by_keys`）。是「批量读调用次数」，不是每个 hit +1；
    /// 空输入短路不计数。共享句柄克隆共享同一计数器。`Relaxed` 足够（仅观测）。
    read_counts: Arc<AtomicUsize>,
    /// R9-12：向量搜索候选集大小（`VectorSearchRequest.ef_search`）。
    ///
    /// `open` / `open_dense` / `open_locked` / `connect` 初值 `DENSE_EF_SEARCH`（64，对齐
    /// Python `defaults.yaml:50`）；`with_ef_search` / `set_ef_search` 可覆盖。
    /// 值类型：`Clone` 按值复制（不共享）。
    ef_search: usize,
}

/// 锁文件兄弟路径：`<db_dir>.lock`（不污染 DB 目录，保 pristine 口径）。
fn lock_file_path(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_owned();
    os.push(".lock");
    PathBuf::from(os)
}

/// 单页节点结果：`(key, props)` 列表 + 下一页游标（`None` = 末页）。
pub type NodePage = (Vec<(String, Props)>, Option<u64>);

/// 共享句柄克隆（R8W-3，孔明裁定 A）。
///
/// `DatabaseEngine` 是 shared-handle runtime（`impl Clone` 共享同一 `Arc<DbRuntime>`），故克隆
/// `OverGraphStore` 与原实例 **共享同一引擎**（读写互相可见）。约定：
/// - **只有原实例持有 flock**（`lock_file` 不会复制）；克隆句柄不持锁；
/// - **克隆句柄不得调用 `close()`**（`close` 只由原实例在退出钩子里调用）；
/// - 克隆句柄用于只读/线程安全共享访问（如 `OverGraphDreamDataSource` 在调度线程读节点）。
impl Clone for OverGraphStore {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            lock_file: None,
            read_counts: Arc::clone(&self.read_counts),
            ef_search: self.ef_search,
        }
    }
}

impl OverGraphStore {
    /// 打开（`create_if_missing=true`）指定路径。
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let db =
            DatabaseEngine::open(path.as_ref(), &DbOptions::default()).map_err(to_store_error)?;
        Ok(Self {
            db: Some(db),
            lock_file: None,
            read_counts: Arc::new(AtomicUsize::new(0)),
            ef_search: DENSE_EF_SEARCH,
        })
    }

    /// 打开并配置 512 维 dense 向量（hermetic 测试/新库用；`open_dense` 需在建库时
    /// 即传入配置，否则后续向量写会 `dense vector writes are not configured`）。
    pub fn open_dense(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let opts = DbOptions {
            dense_vector: Some(DenseVectorConfig {
                dimension: DENSE_DIM as u32,
                metric: DenseMetric::Cosine,
                hnsw: HnswConfig::default(),
            }),
            ..Default::default()
        };
        let db = DatabaseEngine::open(path.as_ref(), &opts).map_err(to_store_error)?;
        Ok(Self {
            db: Some(db),
            lock_file: None,
            read_counts: Arc::new(AtomicUsize::new(0)),
            ef_search: DENSE_EF_SEARCH,
        })
    }

    /// 打开并持有 `<db_dir>.lock` advisory flock（防多 Rust 进程并发开同一 DB）。
    ///
    /// 锁失败（另一进程持有）→ `StoreError::Other("database locked by another process")`。
    pub fn open_locked(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref();
        let lock_path = lock_file_path(path);
        let lock_file = File::create(&lock_path)
            .map_err(|e| StoreError::Other(format!("cannot create lock file: {e}")))?;
        if lock_file.try_lock().is_err() {
            return Err(StoreError::Other(
                "database locked by another process".to_string(),
            ));
        }
        let db = DatabaseEngine::open(path, &DbOptions::default()).map_err(to_store_error)?;
        Ok(Self {
            db: Some(db),
            lock_file: Some(lock_file),
            read_counts: Arc::new(AtomicUsize::new(0)),
            ef_search: DENSE_EF_SEARCH,
        })
    }

    /// 连接（`create_if_missing=false`）：DB 不存在则报错。
    pub fn connect(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let opts = DbOptions {
            create_if_missing: false,
            ..Default::default()
        };
        let db = DatabaseEngine::open(path.as_ref(), &opts).map_err(to_store_error)?;
        Ok(Self {
            db: Some(db),
            lock_file: None,
            read_counts: Arc::new(AtomicUsize::new(0)),
            ef_search: DENSE_EF_SEARCH,
        })
    }

    /// 关闭（flush 落盘，close 后 db=None）。
    pub fn close(&mut self) -> Result<(), StoreError> {
        if let Some(db) = self.db.take() {
            db.close().map_err(to_store_error)?;
        }
        Ok(())
    }

    /// 强制 memtable → 新 segment（段数 +1，返回新段）。透传 `DatabaseEngine::flush`。
    pub fn flush(&mut self) -> Result<Option<overgraph::SegmentInfo>, StoreError> {
        self.flush_shared()
    }

    /// fsync（WAL/segment 落盘，不新建段）。透传 `DatabaseEngine::sync`。
    pub fn sync(&self) -> Result<(), StoreError> {
        self.db()?.sync().map_err(to_store_error)
    }

    /// 密集向量 top-k（对齐 Python `graph/overgraph_store.py::vector_search_dense`）。
    ///
    /// - `label_filter` 为 `None`/空 → 默认 `[EpisodeNode]`（Python `labels = ... if
    ///   label_filter else [LABEL_EPISODE]` 同语义）。
    /// - `ef_search` 取 `self.ef_search`（默认 `DENSE_EF_SEARCH`=64，对齐 `defaults.yaml:50`；
    ///   R9-12：可由 [`Self::with_ef_search`] / [`Self::set_ef_search`] 覆盖）。
    /// - 命中经 [`Self::map_hits`] 批量反查 key（一次 `get_nodes`，R9-2）；缺失按
    ///   `str(node_id)` 兜底。
    ///
    /// 与冻结 `Query::VectorSearch`（`execute` 走 `build_vector_search_request(.., None, ..)`
    /// label_filter=None）**有意不同**：本方法可显式传 `[EpisodeNode]`，对齐 Python 默认；
    /// `execute(VectorSearch)` 无 label_filter（漂移 W5），作用在含 CommunityNode 向量的
    /// 夹具上会与 Python 默认发散。生产检索路径走本 helper。
    pub fn vector_search_dense(
        &self,
        query: &[f32],
        k: usize,
        label_filter: Option<&[NodeLabel]>,
    ) -> Result<Vec<(String, f32)>, StoreError> {
        let labels: Vec<NodeLabel> = match label_filter {
            Some(l) if !l.is_empty() => l.to_vec(),
            _ => vec![NodeLabel::EpisodeNode],
        };
        self.vector_search(query, k, Some(&labels))
    }

    /// R9-12：当前 `ef_search`（`VectorSearchRequest.ef_search` 的取值；默认
    /// `DENSE_EF_SEARCH`=64）。
    pub fn ef_search(&self) -> usize {
        self.ef_search
    }

    /// R9-12：返回一个 `ef_search` 被覆盖的共享句柄副本（**不改原实例**；无锁）。
    ///
    /// 与 `Clone` 同口径：共享同一 `DatabaseEngine` 与 `read_counts`（`Arc::clone`），
    /// `lock_file` 不复制（`None`，只有原实例持 flock）；`ef_search` 是值类型，按值复制。
    pub fn with_ef_search(&self, ef_search: usize) -> Self {
        let mut s = self.clone();
        s.ef_search = ef_search;
        s
    }

    /// R9-12：就地设置 `ef_search`（`main` 在 `open_locked` 后用——原实例持有 flock，
    /// 不能用 `with_ef_search` 替换它，否则持锁实例被 drop 会提前释放 flock）。
    pub fn set_ef_search(&mut self, ef_search: usize) {
        self.ef_search = ef_search;
    }

    /// 批量读调用计数（R9-2，P1）：`map_hits` / `get_nodes_batch` 实际发出批量读时 +1。
    pub fn read_counts(&self) -> usize {
        self.read_counts.load(Ordering::Relaxed)
    }

    /// 命中 → `(key, score)`（R9-2，批量）：一次 `get_nodes(&ids)` 取回全部命中节点，
    /// 顺序与 `hits` 严格对齐；`None` 兜底 `str(node_id)`。空 hits 短路（不调引擎、不计数）。
    /// 每次真实批量读调用计数 +1（`read_counts()`）。
    pub fn map_hits(&self, hits: Vec<VectorHit>) -> Result<Vec<(String, f32)>, StoreError> {
        if hits.is_empty() {
            return Ok(Vec::new());
        }
        self.read_counts.fetch_add(1, Ordering::Relaxed);
        map_hits_batched(self.db()?, hits)
    }

    /// 按 key 批量反查节点（R9-2，方案 A 的 helper：直接 `get_nodes_by_keys`，绕过冻结
    /// `execute`）：返回与 `keys` 按位置对齐的 `Vec<Option<(key, props)>>`（缺失 = `None`）。
    ///
    /// - `keys` 空 → 直接 `Vec::new()`（不调引擎、不计数）。
    /// - 引擎返回长度 != `keys.len()` → 显式 `Err`（不 zip 静默截断）。
    /// - 读失败（含已关闭）→ 显式 `Err`。
    /// - 每次真实批量读调用计数 +1（`read_counts()`）。
    pub fn get_nodes_batch(
        &self,
        label: NodeLabel,
        keys: &[String],
    ) -> Result<Vec<Option<(String, Props)>>, StoreError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        self.read_counts.fetch_add(1, Ordering::Relaxed);
        let db = self.db()?;
        let queries: Vec<NodeKeyQuery> = keys
            .iter()
            .map(|key| NodeKeyQuery {
                label: label.as_str().to_string(),
                key: key.clone(),
            })
            .collect();
        let views = db.get_nodes_by_keys(&queries).map_err(to_store_error)?;
        if views.len() != keys.len() {
            return Err(StoreError::Other(format!(
                "get_nodes_by_keys returned {} nodes for {} keys",
                views.len(),
                keys.len()
            )));
        }
        Ok(views
            .into_iter()
            .map(|v| v.map(|node| (node.key, props_from_overgraph(&node.props))))
            .collect())
    }

    /// 按单 label 分页枚举节点（至多 `limit` 个），返回 `(key, props)`（R8W-1 修正 2）。
    ///
    /// 用 `DatabaseEngine::get_nodes_by_labels_paged`（overgraph 0.18.2）限页读取，
    /// 避免把 80k 级 `EpisodeNode`/`CommunityNode` 全量拉进内存。`limit == 0` → 空 Vec
    /// （engine 对 `Some(0)` 在 prune 策略路径有「all」语义，这里显式短接）。
    /// 读失败 → 显式 `Err`（不静默丢）；label 无节点 → 空 Vec。
    pub fn get_nodes_by_label_paged(
        &self,
        label: NodeLabel,
        limit: usize,
    ) -> Result<Vec<(String, Props)>, StoreError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let db = self.db()?;
        let page = db
            .get_nodes_by_labels_paged(
                label.as_str(),
                &PageRequest {
                    limit: Some(limit),
                    after: None,
                },
            )
            .map_err(to_store_error)?;
        Ok(page
            .items
            .into_iter()
            .map(|n| (n.key.clone(), props_from_overgraph(&n.props)))
            .collect())
    }

    /// 分页枚举：返回单页 `(key, props)` + `next_cursor`（R8W-3；游标翻页用）。
    ///
    /// `after` = 上一页 `next_cursor`（`None` = 首页）；`page_limit == 0` → 空页。
    /// 读失败 → 显式 `Err`。调用方负责按 `next_cursor` 循环翻页与总量上限。
    pub fn get_nodes_by_label_page(
        &self,
        label: NodeLabel,
        page_limit: usize,
        after: Option<u64>,
    ) -> Result<NodePage, StoreError> {
        if page_limit == 0 {
            return Ok((Vec::new(), None));
        }
        let db = self.db()?;
        let page = db
            .get_nodes_by_labels_paged(
                label.as_str(),
                &PageRequest {
                    limit: Some(page_limit),
                    after,
                },
            )
            .map_err(to_store_error)?;
        Ok((
            page.items
                .into_iter()
                .map(|n| (n.key.clone(), props_from_overgraph(&n.props)))
                .collect(),
            page.next_cursor,
        ))
    }

    /// 同 [`Self::get_nodes_by_label_page`]，另带每个节点的 `dense_vector`。
    #[allow(clippy::type_complexity)]
    pub fn get_nodes_with_dense_page(
        &self,
        label: NodeLabel,
        page_limit: usize,
        after: Option<u64>,
    ) -> Result<(Vec<(String, Props, Option<Vec<f32>>)>, Option<u64>), StoreError> {
        let page = self
            .db()?
            .get_nodes_by_labels_paged(
                label.as_str(),
                &PageRequest {
                    limit: Some(page_limit.max(1)),
                    after,
                },
            )
            .map_err(to_store_error)?;
        Ok((
            page.items
                .into_iter()
                .map(|n| {
                    let props = props_from_overgraph(&n.props);
                    (n.key, props, n.dense_vector)
                })
                .collect(),
            page.next_cursor,
        ))
    }

    /// 分页列出没有 `dense_vector` 的节点（一页可能返回空列表但仍有 `next_cursor`）。
    pub fn nodes_missing_dense_page(
        &self,
        label: NodeLabel,
        page_limit: usize,
        after: Option<u64>,
    ) -> Result<NodePage, StoreError> {
        let page = self
            .db()?
            .get_nodes_by_labels_paged(
                label.as_str(),
                &PageRequest {
                    limit: Some(page_limit.max(1)),
                    after,
                },
            )
            .map_err(to_store_error)?;
        Ok((
            page.items
                .into_iter()
                .filter(|n| n.dense_vector.is_none())
                .map(|n| (n.key.clone(), props_from_overgraph(&n.props)))
                .collect(),
            page.next_cursor,
        ))
    }

    /// 给无向量节点补 `dense_vector`，其余字段原样保留。
    ///
    /// 节点不存在、已有向量，或文本属性 `prop` 不再等于 `expected` → `Ok(false)`，不写。
    /// 读与写之间的互斥由调用方的写门保证。
    pub fn fill_missing_dense(
        &self,
        label: NodeLabel,
        key: &str,
        prop: &str,
        expected: &str,
        dense: &[f32],
    ) -> Result<bool, StoreError> {
        validate_dense_vector(dense).map_err(|e| StoreError::Other(e.to_string()))?;
        let db = self.db()?;
        let Some(node) = db
            .get_node_by_key(label.as_str(), key)
            .map_err(to_store_error)?
        else {
            return Ok(false);
        };
        let unchanged =
            matches!(node.props.get(prop), Some(overgraph::PropValue::String(s)) if s == expected);
        if node.dense_vector.is_some() || !unchanged {
            return Ok(false);
        }
        let opts = overgraph::UpsertNodeOptions {
            props: node.props,
            weight: node.weight,
            dense_vector: Some(dense.to_vec()),
            sparse_vector: node.sparse_vector,
        };
        db.upsert_node(node.labels, key, opts)
            .map_err(to_store_error)?;
        Ok(true)
    }

    /// 合并写入部分属性（`Null` = 删除该属性），其余属性、向量、权重原样保留；节点不存在 → `Ok(false)`。
    /// 读与写之间的互斥由调用方的写门保证。
    pub fn patch_node_props(
        &self,
        label: NodeLabel,
        key: &str,
        changes: &Props,
    ) -> Result<bool, StoreError> {
        self.patch_node_props_dense(label, key, changes, DensePatch::Keep)
    }

    /// 同 [`Self::patch_node_props`]，并按 `dense` 保留 / 换掉 / 清掉向量。
    pub fn patch_node_props_dense(
        &self,
        label: NodeLabel,
        key: &str,
        changes: &Props,
        dense: DensePatch<'_>,
    ) -> Result<bool, StoreError> {
        if let DensePatch::Set(v) = dense {
            validate_dense_vector(v).map_err(|e| StoreError::Other(e.to_string()))?;
        }
        let db = self.db()?;
        let Some(node) = db
            .get_node_by_key(label.as_str(), key)
            .map_err(to_store_error)?
        else {
            return Ok(false);
        };
        let mut props = node.props;
        props.retain(|k, _| !changes.contains_key(k));
        props.extend(props_to_overgraph(changes));
        let opts = overgraph::UpsertNodeOptions {
            props,
            weight: node.weight,
            dense_vector: match dense {
                DensePatch::Keep => node.dense_vector,
                DensePatch::Set(v) => Some(v.to_vec()),
                DensePatch::Clear => None,
            },
            sparse_vector: node.sparse_vector,
        };
        db.upsert_node(node.labels, key, opts)
            .map_err(to_store_error)?;
        Ok(true)
    }

    /// 读单节点（`Query::GetNode` 的无锁 `&self` helper；R9-6 修正 1）。
    ///
    /// 返回 `(key, props)`（`key` 取引擎记录）；不存在 → `Ok(None)`；已关闭/读错 → `Err`。
    pub fn get_node(
        &self,
        label: NodeLabel,
        key: &str,
    ) -> Result<Option<(String, Props)>, StoreError> {
        let db = self.db()?;
        match db
            .get_node_by_key(label.as_str(), key)
            .map_err(to_store_error)?
        {
            Some(node) => Ok(Some((node.key.clone(), props_from_overgraph(&node.props)))),
            None => Ok(None),
        }
    }

    /// 读单个属性并渲染成 JSON 文本：字符串原样，Map/Array 等非标量序列化（Python 写的侧车是 Map）。
    /// 节点或属性不存在 → `Ok(None)`。
    pub fn get_prop_json(
        &self,
        label: NodeLabel,
        key: &str,
        prop: &str,
    ) -> Result<Option<String>, StoreError> {
        let db = self.db()?;
        let Some(node) = db
            .get_node_by_key(label.as_str(), key)
            .map_err(to_store_error)?
        else {
            return Ok(None);
        };
        Ok(node.props.get(prop).map(|v| match v {
            OgProp::String(s) => s.clone(),
            other => og_to_json(other).to_string(),
        }))
    }

    /// 写单节点（`Query::UpsertNode` 的无锁 `&self` helper；R9-6 修正 1）。
    ///
    /// P2 硬要求：写入前校验维度 == 512 且全部分量有限，不满足显式 Err（不静默丢弃/截断）。
    pub fn upsert_node(
        &self,
        label: NodeLabel,
        key: &str,
        props: &Props,
        dense_vector: Option<&[f32]>,
    ) -> Result<(), StoreError> {
        if let Some(vec) = dense_vector {
            validate_dense_vector(vec).map_err(|e| StoreError::Other(e.to_string()))?;
        }
        let opts = overgraph::UpsertNodeOptions {
            props: props_to_overgraph(props),
            dense_vector: dense_vector.map(|v| v.to_vec()),
            ..Default::default()
        };
        self.db()?
            .upsert_node(label.as_str(), key, opts)
            .map_err(to_store_error)?;
        Ok(())
    }

    /// 删节点（`Query::DeleteNode` 的无锁 `&self` helper；DETACH：先删关联边再删节点）。
    ///
    /// 不存在 → no-op（对齐 Python DETACH DELETE 不报错，不返回 404）。
    pub fn delete_node(&self, label: NodeLabel, key: &str) -> Result<(), StoreError> {
        let db = self.db()?;
        match db
            .get_node_by_key(label.as_str(), key)
            .map_err(to_store_error)?
        {
            Some(node) => {
                db.delete_node(node.id).map_err(to_store_error)?;
                Ok(())
            }
            None => Ok(()),
        }
    }

    /// 写边（`Query::UpsertEdge` 的无锁 `&self` helper；存在则 no-op，对齐 Python `_ensure_edge`）。
    pub fn upsert_edge(
        &self,
        from: &NodeRef,
        to: &NodeRef,
        label: &EdgeLabel,
        props: &Props,
    ) -> Result<(), StoreError> {
        let db = self.db()?;
        let from_id = resolve_node_id(db, from)?;
        let to_id = resolve_node_id(db, to)?;
        let label_str = label.as_str();
        // P5：对齐 Python `_ensure_edge`——存在则 no-op（不更新 props、不重复创建）。
        if db
            .get_edge_by_triple(from_id, to_id, &label_str)
            .map_err(to_store_error)?
            .is_some()
        {
            return Ok(());
        }
        let opts = overgraph::UpsertEdgeOptions {
            props: props_to_overgraph(props),
            ..Default::default()
        };
        db.upsert_edge(from_id, to_id, &label_str, opts)
            .map_err(to_store_error)?;
        Ok(())
    }

    /// 写边，以 `(from, to, label, props[key_prop])` 判重：同一对节点、同类型下允许多条
    /// `key_prop` 取值不同的边。返回是否新建（`false` = 已存在，未改动）。
    pub fn upsert_edge_by_prop(
        &self,
        from: &NodeRef,
        to: &NodeRef,
        label: &EdgeLabel,
        props: &Props,
        key_prop: &str,
    ) -> Result<bool, StoreError> {
        let db = self.db()?;
        let from_id = resolve_node_id(db, from)?;
        let to_id = resolve_node_id(db, to)?;
        let label_str = label.as_str();
        // 绝大多数写入是新的 (from, to, label)：先走 O(1) 查找，命中才扫描邻边。
        if db
            .get_edge_by_triple(from_id, to_id, &label_str)
            .map_err(to_store_error)?
            .is_some()
        {
            let opts = NeighborOptions {
                direction: Direction::Outgoing,
                edge_label_filter: Some(vec![label_str.clone()]),
                ..Default::default()
            };
            for entry in db.neighbors(from_id, &opts).map_err(to_store_error)? {
                if entry.node_id != to_id {
                    continue;
                }
                let edge = db.get_edge(entry.edge_id).map_err(to_store_error)?;
                if edge.is_some_and(|e| {
                    props_from_overgraph(&e.props).get(key_prop) == props.get(key_prop)
                }) {
                    return Ok(false);
                }
            }
        }
        let opts = overgraph::UpsertEdgeOptions {
            props: props_to_overgraph(props),
            ..Default::default()
        };
        db.upsert_edge(from_id, to_id, &label_str, opts)
            .map_err(to_store_error)?;
        Ok(true)
    }

    /// 读出边（`Query::GetEdges` 的无锁 `&self` helper；R9-6 修正 1）。
    pub fn edges(
        &self,
        node: &NodeRef,
        label: Option<EdgeLabel>,
    ) -> Result<Vec<EdgeRef>, StoreError> {
        let db = self.db()?;
        let node_id = resolve_node_id(db, node)?;
        let filter = label.as_ref().map(|l| vec![l.as_str()]);
        let opts = NeighborOptions {
            direction: Direction::Outgoing,
            edge_label_filter: filter,
            ..Default::default()
        };
        let entries = db.neighbors(node_id, &opts).map_err(to_store_error)?;
        let mut edges = Vec::with_capacity(entries.len());
        for entry in entries {
            // 读侧 label 无法解析 → UnknownLabel（不静默丢）。
            let edge_label = edge_label(&entry.label)?;
            let to_view = db
                .get_node(entry.node_id)
                .map_err(to_store_error)?
                .ok_or_else(|| StoreError::NotFound(format!("neighbor node {}", entry.node_id)))?;
            let to_label = node_label(to_view.labels.first().map(String::as_str).unwrap_or(""))?;
            let edge = db
                .get_edge(entry.edge_id)
                .map_err(to_store_error)?
                .ok_or_else(|| StoreError::NotFound(format!("edge {}", entry.edge_id)))?;
            edges.push(EdgeRef {
                from: node.clone(),
                to: NodeRef {
                    label: to_label,
                    key: to_view.key,
                },
                label: edge_label,
                props: props_from_overgraph(&edge.props),
            });
        }
        Ok(edges)
    }

    /// 读入边（`Query::IncomingEdges` 的无锁 `&self` helper；`Direction::Incoming` + `LIMIT 200`）。
    pub fn incoming_edges(
        &self,
        node: &NodeRef,
        label: Option<EdgeLabel>,
    ) -> Result<Vec<EdgeRef>, StoreError> {
        let db = self.db()?;
        let node_id = resolve_node_id(db, node)?;
        let filter = label.as_ref().map(|l| vec![l.as_str()]);
        let opts = NeighborOptions {
            direction: Direction::Incoming,
            edge_label_filter: filter,
            // 对齐 Python 入边 GQL `LIMIT 200`（design §1.1 / 硬要求 #2）。
            limit: Some(200),
            ..Default::default()
        };
        let entries = db.neighbors(node_id, &opts).map_err(to_store_error)?;
        let mut edges = Vec::with_capacity(entries.len());
        for entry in entries {
            let edge_label = edge_label(&entry.label)?;
            let from_view = db
                .get_node(entry.node_id)
                .map_err(to_store_error)?
                .ok_or_else(|| StoreError::NotFound(format!("neighbor node {}", entry.node_id)))?;
            let from_label =
                node_label(from_view.labels.first().map(String::as_str).unwrap_or(""))?;
            let edge = db
                .get_edge(entry.edge_id)
                .map_err(to_store_error)?
                .ok_or_else(|| StoreError::NotFound(format!("edge {}", entry.edge_id)))?;
            edges.push(EdgeRef {
                from: NodeRef {
                    label: from_label,
                    key: from_view.key,
                },
                to: node.clone(),
                label: edge_label,
                props: props_from_overgraph(&edge.props),
            });
        }
        Ok(edges)
    }

    /// 节点计数（`Query::CountNodes` 的无锁 `&self` helper）。
    ///
    /// `Some(label)` → 精确 per-label 计数；`None` → 近似 live 计数
    /// （D1：memtable+segments−tombstones，≠ per-label 求和）。
    pub fn count_nodes(&self, label: Option<NodeLabel>) -> Result<usize, StoreError> {
        let db = self.db()?;
        match label {
            Some(l) => Ok(db
                .count_nodes_by_labels(l.as_str())
                .map_err(to_store_error)? as usize),
            None => Ok(db.node_count().map_err(to_store_error)?),
        }
    }

    /// 一次向量查询（`Query::VectorSearch` 的无锁 `&self` helper；`label_filter` 透传）。
    ///
    /// P6/D6：`index` 忽略（OverGraph 单 DB 级 dense 索引，无命名索引）；dense_query 直传。
    /// D1：`ef_search` 取 `self.ef_search`（默认 64 对齐 Python），请求构造走共享 helper。
    /// R9-12：`Query::VectorSearch` execute 与 [`Self::vector_search_dense`] 同源读该字段（P1）。
    pub fn vector_search(
        &self,
        query: &[f32],
        k: usize,
        label_filter: Option<&[NodeLabel]>,
    ) -> Result<Vec<(String, f32)>, StoreError> {
        let req = build_vector_search_request(query, k, label_filter, self.ef_search)
            .map_err(|e| StoreError::Other(e.to_string()))?;
        let hits = self.db()?.vector_search(&req).map_err(to_store_error)?;
        self.map_hits(hits)
    }

    /// `flush` 的无锁 `&self` helper（R9-6 修正 1；`DatabaseEngine::flush(&self)`）。
    ///
    /// 保留 `&mut self` 的 [`Self::flush`] 并委托到这里（跨线程写门持有的共享句柄可调）。
    pub fn flush_shared(&self) -> Result<Option<overgraph::SegmentInfo>, StoreError> {
        self.db()?.flush().map_err(to_store_error)
    }

    pub(crate) fn db_ref(&self) -> Result<&DatabaseEngine, StoreError> {
        self.db()
    }

    fn db(&self) -> Result<&DatabaseEngine, StoreError> {
        self.db
            .as_ref()
            .ok_or_else(|| StoreError::Other("database is closed".to_string()))
    }
}

impl std::fmt::Debug for OverGraphStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // `DatabaseEngine` 无 `Debug`，只暴露 open/closed 状态（供 `Result::unwrap_err` 用）。
        f.debug_struct("OverGraphStore")
            .field("open", &self.db.is_some())
            .finish()
    }
}

/// 解析边端点 → node id；缺失 → `StoreError::NotFound`（不静默跳过）。
fn og_to_json(v: &OgProp) -> serde_json::Value {
    use serde_json::Value;
    match v {
        OgProp::Null | OgProp::Bytes(_) => Value::Null,
        OgProp::Bool(b) => Value::Bool(*b),
        OgProp::Int(i) => Value::from(*i),
        OgProp::UInt(u) => Value::from(*u),
        OgProp::Float(f) => serde_json::Number::from_f64(*f).map_or(Value::Null, Value::Number),
        OgProp::String(s) => Value::String(s.clone()),
        OgProp::Array(a) => Value::Array(a.iter().map(og_to_json).collect()),
        OgProp::Map(m) => {
            Value::Object(m.iter().map(|(k, v)| (k.clone(), og_to_json(v))).collect())
        }
    }
}

fn resolve_node_id(db: &DatabaseEngine, r: &NodeRef) -> Result<u64, StoreError> {
    match db
        .get_node_by_key(r.label.as_str(), &r.key)
        .map_err(to_store_error)?
    {
        Some(n) => Ok(n.id),
        None => Err(StoreError::NotFound(format!(
            "{}:{}",
            r.label.as_str(),
            r.key
        ))),
    }
}

impl Store for OverGraphStore {
    type Tx = OverGraphTx;

    fn begin_tx(&mut self) -> Result<Self::Tx, StoreError> {
        let db = self.db()?;
        let txn = db.begin_write_txn().map_err(to_store_error)?;
        Ok(OverGraphTx::new(txn))
    }

    fn execute(&mut self, query: &Query) -> Result<QueryResult, StoreError> {
        match query {
            Query::UpsertNode {
                label,
                key,
                props,
                dense_vector,
            } => {
                self.upsert_node(*label, key, props, dense_vector.as_deref())?;
                Ok(QueryResult::Empty)
            }
            Query::GetNode { label, key } => match self.get_node(*label, key)? {
                Some((resolved_key, props)) => Ok(QueryResult::Nodes(vec![(
                    NodeRef {
                        label: *label,
                        key: resolved_key,
                    },
                    props,
                )])),
                None => Ok(QueryResult::Empty),
            },
            Query::DeleteNode { label, key } => {
                self.delete_node(*label, key)?;
                Ok(QueryResult::Empty)
            }
            Query::CountNodes { label } => Ok(QueryResult::Count(self.count_nodes(*label)?)),
            Query::UpsertEdge {
                from,
                to,
                label,
                props,
            } => {
                self.upsert_edge(from, to, label, props)?;
                Ok(QueryResult::Empty)
            }
            Query::GetEdges { node, label } => {
                Ok(QueryResult::Edges(self.edges(node, label.clone())?))
            }
            Query::IncomingEdges { node, label } => Ok(QueryResult::Edges(
                self.incoming_edges(node, label.clone())?,
            )),
            Query::VectorSearch { index: _, query, k } => Ok(QueryResult::VectorHits(
                self.vector_search(query, *k, None)?,
            )),
            Query::BareReturn { exprs } => {
                let db = self.db()?;
                let mut rows: Vec<BTreeMap<String, PropValue>> = Vec::new();
                for expr in exprs {
                    match expr {
                        ReturnExpr::Count(Some(l)) => {
                            let n = db
                                .count_nodes_by_labels(l.as_str())
                                .map_err(to_store_error)?
                                as usize;
                            rows.push(count_row(n));
                        }
                        ReturnExpr::Count(None) => {
                            let n = db.node_count().map_err(to_store_error)?;
                            rows.push(count_row(n));
                        }
                        ReturnExpr::Sample(limit) => {
                            // 跨所有 label 抽样（至多 limit 个节点）。
                            let labels = db.list_node_labels().map_err(to_store_error)?;
                            let mut remaining = *limit;
                            'outer: for li in &labels {
                                let page = db
                                    .get_nodes_by_labels_paged(
                                        li.label.as_str(),
                                        &PageRequest {
                                            limit: Some(remaining),
                                            after: None,
                                        },
                                    )
                                    .map_err(to_store_error)?;
                                for node in &page.items {
                                    if remaining == 0 {
                                        break 'outer;
                                    }
                                    let mut row = BTreeMap::new();
                                    row.insert(
                                        "label".to_string(),
                                        PropValue::Str(li.label.clone()),
                                    );
                                    row.insert("key".to_string(), PropValue::Str(node.key.clone()));
                                    rows.push(row);
                                    remaining -= 1;
                                }
                            }
                        }
                    }
                }
                Ok(QueryResult::Rows(rows))
            }
        }
    }

    fn stats(&self) -> Result<StoreStats, StoreError> {
        let db = self.db()?;
        let node_count = db.node_count().map_err(to_store_error)?;
        let mut edge_count = 0usize;
        for li in db.list_edge_labels().map_err(to_store_error)? {
            edge_count += db.count_edges_by_label(&li.label).map_err(to_store_error)? as usize;
        }
        // D5：index_size 无直接 API → 0（不造假值）。
        Ok(StoreStats {
            node_count,
            edge_count,
            index_size: 0,
        })
    }
}

/// 计数行 `{"count": Int(n)}`。
fn count_row(n: usize) -> BTreeMap<String, PropValue> {
    let mut row = BTreeMap::new();
    row.insert("count".to_string(), PropValue::Int(n as i64));
    row
}
