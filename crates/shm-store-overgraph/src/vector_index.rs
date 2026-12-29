//! `OverGraphVectorIndex`：`VectorIndex` trait 的 OverGraph 后端（512d 余弦 upsert + top-k search）。
//!
//! - HNSW 参数对齐 Python：`m=16`/`ef_construction=200`（`HnswConfig::default()`）、
//!   `ef_search=64`（`DENSE_EF_SEARCH`）；metric 恒 cosine（引擎忽略选项）。
//! - score 口径 = 引擎 cosine `s∈[-1,1]`，直返、不做 `s>0` 过滤、不做 `d=1/s-1` 变换、
//!   不重排 tie-break（忠实 `overgraph_store.py`，与 `FlatVectorIndex` 有意不同）。
//! - `insert` = 纯 upsert（props 整表替换为 `{"id": id}`），非 Python 读-合并写（留 R1-07）。
//! - `size()` = 会话内 insert 计数（OverGraph 无向量计数 API，重开后归 0）。

use std::collections::BTreeMap;
use std::path::Path;

use overgraph::{
    DatabaseEngine, DbOptions, DenseMetric, DenseVectorConfig, HnswConfig, PropValue,
    UpsertNodeOptions,
};
use shm_store::{IndexError, NodeLabel, StoreError, VectorIndex};

use crate::dense::{
    DENSE_DIM, DENSE_EF_SEARCH, build_vector_search_request, map_hits_batched,
    validate_dense_vector,
};
use crate::error::to_store_error;

/// OverGraph 向量索引（独占 `DatabaseEngine` 句柄，open 即配 dense 512/Cosine）。
pub struct OverGraphVectorIndex {
    db: DatabaseEngine,
    /// 索引维度（恒 == `DENSE_DIM`）。
    dimension: usize,
    /// insert 用节点 label（默认 `EpisodeNode`）。
    label: NodeLabel,
    /// search 用 label 过滤（默认 `Some([EpisodeNode])`）。
    label_filter: Option<Vec<NodeLabel>>,
    /// search 用 ef_search（默认 `DENSE_EF_SEARCH`=64）。
    ef_search: usize,
    /// 会话内 insert 计数（`size()` 返回；重开后归 0）。
    len: usize,
}

impl OverGraphVectorIndex {
    /// 以默认参数打开：label=`EpisodeNode`、label_filter=`[EpisodeNode]`、ef_search=64。
    pub fn open_dense(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        Self::open_dense_with(
            path,
            NodeLabel::EpisodeNode,
            Some(vec![NodeLabel::EpisodeNode]),
            DENSE_EF_SEARCH,
        )
    }

    /// 打开并自定义 label/label_filter/ef_search（均复用共享 helper 与 open 时 dense 配置）。
    pub fn open_dense_with(
        path: impl AsRef<Path>,
        label: NodeLabel,
        label_filter: Option<Vec<NodeLabel>>,
        ef_search: usize,
    ) -> Result<Self, StoreError> {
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
            db,
            dimension: DENSE_DIM,
            label,
            label_filter,
            ef_search,
            len: 0,
        })
    }

    /// 当前索引维度（恒 == `DENSE_DIM`）。
    pub fn dimension(&self) -> usize {
        self.dimension
    }
}

impl VectorIndex for OverGraphVectorIndex {
    fn search(&self, query: &[f32], k: usize) -> Result<Vec<(String, f32)>, IndexError> {
        // 维度/有限性校验在 `build_vector_search_request` 内（共享一份）。
        let req =
            build_vector_search_request(query, k, self.label_filter.as_deref(), self.ef_search)?;
        let hits = self
            .db
            .vector_search(&req)
            .map_err(|e| IndexError::NotFound(e.to_string()))?;
        map_hits_batched(&self.db, hits).map_err(|e| IndexError::NotFound(e.to_string()))
    }

    fn insert(&mut self, id: String, vec: &[f32]) -> Result<(), IndexError> {
        validate_dense_vector(vec)?;
        let opts = UpsertNodeOptions {
            props: BTreeMap::from([("id".to_string(), PropValue::String(id.clone()))]),
            dense_vector: Some(vec.to_vec()),
            ..Default::default()
        };
        self.db
            .upsert_node(self.label.as_str(), &id, opts)
            .map_err(|e| IndexError::NotFound(e.to_string()))?;
        self.len += 1;
        Ok(())
    }

    fn size(&self) -> usize {
        self.len
    }
}
