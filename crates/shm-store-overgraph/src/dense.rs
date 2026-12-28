//! 密集向量共享 helper：维度/有限性校验、搜索请求构造、命中映射。
//!
//! 「避免两套」的核心：`Store::execute`（`UpsertNode`/`VectorSearch`）与
//! `OverGraphVectorIndex`（`insert`/`search`）都调同一份，常量只存一处。

use overgraph::{
    DatabaseEngine, LabelMatchMode, NodeLabelFilter, VectorHit, VectorSearchMode,
    VectorSearchRequest,
};
use shm_store::{IndexError, NodeLabel, StoreError};

use crate::error::to_store_error;

/// 密集向量维度（对齐生产 manifest `DenseVectorConfig.dimension = 512`；SDD R1 里程碑）。
pub const DENSE_DIM: usize = 512;

/// 密集向量搜索 ef_search（对齐 Python `config/defaults.yaml:50` `hnsw.ef_search = 64`）。
pub const DENSE_EF_SEARCH: usize = 64;

/// 校验密集向量：维度 == `DENSE_DIM` 且全部分量有限；否则显式 `Err`。
pub fn validate_dense_vector(vec: &[f32]) -> Result<(), IndexError> {
    if vec.len() != DENSE_DIM {
        return Err(IndexError::DimensionMismatch {
            expected: DENSE_DIM,
            got: vec.len(),
        });
    }
    if !vec.iter().all(|x| x.is_finite()) {
        return Err(IndexError::InvalidVector(
            "dense vector contains non-finite component".to_string(),
        ));
    }
    Ok(())
}

/// 组装 dense 向量搜索请求：先校验 query 维度/有限性，再组 `VectorSearchRequest`。
pub fn build_vector_search_request(
    query: &[f32],
    k: usize,
    label_filter: Option<&[NodeLabel]>,
    ef_search: usize,
) -> Result<VectorSearchRequest, IndexError> {
    validate_dense_vector(query)?;
    let label_filter = label_filter.map(|labels| NodeLabelFilter {
        labels: labels.iter().map(|l| l.as_str().to_string()).collect(),
        mode: LabelMatchMode::Any,
    });
    Ok(VectorSearchRequest {
        mode: VectorSearchMode::Dense,
        dense_query: Some(query.to_vec()),
        sparse_query: None,
        k,
        label_filter,
        ef_search: Some(ef_search),
        scope: None,
        dense_weight: None,
        sparse_weight: None,
        fusion_mode: None,
    })
}

/// 命中 → `(key, score)`：`node_id` 反查 key；`get_node` 返回 `None` 按 Python 兜底
/// `str(node_id)`（对齐 `overgraph_store.py` 的 `keys.get(node_id, str(node_id))`）。
pub fn map_hits(
    db: &DatabaseEngine,
    hits: Vec<VectorHit>,
) -> Result<Vec<(String, f32)>, StoreError> {
    let mut out = Vec::with_capacity(hits.len());
    for hit in hits {
        let key = match db.get_node(hit.node_id).map_err(to_store_error)? {
            Some(node) => node.key,
            None => hit.node_id.to_string(),
        };
        out.push((key, hit.score));
    }
    Ok(out)
}
