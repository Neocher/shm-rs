//! 向量索引 trait：HNSW 接口（对齐 `vector_search`/`faiss_loaded`/`vector_index_size`）。

use crate::error::IndexError;

/// 向量索引：近似最近邻接口；具体 HNSW 后端藏在 trait 后（M2 后续实现）。
pub trait VectorIndex {
    /// top-k 相似向量（`(id, score)`，按相似度降序）。
    fn search(&self, query: &[f32], k: usize) -> Result<Vec<(String, f32)>, IndexError>;
    /// 插入/覆盖向量。
    fn insert(&mut self, id: String, vec: &[f32]) -> Result<(), IndexError>;
    /// 索引中向量条数。
    fn size(&self) -> usize;
}
