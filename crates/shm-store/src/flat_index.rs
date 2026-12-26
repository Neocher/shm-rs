//! 真实向量索引：确定性暴力余弦 top-k（`FlatVectorIndex`）。
//!
//! 语义 1:1 对齐 Python 余弦契约（`retrieval/vector_index.py`）：
//! 单位范数归一化、`cos > 0.0` 才入结果、`cos` 降序 + id 字典序升序确定性 tie-break。
//!
//! - **确定性**：`Vec` + `sort_by` total comparator（`f32::total_cmp`），无 HashMap 遍历、无时钟/随机。
//! - **非有限/零范数 = 显式 `Err(InvalidVector)`**（对齐 17 NonFinite / 08/09 显式 Err 口径，
//!   不静默剔除、不 clamp 兜底）；合法输入下 float32 舍入略 >1 才 clamp 到 1.0。
//! - **不做** Python 的 `d = max(0, 1/s - 1)` 距离变换与 `inf/-1` 补位（design §1 D2）；
//!   `search` 返回真实命中数（`k > 命中数` 时返回全部，不补位）。

use crate::error::IndexError;
use crate::index::VectorIndex;

/// 暴力精确余弦 top-k 索引（HNSW 的 ground truth）。
#[derive(Debug, Clone)]
pub struct FlatVectorIndex {
    dimension: usize,
    /// `(id, 归一化向量)`，按插入顺序存储；遍历序稳定。
    vectors: Vec<(String, Vec<f32>)>,
}

impl FlatVectorIndex {
    /// 以指定维度构造空索引。
    pub fn new(dimension: usize) -> Self {
        FlatVectorIndex {
            dimension,
            vectors: Vec::new(),
        }
    }

    /// 当前索引维度。
    pub fn dimension(&self) -> usize {
        self.dimension
    }

    /// 归一并校验：非有限分量 / 零范数 → 显式 `Err`。
    fn normalize(id: &str, vec: &[f32]) -> Result<Vec<f32>, IndexError> {
        let mut norm = 0.0f32;
        for &x in vec {
            if !x.is_finite() {
                return Err(IndexError::InvalidVector(format!(
                    "{id}: non-finite component"
                )));
            }
            norm += x * x;
        }
        let norm = norm.sqrt();
        if norm == 0.0 {
            return Err(IndexError::InvalidVector(format!("{id}: zero norm")));
        }
        Ok(vec.iter().map(|&x| x / norm).collect())
    }
}

impl Default for FlatVectorIndex {
    /// 默认维度 512（对齐 `config/settings.py:145` `dense_vector_dimension=512`）。
    fn default() -> Self {
        Self::new(512)
    }
}

impl VectorIndex for FlatVectorIndex {
    fn search(&self, query: &[f32], k: usize) -> Result<Vec<(String, f32)>, IndexError> {
        if query.len() != self.dimension {
            return Err(IndexError::DimensionMismatch {
                expected: self.dimension,
                got: query.len(),
            });
        }
        let q_norm = Self::normalize("query", query)?;

        let mut hits: Vec<(String, f32)> = Vec::new();
        for (id, v_norm) in &self.vectors {
            let mut cos = 0.0f32;
            for (a, b) in q_norm.iter().zip(v_norm.iter()) {
                cos += a * b;
            }
            // 合法输入下 float32 舍入略 >1 的正常 clamp（非兜底）。
            if cos > 1.0 {
                cos = 1.0;
            }
            // s>0 保留，s<=0 剔除。
            if cos > 0.0 {
                hits.push((id.clone(), cos));
            }
        }

        // 确定性：cos 降序，tie-break id 字典序升序。
        hits.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        if k == 0 {
            return Ok(Vec::new());
        }
        if k < hits.len() {
            hits.truncate(k);
        }
        Ok(hits)
    }

    fn insert(&mut self, id: String, vec: &[f32]) -> Result<(), IndexError> {
        if vec.len() != self.dimension {
            return Err(IndexError::DimensionMismatch {
                expected: self.dimension,
                got: vec.len(),
            });
        }
        let normalized = Self::normalize(&id, vec)?;
        self.vectors.push((id, normalized));
        Ok(())
    }

    fn size(&self) -> usize {
        self.vectors.len()
    }
}
