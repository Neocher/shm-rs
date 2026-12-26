//! query 文本 → f32 向量的 `Embed` trait（M8 前置：真实 bge-m3 留 sidecar）。
//!
//! - `FixedEmbedder`：hermetic 确定性映射（`BTreeMap<String, Vec<f32>>`），key = qid
//!   字符串（`"q0".."q7"`），HTTP 请求 `{"query":"q0"}` 经 `embed("q0")` 命中对应向量。
//! - 只负责「找 query 向量」，**不做**维度/有限性校验——那是 `FlatVectorIndex::search`
//!   的职责（`DimensionMismatch` / `InvalidVector` 在索引层显式报错）。

use std::collections::BTreeMap;
use std::fmt;

/// query 向量来源错误（未知 key）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EmbedError {
    /// query 文本不在映射内（找不到对应向量）。
    UnknownKey(String),
}

impl fmt::Display for EmbedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EmbedError::UnknownKey(k) => write!(f, "unknown query key: {k}"),
        }
    }
}

impl std::error::Error for EmbedError {}

/// query 文本 → 向量（真实 embedding 模型是独立 future，本任务仅落 hermetic 实现）。
pub trait Embed {
    /// 查询 key → f32 向量；未知 key → `Err(EmbedError::UnknownKey)`。
    fn embed(&self, key: &str) -> Result<Vec<f32>, EmbedError>;
}

/// 确定性查询向量映射（hermetic，无网络/无模型/无时钟）。
#[derive(Debug, Default)]
pub struct FixedEmbedder {
    map: BTreeMap<String, Vec<f32>>,
}

impl FixedEmbedder {
    /// 从显式映射构造（可测、可注入任意向量以触发索引层错误）。
    pub fn from_pairs(map: BTreeMap<String, Vec<f32>>) -> Self {
        Self { map }
    }

    /// 已注册 query key 数量。
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// 是否无任何 query key。
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

impl Embed for FixedEmbedder {
    fn embed(&self, key: &str) -> Result<Vec<f32>, EmbedError> {
        self.map
            .get(key)
            .cloned()
            .ok_or_else(|| EmbedError::UnknownKey(key.to_string()))
    }
}
