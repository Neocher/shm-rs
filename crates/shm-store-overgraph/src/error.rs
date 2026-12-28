//! 本 crate 内部错误：包裹 `EngineError`，仅在映射边界转 `StoreError`/`TxError`。
//!
//! - `OverGraphError` 字段私有（`pub(crate)`），外部无法构造/解构，不泄漏 `EngineError` 类型。
//! - `EngineError` 的 `Display` 已含错误类别（如 `invalid operation:` / `database not found:` /
//!   `resource_limit:`），`to_string()` 透传即满足「必须带 overgraph 原始错误文本（含错误类别）」。

use std::fmt;
use std::str::FromStr;

use overgraph::EngineError;
use shm_store::{EdgeLabel, NodeLabel, StoreError};

/// OverGraph 引擎错误包装（私有字段，Display 透传 EngineError 文本）。
#[derive(Debug)]
pub struct OverGraphError(pub(crate) EngineError);

impl fmt::Display for OverGraphError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for OverGraphError {}

/// `EngineError` → `StoreError::Other`（P9：兜底但保留原始文本含类别）。
pub(crate) fn to_store_error(e: EngineError) -> StoreError {
    StoreError::Other(e.to_string())
}

/// 节点 label 字符串 → `NodeLabel`；未知 → `StoreError::UnknownLabel(原串)`（不静默丢）。
pub fn node_label(s: &str) -> Result<NodeLabel, StoreError> {
    NodeLabel::from_str(s).map_err(StoreError::UnknownLabel)
}

/// 边 label 字符串 → `EdgeLabel`；未知 → `StoreError::UnknownLabel(原串)`（不静默丢）。
pub fn edge_label(s: &str) -> Result<EdgeLabel, StoreError> {
    EdgeLabel::from_str(s).map_err(StoreError::UnknownLabel)
}
