//! `POST /hyperedges` 的入参与结果。

use serde_json::Value;

use crate::HyperedgeView;

#[derive(Debug, Clone, PartialEq)]
pub struct HyperedgeSpec {
    /// `episode` / `semantic` / `temporal`。
    pub hyperedge_type: String,
    /// 已去重、顺序保留。
    pub member_ids: Vec<String>,
    pub metadata: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub enum HyperedgeOutcome {
    Created(HyperedgeView),
    MemberNotFound(String),
    Unavailable(String),
}
