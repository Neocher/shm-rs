//! 图存储 trait：typed query 唯一执行入口。

use crate::error::StoreError;
use crate::query::{Query, QueryResult};
use crate::tx::Transaction;

/// 存储统计。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StoreStats {
    pub node_count: usize,
    pub edge_count: usize,
    pub index_size: usize,
}

/// 图存储：typed `Query` 唯一执行入口，彻底替换 `_translate_gql` 的字符串匹配。
pub trait Store {
    type Tx: Transaction;

    /// 开启事务（stage/commit/rollback）。
    fn begin_tx(&mut self) -> Result<Self::Tx, StoreError>;
    /// 执行 typed query。
    fn execute(&mut self, query: &Query) -> Result<QueryResult, StoreError>;
    /// 存储统计（node/edge 计数、index 大小）。
    fn stats(&self) -> Result<StoreStats, StoreError>;
}
