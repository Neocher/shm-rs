//! `POST /index/rebuild`：补齐缺失向量的结果。

/// 一次重建的结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexRebuild {
    Done {
        /// 这次新写入向量的条数。
        indexed: usize,
        /// 扫到的无向量记忆数。
        missing: usize,
        /// 没补上、留给后台补录的条数。
        remaining: usize,
        total_nodes: usize,
    },
    /// 另一次重建还没结束。
    Busy,
    /// 没有配置 embed。
    NoEncoder,
    Unavailable {
        message: String,
    },
}
