//! rerank 头 15（结构纯函数；模型推理留 Python sidecar）。

use crate::fusion::FusedItem;

/// 送入 reranker 的头部候选数（对齐 `query_router.py:478` `rerank_input_k=15`）。
pub const RERANK_INPUT_K: usize = 15;

/// 可替换重排器（模型推理留 Python sidecar，Rust 只做结构）。
pub trait Reranker: Send + Sync {
    /// 输入 query + 候选，返回重打分后的候选（长度不变）。
    fn rerank(&self, query: &str, items: Vec<FusedItem>) -> Vec<FusedItem>;
}

/// 默认重排器：identity（不重排，保留融合分）。确定性。
pub struct IdentityReranker;

impl Reranker for IdentityReranker {
    fn rerank(&self, _query: &str, items: Vec<FusedItem>) -> Vec<FusedItem> {
        items
    }
}

/// rerank 头 k + 尾部保序 append。纯结构函数。
///
/// `head = sorted[..min(k,len)]` 交 reranker 重打分，`tail = sorted[min(k,len)..]` 保序 append。
/// `k=0` → 全量走 tail（不重排）；`k >= len` → 全量走 head（整批重排）。
pub fn rerank_head(
    sorted: Vec<FusedItem>,
    query: &str,
    reranker: &dyn Reranker,
    k: usize,
) -> Vec<FusedItem> {
    let split = k.min(sorted.len());
    let mut it = sorted.into_iter();
    let head: Vec<FusedItem> = it.by_ref().take(split).collect();
    let tail: Vec<FusedItem> = it.collect();
    let mut result = reranker.rerank(query, head);
    result.extend(tail);
    result
}
