//! rerank 池（结构纯函数；模型推理留 Python sidecar）。
//!
//! 池 = 融合头 8 + 向量通道最高命中补到 15，融合把强向量命中压下去时它仍能进 reranker。

use std::cmp::Ordering;
use std::collections::HashMap;

use crate::fusion::{Candidate, FusedItem};

/// 送入 reranker 的候选池大小（对齐 `query_router.py:478` `rerank_input_k=15`）。
pub const RERANK_INPUT_K: usize = 15;

/// 池中无条件保留的融合头部条数，其余名额按向量通道名次补。
pub const RERANK_FUSED_HEAD_K: usize = 8;

/// 可替换重排器（模型推理留 Python sidecar，Rust 只做结构）。
pub trait Reranker: Send + Sync {
    /// 给候选逐条打相关性分（与 `items` 等长、同序）；`None` = 没有分数，保留融合顺序。
    fn rerank(&self, query: &str, items: &[FusedItem]) -> Option<Vec<f64>>;
}

/// 默认重排器：不打分（保留融合顺序与融合分）。确定性。
pub struct IdentityReranker;

impl Reranker for IdentityReranker {
    fn rerank(&self, _query: &str, _items: &[FusedItem]) -> Option<Vec<f64>> {
        None
    }
}

/// 池在 `fused` 中的下标：融合头 8，再按向量分降序补未入池的向量命中，不足再按融合顺序补满。
fn pool_indices(fused: &[FusedItem], vector: &[Candidate]) -> Vec<usize> {
    let size = RERANK_INPUT_K.min(fused.len());
    let mut pool: Vec<usize> = (0..RERANK_FUSED_HEAD_K.min(size)).collect();

    let position: HashMap<&str, usize> = fused
        .iter()
        .enumerate()
        .map(|(i, item)| (item.node_id.as_str(), i))
        .collect();
    let mut by_vector: Vec<&Candidate> = vector.iter().collect();
    by_vector.sort_by(|a, b| b.score.total_cmp(&a.score));
    let vector_hits = by_vector
        .into_iter()
        .filter_map(|c| position.get(c.node_id.as_str()).copied());
    for i in vector_hits.chain(0..fused.len()) {
        if pool.len() == size {
            break;
        }
        if !pool.contains(&i) {
            pool.push(i);
        }
    }
    pool
}

/// 池内按 reranker 分降序、池外保持融合顺序接在后面。纯结构函数。
///
/// `fused` 须已按融合分降序。`reranker` 返回 `None`、长度不符或含非有限分时原样返回 `fused`。
/// 输出的分数仍是融合分（第 n 名拿第 n 高的融合分）：重排分与融合分不是同一尺度，
/// 直接写入会让没参与重排的条目和扩展条目的分数不可比。
pub fn rerank_head(
    fused: Vec<FusedItem>,
    vector: &[Candidate],
    query: &str,
    reranker: &dyn Reranker,
) -> Vec<FusedItem> {
    let pool = pool_indices(&fused, vector);
    let candidates: Vec<FusedItem> = pool.iter().map(|&i| fused[i].clone()).collect();
    let Some(scores) = reranker
        .rerank(query, &candidates)
        .filter(|s| s.len() == pool.len() && s.iter().all(|x| x.is_finite()))
    else {
        return fused;
    };

    let mut order: Vec<usize> = (0..pool.len()).collect();
    order.sort_by(|&a, &b| scores[b].partial_cmp(&scores[a]).unwrap_or(Ordering::Equal));

    let ladder: Vec<f64> = fused.iter().map(|i| i.score).collect();
    let rest: Vec<usize> = (0..fused.len()).filter(|i| !pool.contains(i)).collect();
    let mut slots: Vec<Option<FusedItem>> = fused.into_iter().map(Some).collect();
    order
        .into_iter()
        .map(|j| pool[j])
        .chain(rest)
        .zip(ladder)
        .map(|(i, score)| FusedItem {
            score,
            ..slots[i].take().expect("每个下标只出现一次")
        })
        .collect()
}
