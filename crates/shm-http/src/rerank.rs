//! 重排：用 sidecar 的 cross-encoder 给融合后的头部候选重新排序。
//!
//! 重排只是锦上添花：拿不到分数（未启用、超时、繁忙、读库失败）时保留融合顺序，不让检索失败。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, TryLockError};
use std::time::{Duration, Instant};

use shm_retrieval::{FusedItem, Reranker};
use shm_store::{NodeLabel, PropValue};
use shm_store_overgraph::OverGraphStore;

use crate::HttpEmbed;

/// 单次打分超时：GPU 上头 15 条约 0.1s，超过 1s 说明 sidecar 异常或跑在 CPU 上。
pub const RERANK_TIMEOUT: Duration = Duration::from_secs(1);
/// 等待上一个重排完成的上限；sidecar 串行推理，排长队不如直接返回融合结果。
const GATE_WAIT: Duration = Duration::from_millis(300);
/// 送去打分的文本长度（模型只看前 512 token，再长没有意义）。
const MAX_DOC_CHARS: usize = 3000;

/// 经 sidecar `/rerank` 打分的重排器。
pub struct SidecarReranker {
    store: Arc<OverGraphStore>,
    client: HttpEmbed,
    gate: Mutex<()>,
    /// 上次是否失败（只在状态变化时写日志，避免 sidecar 停机时刷屏）。
    failing: AtomicBool,
}

impl SidecarReranker {
    pub fn new(store: Arc<OverGraphStore>, client: HttpEmbed) -> Self {
        Self {
            store,
            client: client.with_read_timeout(RERANK_TIMEOUT),
            gate: Mutex::new(()),
            failing: AtomicBool::new(false),
        }
    }

    fn scores(&self, query: &str, items: &[FusedItem]) -> Result<Vec<f64>, String> {
        let keys: Vec<String> = items.iter().map(|i| i.node_id.clone()).collect();
        let docs: Vec<String> = self
            .store
            .get_nodes_batch(NodeLabel::EpisodeNode, &keys)
            .map_err(|e| e.to_string())?
            .into_iter()
            .map(
                |node| match node.as_ref().and_then(|(_, p)| p.get("content")) {
                    Some(PropValue::Str(s)) => s.chars().take(MAX_DOC_CHARS).collect(),
                    _ => String::new(),
                },
            )
            .collect();
        let query: String = query.chars().take(MAX_DOC_CHARS).collect();

        let deadline = Instant::now() + GATE_WAIT;
        let _turn = loop {
            match self.gate.try_lock() {
                Ok(g) => break g,
                Err(TryLockError::Poisoned(p)) => break p.into_inner(),
                Err(TryLockError::WouldBlock) if Instant::now() >= deadline => {
                    return Err("busy".to_string());
                }
                Err(TryLockError::WouldBlock) => std::thread::sleep(Duration::from_millis(5)),
            }
        };
        self.client.rerank(&query, &docs).map_err(|e| e.to_string())
    }
}

impl Reranker for SidecarReranker {
    fn rerank(&self, query: &str, items: Vec<FusedItem>) -> Vec<FusedItem> {
        if items.len() < 2 {
            return items;
        }
        match self.scores(query, &items) {
            Ok(scores) => {
                if self.failing.swap(false, Ordering::Relaxed) {
                    eprintln!("rerank: recovered");
                }
                reorder(items, &scores)
            }
            Err(e) => {
                if !self.failing.swap(true, Ordering::Relaxed) {
                    eprintln!("rerank: skipped, keeping fusion order: {e}");
                }
                items
            }
        }
    }
}

/// 按 `scores` 降序重排，同分保持原顺序。
///
/// 融合分按名次留在原位（第 1 名仍拿最高分）：重排分与融合分不是同一尺度，直接写入会让
/// 没参与重排的尾部排到头部前面。
fn reorder(items: Vec<FusedItem>, scores: &[f64]) -> Vec<FusedItem> {
    let ladder: Vec<f64> = items.iter().map(|i| i.score).collect();
    let mut ranked: Vec<(FusedItem, f64)> = items.into_iter().zip(scores.iter().copied()).collect();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1));
    ranked
        .into_iter()
        .zip(ladder)
        .map(|((item, _), score)| FusedItem { score, ..item })
        .collect()
}
