//! 重排：用 sidecar 的 cross-encoder 给候选池打分（排序由 `rerank_head` 负责）。
//!
//! 重排只是锦上添花：拿不到分数（未启用、超时、繁忙、读库失败）时保留融合顺序，不让检索失败。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, TryLockError};
use std::time::{Duration, Instant};

use shm_retrieval::{FusedItem, Reranker};
use shm_store::{NodeLabel, PropValue};
use shm_store_overgraph::OverGraphStore;

use crate::HttpEmbed;

/// 单次打分超时：GPU 上 15 条约 0.1s，超过 1s 说明 sidecar 异常或跑在 CPU 上。
pub const RERANK_TIMEOUT: Duration = Duration::from_secs(1);
/// 等待上一个重排完成的上限；sidecar 串行推理，排长队不如直接返回融合结果。
const GATE_WAIT: Duration = Duration::from_millis(300);
/// 送去打分的文本长度（模型只看前 512 token，再长没有意义）。
const MAX_DOC_CHARS: usize = 3000;

/// 经 sidecar `/rerank` 打分的重排器。
///
/// 克隆共享同一把串行门：检索重排与段落打分排队进同一个 sidecar，不互相抢。
#[derive(Clone)]
pub struct SidecarReranker {
    store: Arc<OverGraphStore>,
    client: HttpEmbed,
    gate: Arc<Mutex<()>>,
    /// 上次是否失败（只在状态变化时写日志，避免 sidecar 停机时刷屏）。
    failing: Arc<AtomicBool>,
}

impl SidecarReranker {
    pub fn new(store: Arc<OverGraphStore>, client: HttpEmbed) -> Self {
        Self {
            store,
            client: client.with_read_timeout(RERANK_TIMEOUT),
            gate: Arc::new(Mutex::new(())),
            failing: Arc::new(AtomicBool::new(false)),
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
        self.score_docs(query, &docs)
    }

    fn score_docs(&self, query: &str, docs: &[String]) -> Result<Vec<f64>, String> {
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
        self.client.rerank(&query, docs).map_err(|e| e.to_string())
    }

    /// 只在状态变化时写日志；失败 → `None`。
    fn report(&self, result: Result<Vec<f64>, String>) -> Option<Vec<f64>> {
        match result {
            Ok(scores) => {
                if self.failing.swap(false, Ordering::Relaxed) {
                    eprintln!("rerank: recovered");
                }
                Some(scores)
            }
            Err(e) => {
                if !self.failing.swap(true, Ordering::Relaxed) {
                    eprintln!("rerank: skipped, keeping fusion order: {e}");
                }
                None
            }
        }
    }

    /// 直接给文本打分（与 `docs` 按位置对齐）；拿不到分数 → `None`。
    pub fn rerank_texts(&self, query: &str, docs: &[String]) -> Option<Vec<f64>> {
        self.report(self.score_docs(query, docs))
    }
}

impl Reranker for SidecarReranker {
    fn rerank(&self, query: &str, items: &[FusedItem]) -> Option<Vec<f64>> {
        if items.len() < 2 {
            return None;
        }
        self.report(self.scores(query, items))
    }
}
