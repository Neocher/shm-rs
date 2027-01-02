//! 补录缺失的向量：写入时 embed 不可用会先存成无向量节点（向量检索搜不到），这里事后补上。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use shm_store::{NodeLabel, PropValue, StoreError};
use shm_store_overgraph::OverGraphStore;

use crate::embed::{Embed, EmbedError};

/// 扫描分页大小。
const PAGE: usize = 1000;

/// 一轮补录的结果。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BackfillReport {
    /// 扫描到的无向量记忆数。
    pub missing: usize,
    pub filled: usize,
    /// 本轮没补上、需要下轮再试的条数（含 embed 不可用时未尝试的）。
    pub remaining: usize,
}

/// 补录器。`pending` 与 writer 共享：writer 写出无向量节点后置位，避免无事也反复扫库。
pub struct VectorBackfill {
    pub store: OverGraphStore,
    pub embed: Arc<dyn Embed>,
    pub write_gate: Option<Arc<Mutex<()>>>,
    pub pending: Arc<AtomicBool>,
    pub on_write: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl VectorBackfill {
    /// 跑一轮；`pending` 未置位 → `Ok(None)`，不碰库。没补完或出错会重新置位。
    pub fn run_once(&self, stop: &AtomicBool) -> Result<Option<BackfillReport>, StoreError> {
        // 先清后扫：扫描期间新写入的无向量节点会再次置位，不会漏。
        if !self.pending.swap(false, Ordering::SeqCst) {
            return Ok(None);
        }
        let result = self.pass(stop);
        if !matches!(&result, Ok(r) if r.remaining == 0) {
            self.pending.store(true, Ordering::SeqCst);
        }
        result.map(Some)
    }

    /// 不看 `pending`，立刻跑一轮；没补完则置位，留给后台下轮。
    pub fn run_now(&self, stop: &AtomicBool) -> Result<BackfillReport, StoreError> {
        let result = self.pass(stop);
        if !matches!(&result, Ok(r) if r.remaining == 0) {
            self.pending.store(true, Ordering::SeqCst);
        }
        result
    }

    fn pass(&self, stop: &AtomicBool) -> Result<BackfillReport, StoreError> {
        let mut todo: Vec<(String, String)> = Vec::new();
        let mut after = None;
        loop {
            let (nodes, next) =
                self.store
                    .nodes_missing_dense_page(NodeLabel::EpisodeNode, PAGE, after)?;
            todo.extend(
                nodes
                    .into_iter()
                    .filter_map(|(id, props)| match props.get("content") {
                        Some(PropValue::Str(s)) if !s.trim().is_empty() => Some((id, s.clone())),
                        _ => None,
                    }),
            );
            if next.is_none() || stop.load(Ordering::SeqCst) {
                break;
            }
            after = next;
        }

        let missing = todo.len();
        let mut filled = 0;
        let mut remaining = 0;
        for (i, (id, content)) in todo.into_iter().enumerate() {
            if stop.load(Ordering::SeqCst) {
                remaining += missing - i;
                break;
            }
            // embed 在写门外算，不挡住正常写入。
            let dense = match self.embed.embed(&content) {
                Ok(v) => v,
                Err(EmbedError::Unavailable(_)) => {
                    // 服务不在，后面的也不会成功，留给下一轮。
                    remaining += missing - i;
                    break;
                }
                Err(e) => {
                    eprintln!("vector backfill: {id}: {e}");
                    remaining += 1;
                    continue;
                }
            };
            let _guard = self
                .write_gate
                .as_ref()
                .map(|g| g.lock().unwrap_or_else(|p| p.into_inner()));
            // `false` = 节点已删、已有向量或内容已变；内容变化由改写方负责向量。
            if self.store.fill_missing_dense(
                NodeLabel::EpisodeNode,
                &id,
                "content",
                &content,
                &dense,
            )? {
                filled += 1;
            }
        }
        if filled > 0
            && let Some(cb) = &self.on_write
        {
            cb();
        }
        Ok(BackfillReport {
            missing,
            filled,
            remaining,
        })
    }
}
