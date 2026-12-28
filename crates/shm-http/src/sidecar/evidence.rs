//! `evidence_tracker.json` 只读载入器（TASK-20261229-03）。
//!
//! 对齐 Python `core/evidence_tracker.py:217-237` `stats()`：
//! - `total_records = len(evidence)`
//! - `total_sources = len(source_hash)`
//! - `top_evidence`：按 `record["count"]` 降序取 ≤10，每项
//!   `{content: content_sample[:80], count, boost: round(min(5.0, log2(count+1)), 2),
//!   sources_agg: len(set(sources))}`
//!
//! 缺文件 / 坏 JSON → `None`（`/evidence/stats` 返 200 disabled，对齐既有语义），不 panic。
//! **只读**：本任务不接写（D6）。
//!
//! 漂移：serde_json 默认 `Map` 为 `BTreeMap`（键升序），Python dict 为插入序；`count` 相同的
//! 记录在 top_evidence 中次序可能不同（测试用互异 count；同 count 时 Rust 侧按 evidence key 升序）。

use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::{EvidenceItem, EvidenceStats};

/// evidence 载入器窄 trait（hermetic 注入/测试）。
pub trait EvidenceLoader: Send + Sync {
    /// `None` = 追踪器不可用（缺文件/坏 JSON）→ `/evidence/stats` 200 disabled。
    fn load(&self) -> Option<EvidenceStats>;
}

/// `content_sample[:80]` 截断长度（对齐 `memory_reads::EVIDENCE_CONTENT_TRUNCATE`）。
const CONTENT_TRUNCATE: usize = 80;
/// top_evidence 最多条数（对齐 `EVIDENCE_TOP_N`）。
const TOP_N: usize = 10;

/// `{data_dir}/evidence_tracker.json` 只读载入器。
#[derive(Debug, Clone)]
pub struct EvidenceFile {
    path: PathBuf,
}

impl EvidenceFile {
    /// 以路径构造（不读文件）。
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// 侧车文件路径。
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// 只读载入并计算 [`EvidenceStats`]（缺文件/坏 JSON/结构不符 → `None`）。
    pub fn load_stats(&self) -> Option<EvidenceStats> {
        let bytes = fs::read(&self.path).ok()?;
        let root: Value = serde_json::from_slice(&bytes).ok()?;
        let evidence = root.get("evidence")?.as_object()?;
        let total_records = evidence.len();
        let total_sources = root
            .get("source_hash")
            .and_then(Value::as_object)
            .map_or(0, |m| m.len());

        let mut rows: Vec<(u64, &Value)> = Vec::with_capacity(evidence.len());
        for record in evidence.values() {
            let count = record.get("count").and_then(Value::as_u64).unwrap_or(0);
            rows.push((count, record));
        }
        // 稳定降序（Python `sorted(key=lambda x: -x["count"])` 保序）。
        rows.sort_by_key(|(count, _)| std::cmp::Reverse(*count));

        let top_evidence = rows
            .into_iter()
            .take(TOP_N)
            .map(|(count, record)| {
                let content_sample = record
                    .get("content_sample")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let sources_agg = record
                    .get("sources")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        let mut set = std::collections::BTreeSet::new();
                        for s in arr {
                            if let Some(s) = s.as_str() {
                                set.insert(s.to_string());
                            }
                        }
                        set.len()
                    })
                    .unwrap_or(0);
                EvidenceItem {
                    content: content_sample.chars().take(CONTENT_TRUNCATE).collect(),
                    count,
                    boost: evidence_boost(count),
                    sources_agg,
                }
            })
            .collect();

        Some(EvidenceStats {
            total_records,
            total_sources,
            top_evidence,
        })
    }
}

impl EvidenceLoader for EvidenceFile {
    fn load(&self) -> Option<EvidenceStats> {
        self.load_stats()
    }
}

/// `round(min(5.0, log2(count + 1)), 2)`（对齐 Python `EvidenceTracker.get_boost` + `round`）。
fn evidence_boost(count: u64) -> f64 {
    let raw = ((count as f64) + 1.0).log2().min(5.0);
    round2(raw)
}

fn round2(x: f64) -> f64 {
    (x * 100.0).round() / 100.0
}
