//! 隔离状态：`QuarantineState`（BTreeMap 内存态，覆盖旧条目 + 幂等 promote）。
//!
//! 对齐 Python `core/quarantine_store.py` 的内存集合语义。漂移：Python 有图库 IO
//! 双校验 + `time.time()`，Rust 只落纯内存态，`at` 注入，IO 接线留 M6 后续。

use std::collections::BTreeMap;

/// 隔离条目（reason/source/at 注入）。
#[derive(Debug, Clone, PartialEq)]
pub struct QuarantineEntry {
    pub reason: String,
    pub source: String,
    pub at: f64,
}

/// 隔离状态：`BTreeMap<id, entry>`，键升序，`ids()` 输出确定性快照。
#[derive(Debug, Clone, PartialEq, Default)]
pub struct QuarantineState {
    entries: BTreeMap<String, QuarantineEntry>,
}

impl QuarantineState {
    pub fn new() -> Self {
        Self::default()
    }

    /// 标记隔离；重复调用覆盖旧 reason/source/at（不堆叠）。返回 `true`。
    pub fn quarantine(&mut self, id: &str, reason: &str, source: &str, now: f64) -> bool {
        self.entries.insert(
            id.to_string(),
            QuarantineEntry {
                reason: reason.to_string(),
                source: source.to_string(),
                at: now,
            },
        );
        true
    }

    /// 解除隔离；幂等（未知 id 也返回 `true`，对齐 Python `discard`）。
    pub fn promote(&mut self, id: &str) -> bool {
        self.entries.remove(id);
        true
    }

    pub fn is_quarantined(&self, id: &str) -> bool {
        self.entries.contains_key(id)
    }

    /// 隔离 id 快照（升序）。
    pub fn ids(&self) -> Vec<String> {
        self.entries.keys().cloned().collect()
    }

    /// 只读条目访问（供测试/未来 consume）。
    pub fn entry(&self, id: &str) -> Option<&QuarantineEntry> {
        self.entries.get(id)
    }
}
