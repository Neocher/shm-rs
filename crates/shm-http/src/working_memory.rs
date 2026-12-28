//! 会话级工作记忆（进程内临时存储；对齐 Python `_session_memory`）。
//!
//! 不落 GraphLite、不持久化、不审计。单 `Mutex` 串行化（对齐 Python `threading.Lock`）；
//! `BTreeMap` 定序；id = `wm:{session}:{seq}`（`AtomicU64` 单调，确定性、无 uuid 依赖）。

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;

/// 单 session 工作记忆容量上限（对齐 Python：超 100 条 trim 最旧）。
pub const WORKING_MEMORY_MAX: usize = 100;

/// 单条工作记忆（对齐 Python `SessionMemoryItem`）。
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryItem {
    pub id: String,
    pub session_id: String,
    pub content: String,
    /// metadata 对象（缺省 `{}`）。
    pub metadata: Value,
    pub created_at: f64,
}

/// 进程内会话工作记忆（不持久化）。
#[derive(Debug)]
pub struct WorkingMemory {
    sessions: Mutex<BTreeMap<String, Vec<MemoryItem>>>,
    seq: AtomicU64,
}

impl Default for WorkingMemory {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkingMemory {
    /// 空工作记忆。
    pub fn new() -> Self {
        Self {
            sessions: Mutex::new(BTreeMap::new()),
            seq: AtomicU64::new(0),
        }
    }

    /// 追加一条（单 session 上限 100，超限删最旧）；返回写入项。
    pub fn append(
        &self,
        session_id: &str,
        content: String,
        metadata: Value,
        created_at: f64,
    ) -> MemoryItem {
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let item = MemoryItem {
            id: format!("wm:{session_id}:{seq}"),
            session_id: session_id.to_string(),
            content,
            metadata,
            created_at,
        };
        let mut map = self
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let list = map.entry(session_id.to_string()).or_default();
        list.push(item.clone());
        if list.len() > WORKING_MEMORY_MAX {
            let excess = list.len() - WORKING_MEMORY_MAX;
            list.drain(..excess);
        }
        item
    }

    /// 最近 `limit` 条（时间倒序：后写在前）与总条数（`limit=0` → 空 results 但 total 仍为 len）。
    pub fn recent(&self, session_id: &str, limit: usize) -> (Vec<MemoryItem>, usize) {
        let map = self
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match map.get(session_id) {
            Some(list) => {
                let total = list.len();
                let recent = list.iter().rev().take(limit).cloned().collect();
                (recent, total)
            }
            None => (Vec::new(), 0),
        }
    }

    /// 删除单条（不存在 → no-op，仍成功；对齐 Python「删不存在也 deleted」）。
    pub fn delete_one(&self, session_id: &str, memory_id: &str) {
        let mut map = self
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(list) = map.get_mut(session_id) {
            list.retain(|m| m.id != memory_id);
        }
    }

    /// 清空整个 session（不存在 → no-op）。
    pub fn clear_session(&self, session_id: &str) {
        let mut map = self
            .sessions
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.remove(session_id);
    }
}
