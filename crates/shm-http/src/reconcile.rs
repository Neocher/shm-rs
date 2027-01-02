//! OCC 写入消解（对齐 Python `core/write_reconciler.py`）：版本检测、三策略、消解日志。
//!
//! 纯逻辑，不碰存储；读写与写门在 `writer/ops.rs`。

use std::collections::VecDeque;
use std::sync::Mutex;

use serde_json::{Map, Value, json};

/// 日志环形缓冲容量。
pub const LOG_MAX: usize = 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReconcileStrategy {
    Lww,
    Merge,
    Additive,
}

impl ReconcileStrategy {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "lww" => Some(Self::Lww),
            "merge" => Some(Self::Merge),
            "additive" => Some(Self::Additive),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Lww => "lww",
            Self::Merge => "merge",
            Self::Additive => "additive",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReconcileRequest {
    pub node_id: String,
    pub data: Map<String, Value>,
    pub expected_version: i64,
    pub strategy: ReconcileStrategy,
    pub force: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReconcileResult {
    pub conflict: bool,
    pub resolved: bool,
    pub strategy: ReconcileStrategy,
    pub data: Map<String, Value>,
    pub expected_version: i64,
    pub current_version: i64,
    /// 真正写进存储的字段（只可能是 content / source / visibility）。
    pub written: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ReconcileOutcome {
    Done(ReconcileResult),
    NotFound { id: String },
    Refused { reason: String },
    Unavailable { message: String },
}

#[derive(Debug, Clone, PartialEq)]
pub struct ConflictRecord {
    pub node_id: String,
    pub expected_version: i64,
    pub current_version: i64,
    pub strategy: ReconcileStrategy,
    pub resolved: bool,
    pub timestamp: f64,
    pub detail: String,
}

/// 消解日志（环形缓冲，按时间倒序查询）。
#[derive(Default)]
pub struct ConflictLog {
    records: Mutex<VecDeque<ConflictRecord>>,
}

impl ConflictLog {
    fn lock(&self) -> std::sync::MutexGuard<'_, VecDeque<ConflictRecord>> {
        self.records.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn record(&self, record: ConflictRecord) {
        let mut log = self.lock();
        if log.len() == LOG_MAX {
            log.pop_front();
        }
        log.push_back(record);
    }

    pub fn query(&self, limit: usize) -> Vec<ConflictRecord> {
        self.lock().iter().rev().take(limit).cloned().collect()
    }

    pub fn stats(&self) -> Value {
        let log = self.lock();
        let resolved = log.iter().filter(|r| r.resolved).count();
        let mut breakdown = Map::new();
        for r in log.iter() {
            let n = breakdown
                .get(r.strategy.as_str())
                .and_then(Value::as_u64)
                .unwrap_or(0);
            breakdown.insert(r.strategy.as_str().to_string(), json!(n + 1));
        }
        json!({
            "total": log.len(),
            "resolved": resolved,
            "unresolved": log.len() - resolved,
            "maxlen": LOG_MAX,
            "strategy_breakdown": breakdown,
        })
    }
}

/// 读日志的结果（`GET /conflicts/reconcile/log`）。
#[derive(Debug, Clone, PartialEq)]
pub struct ReconcileLog {
    pub records: Vec<ConflictRecord>,
    pub stats: Value,
}

fn ts(m: &Map<String, Value>) -> f64 {
    m.get("created_at").and_then(Value::as_f64).unwrap_or(0.0)
}

/// 版本不一致时按策略算出消解后的数据（不写库）。返回 `(data, detail)`。
pub fn resolve_conflict(
    strategy: ReconcileStrategy,
    current: &Map<String, Value>,
    incoming: &Map<String, Value>,
) -> (Map<String, Value>, String) {
    match strategy {
        ReconcileStrategy::Lww => {
            let detail = format!("lww: ts_cur={} ts_inc={}", ts(current), ts(incoming));
            if ts(incoming) >= ts(current) {
                let mut out = incoming.clone();
                let id = current.get("id").or_else(|| incoming.get("id"));
                out.insert("id".into(), id.cloned().unwrap_or_else(|| json!("")));
                (out, detail)
            } else {
                (current.clone(), detail)
            }
        }
        ReconcileStrategy::Merge => {
            let mut merged = current.clone();
            let newer = ts(incoming) >= ts(current);
            for (k, v) in incoming {
                if matches!(k.as_str(), "id" | "version" | "created_at") {
                    continue;
                }
                if newer || !merged.contains_key(k) {
                    merged.insert(k.clone(), v.clone());
                }
            }
            merged.insert("created_at".into(), json!(ts(current).min(ts(incoming))));
            (merged, format!("merge: {} fields", incoming.len()))
        }
        ReconcileStrategy::Additive => {
            let mut out = current.clone();
            let mut versions = match out.get("_additive_versions") {
                Some(Value::Array(a)) => a.clone(),
                _ => Vec::new(),
            };
            if versions.is_empty() {
                let mut snapshot = current.clone();
                snapshot.remove("_additive_versions");
                versions.push(Value::Object(snapshot));
            }
            versions.push(Value::Object(incoming.clone()));
            out.insert("_additive_versions".into(), Value::Array(versions));
            out.insert("_additive".into(), json!(true));
            (out, "additive: appended version to history".to_string())
        }
    }
}
