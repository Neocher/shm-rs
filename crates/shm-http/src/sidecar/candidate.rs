//! `dream_candidates/` 文件候选存储（TASK-20261229-03）。
//!
//! 对齐 Python `core/dream_candidate_store.py`：
//! - 文件 `{dream_id}.json`，原子写 `tmp` + `flush` + `fsync` + `rename`（P6）
//! - `list`：扫目录 `.json`，过滤 `!applied && !discarded`，**文件名倒序**（Python
//!   `sorted(os.listdir, reverse=True)`），截 `limit`
//! - `get` 坏 JSON → `None`（不 panic，C5）；`apply`/`discard` 读改写原子落盘
//!
//! 字段兼容（D5）：写入用 Python 字段名与顺序（`dream_id, created_at, trigger_mode, stats,
//! community_count, prune_count, conflict_count, community_summaries, prune_ops, merge_ops,
//! applied, discarded`）+ Python `json.dumps(ensure_ascii=False)` 默认分隔符（`": "` / `", "`）
//! → 与 Python `to_dict` 13 字段投影逐字节一致（C2）。读取用 serde `default` 语义容忍缺失
//! 字段（`applied_at`/`compressed_*`/`keywords_extracted`/富 `community_summaries` 字段不建模）。

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::dream_candidate::{
    CommunitySummary, CommunityText, DreamCandidateRecord, DreamCandidateStore,
    DreamCandidateSummary, MergeOp, PruneOp,
};

/// 候选文件目录（`{data_dir}/dream_candidates/`）。
#[derive(Debug, Clone)]
pub struct FileDreamCandidateStore {
    dir: PathBuf,
}

impl FileDreamCandidateStore {
    /// 以目录构造（不创建，首写时创建）。
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    /// 目录路径。
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn path_for(&self, id: &str) -> PathBuf {
        self.dir.join(format!("{id}.json"))
    }

    /// 原子写：`{id}.json.tmp` → flush + fsync → rename。
    fn atomic_write(&self, id: &str, bytes: &[u8]) -> std::io::Result<()> {
        fs::create_dir_all(&self.dir)?;
        let tmp = self.dir.join(format!("{id}.json.tmp"));
        let final_path = self.path_for(id);
        {
            let mut file = File::create(&tmp)?;
            file.write_all(bytes)?;
            file.flush()?;
            file.sync_all()?;
        }
        fs::rename(&tmp, &final_path)
    }

    fn read_record(&self, id: &str) -> Option<DreamCandidateRecord> {
        // id 来自 URL（已解码）：不得借它跳出候选目录。
        if id.contains(['/', '\\', '\0']) {
            return None;
        }
        let bytes = fs::read(self.path_for(id)).ok()?;
        let value: Value = serde_json::from_slice(&bytes).ok()?;
        parse_record(id, &value)
    }
}

impl DreamCandidateStore for FileDreamCandidateStore {
    fn save(&self, c: DreamCandidateRecord) {
        let bytes = serialize_record(&c);
        if let Err(e) = self.atomic_write(&c.dream_id, bytes.as_bytes()) {
            eprintln!(
                "dream candidate save failed ({}): {e}",
                self.path_for(&c.dream_id).display()
            );
        }
    }

    fn list(&self, limit: usize) -> Vec<DreamCandidateSummary> {
        let entries = match fs::read_dir(&self.dir) {
            Ok(rd) => rd,
            Err(_) => return Vec::new(),
        };
        let mut names: Vec<String> = entries
            .filter_map(|e| e.ok())
            .filter_map(|e| e.file_name().into_string().ok())
            .filter(|n| n.ends_with(".json"))
            .collect();
        // Python `sorted(os.listdir(...), reverse=True)`：文件名倒序。
        names.sort_by(|a, b| b.cmp(a));

        let mut out = Vec::new();
        for name in names {
            if out.len() >= limit {
                break;
            }
            let path = self.dir.join(&name);
            let bytes = match fs::read(&path) {
                Ok(b) => b,
                Err(_) => continue,
            };
            let value: Value = match serde_json::from_slice(&bytes) {
                Ok(v) => v,
                Err(_) => continue,
            };
            let stem = name.strip_suffix(".json").unwrap_or(&name);
            let record = match parse_record(stem, &value) {
                Some(r) => r,
                None => continue,
            };
            if record.applied || record.discarded {
                continue;
            }
            out.push(DreamCandidateSummary {
                dream_id: record.dream_id,
                created_at: record.created_at,
                trigger_mode: record.trigger_mode,
                community_count: record.community_count,
                prune_count: record.prune_count,
                conflict_count: record.conflict_count,
                stats: record.stats,
            });
        }
        out
    }

    fn get(&self, id: &str) -> Option<DreamCandidateRecord> {
        self.read_record(id)
    }

    fn apply(&self, id: &str) -> bool {
        let mut record = match self.read_record(id) {
            Some(r) => r,
            None => return false,
        };
        if record.applied || record.discarded {
            return false;
        }
        record.applied = true;
        let bytes = serialize_record(&record);
        self.atomic_write(id, bytes.as_bytes()).is_ok()
    }

    fn discard(&self, id: &str) -> bool {
        let mut record = match self.read_record(id) {
            Some(r) => r,
            None => return false,
        };
        record.discarded = true;
        let bytes = serialize_record(&record);
        self.atomic_write(id, bytes.as_bytes()).is_ok()
    }
}

/// 一条候选 → JSON（Python `json.dumps(to_dict_projection, ensure_ascii=False)` 逐字节对齐）。
pub fn serialize_record(c: &DreamCandidateRecord) -> String {
    let mut out = String::new();
    out.push_str("{\"dream_id\": ");
    out.push_str(&json_str(&c.dream_id));
    out.push_str(", \"created_at\": ");
    out.push_str(&json_f64(c.created_at));
    out.push_str(", \"trigger_mode\": ");
    out.push_str(&json_str(&c.trigger_mode));
    out.push_str(", \"stats\": ");
    out.push_str(&stats_json(&c.stats));
    out.push_str(&format!(
        ", \"community_count\": {}, \"prune_count\": {}, \"conflict_count\": {}",
        c.community_count, c.prune_count, c.conflict_count
    ));
    out.push_str(", \"community_summaries\": [");
    for (i, cs) in c.community_summaries.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        out.push_str("{\"id\": ");
        out.push_str(&json_str(&cs.id));
        out.push_str(&format!(", \"member_count\": {}", cs.member_count));
        out.push_str(", \"member_ids\": [");
        for (j, mid) in cs.member_ids.iter().enumerate() {
            if j > 0 {
                out.push_str(", ");
            }
            out.push_str(&json_str(mid));
        }
        out.push(']');
        if let Some(t) = &cs.text {
            out.push_str(&format!(
                ", \"report\": {}, \"keywords\": {}, \"patterns\": {}, \"contradictions\": {}",
                json_str(&t.report),
                json_str_list(&t.keywords),
                json_str_list(&t.patterns),
                json_str_list(&t.contradictions)
            ));
        }
        out.push('}');
    }
    out.push_str("], \"prune_ops\": [");
    for (i, op) in c.prune_ops.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        out.push_str("{\"node_id\": ");
        out.push_str(&json_str(&op.node_id));
        out.push_str(", \"reason\": ");
        out.push_str(&json_str(&op.reason));
        out.push('}');
    }
    out.push_str("], \"merge_ops\": [");
    for (i, op) in c.merge_ops.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        out.push_str("{\"node_id\": ");
        out.push_str(&json_str(&op.node_id));
        out.push_str(", \"target\": ");
        out.push_str(&json_str(&op.target));
        out.push_str(", \"reason\": ");
        out.push_str(&json_str(&op.reason));
        out.push('}');
    }
    out.push_str(&format!(
        "], \"applied\": {}, \"discarded\": {}}}",
        c.applied, c.discarded
    ));
    out
}

fn stats_json(stats: &BTreeMap<String, i64>) -> String {
    let mut out = String::from("{");
    // 固定序与 Python 一致：created, updated, deleted；其它键按升序追加。
    let fixed = ["created", "updated", "deleted"];
    let mut first = true;
    for key in fixed {
        if let Some(v) = stats.get(key) {
            if !first {
                out.push_str(", ");
            }
            first = false;
            out.push_str(&format!("{}: {}", json_str(key), v));
        }
    }
    for (k, v) in stats {
        if fixed.contains(&k.as_str()) {
            continue;
        }
        if !first {
            out.push_str(", ");
        }
        first = false;
        out.push_str(&format!("{}: {}", json_str(k), v));
    }
    out.push('}');
    out
}

fn json_str(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string())
}

fn json_str_list(items: &[String]) -> String {
    let items: Vec<String> = items.iter().map(|s| json_str(s)).collect();
    format!("[{}]", items.join(", "))
}

fn json_f64(v: f64) -> String {
    serde_json::to_string(&v).unwrap_or_else(|_| "0.0".to_string())
}

/// 读 LLM 摘要；没有非空 `report` → `None`。
fn parse_text(it: &Value) -> Option<CommunityText> {
    let list = |key: &str| -> Vec<String> {
        it.get(key)
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    };
    let report = it.get("report").and_then(Value::as_str)?.to_string();
    (!report.is_empty()).then(|| CommunityText {
        report,
        keywords: list("keywords"),
        patterns: list("patterns"),
        contradictions: list("contradictions"),
    })
}

/// JSON value → 候选记录（缺失字段容忍默认；非对象 → `None`）。
fn parse_record(id_hint: &str, value: &Value) -> Option<DreamCandidateRecord> {
    let obj = value.as_object()?;
    let dream_id = obj
        .get("dream_id")
        .and_then(Value::as_str)
        .unwrap_or(id_hint)
        .to_string();
    let created_at = obj.get("created_at").and_then(Value::as_f64).unwrap_or(0.0);
    let trigger_mode = obj
        .get("trigger_mode")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_string();
    let mut stats: BTreeMap<String, i64> = BTreeMap::new();
    if let Some(map) = obj.get("stats").and_then(Value::as_object) {
        for (k, v) in map {
            if let Some(n) = v.as_i64() {
                stats.insert(k.clone(), n);
            }
        }
    }
    let community_count = obj
        .get("community_count")
        .and_then(Value::as_u64)
        .unwrap_or(0) as usize;
    let prune_count = obj.get("prune_count").and_then(Value::as_u64).unwrap_or(0) as usize;
    let conflict_count = obj
        .get("conflict_count")
        .and_then(Value::as_u64)
        .unwrap_or(0) as usize;

    let community_summaries = obj
        .get("community_summaries")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .map(|it| {
                    let member_ids = it
                        .get("member_ids")
                        .and_then(Value::as_array)
                        .map(|ids| {
                            ids.iter()
                                .filter_map(|v| v.as_str().map(str::to_string))
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default();
                    let member_count = it
                        .get("member_count")
                        .and_then(Value::as_u64)
                        .map_or(member_ids.len(), |n| n as usize);
                    CommunitySummary {
                        id: it
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string(),
                        member_count,
                        member_ids,
                        text: parse_text(it),
                    }
                })
                .collect()
        })
        .unwrap_or_default();

    let prune_ops = obj
        .get("prune_ops")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .map(|it| PruneOp {
                    node_id: it
                        .get("node_id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    reason: it
                        .get("reason")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                })
                .collect()
        })
        .unwrap_or_default();

    let merge_ops = obj
        .get("merge_ops")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .map(|it| MergeOp {
                    node_id: it
                        .get("node_id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    target: it
                        .get("target")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    reason: it
                        .get("reason")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                })
                .collect()
        })
        .unwrap_or_default();

    let applied = obj.get("applied").and_then(Value::as_bool).unwrap_or(false);
    let discarded = obj
        .get("discarded")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    Some(DreamCandidateRecord {
        dream_id,
        created_at,
        trigger_mode,
        stats,
        community_count,
        prune_count,
        conflict_count,
        community_summaries,
        prune_ops,
        merge_ops,
        applied,
        discarded,
    })
}
