//! R6 — 梦境候选（`/dream/candidates*`）的数据模型 + 存储 trait + 内存实现。
//!
//! 候选由显式 `POST /memories/dream/trigger` / `POST /dream/reset` 的 8 步管线成功
//! 收口写出（见 [`crate::dream_run::finalize_dream_run`]）；后台 idle/accum 不产候选（D4）。
//! 无 DB：内存 `Mutex<BTreeMap<dream_id, record>>`（D9，持久化留 R7/R8）。
//!
//! 漂移（见 design §3）：D1 store 常驻（恒 200，不建模 store None）；D2 503 分支恒不可达；
//! D5 `community_summaries` 只在有 LLM 摘要时才带 `report/keywords/patterns/contradictions`；D7
//! `stats.updated` 恒 0；D8 `list` 按 `dream_id` 字典序倒序（对齐 Python 文件名倒序）。

use std::collections::BTreeMap;
use std::sync::Mutex;

use crate::response::json_escape;

/// 候选详情里的社区。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommunitySummary {
    pub id: String,
    pub member_count: usize,
    pub member_ids: Vec<String>,
    /// LLM 摘要；没有生成（未启用 / 失败 / 无可外送内容）→ `None`，不用模板冒充。
    pub text: Option<CommunityText>,
}

/// 社区的 LLM 摘要（字段名对齐 Python 候选文件：`report` 等四键）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommunityText {
    pub report: String,
    pub keywords: Vec<String>,
    pub patterns: Vec<String>,
    pub contradictions: Vec<String>,
}

/// 候选里的 PRUNE 操作（来自 `AuditOp(op_type=Delete)`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PruneOp {
    pub node_id: String,
    pub reason: String,
}

/// 候选里的 MERGE 操作（`target` = `AuditOp.new_value`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeOp {
    pub node_id: String,
    pub target: String,
    pub reason: String,
}

/// 一条梦境候选（内存记录，对齐 `api/models.py` `DreamCandidateDetail`）。
#[derive(Debug, Clone, PartialEq)]
pub struct DreamCandidateRecord {
    pub dream_id: String,
    pub created_at: f64,
    pub trigger_mode: String,
    pub stats: BTreeMap<String, i64>,
    pub community_count: usize,
    pub prune_count: usize,
    pub conflict_count: usize,
    pub community_summaries: Vec<CommunitySummary>,
    pub prune_ops: Vec<PruneOp>,
    pub merge_ops: Vec<MergeOp>,
    pub applied: bool,
    pub discarded: bool,
}

/// 候选列表项（7 字段，对齐 `DreamCandidateSummary`）。
#[derive(Debug, Clone, PartialEq)]
pub struct DreamCandidateSummary {
    pub dream_id: String,
    pub created_at: f64,
    pub trigger_mode: String,
    pub community_count: usize,
    pub prune_count: usize,
    pub conflict_count: usize,
    pub stats: BTreeMap<String, i64>,
}

/// 梦境候选存储（内存实现常驻；trait 供测试/后续持久化实现复用）。
pub trait DreamCandidateStore: Send + Sync {
    /// 写入（按 `dream_id` 覆盖）。
    fn save(&self, c: DreamCandidateRecord);
    /// 待审查候选（`!applied && !discarded`），`dream_id` 字典序倒序，截 `limit`。
    fn list(&self, limit: usize) -> Vec<DreamCandidateSummary>;
    /// 取单条（含已 applied / 已 discarded）。
    fn get(&self, id: &str) -> Option<DreamCandidateRecord>;
    /// 标注 applied：存在且未 applied 且未 discarded → `true`；其余 → `false`（P6/D3）。
    fn apply(&self, id: &str) -> bool;
    /// 标注 discarded：存在 → 置 `discarded=true` 返回 `true`（幂等，D10）；缺失 → `false`。
    fn discard(&self, id: &str) -> bool;
}

/// 内存候选存储（`Default` 空）。
#[derive(Debug, Default)]
pub struct InMemoryDreamCandidateStore {
    inner: Mutex<BTreeMap<String, DreamCandidateRecord>>,
}

impl InMemoryDreamCandidateStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, DreamCandidateRecord>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl DreamCandidateStore for InMemoryDreamCandidateStore {
    fn save(&self, c: DreamCandidateRecord) {
        self.lock().insert(c.dream_id.clone(), c);
    }

    fn list(&self, limit: usize) -> Vec<DreamCandidateSummary> {
        let m = self.lock();
        m.values()
            .filter(|c| !c.applied && !c.discarded)
            .rev()
            .take(limit)
            .map(|c| DreamCandidateSummary {
                dream_id: c.dream_id.clone(),
                created_at: c.created_at,
                trigger_mode: c.trigger_mode.clone(),
                community_count: c.community_count,
                prune_count: c.prune_count,
                conflict_count: c.conflict_count,
                stats: c.stats.clone(),
            })
            .collect()
    }

    fn get(&self, id: &str) -> Option<DreamCandidateRecord> {
        self.lock().get(id).cloned()
    }

    fn apply(&self, id: &str) -> bool {
        let mut m = self.lock();
        match m.get_mut(id) {
            Some(c) if !c.applied && !c.discarded => {
                c.applied = true;
                true
            }
            _ => false,
        }
    }

    fn discard(&self, id: &str) -> bool {
        let mut m = self.lock();
        match m.get_mut(id) {
            Some(c) => {
                c.discarded = true;
                true
            }
            None => false,
        }
    }
}

/// `stats` JSON：键序 `created, updated, deleted`（缺省 0）。
fn stats_json(stats: &BTreeMap<String, i64>) -> String {
    let created = stats.get("created").copied().unwrap_or(0);
    let updated = stats.get("updated").copied().unwrap_or(0);
    let deleted = stats.get("deleted").copied().unwrap_or(0);
    format!("{{\"created\":{created},\"updated\":{updated},\"deleted\":{deleted}}}")
}

/// 一条候选列表项 → JSON（字段对齐 `DreamCandidateSummary` 7 字段）。
pub fn summary_json(s: &DreamCandidateSummary) -> String {
    format!(
        "{{\"dream_id\":\"{}\",\"created_at\":{},\"trigger_mode\":\"{}\",\
         \"community_count\":{},\"prune_count\":{},\"conflict_count\":{},\"stats\":{}}}",
        json_escape(&s.dream_id),
        s.created_at,
        json_escape(&s.trigger_mode),
        s.community_count,
        s.prune_count,
        s.conflict_count,
        stats_json(&s.stats)
    )
}

/// 一条候选详情 → JSON（字段序对齐 `DreamCandidateDetail` 12 字段）。
pub fn detail_json(c: &DreamCandidateRecord) -> String {
    let mut out = String::from("{\"dream_id\":\"");
    out.push_str(&json_escape(&c.dream_id));
    out.push_str("\",\"created_at\":");
    out.push_str(&format!("{}", c.created_at));
    out.push_str(",\"trigger_mode\":\"");
    out.push_str(&json_escape(&c.trigger_mode));
    out.push_str("\",\"stats\":");
    out.push_str(&stats_json(&c.stats));
    out.push_str(&format!(
        ",\"community_count\":{},\"prune_count\":{},\"conflict_count\":{}",
        c.community_count, c.prune_count, c.conflict_count
    ));

    out.push_str(",\"community_summaries\":[");
    for (i, cs) in c.community_summaries.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            "{{\"id\":\"{}\",\"member_count\":{},\"member_ids\":[",
            json_escape(&cs.id),
            cs.member_count
        ));
        for (j, mid) in cs.member_ids.iter().enumerate() {
            if j > 0 {
                out.push(',');
            }
            out.push('"');
            out.push_str(&json_escape(mid));
            out.push('"');
        }
        out.push(']');
        if let Some(t) = &cs.text {
            out.push_str(&format!(
                ",\"report\":{},\"keywords\":{},\"patterns\":{},\"contradictions\":{}",
                serde_json::json!(t.report),
                serde_json::json!(t.keywords),
                serde_json::json!(t.patterns),
                serde_json::json!(t.contradictions)
            ));
        }
        out.push('}');
    }

    out.push_str("],\"prune_ops\":[");
    for (i, op) in c.prune_ops.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            "{{\"node_id\":\"{}\",\"reason\":\"{}\"}}",
            json_escape(&op.node_id),
            json_escape(&op.reason)
        ));
    }

    out.push_str("],\"merge_ops\":[");
    for (i, op) in c.merge_ops.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!(
            "{{\"node_id\":\"{}\",\"target\":\"{}\",\"reason\":\"{}\"}}",
            json_escape(&op.node_id),
            json_escape(&op.target),
            json_escape(&op.reason)
        ));
    }

    out.push_str(&format!(
        "],\"applied\":{},\"discarded\":{}}}",
        c.applied, c.discarded
    ));
    out
}
