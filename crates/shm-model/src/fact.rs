//! AtomicFact 原子事实 + 双时态取代（纯函数，不落库）。

use crate::error::ModelError;
use crate::ids::FactId;

/// 原子事实（Layer3 事实级中间层）。`supersedes/superseded_at/superseded_by` 为双时态
/// 取代字段；构造走 `AtomicFact::new`（三元组非空 + `fact_<sha1>` 去重）。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct AtomicFact {
    pub id: FactId,
    pub subject: String,
    pub predicate: String,
    pub object: String,
    pub valid_time: String,
    pub source_episode: String,
    pub confidence: f64,
    pub archived: bool,
    pub created_at: f64,
    pub supersedes: Option<FactId>,
    pub superseded_at: Option<f64>,
    pub superseded_by: Option<FactId>,
}

impl AtomicFact {
    /// 构造事实：subj/pred/obj 任一空 → `Err`；`id = fact_<sha1(...)>`。
    pub fn new(
        subject: &str,
        predicate: &str,
        object: &str,
        valid_time: &str,
        source_episode: &str,
        confidence: f64,
        created_at: f64,
    ) -> Result<Self, ModelError> {
        let s = subject.trim().to_string();
        let p = predicate.trim().to_string();
        let o = object.trim().to_string();
        let vt = valid_time.trim().to_string();
        let id = FactId::for_spov(&s, &p, &o, &vt)?;
        Ok(Self {
            id,
            subject: s,
            predicate: p,
            object: o,
            valid_time: vt,
            source_episode: source_episode.to_string(),
            confidence,
            archived: false,
            created_at,
            supersedes: None,
            superseded_at: None,
            superseded_by: None,
        })
    }
}

/// 双时态取代结果：纯函数不落库，由上层 store 消费 outcome 写库。
#[derive(Debug, Clone, PartialEq)]
pub struct SupersessionOutcome {
    /// `(旧 fact id, superseded_at)`——全部需打 `superseded_at` + `superseded_by=new.id`。
    pub to_mark_superseded: Vec<(FactId, f64)>,
    /// 新 fact 的 `supersedes`：被取代旧值中 `created_at` 最大者的 id。
    pub new_supersedes: Option<FactId>,
}

/// 双时态取代判定（对齐 `create_atomic_fact` L927-949）：
/// 同 (subject, predicate) 且 `superseded_at IS NULL` 的旧 fact 中，object 不同者全部
/// 作废（`superseded_at=now`），新 fact `supersedes=created_at 最大旧 id`；object 相同
/// → 幂等，空 outcome。
pub fn apply_supersession(
    active: &[AtomicFact],
    new: &AtomicFact,
    now: f64,
) -> SupersessionOutcome {
    use std::cmp::Ordering;
    let superseded: Vec<&AtomicFact> = active
        .iter()
        .filter(|f| {
            f.superseded_at.is_none()
                && f.subject == new.subject
                && f.predicate == new.predicate
                && f.object != new.object
        })
        .collect();

    if superseded.is_empty() {
        return SupersessionOutcome {
            to_mark_superseded: Vec::new(),
            new_supersedes: None,
        };
    }

    let newest = superseded
        .iter()
        .max_by(|a, b| {
            a.created_at
                .partial_cmp(&b.created_at)
                .unwrap_or(Ordering::Equal)
        })
        .expect("superseded 非空必有最大");

    SupersessionOutcome {
        to_mark_superseded: superseded.iter().map(|f| (f.id.clone(), now)).collect(),
        new_supersedes: Some(newest.id.clone()),
    }
}
