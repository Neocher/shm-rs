//! AtomicFact 原子事实 + 双时态取代（纯函数，不落库）。
//!
//! 字段私有 + 只读 getter；构造走 `AtomicFact::new`（三元组非空 + `fact_<sha1>` 去重）。
//! 反序列化走 `#[serde(try_from = "AtomicFactRaw")]`，TryFrom 调 `AtomicFact::new` 重校验，
//! id 与派生值不一致 → `Err`（关闭 `derive(Deserialize)` 绕过构造器的洞）。

use crate::error::ModelError;
use crate::ids::FactId;

/// 原子事实（Layer3 事实级中间层）。`supersedes/superseded_at/superseded_by` 为双时态
/// 取代字段；字段私有，构造/反序列化均经 `AtomicFact::new` 校验。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "AtomicFactRaw")]
pub struct AtomicFact {
    id: FactId,
    subject: String,
    predicate: String,
    object: String,
    valid_time: String,
    source_episode: String,
    confidence: f64,
    archived: bool,
    created_at: f64,
    supersedes: Option<FactId>,
    superseded_at: Option<f64>,
    superseded_by: Option<FactId>,
}

impl AtomicFact {
    /// 构造事实：subj/pred/obj 任一空 → `Err`；`id = fact_<sha1(...)>`。
    #[allow(clippy::too_many_arguments)]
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

    pub fn id(&self) -> &FactId {
        &self.id
    }
    pub fn subject(&self) -> &str {
        &self.subject
    }
    pub fn predicate(&self) -> &str {
        &self.predicate
    }
    pub fn object(&self) -> &str {
        &self.object
    }
    pub fn valid_time(&self) -> &str {
        &self.valid_time
    }
    pub fn source_episode(&self) -> &str {
        &self.source_episode
    }
    pub fn confidence(&self) -> f64 {
        self.confidence
    }
    pub fn archived(&self) -> bool {
        self.archived
    }
    pub fn created_at(&self) -> f64 {
        self.created_at
    }
    pub fn supersedes(&self) -> Option<&FactId> {
        self.supersedes.as_ref()
    }
    pub fn superseded_at(&self) -> Option<f64> {
        self.superseded_at
    }
    pub fn superseded_by(&self) -> Option<&FactId> {
        self.superseded_by.as_ref()
    }
}

/// 反序列化中间体：全 pub，字段名对齐 `AtomicFact` 的序列化输出。
#[derive(serde::Deserialize)]
struct AtomicFactRaw {
    id: FactId,
    subject: String,
    predicate: String,
    object: String,
    valid_time: String,
    #[serde(default)]
    source_episode: String,
    #[serde(default)]
    confidence: f64,
    #[serde(default)]
    archived: bool,
    created_at: f64,
    #[serde(default)]
    supersedes: Option<FactId>,
    #[serde(default)]
    superseded_at: Option<f64>,
    #[serde(default)]
    superseded_by: Option<FactId>,
}

impl TryFrom<AtomicFactRaw> for AtomicFact {
    type Error = ModelError;

    fn try_from(raw: AtomicFactRaw) -> Result<Self, ModelError> {
        let mut f = AtomicFact::new(
            &raw.subject,
            &raw.predicate,
            &raw.object,
            &raw.valid_time,
            &raw.source_episode,
            raw.confidence,
            raw.created_at,
        )?;
        // 构造要素与 id 不一致 → Err（禁止静默修正）。
        if f.id != raw.id {
            return Err(ModelError::IdMismatch("fact.id"));
        }
        f.archived = raw.archived;
        f.supersedes = raw.supersedes;
        f.superseded_at = raw.superseded_at;
        f.superseded_by = raw.superseded_by;
        Ok(f)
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
