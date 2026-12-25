//! Conflict 冲突节点（`_upsert_conflict_node` 对照）。

use crate::ids::{ConflictId, EpisodeId};

/// 冲突节点：`episode_a` 为新 episode、`episode_b` 为冲突目标（Python 传参
/// `a=episode_id, b=conflict_id`，字段名沿用原样不改语义）。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Conflict {
    pub id: ConflictId,
    pub episode_a: EpisodeId,
    pub episode_b: String,
    pub rule_id: String,
    pub detected_at: f64,
    pub resolved: bool,
}

impl Conflict {
    pub fn new(
        id: ConflictId,
        episode_a: EpisodeId,
        episode_b: String,
        rule_id: String,
        detected_at: f64,
        resolved: bool,
    ) -> Self {
        Self {
            id,
            episode_a,
            episode_b,
            rule_id,
            detected_at,
            resolved,
        }
    }
}
