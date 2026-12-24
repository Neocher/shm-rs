//! Community 社区 + 每 Episode 只留最大社区（纯函数）。

use std::collections::{BTreeMap, BTreeSet};

use crate::ids::{CommunityId, EpisodeId};

/// 社区（Leiden 聚类结果）。成员用 `BTreeSet<EpisodeId>` 去重（口径对齐 Python
/// `member_set` set 语义；标注：Python 落库边按 `member_ids` list 逐条 upsert，
/// OverGraph 幂等去重）。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Community {
    pub id: CommunityId,
    pub name: String,
    pub summary: String,
    pub leiden_score: f64,
    pub created_at: f64,
    pub members: BTreeSet<EpisodeId>,
}

impl Community {
    pub fn new(
        id: CommunityId,
        name: String,
        summary: String,
        leiden_score: f64,
        created_at: f64,
        members: BTreeSet<EpisodeId>,
    ) -> Self {
        Self {
            id,
            name,
            summary,
            leiden_score,
            created_at,
            members,
        }
    }
}

/// 每 Episode 只保留最大社区的成员资格（`_persist_communities_prune_edges` 阶段 3
/// 同源湮灭，按 member_count 倒序）：社区按成员数倒序处理（并列按 id 定序），先到
/// 社区认领的 episode 不再归属后到社区。纯函数，返回裁剪后的 map（键保留）。
pub fn retain_largest_community_per_episode(
    member_sets: &BTreeMap<CommunityId, BTreeSet<EpisodeId>>,
) -> BTreeMap<CommunityId, BTreeSet<EpisodeId>> {
    let mut communities: Vec<&CommunityId> = member_sets.keys().collect();
    communities.sort_by(|a, b| {
        let ca = member_sets[*a].len();
        let cb = member_sets[*b].len();
        cb.cmp(&ca).then_with(|| a.cmp(b))
    });

    let mut claimed: BTreeSet<EpisodeId> = BTreeSet::new();
    let mut out: BTreeMap<CommunityId, BTreeSet<EpisodeId>> = BTreeMap::new();
    for cid in communities {
        let kept: BTreeSet<EpisodeId> = member_sets[cid]
            .iter()
            .filter(|e| !claimed.contains(*e))
            .cloned()
            .collect();
        claimed.extend(kept.iter().cloned());
        out.insert(cid.clone(), kept);
    }
    out
}
