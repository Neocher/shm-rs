//! Hyperedge 超边 + 成员 ≥2 校验。

use std::collections::BTreeMap;

use crate::error::ModelError;
use crate::ids::{sha1_hex16, EpisodeId, HyperedgeId};

/// 超边类型：`episode | semantic | temporal`（封闭，未知 `#[serde(other)]` 兜底）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum HyperedgeType {
    #[serde(rename = "episode")]
    Episode,
    #[serde(rename = "semantic")]
    Semantic,
    #[serde(rename = "temporal")]
    Temporal,
    #[serde(other)]
    Other,
}

impl HyperedgeType {
    pub fn as_str(&self) -> &'static str {
        match self {
            HyperedgeType::Episode => "episode",
            HyperedgeType::Semantic => "semantic",
            HyperedgeType::Temporal => "temporal",
            HyperedgeType::Other => "other",
        }
    }
}

/// 超边（Layer4）。成员至少 2 个（`ensure_member_ids_valid` 对照）。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Hyperedge {
    pub id: HyperedgeId,
    pub ty: HyperedgeType,
    pub member_ids: Vec<EpisodeId>,
    pub created_at: f64,
    pub metadata: BTreeMap<String, String>,
    pub agent_scope: String,
    pub source_agent_id: String,
    pub source_timestamp: f64,
    pub supersession_of: Option<HyperedgeId>,
}

impl Hyperedge {
    /// 构造超边：`member_ids.len() < 2` → `Err(HyperedgeTooFewMembers)`，无静默截断。
    /// id 由成员+类型+created_at 确定性派生（零时钟/零 IO，可重放）。
    pub fn new(
        member_ids: Vec<EpisodeId>,
        ty: HyperedgeType,
        created_at: f64,
    ) -> Result<Self, ModelError> {
        if member_ids.len() < 2 {
            return Err(ModelError::HyperedgeTooFewMembers(member_ids.len()));
        }
        let id = Self::derive_id(&member_ids, ty, created_at);
        Ok(Self {
            id,
            ty,
            member_ids,
            created_at,
            metadata: BTreeMap::new(),
            agent_scope: "global".to_string(),
            source_agent_id: "system".to_string(),
            source_timestamp: 0.0,
            supersession_of: None,
        })
    }

    fn derive_id(member_ids: &[EpisodeId], ty: HyperedgeType, created_at: f64) -> HyperedgeId {
        let mut keys: Vec<&str> = member_ids.iter().map(|m| m.0.as_str()).collect();
        keys.sort_unstable();
        let raw = format!("{}|{}|{}", keys.join(","), ty.as_str(), created_at);
        HyperedgeId(format!("hedge_{}", sha1_hex16(raw.as_bytes())))
    }
}
