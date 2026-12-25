//! Hyperedge 超边 + 成员 ≥2 校验。
//!
//! 字段私有 + 只读 getter；构造必须走 `Hyperedge::new`（成员 ≥2 校验）。反序列化走
//! `#[serde(try_from = "HyperedgeRaw")]`，TryFrom 校验成员 ≥2，id 为调用方提供
//! （Python 用 uuid4，非 sha1 派生，反序列化不重算 id）。

use std::collections::BTreeMap;

use crate::error::ModelError;
use crate::ids::{EpisodeId, HyperedgeId, sha1_hex16};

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

/// 超边（Layer4）。成员至少 2 个（`ensure_member_ids_valid` 对照）；字段私有。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "HyperedgeRaw")]
pub struct Hyperedge {
    id: HyperedgeId,
    ty: HyperedgeType,
    member_ids: Vec<EpisodeId>,
    created_at: f64,
    metadata: BTreeMap<String, String>,
    agent_scope: String,
    source_agent_id: String,
    source_timestamp: f64,
    supersession_of: Option<HyperedgeId>,
}

impl Hyperedge {
    /// 构造超边：`member_ids.len() < 2` → `Err(HyperedgeTooFewMembers)`，无静默截断。
    /// id 由成员+类型+created_at 确定性派生（零时钟/零 IO，可重放；design 未定义
    /// 具体算法，本实现用 `hedge_<sha1(排序成员|type|created_at)>` 保证纯函数可重放）。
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

    pub fn id(&self) -> &HyperedgeId {
        &self.id
    }
    pub fn ty(&self) -> HyperedgeType {
        self.ty
    }
    pub fn member_ids(&self) -> &[EpisodeId] {
        &self.member_ids
    }
    pub fn created_at(&self) -> f64 {
        self.created_at
    }
    pub fn metadata(&self) -> &BTreeMap<String, String> {
        &self.metadata
    }
    pub fn agent_scope(&self) -> &str {
        &self.agent_scope
    }
    pub fn source_agent_id(&self) -> &str {
        &self.source_agent_id
    }
    pub fn source_timestamp(&self) -> f64 {
        self.source_timestamp
    }
    pub fn supersession_of(&self) -> Option<&HyperedgeId> {
        self.supersession_of.as_ref()
    }
}

/// 反序列化中间体：全 pub，字段名对齐 `Hyperedge` 的序列化输出。
#[derive(serde::Deserialize)]
struct HyperedgeRaw {
    id: HyperedgeId,
    ty: HyperedgeType,
    member_ids: Vec<EpisodeId>,
    created_at: f64,
    #[serde(default)]
    metadata: BTreeMap<String, String>,
    #[serde(default)]
    agent_scope: String,
    #[serde(default)]
    source_agent_id: String,
    #[serde(default)]
    source_timestamp: f64,
    #[serde(default)]
    supersession_of: Option<HyperedgeId>,
}

impl TryFrom<HyperedgeRaw> for Hyperedge {
    type Error = ModelError;

    fn try_from(raw: HyperedgeRaw) -> Result<Self, ModelError> {
        if raw.member_ids.len() < 2 {
            return Err(ModelError::HyperedgeTooFewMembers(raw.member_ids.len()));
        }
        Ok(Hyperedge {
            id: raw.id,
            ty: raw.ty,
            member_ids: raw.member_ids,
            created_at: raw.created_at,
            metadata: raw.metadata,
            agent_scope: raw.agent_scope,
            source_agent_id: raw.source_agent_id,
            source_timestamp: raw.source_timestamp,
            supersession_of: raw.supersession_of,
        })
    }
}
