//! Episode 情节节点 + 来源/事实轨道/衰减形状枚举。

use crate::ids::EpisodeId;

/// 来源类型信任梯度（SDD §2.3；05 细化）。未知值 `#[serde(other)]` 兜底。
///
/// 对齐 Python `api/models.py::SourceType`（direct / tool / inferred）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SourceType {
    #[serde(rename = "direct")]
    Direct,
    #[serde(rename = "tool")]
    Tool,
    #[serde(rename = "inferred")]
    Inferred,
    #[serde(rename = "user")]
    User,
    #[serde(other)]
    Other,
}

impl SourceType {
    /// 规范串（落库 props / JSON 序列化用；与 serde rename 一致）。
    pub fn as_str(&self) -> &'static str {
        match self {
            SourceType::Direct => "direct",
            SourceType::Tool => "tool",
            SourceType::Inferred => "inferred",
            SourceType::User => "user",
            SourceType::Other => "other",
        }
    }
}

/// 来源类型防洗白（Python 真值 `api/models.py:45-55::resolve_source_type`）。
///
/// 规则：只有 `source == "user"` 才能落 `direct`；非 user 来源若声明 `direct` 则强制
/// 降级 `inferred`；`tool` / `inferred` / `user` 等其余声明原样放行。
pub fn resolve_source_type(declared: SourceType, source: &str) -> SourceType {
    if declared == SourceType::Direct && source != "user" {
        SourceType::Inferred
    } else {
        declared
    }
}

/// fact_track 分类（`core` 稳定事实 / `active` 事件性随 τ 衰减；默认 `active`）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum FactTrack {
    #[serde(rename = "core")]
    Core,
    #[serde(rename = "active")]
    #[default]
    Active,
    #[serde(other)]
    Other,
}

/// τ 衰减形状（SDD §2.3；默认 `exp`）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TauShape {
    #[serde(rename = "exp")]
    #[default]
    Exp,
    #[serde(rename = "pow")]
    Pow,
    #[serde(rename = "frac")]
    Frac,
    #[serde(other)]
    Other,
}

/// 情节节点（Layer2）。字段对齐 Python `create_episode`（默认 `archived=false`、
/// `source_type="direct"`、`fact_track="active"`、`version=1`）。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Episode {
    pub id: EpisodeId,
    pub content: String,
    pub source_type: SourceType,
    pub fact_track: FactTrack,
    pub archived: bool,
    pub version: u32,
    pub tau_initial: f64,
    pub tau_decay_seconds: f64,
    pub tau_shape: TauShape,
    pub force_promote: bool,
    pub protected: bool,
    pub namespace: String,
    pub visibility: String,
    pub created_at: f64,
}

impl Episode {
    /// 构造情节节点（无内部不变量，直接落字段；时间戳由调用方传入）。
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: EpisodeId,
        content: String,
        source_type: SourceType,
        fact_track: FactTrack,
        archived: bool,
        version: u32,
        tau_initial: f64,
        tau_decay_seconds: f64,
        tau_shape: TauShape,
        force_promote: bool,
        protected: bool,
        namespace: String,
        visibility: String,
        created_at: f64,
    ) -> Self {
        Self {
            id,
            content,
            source_type,
            fact_track,
            archived,
            version,
            tau_initial,
            tau_decay_seconds,
            tau_shape,
            force_promote,
            protected,
            namespace,
            visibility,
            created_at,
        }
    }
}
