//! SHM-RS M1 核心类型与不变量（TASK-20261224-04）。
//!
//! 纯类型 + 确定性不变量函数，零 IO、零系统时钟（时间戳均为调用方传入的 `f64`）。
//! 不变量（超边成员 ≥2、实体去重 `ent_<sha1>`、fact 去重 `fact_<sha1>`、双时态取代、
//! PropertyVer 8 版链、每 Episode 只留最大社区）禁止静默修正：非法输入显式
//! `Err(ModelError)`。
//!
//! 本任务零 Verus 证明目标（SDD §2.2 的四个确定性不变量留待 05-08 接线时再证）。

#[cfg(verus_only)]
mod verus_specs;

pub mod classify;
pub mod community;
pub mod conflict;
pub mod entity;
pub mod episode;
pub mod error;
pub mod fact;
pub mod hyperedge;
pub mod ids;
pub mod instance_key;
pub mod modality;
pub mod property_version;
pub mod slot_facts;
pub mod state_projection;

pub use classify::classify;
pub use community::{Community, retain_largest_community_per_episode};
pub use conflict::Conflict;
pub use entity::Entity;
pub use episode::{Episode, FactTrack, SourceType, TauShape, resolve_source_type};
pub use error::ModelError;
pub use fact::{AtomicFact, SupersessionOutcome, apply_supersession};
pub use hyperedge::{Hyperedge, HyperedgeType};
pub use ids::{
    CommunityId, ConflictId, EntityId, EpisodeId, FactId, HyperedgeId, PropertyVersionId,
};
pub use instance_key::{InstanceKey, IsoWeek, instance_key, iso_week_of, normalize_alias};
pub use modality::Modality;
pub use property_version::{PROPERTY_MAX_VERSIONS, PropertyVersion, VersionChain};
pub use slot_facts::{MemberRow, SlotFact, SlotIndex, normalize_value, parse_session_datetime};
pub use state_projection::{ProjectionRow, ProjectionState, Value, resolve_vec, timeline_vec};
