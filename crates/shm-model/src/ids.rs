//! Id 新类型（强类型防串用）+ sha1 确定性构造（`ent_`/`fact_`）。

use crate::error::ModelError;

/// SHA-1 的 16 位十六进制前缀（对齐 Python `hashlib.sha1(...).hexdigest()[:16]`）。
pub(crate) fn sha1_hex16(data: &[u8]) -> String {
    use sha1::{Digest, Sha1};
    let digest = Sha1::digest(data);
    let mut hex = String::with_capacity(40);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(hex, "{byte:02x}");
    }
    hex.truncate(16);
    hex
}

/// 实体 ID：`ent_<sha1(norm)[:16]>`（同名复用，确定性）。
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct EntityId(pub String);

/// 事实 ID：`fact_<sha1(subject|predicate|object|valid_time)[:16]>`。
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct FactId(pub String);

/// 情节节点 ID（Python `uuid4`，无前缀；本任务调用方传入）。
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct EpisodeId(pub String);

/// 超边 ID。
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct HyperedgeId(pub String);

/// 社区 ID（Python `uuid4`）。
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct CommunityId(pub String);

/// 属性版本 ID（Python `uuid4`）。
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct PropertyVersionId(pub String);

/// 冲突节点 ID。
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(transparent)]
pub struct ConflictId(pub String);

impl EntityId {
    /// `ent_<sha1(norm)[:16]>`，`norm = name.trim().to_lowercase()`；空名 → `Err`。
    pub fn for_name(name: &str) -> Result<Self, ModelError> {
        let norm = name.trim().to_lowercase();
        if norm.is_empty() {
            return Err(ModelError::EmptyEntityName);
        }
        Ok(Self(format!("ent_{}", sha1_hex16(norm.as_bytes()))))
    }
}

impl FactId {
    /// `fact_<sha1(raw)[:16]>`，`raw = "|".join([s,p,o,vt].lower())`；三元组任一空 → `Err`。
    pub fn for_spov(
        subject: &str,
        predicate: &str,
        object: &str,
        valid_time: &str,
    ) -> Result<Self, ModelError> {
        let s = subject.trim();
        let p = predicate.trim();
        let o = object.trim();
        let vt = valid_time.trim();
        if s.is_empty() {
            return Err(ModelError::EmptyFactComponent("subject"));
        }
        if p.is_empty() {
            return Err(ModelError::EmptyFactComponent("predicate"));
        }
        if o.is_empty() {
            return Err(ModelError::EmptyFactComponent("object"));
        }
        let raw = format!(
            "{}|{}|{}|{}",
            s.to_lowercase(),
            p.to_lowercase(),
            o.to_lowercase(),
            vt.to_lowercase()
        );
        Ok(Self(format!("fact_{}", sha1_hex16(raw.as_bytes()))))
    }
}
