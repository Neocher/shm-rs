//! PropertyVersion 属性版本 + 8 版链（纯函数裁剪）。

use crate::ids::{EntityId, PropertyVersionId};

/// 每 (entity_id, attr_name) 属性版本上限（对齐 `PROPERTY_MAX_VERSIONS = 8`）。
pub const PROPERTY_MAX_VERSIONS: usize = 8;

/// 属性版本（事实/属性按 valid_from 版本化）。`expired_at` 由 `VersionChain`/取代逻辑
/// 填写，构造时默认 `None`。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct PropertyVersion {
    pub id: PropertyVersionId,
    pub entity_id: EntityId,
    pub attr_name: String,
    pub value: String,
    pub valid_from: f64,
    pub expired_at: Option<f64>,
    pub formula: Option<String>,
    pub filter: Option<String>,
    pub owner: Option<String>,
}

impl PropertyVersion {
    pub fn new(
        id: PropertyVersionId,
        entity_id: EntityId,
        attr_name: String,
        value: String,
        valid_from: f64,
    ) -> Self {
        Self {
            id,
            entity_id,
            attr_name,
            value,
            valid_from,
            expired_at: None,
            formula: None,
            filter: None,
            owner: None,
        }
    }
}

/// 某 (entity, attr) 的版本链：`push` 追加并按 `valid_from` 升序保序，超过 8 版裁剪
/// 最旧（无副作用，返回新链）。
#[derive(Debug, Clone, PartialEq)]
pub struct VersionChain {
    versions: Vec<PropertyVersion>,
}

impl VersionChain {
    /// 空链。
    pub fn empty() -> Self {
        Self {
            versions: Vec::new(),
        }
    }

    /// 由既有版本构造（按 valid_from 升序排序）。
    pub fn from_versions(mut versions: Vec<PropertyVersion>) -> Self {
        versions.sort_by(|a, b| a.valid_from.total_cmp(&b.valid_from));
        Self { versions }
    }

    /// 追加一个版本，超过 8 版裁剪最旧（保留最新 8 版）。纯函数，返回新链。
    pub fn push(&self, pv: PropertyVersion) -> VersionChain {
        let mut versions = self.versions.clone();
        versions.push(pv);
        versions.sort_by(|a, b| a.valid_from.total_cmp(&b.valid_from));
        while versions.len() > PROPERTY_MAX_VERSIONS {
            versions.remove(0);
        }
        VersionChain { versions }
    }

    /// 链长度。
    pub fn len(&self) -> usize {
        self.versions.len()
    }

    /// 是否为空。
    pub fn is_empty(&self) -> bool {
        self.versions.is_empty()
    }

    /// 版本切片（按 valid_from 升序）。
    pub fn versions(&self) -> &[PropertyVersion] {
        &self.versions
    }
}

impl Default for VersionChain {
    fn default() -> Self {
        Self::empty()
    }
}
