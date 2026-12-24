//! Entity 实体 + 确定性去重 ID（`ent_<sha1>`）。

use crate::error::ModelError;
use crate::ids::EntityId;

/// 实体节点。构造必须走 `Entity::new`（经 `EntityId::for_name` 校验非空 + 去重）。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Entity {
    pub id: EntityId,
    pub name: String,
    pub norm_name: String,
    pub entity_type: String,
    pub archived: bool,
    pub created_at: f64,
}

impl Entity {
    /// 构造实体：`name` 非空（`Err(EmptyEntityName)`），`id = ent_<sha1(norm)>`。
    pub fn new(name: &str, entity_type: &str, created_at: f64) -> Result<Self, ModelError> {
        let name_trimmed = name.trim().to_string();
        let norm = name_trimmed.to_lowercase();
        if norm.is_empty() {
            return Err(ModelError::EmptyEntityName);
        }
        let id = EntityId::for_name(&name_trimmed)?;
        Ok(Self {
            id,
            name: name_trimmed,
            norm_name: norm,
            entity_type: entity_type.to_string(),
            archived: false,
            created_at,
        })
    }
}
