//! Entity 实体 + 确定性去重 ID（`ent_<sha1>`）。
//!
//! 字段私有 + 只读 getter；构造必须走 `Entity::new`（校验非空并去重）。反序列化走
//! `#[serde(try_from = "EntityRaw")]`：Raw 全 pub，`TryFrom` 里调 `Entity::new` 重校验，
//! id 与 norm_name 同派生值不一致返回 `Err`（关闭 `derive(Deserialize)` 绕过洞）。

use crate::error::ModelError;
use crate::ids::EntityId;

/// 实体节点。字段私有，构造/反序列化均经 `Entity::new` 校验。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "EntityRaw")]
pub struct Entity {
    id: EntityId,
    name: String,
    norm_name: String,
    entity_type: String,
    archived: bool,
    created_at: f64,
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

    pub fn id(&self) -> &EntityId {
        &self.id
    }
    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn norm_name(&self) -> &str {
        &self.norm_name
    }
    pub fn entity_type(&self) -> &str {
        &self.entity_type
    }
    pub fn archived(&self) -> bool {
        self.archived
    }
    pub fn created_at(&self) -> f64 {
        self.created_at
    }
}

/// 反序列化中间体：全 pub，字段名对齐 `Entity` 的序列化输出。
#[derive(serde::Deserialize)]
struct EntityRaw {
    id: EntityId,
    name: String,
    norm_name: String,
    entity_type: String,
    #[serde(default)]
    archived: bool,
    created_at: f64,
}

impl TryFrom<EntityRaw> for Entity {
    type Error = ModelError;

    fn try_from(raw: EntityRaw) -> Result<Self, ModelError> {
        let mut e = Entity::new(&raw.name, &raw.entity_type, raw.created_at)?;
        // 构造要素与 id / norm_name 不一致 → Err（禁止静默修正）。
        if e.id != raw.id {
            return Err(ModelError::IdMismatch("entity.id"));
        }
        if e.norm_name != raw.norm_name {
            return Err(ModelError::IdMismatch("entity.norm_name"));
        }
        e.archived = raw.archived;
        Ok(e)
    }
}
