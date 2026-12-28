//! 本体 v2 注册表（进程内，对齐 Python `core/ontology_v2.py` `OntologyService`）。
//!
//! 纯内存：`Mutex<BTreeMap<..>>`，不落图库、不持久化（Python 同为进程内存态）。
//! 启动注入基线：11 实体类型（`_BaseNode` + 10 常见类型）+ 7 边类型；
//! `register/list/get/delete` 的保留名 / 父类型 / baseline / 继承校验与 Python 逐条一致。

use std::collections::BTreeMap;
use std::sync::Mutex;

use serde_json::Value;

/// GraphLite 字段名保留集（`OntologyService.RESERVED_NAMES`）。
pub const RESERVED_ATTRIBUTE_NAMES: &[&str] = &[
    "id",
    "content",
    "embedding",
    "created_at",
    "tau_initial",
    "tau_value",
    "trust_score",
    "ontology_type",
    "source",
];

/// 属性类型枚举（`AttrType`）；未知值归一为 `"string"`（对齐 `AttrType(...) else STRING`）。
pub const ATTR_TYPES: &[&str] = &[
    "string",
    "integer",
    "float",
    "boolean",
    "date",
    "datetime",
    "string[]",
    "text_embedding",
    "entity_ref",
];

/// 实体类型属性定义（存归一后的 `ty`）。
#[derive(Debug, Clone, PartialEq)]
pub struct AttributeDef {
    pub name: String,
    /// 归一后的属性类型字符串（枚举内值或 `"string"`）。
    pub ty: String,
    pub required: bool,
    pub indexed: bool,
    pub description: String,
    pub default: Value,
    pub min_value: Option<f64>,
    pub max_value: Option<f64>,
    pub enum_values: Option<Vec<String>>,
}

/// 实体类型定义。
#[derive(Debug, Clone, PartialEq)]
pub struct EntityTypeDef {
    pub name: String,
    pub description: String,
    pub parent: Option<String>,
    pub attributes: Vec<AttributeDef>,
}

/// 边属性定义。
#[derive(Debug, Clone, PartialEq)]
pub struct EdgeAttributeDef {
    pub name: String,
    pub ty: String,
    pub required: bool,
    pub description: String,
}

/// 边类型定义。
#[derive(Debug, Clone, PartialEq)]
pub struct EdgeTypeDef {
    pub name: String,
    pub description: String,
    pub source_types: Vec<String>,
    pub target_types: Vec<String>,
    pub attributes: Vec<EdgeAttributeDef>,
    pub symmetry: bool,
}

#[derive(Debug)]
struct OntologyState {
    entity_types: BTreeMap<String, EntityTypeDef>,
    edge_types: BTreeMap<String, EdgeTypeDef>,
}

/// 进程内本体注册表（`OntologyRegistry::default()` 带 Python 同款基线）。
#[derive(Debug)]
pub struct OntologyRegistry {
    state: Mutex<OntologyState>,
}

impl Default for OntologyRegistry {
    fn default() -> Self {
        Self::with_baseline()
    }
}

impl OntologyRegistry {
    /// 空注册表（测试/对比用）。
    pub fn empty() -> Self {
        Self {
            state: Mutex::new(OntologyState {
                entity_types: BTreeMap::new(),
                edge_types: BTreeMap::new(),
            }),
        }
    }

    /// 带基线的注册表：11 实体类型 + 7 边类型（对齐 Python `_init_baseline`）。
    pub fn with_baseline() -> Self {
        let reg = Self::empty();
        {
            let mut st = reg.lock();
            for (name, desc, parent) in [
                ("_BaseNode", "所有实体类型的基类", None),
                ("Person", "人物个体", None),
                ("Organization", "组织/公司/机构", None),
                ("MlModel", "机器学习模型", None),
                ("Framework", "框架/库", None),
                ("Hardware", "硬件设备", None),
                ("Location", "地理位置", None),
                ("Event", "事件", None),
                ("Document", "文档/文章", None),
                ("Concept", "抽象概念/术语", None),
                ("Agent", "AI Agent（模拟角色）", Some("Person")),
            ] {
                let attributes = if name == "_BaseNode" {
                    vec![
                        AttributeDef {
                            name: "content".to_string(),
                            ty: "string".to_string(),
                            required: true,
                            indexed: false,
                            description: "内容文本".to_string(),
                            default: Value::Null,
                            min_value: None,
                            max_value: None,
                            enum_values: None,
                        },
                        AttributeDef {
                            name: "source".to_string(),
                            ty: "string".to_string(),
                            required: false,
                            indexed: false,
                            description: "来源".to_string(),
                            default: Value::Null,
                            min_value: None,
                            max_value: None,
                            enum_values: None,
                        },
                    ]
                } else {
                    Vec::new()
                };
                st.entity_types.insert(
                    name.to_string(),
                    EntityTypeDef {
                        name: name.to_string(),
                        description: desc.to_string(),
                        parent: parent.map(str::to_string),
                        attributes,
                    },
                );
            }
            for (name, desc, src, tgt) in [
                (
                    "FOLLOWS",
                    "关注关系",
                    &["Person", "Agent"][..],
                    &["Person", "Organization", "Agent"][..],
                ),
                (
                    "REPLIES_TO",
                    "回复关系",
                    &["Person", "Agent"][..],
                    &["Person", "Agent"][..],
                ),
                (
                    "MENTIONS",
                    "提及关系",
                    &["Person", "Agent"][..],
                    &["Person", "Organization", "Concept"][..],
                ),
                (
                    "BELONGS_TO",
                    "所属关系",
                    &["Person", "Organization"][..],
                    &["Organization", "Location"][..],
                ),
                (
                    "LOCATED_IN",
                    "位于",
                    &["Person", "Organization", "Event"][..],
                    &["Location"][..],
                ),
                (
                    "CREATED",
                    "创建/创作",
                    &["Person", "Agent"][..],
                    &["Document", "Concept"][..],
                ),
                ("RELATES_TO", "关联（通用）", &[][..], &[][..]),
            ] {
                st.edge_types.insert(
                    name.to_string(),
                    EdgeTypeDef {
                        name: name.to_string(),
                        description: desc.to_string(),
                        source_types: src.iter().map(|s| s.to_string()).collect(),
                        target_types: tgt.iter().map(|s| s.to_string()).collect(),
                        attributes: Vec::new(),
                        symmetry: false,
                    },
                );
            }
        }
        reg
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, OntologyState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// 注册实体类型（同名覆盖）；保留属性名 / 父类型未注册 → `Err(文案)`（对齐 Python ValueError）。
    pub fn register_entity_type(&self, def: EntityTypeDef) -> Result<(), String> {
        for attr in &def.attributes {
            if RESERVED_ATTRIBUTE_NAMES.contains(&attr.name.as_str()) {
                return Err(format!("Attribute name '{}' is reserved", attr.name));
            }
        }
        let mut st = self.lock();
        if let Some(parent) = &def.parent
            && !st.entity_types.contains_key(parent)
        {
            return Err(format!(
                "Parent type '{parent}' not found. Register it first."
            ));
        }
        st.entity_types.insert(def.name.clone(), def);
        Ok(())
    }

    /// 按名取实体类型（不存在 → `None`）。
    pub fn get_entity_type(&self, name: &str) -> Option<EntityTypeDef> {
        self.lock().entity_types.get(name).cloned()
    }

    /// 列出全部实体类型（`BTreeMap` 字典序）。
    pub fn list_entity_types(&self) -> Vec<EntityTypeDef> {
        self.lock().entity_types.values().cloned().collect()
    }

    /// 删除实体类型；baseline（`_BaseNode`/`Person`）或被继承 → `Err(文案)`。
    pub fn delete_entity_type(&self, name: &str) -> Result<bool, String> {
        let mut st = self.lock();
        if name == "_BaseNode" || name == "Person" {
            return Err(format!("Cannot delete baseline type '{name}'"));
        }
        for t in st.entity_types.values() {
            if t.parent.as_deref() == Some(name) {
                return Err(format!(
                    "Cannot delete '{name}': '{}' inherits from it",
                    t.name
                ));
            }
        }
        Ok(st.entity_types.remove(name).is_some())
    }

    /// 注册边类型（同名覆盖）；源/目标类型未注册 → `Err(文案)`。
    pub fn register_edge_type(&self, def: EdgeTypeDef) -> Result<(), String> {
        let mut st = self.lock();
        for src in &def.source_types {
            if !st.entity_types.contains_key(src) {
                return Err(format!("Source type '{src}' not registered"));
            }
        }
        for tgt in &def.target_types {
            if !st.entity_types.contains_key(tgt) {
                return Err(format!("Target type '{tgt}' not registered"));
            }
        }
        st.edge_types.insert(def.name.clone(), def);
        Ok(())
    }

    /// 按名取边类型（不存在 → `None`）。
    pub fn get_edge_type(&self, name: &str) -> Option<EdgeTypeDef> {
        self.lock().edge_types.get(name).cloned()
    }

    /// 列出全部边类型。
    pub fn list_edge_types(&self) -> Vec<EdgeTypeDef> {
        self.lock().edge_types.values().cloned().collect()
    }

    /// 删除边类型（`pop` 语义；无 400 路径）。
    pub fn delete_edge_type(&self, name: &str) -> bool {
        self.lock().edge_types.remove(name).is_some()
    }

    /// `(entity_type_count, edge_type_count)`（`/ontology/stats`）。
    pub fn stats(&self) -> (usize, usize) {
        let st = self.lock();
        (st.entity_types.len(), st.edge_types.len())
    }
}

/// 属性类型归一（非法值 → `"string"`）。
pub fn normalize_attr_type(raw: &str) -> String {
    if ATTR_TYPES.contains(&raw) {
        raw.to_string()
    } else {
        "string".to_string()
    }
}
