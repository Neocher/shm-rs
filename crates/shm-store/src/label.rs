//! 存储面词汇：节点/边 label 封闭枚举（替换 GQL 字符串的 typed-query seam）。
//!
//! 常量逐字对齐 Python 真值：
//! - 节点 13 类 = `graph/overgraph_store.py:96-109` 的 `LABEL_*` + `schema_distiller.py:31`
//!   的 `_LABEL = "Conceptual"`。
//! - 边 10 固定 = Python 实际 `_ensure_edge`/`INSERT`/`MATCH` 用到的全部固定边 label
//!   （`MENTIONS`/`FACT_MENTIONS`/`SUPERSEDES`/`HYPEREDGE_MEMBER`/`COMMUNITY_MEMBER`/
//!   `SESSION_MEMBER`/`HEBBIAN_CONNECTION`/`ALIAS_OF`/`RELATES_TO`/`IS_A`）+ 动态
//!   `REL_<pred>`。
//!
//! 其中 `ALIAS_OF`（`entity_resolver.py`）与 `IS_A`（`ontology_validator.py`）属 GraphLite
//! （Ontology 面），其余属 OverGraph 主存储。

/// 节点 label（13 类）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum NodeLabel {
    EpisodeNode,
    EntityNode,
    HyperedgeNode,
    CommunityNode,
    AtomicFactNode,
    PropertyVerNode,
    ConflictNode,
    SessionNode,
    VisualNode,
    SystemNode,
    OntologyType,
    OntologyEntity,
    Conceptual,
}

impl NodeLabel {
    /// 精确对应 Python `LABEL_*` 常量（无大小写/下划线改写）。
    pub fn as_str(&self) -> &'static str {
        match self {
            NodeLabel::EpisodeNode => "EpisodeNode",
            NodeLabel::EntityNode => "EntityNode",
            NodeLabel::HyperedgeNode => "HyperedgeNode",
            NodeLabel::CommunityNode => "CommunityNode",
            NodeLabel::AtomicFactNode => "AtomicFactNode",
            NodeLabel::PropertyVerNode => "PropertyVerNode",
            NodeLabel::ConflictNode => "ConflictNode",
            NodeLabel::SessionNode => "SessionNode",
            NodeLabel::VisualNode => "VisualNode",
            NodeLabel::SystemNode => "SystemNode",
            NodeLabel::OntologyType => "OntologyType",
            NodeLabel::OntologyEntity => "OntologyEntity",
            NodeLabel::Conceptual => "Conceptual",
        }
    }
}

/// 边 label（10 固定 + 动态 `REL_<pred>`）。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EdgeLabel {
    Mentions,
    FactMentions,
    Supersedes,
    HyperedgeMember,
    CommunityMember,
    SessionMember,
    HebbianConnection,
    AliasOf,
    RelatesTo,
    IsA,
    /// 动态谓词边：`REL_<predicate>`（对齐 `overgraph_store.py:1190` `label = f"REL_{predicate}"`）。
    Rel(String),
}

impl EdgeLabel {
    /// 精确对应 Python 边 label 字符串；`Rel(p)` → `"REL_p"`。
    ///
    /// 固定变体为 `&'static str`，但 `Rel(String)` 需拼装，故统一返回 `String`。
    pub fn as_str(&self) -> String {
        match self {
            EdgeLabel::Mentions => "MENTIONS".to_string(),
            EdgeLabel::FactMentions => "FACT_MENTIONS".to_string(),
            EdgeLabel::Supersedes => "SUPERSEDES".to_string(),
            EdgeLabel::HyperedgeMember => "HYPEREDGE_MEMBER".to_string(),
            EdgeLabel::CommunityMember => "COMMUNITY_MEMBER".to_string(),
            EdgeLabel::SessionMember => "SESSION_MEMBER".to_string(),
            EdgeLabel::HebbianConnection => "HEBBIAN_CONNECTION".to_string(),
            EdgeLabel::AliasOf => "ALIAS_OF".to_string(),
            EdgeLabel::RelatesTo => "RELATES_TO".to_string(),
            EdgeLabel::IsA => "IS_A".to_string(),
            EdgeLabel::Rel(pred) => format!("REL_{pred}"),
        }
    }
}
