//! 存储面词汇：节点/边 label 封闭枚举（替换 GQL 字符串的 typed-query seam）。
//!
//! 权威 = Python `graph/overgraph_store.py` 的 `LABEL_*` 常量集（OverGraph 面）。
//! - 节点 12 类 = `overgraph_store.py:96-109` 的 `LABEL_*`。不含 `Conceptual`
//!   （`schema_distiller.py:31 _LABEL` / `conceptual_memory.py` 的概念记忆面硬编码，
//!   非 `LABEL_*` 常量）。
//! - 边 9 固定 + 动态 `REL_<pred>`（`overgraph_store.py:1190` `label = f"REL_{predicate}"`）。
//!   不含 `ALIAS_OF`（`entity_resolver.py` 明示「在 GraphLite 图中创建」，GraphLite 面）。

/// 节点 label（12 类，OverGraph 面）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum NodeLabel {
    EpisodeNode,
    HyperedgeNode,
    SessionNode,
    VisualNode,
    PropertyVerNode,
    CommunityNode,
    SystemNode,
    ConflictNode,
    EntityNode,
    AtomicFactNode,
    OntologyType,
    OntologyEntity,
}

impl NodeLabel {
    /// 精确对应 Python `LABEL_*` 常量（无大小写/下划线改写）。
    pub fn as_str(&self) -> &'static str {
        match self {
            NodeLabel::EpisodeNode => "EpisodeNode",
            NodeLabel::HyperedgeNode => "HyperedgeNode",
            NodeLabel::SessionNode => "SessionNode",
            NodeLabel::VisualNode => "VisualNode",
            NodeLabel::PropertyVerNode => "PropertyVerNode",
            NodeLabel::CommunityNode => "CommunityNode",
            NodeLabel::SystemNode => "SystemNode",
            NodeLabel::ConflictNode => "ConflictNode",
            NodeLabel::EntityNode => "EntityNode",
            NodeLabel::AtomicFactNode => "AtomicFactNode",
            NodeLabel::OntologyType => "OntologyType",
            NodeLabel::OntologyEntity => "OntologyEntity",
        }
    }

    /// 全部 12 变体（词汇表锁死 / 遍历用）。
    pub const ALL: [NodeLabel; 12] = [
        NodeLabel::EpisodeNode,
        NodeLabel::HyperedgeNode,
        NodeLabel::SessionNode,
        NodeLabel::VisualNode,
        NodeLabel::PropertyVerNode,
        NodeLabel::CommunityNode,
        NodeLabel::SystemNode,
        NodeLabel::ConflictNode,
        NodeLabel::EntityNode,
        NodeLabel::AtomicFactNode,
        NodeLabel::OntologyType,
        NodeLabel::OntologyEntity,
    ];
}

/// 字符串 → 枚举（未知 → `Err(原串)`，由 Importer 显式报错不静默丢）。
impl std::str::FromStr for NodeLabel {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "EpisodeNode" => Ok(NodeLabel::EpisodeNode),
            "HyperedgeNode" => Ok(NodeLabel::HyperedgeNode),
            "SessionNode" => Ok(NodeLabel::SessionNode),
            "VisualNode" => Ok(NodeLabel::VisualNode),
            "PropertyVerNode" => Ok(NodeLabel::PropertyVerNode),
            "CommunityNode" => Ok(NodeLabel::CommunityNode),
            "SystemNode" => Ok(NodeLabel::SystemNode),
            "ConflictNode" => Ok(NodeLabel::ConflictNode),
            "EntityNode" => Ok(NodeLabel::EntityNode),
            "AtomicFactNode" => Ok(NodeLabel::AtomicFactNode),
            "OntologyType" => Ok(NodeLabel::OntologyType),
            "OntologyEntity" => Ok(NodeLabel::OntologyEntity),
            _ => Err(s.to_string()),
        }
    }
}

/// 边 label（9 固定 + 动态 `REL_<pred>`）。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EdgeLabel {
    Mentions,
    FactMentions,
    Supersedes,
    HyperedgeMember,
    CommunityMember,
    SessionMember,
    HebbianConnection,
    RelatesTo,
    IsA,
    /// 动态谓词边：`REL_<predicate>`（对齐 `overgraph_store.py:1190`）。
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
            EdgeLabel::RelatesTo => "RELATES_TO".to_string(),
            EdgeLabel::IsA => "IS_A".to_string(),
            EdgeLabel::Rel(pred) => format!("REL_{pred}"),
        }
    }

    /// 全部 9 固定变体（词汇表锁死 / 遍历用；不含动态 `Rel`）。
    pub const ALL_FIXED: [EdgeLabel; 9] = [
        EdgeLabel::Mentions,
        EdgeLabel::FactMentions,
        EdgeLabel::Supersedes,
        EdgeLabel::HyperedgeMember,
        EdgeLabel::CommunityMember,
        EdgeLabel::SessionMember,
        EdgeLabel::HebbianConnection,
        EdgeLabel::RelatesTo,
        EdgeLabel::IsA,
    ];
}

/// 字符串 → 枚举：`REL_<pred>` 归一为 `Rel(pred)`；固定 label 匹配；未知 → `Err(原串)`。
impl std::str::FromStr for EdgeLabel {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if let Some(pred) = s.strip_prefix("REL_") {
            return Ok(EdgeLabel::Rel(pred.to_string()));
        }
        match s {
            "MENTIONS" => Ok(EdgeLabel::Mentions),
            "FACT_MENTIONS" => Ok(EdgeLabel::FactMentions),
            "SUPERSEDES" => Ok(EdgeLabel::Supersedes),
            "HYPEREDGE_MEMBER" => Ok(EdgeLabel::HyperedgeMember),
            "COMMUNITY_MEMBER" => Ok(EdgeLabel::CommunityMember),
            "SESSION_MEMBER" => Ok(EdgeLabel::SessionMember),
            "HEBBIAN_CONNECTION" => Ok(EdgeLabel::HebbianConnection),
            "RELATES_TO" => Ok(EdgeLabel::RelatesTo),
            "IS_A" => Ok(EdgeLabel::IsA),
            _ => Err(s.to_string()),
        }
    }
}
