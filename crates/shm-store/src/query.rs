//! typed Query 层（替换 `_translate_gql` 的字符串入参）。

use std::collections::BTreeMap;

use crate::label::{EdgeLabel, NodeLabel};

/// 属性值（对齐 `_prepare_params` 的 numpy→标量归一）。
#[derive(Debug, Clone, PartialEq)]
pub enum PropValue {
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Null,
}

/// 有序属性表（对齐 GQL props 字典；`BTreeMap` 保证确定性迭代）。
pub type Props = BTreeMap<String, PropValue>;

/// 节点引用（label + 键）。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NodeRef {
    pub label: NodeLabel,
    pub key: String,
}

/// 边引用（from/to + label + props）。
#[derive(Debug, Clone, PartialEq)]
pub struct EdgeRef {
    pub from: NodeRef,
    pub to: NodeRef,
    pub label: EdgeLabel,
    pub props: Props,
}

/// 向量索引名。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct IndexId(pub String);

/// 裸 RETURN 表达式（聚合/抽样合成返回）。
#[derive(Debug, Clone, PartialEq)]
pub enum ReturnExpr {
    /// 计数（可选按 label）。
    Count(Option<NodeLabel>),
    /// 抽样（limit）。
    Sample(usize),
}

/// typed Query（唯一执行入口的入参，覆盖 6 函数 GQL 白名单的语义）。
#[derive(Debug, Clone, PartialEq)]
pub enum Query {
    UpsertNode {
        label: NodeLabel,
        key: String,
        props: Props,
        /// 可选 512 维向量（写入向量索引；`None` = 不写向量）。
        dense_vector: Option<Vec<f32>>,
    },
    GetNode {
        label: NodeLabel,
        key: String,
    },
    /// 删除节点（overgraph `delete_node`：DETACH 语义，关联边一并 tombstone；不存在 → no-op）。
    DeleteNode {
        label: NodeLabel,
        key: String,
    },
    CountNodes {
        label: Option<NodeLabel>,
    },
    UpsertEdge {
        from: NodeRef,
        to: NodeRef,
        label: EdgeLabel,
        props: Props,
    },
    GetEdges {
        node: NodeRef,
        label: Option<EdgeLabel>,
    },
    /// 入边（R5-03，P2）：`Direction::Incoming`；结果复用 `QueryResult::Edges`。
    ///
    /// 方向语义：`EdgeRef.from` = 入边源端点（指向被查节点的边另一端），
    /// `EdgeRef.to` = 被查节点（对齐 Python 入边 GQL `n.id AS dst_id` 的 `n`）。
    IncomingEdges {
        node: NodeRef,
        label: Option<EdgeLabel>,
    },
    VectorSearch {
        index: IndexId,
        query: Vec<f32>,
        k: usize,
    },
    BareReturn {
        exprs: Vec<ReturnExpr>,
    },
}

/// typed query 结果。
#[derive(Debug, Clone, PartialEq)]
pub enum QueryResult {
    /// 节点（引用 + props）。
    Nodes(Vec<(NodeRef, Props)>),
    /// 边。
    Edges(Vec<EdgeRef>),
    /// 计数。
    Count(usize),
    /// 向量命中（id + 相似度）。
    VectorHits(Vec<(String, f32)>),
    /// 裸 RETURN 行（列名 → 值）。
    Rows(Vec<BTreeMap<String, PropValue>>),
    /// 无返回（写操作成功）。
    Empty,
}
