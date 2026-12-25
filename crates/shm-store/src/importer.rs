//! 只读导入器：`RawReader` 的字符串记录 → shm-store 类型（label 映射 + props 归一）。
//!
//! label 映射采用「零计数已移除 label 跳过」规则（孔明 2A）：
//! 1. 命中枚举（12 节点 / 9 固定边 / `REL_<pred>`）→ 记入对应变体 count（含 count==0 的
//!    合法枚举成员，如 `SessionNode:0`）。
//! 2. `count == 0` 且不在枚举（如 `Conceptual:0`，GraphLite 面）→ 跳过（不记入、不 Err）。
//! 3. `count > 0` 且不在枚举 → `Err(UnknownLabel(label))`（非零实体却无法映射 = 真实 schema
//!    漂移，显式报错不静默丢）。

use std::collections::BTreeMap;

use crate::error::StoreError;
use crate::label::{EdgeLabel, NodeLabel};
use crate::query::Props;
use crate::raw::RawReader;

/// 导入后的 typed 图（label 计数 + 抽样）。
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ImportedGraph {
    pub node_counts: BTreeMap<NodeLabel, u64>,
    pub edge_counts: BTreeMap<EdgeLabel, u64>,
    /// 抽样节点 `(label, key, props)`；SnapshotReader 路径 props 恒空。
    pub sample_nodes: Vec<(NodeLabel, String, Props)>,
    /// 抽样边 `(label, from, to, props)`；SnapshotReader 路径恒空。
    pub sample_edges: Vec<(EdgeLabel, String, String, Props)>,
}

/// 每个 label 的抽样上限。
const SAMPLE_LIMIT: usize = 1024;

/// 只读导入器（无状态；`import` 把字符串 label 映射进 `NodeLabel`/`EdgeLabel`，
/// 未知 label 按 §零计数跳过规则显式处理）。
pub struct Importer;

impl Importer {
    pub fn import(reader: &dyn RawReader) -> Result<ImportedGraph, StoreError> {
        let counts = reader.label_counts()?;

        let mut node_counts = BTreeMap::new();
        for (s, n) in &counts.node_labels {
            match s.parse::<NodeLabel>() {
                Ok(label) => {
                    node_counts.insert(label, *n);
                }
                Err(_) => {
                    if *n > 0 {
                        return Err(StoreError::UnknownLabel(s.clone()));
                    }
                    // count == 0 且不在枚举（如 `Conceptual:0`）→ 跳过。
                }
            }
        }

        let mut edge_counts = BTreeMap::new();
        for (s, n) in &counts.edge_labels {
            match s.parse::<EdgeLabel>() {
                Ok(label) => {
                    edge_counts.insert(label, *n);
                }
                Err(_) => {
                    if *n > 0 {
                        return Err(StoreError::UnknownLabel(s.clone()));
                    }
                    // count == 0 且不在枚举 → 跳过。
                }
            }
        }

        let mut sample_nodes = Vec::new();
        for s in counts.node_labels.keys() {
            // 未知 label 且 count>0 已在上面 Err；count==0 的未知 label 无样本可读。
            if let Ok(label) = s.parse::<NodeLabel>() {
                for raw in reader.nodes(s, SAMPLE_LIMIT)? {
                    sample_nodes.push((label, raw.key, raw.props));
                }
            }
        }

        let mut sample_edges = Vec::new();
        for s in counts.edge_labels.keys() {
            if let Ok(label) = s.parse::<EdgeLabel>() {
                for raw in reader.edges(s, SAMPLE_LIMIT)? {
                    sample_edges.push((label.clone(), raw.from, raw.to, raw.props));
                }
            }
        }

        Ok(ImportedGraph {
            node_counts,
            edge_counts,
            sample_nodes,
            sample_edges,
        })
    }
}
