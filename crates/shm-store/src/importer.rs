//! 只读导入器：`RawReader` 的字符串记录 → shm-store 类型（label 映射 + props 归一）。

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
    pub sample_nodes: Vec<(NodeLabel, String, Props)>,
    pub sample_edges: Vec<(EdgeLabel, String, String, Props)>,
}

/// 每个 label 的抽样上限。
const SAMPLE_LIMIT: usize = 1024;

/// 只读导入器（无状态；`import` 把字符串 label 映射进 `NodeLabel`/`EdgeLabel`，
/// 未知 label 显式 `Err(UnknownLabel)`，不静默丢）。
pub struct Importer;

impl Importer {
    pub fn import(reader: &dyn RawReader) -> Result<ImportedGraph, StoreError> {
        let counts = reader.label_counts()?;

        let mut node_counts = BTreeMap::new();
        for (s, n) in &counts.node_labels {
            node_counts.insert(map_node_label(s)?, *n);
        }

        let mut edge_counts = BTreeMap::new();
        for (s, n) in &counts.edge_labels {
            edge_counts.insert(map_edge_label(s)?, *n);
        }

        let mut sample_nodes = Vec::new();
        for s in counts.node_labels.keys() {
            for raw in reader.nodes(s, SAMPLE_LIMIT)? {
                let label = map_node_label(&raw.label)?;
                sample_nodes.push((label, raw.key, raw.props));
            }
        }

        let mut sample_edges = Vec::new();
        for s in counts.edge_labels.keys() {
            for raw in reader.edges(s, SAMPLE_LIMIT)? {
                let label = map_edge_label(&raw.label)?;
                sample_edges.push((label, raw.from, raw.to, raw.props));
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

fn map_node_label(s: &str) -> Result<NodeLabel, StoreError> {
    s.parse::<NodeLabel>().map_err(StoreError::UnknownLabel)
}

fn map_edge_label(s: &str) -> Result<EdgeLabel, StoreError> {
    s.parse::<EdgeLabel>().map_err(StoreError::UnknownLabel)
}
