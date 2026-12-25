//! 只读原始记录读取器（typed 前的字符串 label + props 中间表示）。

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::error::StoreError;
use crate::json::{self, JsonVal};
use crate::query::{PropValue, Props};

/// 只读原始节点（字符串 label，props 已归一为 `PropValue`）。
#[derive(Debug, Clone, PartialEq)]
pub struct RawNode {
    pub label: String,
    pub key: String,
    pub props: Props,
}

/// 只读原始边（字符串 label，from/to 为节点 key）。
#[derive(Debug, Clone, PartialEq)]
pub struct RawEdge {
    pub label: String,
    pub from: String,
    pub to: String,
    pub props: Props,
}

/// 只读 label 计数（字符串 → 数量）。
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RawLabelCount {
    pub node_labels: BTreeMap<String, u64>,
    pub edge_labels: BTreeMap<String, u64>,
}

/// 只读原始记录读取器（backend 抽象）。
pub trait RawReader {
    fn label_counts(&self) -> Result<RawLabelCount, StoreError>;
    /// 按 label 抽样节点（`limit` 为上限）。
    fn nodes(&self, label: &str, limit: usize) -> Result<Vec<RawNode>, StoreError>;
    /// 按 label 抽样边（`limit` 为上限）。
    fn edges(&self, label: &str, limit: usize) -> Result<Vec<RawEdge>, StoreError>;
}

/// 默认实现：读目录内的 `label_counts.json` + `sample_nodes.jsonl` + `sample_edges.jsonl`。
///
/// 确定、离线、无 Python、无 live DB；全程 `read` 只读（无任何写/删路径）。
pub struct SnapshotReader {
    dir: PathBuf,
}

impl SnapshotReader {
    pub fn new(dir: impl AsRef<Path>) -> Self {
        SnapshotReader {
            dir: dir.as_ref().to_path_buf(),
        }
    }

    fn read_file(&self, name: &str) -> Result<String, StoreError> {
        let path = self.dir.join(name);
        std::fs::read_to_string(&path)
            .map_err(|e| StoreError::Other(format!("read {}: {e}", path.display())))
    }

    fn parse_file(&self, name: &str) -> Result<JsonVal, StoreError> {
        let text = self.read_file(name)?;
        json::parse(&text).map_err(|e| StoreError::Other(format!("parse {name}: {e}")))
    }
}

impl RawReader for SnapshotReader {
    fn label_counts(&self) -> Result<RawLabelCount, StoreError> {
        let val = self.parse_file("label_counts.json")?;
        let obj = match val {
            JsonVal::Object(o) => o,
            _ => return Err(StoreError::Other("label_counts.json not an object".into())),
        };
        let node_labels = obj
            .get("node_labels")
            .map(u64_map)
            .transpose()?
            .unwrap_or_default();
        let edge_labels = obj
            .get("edge_labels")
            .map(u64_map)
            .transpose()?
            .unwrap_or_default();
        Ok(RawLabelCount {
            node_labels,
            edge_labels,
        })
    }

    fn nodes(&self, label: &str, limit: usize) -> Result<Vec<RawNode>, StoreError> {
        let text = self.read_file("sample_nodes.jsonl")?;
        let mut out = Vec::new();
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let node = parse_raw_node(
                &json::parse(line).map_err(|e| StoreError::Other(format!("parse node: {e}")))?,
            )?;
            if node.label == label {
                out.push(node);
                if out.len() >= limit {
                    break;
                }
            }
        }
        Ok(out)
    }

    fn edges(&self, label: &str, limit: usize) -> Result<Vec<RawEdge>, StoreError> {
        let text = self.read_file("sample_edges.jsonl")?;
        let mut out = Vec::new();
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let edge = parse_raw_edge(
                &json::parse(line).map_err(|e| StoreError::Other(format!("parse edge: {e}")))?,
            )?;
            if edge.label == label {
                out.push(edge);
                if out.len() >= limit {
                    break;
                }
            }
        }
        Ok(out)
    }
}

fn u64_map(v: &JsonVal) -> Result<BTreeMap<String, u64>, StoreError> {
    match v {
        JsonVal::Object(o) => {
            let mut m = BTreeMap::new();
            for (k, val) in o {
                let n = match val {
                    JsonVal::Int(i) => u64::try_from(*i)
                        .map_err(|_| StoreError::Other("negative label count".into()))?,
                    _ => return Err(StoreError::Other("label count not an integer".into())),
                };
                m.insert(k.clone(), n);
            }
            Ok(m)
        }
        _ => Err(StoreError::Other("label counts not an object".into())),
    }
}

fn obj(v: &JsonVal) -> Result<&BTreeMap<String, JsonVal>, StoreError> {
    match v {
        JsonVal::Object(o) => Ok(o),
        _ => Err(StoreError::Other("expected JSON object".into())),
    }
}

fn field<'a>(o: &'a BTreeMap<String, JsonVal>, key: &str) -> Result<&'a JsonVal, StoreError> {
    o.get(key)
        .ok_or_else(|| StoreError::Other(format!("missing field '{key}'")))
}

fn str_field(o: &BTreeMap<String, JsonVal>, key: &str) -> Result<String, StoreError> {
    match field(o, key)? {
        JsonVal::Str(s) => Ok(s.clone()),
        _ => Err(StoreError::Other(format!("field '{key}' not a string"))),
    }
}

fn props_field(o: &BTreeMap<String, JsonVal>) -> Result<Props, StoreError> {
    let p = field(o, "props")?;
    match p {
        JsonVal::Object(map) => {
            let mut props = Props::new();
            for (k, v) in map {
                props.insert(k.clone(), prop_value(v)?);
            }
            Ok(props)
        }
        _ => Err(StoreError::Other("'props' not an object".into())),
    }
}

fn prop_value(v: &JsonVal) -> Result<PropValue, StoreError> {
    match v {
        JsonVal::Null => Ok(PropValue::Null),
        JsonVal::Bool(b) => Ok(PropValue::Bool(*b)),
        JsonVal::Int(i) => Ok(PropValue::Int(*i)),
        JsonVal::Float(f) => Ok(PropValue::Float(*f)),
        JsonVal::Str(s) => Ok(PropValue::Str(s.clone())),
        JsonVal::Object(_) => Err(StoreError::Other("nested object not a prop value".into())),
    }
}

fn parse_raw_node(v: &JsonVal) -> Result<RawNode, StoreError> {
    let o = obj(v)?;
    Ok(RawNode {
        label: str_field(o, "label")?,
        key: str_field(o, "key")?,
        props: props_field(o)?,
    })
}

fn parse_raw_edge(v: &JsonVal) -> Result<RawEdge, StoreError> {
    let o = obj(v)?;
    Ok(RawEdge {
        label: str_field(o, "label")?,
        from: str_field(o, "from")?,
        to: str_field(o, "to")?,
        props: props_field(o)?,
    })
}
