//! 只读原始记录读取器（typed 前的字符串 label + props 中间表示）。
//!
//! 两个 backend：
//! - [`SnapshotReader`]（默认）：真读 02 冻结的 `snapshots/` 三文件（`manifest.json` +
//!   `label_counts.json` + `sample_fixtures.json`）。节点抽样**无 props**，`edges()` 恒空。
//! - [`JsonlReader`]：读合成 fixture（`label_counts.json` + `sample_nodes.jsonl` +
//!   `sample_edges.jsonl`），承载 props 归一与边映射（合成 fixture / 可选桥的 JSONL 路径）。
//!
//! 全程 `std::fs::read_to_string` 只读，无任何写/删路径（生产 data/ 只读硬约束）。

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
    /// 抽样节点（`limit` 上限；SnapshotReader 返回空 props）。
    fn nodes(&self, label: &str, limit: usize) -> Result<Vec<RawNode>, StoreError>;
    /// 抽样边（`limit` 上限；SnapshotReader 恒返回 `Ok(vec![])`）。
    fn edges(&self, label: &str, limit: usize) -> Result<Vec<RawEdge>, StoreError>;
}

/// 默认实现：真读 02 冻结的 `snapshots/` 三文件（`manifest.json` + `label_counts.json` +
/// `sample_fixtures.json`）。节点抽样 props 置空，`edges()` 恒 `Ok(vec![])`（02 快照无
/// edge_samples）。
///
/// 确定、离线、无 Python、无 live DB；全程 `read` 只读。
pub struct SnapshotReader {
    dir: PathBuf,
    /// `manifest.json::fixtures.label_counts` 指向的文件名。
    label_counts_file: String,
    /// `manifest.json::fixtures.sample_fixtures` 指向的文件名。
    sample_fixtures_file: String,
}

impl SnapshotReader {
    /// 打开 `snapshots/` 目录：校验 `manifest.json` 的 `schema_version == 1`，记录
    /// `fixtures.label_counts` / `fixtures.sample_fixtures` 指向的文件名，并校验三文件存在。
    pub fn new(dir: impl AsRef<Path>) -> Result<Self, StoreError> {
        let dir = dir.as_ref().to_path_buf();
        let manifest = self_read_json(&dir, "manifest.json")?;
        let obj = as_object(&manifest, "manifest.json")?;

        let schema_version = int_field(obj, "schema_version")?;
        if schema_version != 1 {
            return Err(other(format!(
                "unsupported schema_version {schema_version}"
            )));
        }

        let fixtures = as_object(field(obj, "fixtures")?, "fixtures")?;
        let label_counts_file = str_field(fixtures, "label_counts")?;
        let sample_fixtures_file = str_field(fixtures, "sample_fixtures")?;

        // 三文件（含 manifest）存在性校验：读不到 → Other（不静默）。
        for f in [&label_counts_file, &sample_fixtures_file] {
            let _ = self_read_json(&dir, f)?;
        }

        Ok(SnapshotReader {
            dir,
            label_counts_file,
            sample_fixtures_file,
        })
    }
}

impl RawReader for SnapshotReader {
    fn label_counts(&self) -> Result<RawLabelCount, StoreError> {
        let v = self_read_json(&self.dir, &self.label_counts_file)?;
        let obj = as_object(&v, &self.label_counts_file)?;
        Ok(RawLabelCount {
            node_labels: u64_map(field(obj, "node_labels")?)?,
            edge_labels: u64_map(field(obj, "edge_labels")?)?,
        })
    }

    fn nodes(&self, label: &str, limit: usize) -> Result<Vec<RawNode>, StoreError> {
        let v = self_read_json(&self.dir, &self.sample_fixtures_file)?;
        let obj = as_object(&v, &self.sample_fixtures_file)?;
        let samples = as_array(field(obj, "node_samples")?)?;
        let mut out = Vec::new();
        for entry in samples {
            let e = as_object(entry, "node_sample")?;
            let entry_label = str_field(e, "label")?;
            if entry_label != label {
                continue;
            }
            let key = str_field(e, "key")?;
            // content_len / has_summary 是抽样元信息，不进 RawNode（仅校验 key 存在）。
            out.push(RawNode {
                label: entry_label,
                key,
                props: Props::default(),
            });
            if out.len() >= limit {
                break;
            }
        }
        Ok(out)
    }

    fn edges(&self, _label: &str, _limit: usize) -> Result<Vec<RawEdge>, StoreError> {
        // 02 快照无 edge_samples：SnapshotReader 不产边（props/边映射由 JsonlReader / 桥承载）。
        Ok(Vec::new())
    }
}

/// 合成 fixture 读取器：读目录内 `label_counts.json` + `sample_nodes.jsonl` +
/// `sample_edges.jsonl`。承载 props 归一与边映射（合成 fixture / 可选桥的 JSONL 路径）。
pub struct JsonlReader {
    dir: PathBuf,
}

impl JsonlReader {
    pub fn new(dir: impl AsRef<Path>) -> Self {
        JsonlReader {
            dir: dir.as_ref().to_path_buf(),
        }
    }
}

impl RawReader for JsonlReader {
    fn label_counts(&self) -> Result<RawLabelCount, StoreError> {
        let raw = self_read_text(&self.dir, "label_counts.json")?;
        let v = json::parse(&raw).map_err(|e| other(format!("label_counts.json: {e}")))?;
        let obj = as_object(&v, "label_counts.json")?;
        Ok(RawLabelCount {
            node_labels: u64_map(field(obj, "node_labels")?)?,
            edge_labels: u64_map(field(obj, "edge_labels")?)?,
        })
    }

    fn nodes(&self, label: &str, limit: usize) -> Result<Vec<RawNode>, StoreError> {
        let raw = self_read_text(&self.dir, "sample_nodes.jsonl")?;
        let mut out = Vec::new();
        for (lineno, line) in raw.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let v = json::parse(line)
                .map_err(|e| other(format!("sample_nodes.jsonl:{}: {e}", lineno + 1)))?;
            let node = parse_raw_node(&v)?;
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
        let raw = self_read_text(&self.dir, "sample_edges.jsonl")?;
        let mut out = Vec::new();
        for (lineno, line) in raw.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let v = json::parse(line)
                .map_err(|e| other(format!("sample_edges.jsonl:{}: {e}", lineno + 1)))?;
            let edge = parse_raw_edge(&v)?;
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

// ─────────────────────────── 读 / 解析辅助 ───────────────────────────

fn other(detail: String) -> StoreError {
    StoreError::Other(detail)
}

fn self_read_text(dir: &Path, name: &str) -> Result<String, StoreError> {
    let p = dir.join(name);
    std::fs::read_to_string(&p).map_err(|e| other(format!("read {}: {e}", p.display())))
}

fn self_read_json(dir: &Path, name: &str) -> Result<JsonVal, StoreError> {
    let raw = self_read_text(dir, name)?;
    json::parse(&raw).map_err(|e| other(format!("parse {name}: {e}")))
}

// ─────────────────────────── JSON → typed 中间表示 ───────────────────────────

fn as_object<'a>(v: &'a JsonVal, ctx: &str) -> Result<&'a BTreeMap<String, JsonVal>, StoreError> {
    match v {
        JsonVal::Object(m) => Ok(m),
        _ => Err(other(format!("{ctx}: expected object"))),
    }
}

fn as_array(v: &JsonVal) -> Result<&[JsonVal], StoreError> {
    match v {
        JsonVal::Array(a) => Ok(a.as_slice()),
        _ => Err(other("expected array".to_string())),
    }
}

fn field<'a>(o: &'a BTreeMap<String, JsonVal>, key: &str) -> Result<&'a JsonVal, StoreError> {
    o.get(key)
        .ok_or_else(|| other(format!("missing field {key}")))
}

fn str_field(o: &BTreeMap<String, JsonVal>, key: &str) -> Result<String, StoreError> {
    match field(o, key)? {
        JsonVal::Str(s) => Ok(s.clone()),
        _ => Err(other(format!("{key}: expected string"))),
    }
}

fn int_field(o: &BTreeMap<String, JsonVal>, key: &str) -> Result<i64, StoreError> {
    match field(o, key)? {
        JsonVal::Int(n) => Ok(*n),
        _ => Err(other(format!("{key}: expected integer"))),
    }
}

fn u64_map(v: &JsonVal) -> Result<BTreeMap<String, u64>, StoreError> {
    let obj = as_object(v, "label map")?;
    let mut out = BTreeMap::new();
    for (k, val) in obj {
        let n = match val {
            JsonVal::Int(n) if *n >= 0 => *n as u64,
            _ => return Err(other(format!("{k}: expected non-negative int"))),
        };
        out.insert(k.clone(), n);
    }
    Ok(out)
}

fn parse_raw_node(v: &JsonVal) -> Result<RawNode, StoreError> {
    let obj = as_object(v, "node")?;
    Ok(RawNode {
        label: str_field(obj, "label")?,
        key: str_field(obj, "key")?,
        props: props_field(obj)?,
    })
}

fn parse_raw_edge(v: &JsonVal) -> Result<RawEdge, StoreError> {
    let obj = as_object(v, "edge")?;
    Ok(RawEdge {
        label: str_field(obj, "label")?,
        from: str_field(obj, "from")?,
        to: str_field(obj, "to")?,
        props: props_field(obj)?,
    })
}

fn props_field(o: &BTreeMap<String, JsonVal>) -> Result<Props, StoreError> {
    match o.get("props") {
        None => Ok(Props::default()),
        Some(JsonVal::Object(m)) => {
            let mut out = Props::default();
            for (k, v) in m {
                out.insert(k.clone(), prop_value(v)?);
            }
            Ok(out)
        }
        Some(_) => Err(other("props: expected object".to_string())),
    }
}

/// JSON 标量 → `PropValue` 归一（对齐 09 query.rs 类型收敛）：
/// int → `Int`，float → `Float`，bool → `Bool`，null → `Null`，string → `Str`。
fn prop_value(v: &JsonVal) -> Result<PropValue, StoreError> {
    match v {
        JsonVal::Null => Ok(PropValue::Null),
        JsonVal::Bool(b) => Ok(PropValue::Bool(*b)),
        JsonVal::Int(n) => Ok(PropValue::Int(*n)),
        JsonVal::Float(f) => Ok(PropValue::Float(*f)),
        JsonVal::Str(s) => Ok(PropValue::Str(s.clone())),
        JsonVal::Object(_) | JsonVal::Array(_) => Err(other("props: scalar expected".to_string())),
    }
}
