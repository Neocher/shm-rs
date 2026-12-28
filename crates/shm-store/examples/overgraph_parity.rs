//! OverGraph 只读对拍采样器（TASK-20261228-03 捕获脚本的 Rust 侧辅助）。
//!
//! CLI：`overgraph_parity <fixture> <query_hex> <k>` → stdout 输出 JSON（node/edge 标签计数、
//! 排序后的抽样节点 key / 边三元组、归一化 props、单个 query 的向量 top-k）。
//! `scripts/capture_overgraph_parity.py` 每个 query 调一次本二进制，取 Rust 侧三面数据
//! 与 Python `overgraph` SDK 对拍。
//!
//! 关键语义（与 tests/overgraph_parity.rs 完全一致）：
//! - 只 open 一次，读完即 drop（不调 close()）——close 会 flush 改写副本，破坏 pristine。
//! - `DbOptions::default()` 的 `dense_vector: None` 从 manifest 读回持久化 dense_vector 配置。
//! - `ef_search` 两侧显式同一常量 128（P2）；label_filter 两侧都不传（None）。
//! - props 归一化：标量（Null/Bool/Int/UInt/Float/String）原样；非标量（Bytes/Array/Map）
//!   归一为存在性标记 `{"non_scalar": true}`（design P3，不比嵌套内容）。

use overgraph::{
    DatabaseEngine, DbOptions, PageRequest, PropValue, VectorSearchMode, VectorSearchRequest,
};
use std::collections::BTreeMap;
use std::path::Path;
use std::process::ExitCode;

const EF_SEARCH: usize = 128;
const SAMPLE_N: usize = 100;

// props 归一化后的容器类型别名（clippy type_complexity）。
type NodePropsMap = BTreeMap<String, BTreeMap<String, BTreeMap<String, PropValue>>>;
type EdgePropsMap = BTreeMap<String, Vec<(String, String, BTreeMap<String, PropValue>)>>;

// ─────────────────────────── JSON 序列化（stdlib-only，shm-store 无 serde_json） ───────────────────────────

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn f64_json(v: f64) -> String {
    if v.is_finite() {
        v.to_string()
    } else {
        "null".to_string()
    }
}

/// PropValue → 归一化 JSON 值（标量原样 / 非标量 → `{"non_scalar":true}`）。
fn prop_to_json(v: &PropValue) -> String {
    match v {
        PropValue::Null => "null".to_string(),
        PropValue::Bool(b) => b.to_string(),
        PropValue::Int(i) => i.to_string(),
        PropValue::UInt(u) => u.to_string(),
        PropValue::Float(f) => f64_json(*f),
        PropValue::String(s) => json_escape(s),
        PropValue::Bytes(_) | PropValue::Array(_) | PropValue::Map(_) => {
            "{\"non_scalar\":true}".to_string()
        }
    }
}

fn props_to_json(props: &BTreeMap<String, PropValue>) -> String {
    let mut parts: Vec<String> = Vec::with_capacity(props.len());
    for (k, v) in props {
        parts.push(format!("{}:{}", json_escape(k), prop_to_json(v)));
    }
    format!("{{{}}}", parts.join(","))
}

fn str_list_json(items: &[String]) -> String {
    format!(
        "[{}]",
        items
            .iter()
            .map(|s| json_escape(s))
            .collect::<Vec<_>>()
            .join(",")
    )
}

fn str_dict_json(map: &BTreeMap<String, usize>) -> String {
    let mut parts: Vec<String> = Vec::with_capacity(map.len());
    for (k, v) in map {
        parts.push(format!("{}:{v}", json_escape(k)));
    }
    format!("{{{}}}", parts.join(","))
}

/// `{label: [key, ...]}`（label 与 key 均排序）。
fn node_keys_json(map: &BTreeMap<String, Vec<String>>) -> String {
    let mut parts: Vec<String> = Vec::with_capacity(map.len());
    for (label, keys) in map {
        parts.push(format!("{}:{}", json_escape(label), str_list_json(keys)));
    }
    format!("{{{}}}", parts.join(","))
}

/// `{label: [["from","to"], ...]}`（label 与三元组均排序）。
fn edge_triples_json(map: &BTreeMap<String, Vec<(String, String)>>) -> String {
    let mut parts: Vec<String> = Vec::with_capacity(map.len());
    for (label, triples) in map {
        let items: Vec<String> = triples
            .iter()
            .map(|(f, t)| format!("[{},{}]", json_escape(f), json_escape(t)))
            .collect();
        parts.push(format!("{}:[{}]", json_escape(label), items.join(",")));
    }
    format!("{{{}}}", parts.join(","))
}

/// `{label: {key: {field: val}}}`（节点 props，keyed by 唯一 node key）。
fn node_props_json(map: &NodePropsMap) -> String {
    let mut parts: Vec<String> = Vec::with_capacity(map.len());
    for (label, by_key) in map {
        let mut kparts: Vec<String> = Vec::with_capacity(by_key.len());
        for (key, props) in by_key {
            kparts.push(format!("{}:{}", json_escape(key), props_to_json(props)));
        }
        parts.push(format!("{}:{{{}}}", json_escape(label), kparts.join(",")));
    }
    format!("{{{}}}", parts.join(","))
}

/// `{label: [["from","to",{field:val}], ...]}`（边 props，按三元组排序，可重复）。
fn edge_props_json(map: &EdgePropsMap) -> String {
    let mut parts: Vec<String> = Vec::with_capacity(map.len());
    for (label, rows) in map {
        let items: Vec<String> = rows
            .iter()
            .map(|(f, t, props)| {
                format!(
                    "[{},{},{}]",
                    json_escape(f),
                    json_escape(t),
                    props_to_json(props)
                )
            })
            .collect();
        parts.push(format!("{}:[{}]", json_escape(label), items.join(",")));
    }
    format!("{{{}}}", parts.join(","))
}

// ─────────────────────────── 取数 ───────────────────────────

fn decode_query_hex(hex: &str) -> Vec<f32> {
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex byte"))
        .collect::<Vec<u8>>();
    bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|c| f32::from_le_bytes(*c))
        .collect()
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 4 {
        eprintln!("usage: overgraph_parity <fixture> <query_hex> <k>");
        return ExitCode::from(2);
    }
    let fixture = Path::new(&args[1]);
    let query_hex = &args[2];
    let k: usize = match args[3].parse() {
        Ok(k) if k > 0 => k,
        _ => {
            eprintln!("bad k");
            return ExitCode::from(2);
        }
    };

    let db = match DatabaseEngine::open(fixture, &DbOptions::default()) {
        Ok(db) => db,
        Err(e) => {
            eprintln!("open_failed: {e}");
            return ExitCode::from(3);
        }
    };

    // ── 标签集（排序后） ──
    let node_labels = match db.list_node_labels() {
        Ok(l) => l,
        Err(e) => {
            eprintln!("list_node_labels_failed: {e}");
            return ExitCode::from(3);
        }
    };
    let edge_labels = match db.list_edge_labels() {
        Ok(l) => l,
        Err(e) => {
            eprintln!("list_edge_labels_failed: {e}");
            return ExitCode::from(3);
        }
    };
    let mut node_label_names: Vec<String> = node_labels.iter().map(|l| l.label.clone()).collect();
    node_label_names.sort();
    let mut edge_label_names: Vec<String> = edge_labels.iter().map(|l| l.label.clone()).collect();
    edge_label_names.sort();

    // ── 标签计数 ──
    let mut node_counts: BTreeMap<String, usize> = BTreeMap::new();
    for lbl in &node_label_names {
        match db.count_nodes_by_labels(lbl.as_str()) {
            Ok(n) => {
                node_counts.insert(lbl.clone(), n as usize);
            }
            Err(e) => {
                eprintln!("count_nodes_failed({lbl}): {e}");
                return ExitCode::from(3);
            }
        }
    }
    let mut edge_counts: BTreeMap<String, usize> = BTreeMap::new();
    for lbl in &edge_label_names {
        match db.count_edges_by_label(lbl) {
            Ok(n) => {
                edge_counts.insert(lbl.clone(), n as usize);
            }
            Err(e) => {
                eprintln!("count_edges_failed({lbl}): {e}");
                return ExitCode::from(3);
            }
        }
    }

    // ── 抽样节点（key + props）与边（三元组 + props） ──
    let mut node_keys: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut node_props: NodePropsMap = BTreeMap::new();
    for lbl in &node_label_names {
        let page = match db.get_nodes_by_labels_paged(
            lbl.as_str(),
            &PageRequest {
                limit: Some(SAMPLE_N),
                after: None,
            },
        ) {
            Ok(p) => p,
            Err(e) => {
                eprintln!("get_nodes_paged_failed({lbl}): {e}");
                return ExitCode::from(3);
            }
        };
        let mut keys = Vec::with_capacity(page.items.len());
        let mut by_key: BTreeMap<String, BTreeMap<String, PropValue>> = BTreeMap::new();
        for n in &page.items {
            keys.push(n.key.clone());
            by_key.insert(n.key.clone(), n.props.clone());
        }
        keys.sort();
        node_keys.insert(lbl.clone(), keys);
        node_props.insert(lbl.clone(), by_key);
    }

    let mut edge_triples: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
    let mut edge_props: EdgePropsMap = BTreeMap::new();
    for lbl in &edge_label_names {
        let page = match db.get_edges_by_label_paged(
            lbl,
            &PageRequest {
                limit: Some(SAMPLE_N),
                after: None,
            },
        ) {
            Ok(p) => p,
            Err(e) => {
                eprintln!("get_edges_paged_failed({lbl}): {e}");
                return ExitCode::from(3);
            }
        };
        let mut triples: Vec<(String, String)> = Vec::new();
        let mut rows: Vec<(String, String, BTreeMap<String, PropValue>)> = Vec::new();
        for e in &page.items {
            let from_key = match db.get_node(e.from) {
                Ok(Some(n)) => n.key,
                _ => continue, // 端点缺失 → 跳过
            };
            let to_key = match db.get_node(e.to) {
                Ok(Some(n)) => n.key,
                _ => continue,
            };
            triples.push((from_key.clone(), to_key.clone()));
            rows.push((from_key, to_key, e.props.clone()));
        }
        triples.sort();
        rows.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        edge_triples.insert(lbl.clone(), triples);
        edge_props.insert(lbl.clone(), rows);
    }

    // ── 向量 top-k ──
    let query = decode_query_hex(query_hex);
    let hits = match db.vector_search(&VectorSearchRequest {
        mode: VectorSearchMode::Dense,
        dense_query: Some(query),
        sparse_query: None,
        k,
        label_filter: None,
        ef_search: Some(EF_SEARCH),
        scope: None,
        dense_weight: None,
        sparse_weight: None,
        fusion_mode: None,
    }) {
        Ok(h) => h,
        Err(e) => {
            eprintln!("vector_search_failed: {e}");
            return ExitCode::from(3);
        }
    };
    let node_ids: Vec<String> = hits.iter().map(|h| h.node_id.to_string()).collect();
    let scores: Vec<String> = hits.iter().map(|h| f64_json(h.score as f64)).collect();

    // ── 组装输出 ──
    let json = format!(
        "{{\"node_counts\":{},\"edge_counts\":{},\"node_keys\":{},\"edge_triples\":{},\"node_props\":{},\"edge_props\":{},\"topk\":{{\"node_ids\":[{}],\"scores\":[{}]}}}}",
        str_dict_json(&node_counts),
        str_dict_json(&edge_counts),
        node_keys_json(&node_keys),
        edge_triples_json(&edge_triples),
        node_props_json(&node_props),
        edge_props_json(&edge_props),
        node_ids.join(","),
        scores.join(","),
    );
    println!("{json}");

    // 不调 close()：drop 不 flush，副本保持 pristine。
    drop(db);
    ExitCode::SUCCESS
}
