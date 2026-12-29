//! R1 读写对拍 Rust 侧采样器（TASK-20261228-07 捕获脚本的 Rust 侧辅助）。
//!
//! CLI：`rw_parity <copy_dir> <write_set_json>` → stdout 输出 JSON（写后读回计数 /
//! 写集节点 key+props / 写集边三元组+props / 向量 top-k），供
//! `scripts/capture_rw_parity.py` 与 Python `overgraph` 绑定层对拍。
//!
//! 退出码：0 成功 / 2 用法 / 3 读 write_set 失败 / 4 运行失败 /
//! 5 路径命中生产 `data/shm_overgraph_db`（`is_production_path` 硬拒，不打开）。
//!
//! - 经 `OverGraphStore::open_dense` 打开副本，写集走冻结 `Store::execute`
//!   （`UpsertNode`/`UpsertEdge`/`GetNode`/`CountNodes`/`GetEdges`）。
//! - 向量面走 `OverGraphStore::vector_search_dense(query, k, Some([EpisodeNode]))`
//!   （对齐 Python `vector_search_dense` 默认 `[EpisodeNode]`，ef_search=64；漂移 W5）。
//! - 写完即读（不 close、不重开），副本 `copyB` 是 /tmp 一次性副本，写后不保留。
//!
//! 依赖 `serde_json`（dev-dep，overgraph 0.18.2 传递依赖，零新增外部 crate）。

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::ExitCode;
use std::str::FromStr;

use serde_json::{Value, json};
use shm_store::{EdgeLabel, NodeLabel, NodeRef, PropValue, Props, Query, QueryResult, Store};
use shm_store_overgraph::OverGraphStore;

// ─────────────────────────── 写集解析（serde_json::Value → typed Query） ───────────────────────────

fn prop_from_json(v: &Value) -> PropValue {
    match v {
        Value::String(s) => PropValue::Str(s.clone()),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                PropValue::Int(i)
            } else {
                PropValue::Float(n.as_f64().unwrap_or(0.0))
            }
        }
        Value::Bool(b) => PropValue::Bool(*b),
        Value::Null => PropValue::Null,
        _ => PropValue::Null,
    }
}

fn props_from_json(v: &Value) -> Props {
    v.as_object()
        .map(|m| {
            m.iter()
                .map(|(k, val)| (k.clone(), prop_from_json(val)))
                .collect()
        })
        .unwrap_or_default()
}

/// f32le hex → Vec<f32>（与 capture 脚本 `struct.pack("<512f")` 对齐）。
fn decode_hex(hex: &str) -> Vec<f32> {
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

#[derive(Clone)]
struct WriteNode {
    label: NodeLabel,
    key: String,
    props: Props,
    vector: Option<Vec<f32>>,
}

#[derive(Clone)]
struct WriteEdge {
    from: NodeRef,
    to: NodeRef,
    label: EdgeLabel,
    props: Props,
}

struct WriteSet {
    nodes: Vec<WriteNode>,
    edges: Vec<WriteEdge>,
    queries: Vec<Vec<f32>>,
}

fn parse_write_set(text: &str) -> WriteSet {
    let v: Value = serde_json::from_str(text).expect("write_set JSON parse");
    let nodes = v["nodes"]
        .as_array()
        .expect("nodes array")
        .iter()
        .map(|n| WriteNode {
            label: NodeLabel::from_str(n["label"].as_str().expect("node label")).expect("label"),
            key: n["key"].as_str().expect("node key").to_string(),
            props: props_from_json(&n["props"]),
            vector: n["vector_hex"].as_str().map(decode_hex),
        })
        .collect();
    let edges = v["edges"]
        .as_array()
        .expect("edges array")
        .iter()
        .map(|e| WriteEdge {
            from: NodeRef {
                label: NodeLabel::from_str(e["from_label"].as_str().expect("from_label"))
                    .expect("lbl"),
                key: e["from_key"].as_str().expect("from_key").to_string(),
            },
            to: NodeRef {
                label: NodeLabel::from_str(e["to_label"].as_str().expect("to_label")).expect("lbl"),
                key: e["to_key"].as_str().expect("to_key").to_string(),
            },
            label: EdgeLabel::from_str(e["label"].as_str().expect("edge label")).expect("elabel"),
            props: props_from_json(&e["props"]),
        })
        .collect();
    let queries = v["queries"]
        .as_array()
        .expect("queries array")
        .iter()
        .map(|q| decode_hex(q.as_str().expect("query hex")))
        .collect();
    WriteSet {
        nodes,
        edges,
        queries,
    }
}

// ─────────────────────────── 写后读回（Store::execute 主路径） ───────────────────────────

fn prop_to_json(v: &PropValue) -> Value {
    match v {
        PropValue::Str(s) => json!(s),
        PropValue::Int(i) => json!(i),
        PropValue::Float(f) => json!(f),
        PropValue::Bool(b) => json!(b),
        PropValue::Null => Value::Null,
    }
}

fn props_to_json(props: &Props) -> Value {
    let mut m = serde_json::Map::new();
    for (k, v) in props {
        m.insert(k.clone(), prop_to_json(v));
    }
    Value::Object(m)
}

fn run(copy_dir: &Path, ws: &WriteSet) -> Result<Value, String> {
    let mut store = OverGraphStore::open_dense(copy_dir).map_err(|e| e.to_string())?;

    // 写集施加（节点 + 边，Store::execute 直执行路径）。
    for n in &ws.nodes {
        store
            .execute(&Query::UpsertNode {
                label: n.label,
                key: n.key.clone(),
                props: n.props.clone(),
                dense_vector: n.vector.clone(),
            })
            .map_err(|e| e.to_string())?;
    }
    for e in &ws.edges {
        store
            .execute(&Query::UpsertEdge {
                from: e.from.clone(),
                to: e.to.clone(),
                label: e.label.clone(),
                props: e.props.clone(),
            })
            .map_err(|e| e.to_string())?;
    }

    // ── 面 1：全 label 节点计数（`CountNodes{Some(label)}`；边计数见漂移 W7） ──
    let mut node_counts = BTreeMap::new();
    for l in NodeLabel::ALL {
        match store.execute(&Query::CountNodes { label: Some(l) }) {
            Ok(QueryResult::Count(n)) => {
                node_counts.insert(l.as_str().to_string(), n);
            }
            // 夹具可能缺某些 label；缺 label 引擎返回 0（与 Python 一致）。
            Ok(_) | Err(_) => {
                node_counts.insert(l.as_str().to_string(), 0);
            }
        }
    }
    // 边总数（漂移 W7：冻结 Query 无「按 label 边计数」变体，仅 `stats().edge_count`
    // 提供总数；Python 侧以 sum(count_edges_by_label) 对拍总数）。
    let edge_count_total = store.stats().map_err(|e| e.to_string())?.edge_count;

    // ── 面 2：写集节点读回（key + props） ──
    let mut written_node_keys: Vec<String> = Vec::new();
    let mut written_node_props: BTreeMap<String, Value> = BTreeMap::new();
    for n in &ws.nodes {
        match store.execute(&Query::GetNode {
            label: n.label,
            key: n.key.clone(),
        }) {
            Ok(QueryResult::Nodes(vec)) => {
                for (nr, props) in vec {
                    written_node_keys.push(nr.key.clone());
                    written_node_props.insert(nr.key.clone(), props_to_json(&props));
                }
            }
            Ok(QueryResult::Empty) => {} // 节点未落库 → key 缺失（对比时暴露）
            Ok(_) | Err(_) => {}
        }
    }
    written_node_keys.sort();
    written_node_keys.dedup();

    // ── 面 3：写集边读回（三元组 + props） ──
    let mut written_edge_triples: Vec<(String, String, String)> = Vec::new();
    let mut written_edge_props: BTreeMap<String, Value> = BTreeMap::new();
    for e in &ws.edges {
        let label_str = e.label.as_str();
        if let Ok(QueryResult::Edges(edges)) = store.execute(&Query::GetEdges {
            node: e.from.clone(),
            label: Some(e.label.clone()),
        }) {
            for edge in edges {
                if edge.to.key == e.to.key && edge.label.as_str() == label_str {
                    let triple = (
                        edge.from.key.clone(),
                        edge.to.key.clone(),
                        label_str.clone(),
                    );
                    written_edge_triples.push(triple.clone());
                    written_edge_props.insert(
                        format!("{}|{}|{}", triple.0, triple.1, triple.2),
                        props_to_json(&edge.props),
                    );
                }
            }
        }
    }
    written_edge_triples.sort();
    written_edge_triples.dedup();

    // ── 面 4：向量 top-k（helper，label_filter=[EpisodeNode]，ef_search=64） ──
    let mut vector_topk: Vec<Value> = Vec::new();
    for q in &ws.queries {
        let hits = store
            .vector_search_dense(q, 10, Some(&[NodeLabel::EpisodeNode]))
            .map_err(|e| e.to_string())?;
        vector_topk.push(json!({
            "keys": hits.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(),
            "scores": hits.iter().map(|(_, s)| s).collect::<Vec<_>>(),
        }));
    }

    let _ = store.close();

    Ok(json!({
        "node_counts": node_counts,
        "edge_count_total": edge_count_total,
        "written_node_keys": written_node_keys,
        "written_node_props": written_node_props,
        "written_edge_triples": written_edge_triples.iter().map(|(a, b, c)| vec![a, b, c]).collect::<Vec<_>>(),
        "written_edge_props": written_edge_props,
        "vector_topk": vector_topk,
    }))
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 3 {
        eprintln!("usage: rw_parity <copy_dir> <write_set_json>");
        return ExitCode::from(2);
    }
    let copy_dir = Path::new(&args[1]);
    if shm_store_overgraph::is_production_path(copy_dir) {
        eprintln!("refuse: 生产 data/ 路径 {}，拒绝打开", copy_dir.display());
        return ExitCode::from(5);
    }
    let ws_text = match fs::read_to_string(&args[2]) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("read write_set failed: {e}");
            return ExitCode::from(3);
        }
    };
    let ws = parse_write_set(&ws_text);
    match run(copy_dir, &ws) {
        Ok(side) => {
            println!("{}", serde_json::to_string(&side).expect("serialize"));
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("rw_parity failed: {e}");
            ExitCode::from(4)
        }
    }
}
