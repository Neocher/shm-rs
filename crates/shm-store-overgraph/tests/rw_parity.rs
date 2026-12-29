//! R1 读写对拍集成测试（TASK-20261228-07，design §8 断言 + 孔明 A 的 W5 漂移断言）。
//!
//! 读 golden（`fixtures/rw_parity.json`：Python 侧真值 + fingerprint + write_set），
//! 把夹具 `cp -a` 到唯一 tmp 副本，经冻结 `Store::execute` 施加写集、读回，逐面断言
//! == golden 的 `python_side`。夹具/golden 缺失 → 响亮 skip；fingerprint 不符 → FAIL。
//!
//! - 向量面走 `OverGraphStore::vector_search_dense`（label_filter=[EpisodeNode]，漂移 W5）。
//! - 边计数面只比总数（`stats().edge_count`），因冻结 `Query` 无按 label 边计数（漂移 W7）。
//! - 事务路径（begin_tx→stage→commit）与直执行路径写后状态一致（断言 #9）。

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};
use shm_store::{
    EdgeLabel, IndexId, NodeLabel, NodeRef, PropValue, Props, Query, QueryResult, Store,
    Transaction,
};
use shm_store_overgraph::OverGraphStore;

static COUNTER: AtomicUsize = AtomicUsize::new(0);

// ─────────────────────────── 路径 / 夹具 ───────────────────────────

fn fixture_root() -> PathBuf {
    if let Ok(dir) = std::env::var("SHM_FIXTURE_DIR") {
        return PathBuf::from(dir);
    }
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("target")
        .join("fixtures")
}

fn golden_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("rw_parity.json")
}

/// 唯一 tmp 目录（夹具副本落点）。
fn fresh_dir(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "shm_rw_parity_{}_{}_{}",
        std::process::id(),
        name,
        n
    ));
    assert!(
        !common::is_production_path(&dir),
        "夹具副本必须落在 tmp，不得指向生产 data/"
    );
    dir
}

fn copy_dir_recursive(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).expect("create dst");
    for entry in fs::read_dir(src).expect("read_dir src") {
        let entry = entry.expect("dir entry");
        let from = entry.path();
        let to = dst.join(entry.file_name());
        if from.is_dir() {
            copy_dir_recursive(&from, &to);
        } else {
            fs::copy(&from, &to).expect("copy file");
        }
    }
}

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

struct WriteNode {
    label: NodeLabel,
    key: String,
    props: Props,
    vector: Option<Vec<f32>>,
}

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

fn parse_write_set(v: &Value) -> WriteSet {
    let nodes = v["nodes"]
        .as_array()
        .expect("nodes")
        .iter()
        .map(|n| WriteNode {
            label: NodeLabel::from_str(n["label"].as_str().expect("label")).expect("node label"),
            key: n["key"].as_str().expect("key").to_string(),
            props: props_from_json(&n["props"]),
            vector: n["vector_hex"].as_str().map(decode_hex),
        })
        .collect();
    let edges = v["edges"]
        .as_array()
        .expect("edges")
        .iter()
        .map(|e| WriteEdge {
            from: NodeRef {
                label: NodeLabel::from_str(e["from_label"].as_str().expect("fl")).expect("lbl"),
                key: e["from_key"].as_str().expect("fk").to_string(),
            },
            to: NodeRef {
                label: NodeLabel::from_str(e["to_label"].as_str().expect("tl")).expect("lbl"),
                key: e["to_key"].as_str().expect("tk").to_string(),
            },
            label: EdgeLabel::from_str(e["label"].as_str().expect("el")).expect("edge label"),
            props: props_from_json(&e["props"]),
        })
        .collect();
    let queries = v["queries"]
        .as_array()
        .expect("queries")
        .iter()
        .map(|q| decode_hex(q.as_str().expect("query hex")))
        .collect();
    WriteSet {
        nodes,
        edges,
        queries,
    }
}

// ─────────────────────────── 施加写集 + 读回（Store::execute 主路径） ───────────────────────────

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

/// 施加写集（节点/边 upsert 循环，冻结 `Store::execute` 直执行路径）。
fn apply_write_set(store: &mut OverGraphStore, ws: &WriteSet) {
    for n in &ws.nodes {
        store
            .execute(&Query::UpsertNode {
                label: n.label,
                key: n.key.clone(),
                props: n.props.clone(),
                dense_vector: n.vector.clone(),
            })
            .expect("upsert node");
    }
    for e in &ws.edges {
        store
            .execute(&Query::UpsertEdge {
                from: e.from.clone(),
                to: e.to.clone(),
                label: e.label.clone(),
                props: e.props.clone(),
            })
            .expect("upsert edge");
    }
}

/// 只读读回写后状态（**不含任何 upsert**），产出与 golden `python_side` 同结构的
/// Rust 侧真值。事务路径（B1）commit 后只调本函数，绝不重放写集。
fn read_side(store: &mut OverGraphStore, ws: &WriteSet) -> Value {
    let mut node_counts = BTreeMap::new();
    for l in NodeLabel::ALL {
        let n = match store.execute(&Query::CountNodes { label: Some(l) }) {
            Ok(QueryResult::Count(n)) => n,
            _ => 0,
        };
        node_counts.insert(l.as_str().to_string(), n);
    }
    let edge_count_total = store.stats().expect("stats").edge_count;

    let mut written_node_keys: Vec<String> = Vec::new();
    let mut written_node_props: BTreeMap<String, Value> = BTreeMap::new();
    for n in &ws.nodes {
        if let Ok(QueryResult::Nodes(vec)) = store.execute(&Query::GetNode {
            label: n.label,
            key: n.key.clone(),
        }) {
            for (nr, props) in vec {
                written_node_keys.push(nr.key.clone());
                written_node_props.insert(nr.key.clone(), props_to_json(&props));
            }
        }
    }
    written_node_keys.sort();
    written_node_keys.dedup();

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

    let mut vector_topk: Vec<Value> = Vec::new();
    for q in &ws.queries {
        let hits = store
            .vector_search_dense(q, 10, Some(&[NodeLabel::EpisodeNode]))
            .expect("vector_search_dense");
        vector_topk.push(json!({
            "keys": hits.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(),
            "scores": hits.iter().map(|(_, s)| s).collect::<Vec<_>>(),
        }));
    }

    json!({
        "node_counts": node_counts,
        "edge_count_total": edge_count_total,
        "written_node_keys": written_node_keys,
        "written_node_props": written_node_props,
        "written_edge_triples": written_edge_triples.iter().map(|(a,b,c)| vec![a,b,c]).collect::<Vec<_>>(),
        "written_edge_props": written_edge_props,
        "vector_topk": vector_topk,
    })
}

/// 施加写集 + 读回（直执行路径 == apply + read）。
fn recompute_side(store: &mut OverGraphStore, ws: &WriteSet) -> Value {
    apply_write_set(store, ws);
    read_side(store, ws)
}

/// 逐面断言 Rust 侧 == golden python_side（向量 score ≤1e-6，其余精确）。
fn assert_side_equal(rust_side: &Value, python_side: &Value) {
    for key in [
        "node_counts",
        "edge_count_total",
        "written_node_keys",
        "written_node_props",
        "written_edge_triples",
        "written_edge_props",
    ] {
        assert_eq!(&rust_side[key], &python_side[key], "面 {key} 不一致");
    }
    let rv = rust_side["vector_topk"].as_array().expect("vector_topk");
    let pv = python_side["vector_topk"].as_array().expect("vector_topk");
    assert_eq!(rv.len(), pv.len(), "vector_topk 查询数");
    for (r, p) in rv.iter().zip(pv.iter()) {
        assert_eq!(r["keys"], p["keys"], "向量 top-k key 顺序不一致");
        let rs = r["scores"].as_array().expect("rscores");
        let ps = p["scores"].as_array().expect("pscores");
        assert_eq!(rs.len(), ps.len(), "向量 score 数");
        for (a, b) in rs.iter().zip(ps.iter()) {
            let (a, b) = (a.as_f64().unwrap(), b.as_f64().unwrap());
            assert!((a - b).abs() <= 1e-6, "向量 score 超差：{a} vs {b}");
        }
    }
}

// ─────────────────────────── 测试 ───────────────────────────

#[test]
fn rw_parity_matches_python_golden() {
    let root = fixture_root();
    let db_dir = root.join("shm_overgraph_db");
    let manifest_path = root.join("prod_fixture_manifest.json");
    let golden_fp = golden_path();

    // #10a 夹具或 golden 缺失 → 响亮 skip。
    if !db_dir.join("manifest.current").is_file() || !manifest_path.is_file() {
        eprintln!(
            "SKIP: 生产库副本夹具缺失（{} / {}），跳过 rw_parity。先跑 `python3 scripts/capture_prod_fixture.py`。",
            db_dir.display(),
            manifest_path.display()
        );
        return;
    }
    if !golden_fp.is_file() {
        eprintln!(
            "SKIP: 对拍 golden 缺失（{}），跳过 rw_parity。先跑 `python3 scripts/capture_rw_parity.py`。",
            golden_fp.display()
        );
        return;
    }

    let golden_text = fs::read_to_string(&golden_fp).expect("read golden");
    let gj: Value = serde_json::from_str(&golden_text).expect("golden JSON");

    // #11 captured_at 必须 null（hermetic / 无墙钟）。
    assert!(
        gj.get("captured_at").map(|v| v.is_null()).unwrap_or(false),
        "golden.captured_at 必须为 null"
    );
    // #10b ef_search 锁定 64。
    assert_eq!(
        gj["ef_search"].as_u64(),
        Some(64),
        "golden.ef_search 必须 == 64"
    );

    // #10c fingerprint 闸：golden 记录必须 == 当前夹具 manifest。
    let mj: Value =
        serde_json::from_str(&fs::read_to_string(&manifest_path).expect("read manifest"))
            .expect("manifest JSON");
    let fp = &gj["fixture_fingerprint"];
    assert_eq!(
        fp["manifest_sha256"], mj["source_manifest_sha256"],
        "fingerprint.manifest_sha256 不符（夹具变了，重跑 capture_prod_fixture.py + capture_rw_parity.py）"
    );
    assert_eq!(
        fp["node_count_open"], mj["node_count_open"],
        "fingerprint.node_count_open 不符"
    );
    assert_eq!(
        fp["node_count_segments"], mj["node_count_segments"],
        "fingerprint.node_count_segments 不符"
    );

    let ws = parse_write_set(&gj["write_set"]);
    let python_side = &gj["python_side"];

    // 源守卫（B2/P4）：夹具源不得落在生产 data/ 下（目的地 fresh_dir 已守卫）。
    assert!(
        !common::is_production_path(&db_dir),
        "夹具源不得落在生产 data/ 下：{}",
        db_dir.display()
    );

    // 夹具 → 唯一 tmp 副本（夹具本体只读，写集施加在副本上）。
    let copy = fresh_dir("fixture_copy");
    copy_dir_recursive(&db_dir, &copy);
    let mut store = OverGraphStore::open_dense(&copy).expect("open_dense copy");

    let rust_side = recompute_side(&mut store, &ws);

    // #1/#3/#4/#5/#6/#8 逐面断言。
    assert_side_equal(&rust_side, python_side);

    // #2 CountNodes{None}（node_count() 近似 live）只进漂移表不判 fail：
    // 计算二者，记录「不保证相等」（W1），仅断言两者都能取到值（>0）。
    let live = match store.execute(&Query::CountNodes { label: None }) {
        Ok(QueryResult::Count(n)) => n,
        _ => panic!("CountNodes{{None}} 必须返回计数"),
    };
    let per_label_sum: usize = NodeLabel::ALL
        .iter()
        .map(
            |l| match store.execute(&Query::CountNodes { label: Some(*l) }) {
                Ok(QueryResult::Count(n)) => n,
                _ => 0,
            },
        )
        .sum();
    // W1：live 计数 ≠ per-label 求和（夹具含 WAL 重放差异），只记录不判 fail。
    eprintln!(
        "W1 drift: CountNodes{{None}}={live} != per_label_sum={per_label_sum}（live 近似，不判 fail）"
    );
    assert!(live > 0, "live 计数应 > 0");
    assert_ne!(
        live, per_label_sum,
        "W1 漂移失效：CountNodes{{None}}({live}) == per-label 求和({per_label_sum})，\
         夹具或计数口径已变，更新漂移说明（SDD-002 §6 W1）"
    );

    // #9 事务路径（begin_tx→stage→commit）写后状态 == 直执行路径。
    let copy2 = fresh_dir("tx_copy");
    copy_dir_recursive(&db_dir, &copy2);
    let mut store2 = OverGraphStore::open_dense(&copy2).expect("open_dense copy2");
    let mut ops = Vec::new();
    for n in &ws.nodes {
        ops.push(Query::UpsertNode {
            label: n.label,
            key: n.key.clone(),
            props: n.props.clone(),
            dense_vector: n.vector.clone(),
        });
    }
    for e in &ws.edges {
        ops.push(Query::UpsertEdge {
            from: e.from.clone(),
            to: e.to.clone(),
            label: e.label.clone(),
            props: e.props.clone(),
        });
    }
    let mut tx = store2.begin_tx().expect("begin_tx");
    tx.stage(ops).expect("stage");
    tx.commit().expect("commit");
    // B1：commit 后只读读回（read_side 不含任何 upsert），绝不重放写集——
    // 事务路径写丢了什么，tx_side 就直接与 python_side 不一致而 FAIL。
    let tx_side = read_side(&mut store2, &ws);
    assert_side_equal(&tx_side, python_side);

    drop(store);
    drop(store2);
    let _ = fs::remove_dir_all(&copy);
    let _ = fs::remove_dir_all(&copy2);
}

/// W5 漂移（孔明 A）：冻结 `Query::VectorSearch`（label_filter=None）与
/// `vector_search_dense`（[EpisodeNode]）在夹具上（含 CommunityNode 向量）发散。
/// 用 golden 的 query 0 验证：两者 top-k 不同（冻结 Query 无 label_filter，故发散）。
#[test]
fn vector_search_label_filter_drift_is_real() {
    let root = fixture_root();
    let db_dir = root.join("shm_overgraph_db");
    let golden_fp = golden_path();
    if !db_dir.join("manifest.current").is_file() || !golden_fp.is_file() {
        eprintln!("SKIP: 夹具或 golden 缺失，跳过 drift 断言");
        return;
    }
    // 源守卫（B2）：夹具源不得落在生产 data/ 下。
    assert!(
        !common::is_production_path(&db_dir),
        "夹具源不得落在生产 data/ 下：{}",
        db_dir.display()
    );
    let gj: Value =
        serde_json::from_str(&fs::read_to_string(&golden_fp).expect("read golden")).expect("json");
    let q0 = decode_hex(gj["write_set"]["queries"][0].as_str().expect("query 0 hex"));

    // 在 tmp 副本上跑（夹具本体只读，绝不直接打开；P5）。
    let copy = fresh_dir("drift");
    copy_dir_recursive(&db_dir, &copy);
    let mut store = OverGraphStore::open_dense(&copy).expect("open_dense copy");
    // 冻结路径：label_filter=None（execute(VectorSearch)）。
    let all_hits = match store
        .execute(&Query::VectorSearch {
            index: IndexId("dense".to_string()),
            query: q0.clone(),
            k: 10,
        })
        .expect("execute VectorSearch")
    {
        QueryResult::VectorHits(h) => h.into_iter().map(|(k, _)| k).collect::<Vec<_>>(),
        other => panic!("期望 VectorHits，得 {other:?}"),
    };
    // helper 路径：label_filter=[EpisodeNode]。
    let ep_hits = store
        .vector_search_dense(&q0, 10, Some(&[NodeLabel::EpisodeNode]))
        .expect("vector_search_dense")
        .into_iter()
        .map(|(k, _)| k)
        .collect::<Vec<_>>();
    assert_ne!(
        all_hits, ep_hits,
        "W5 漂移：execute(VectorSearch)（label_filter=None）应 != vector_search_dense([EpisodeNode])，\
         实测两者 top-k 相同，说明夹具无非 EpisodeNode 向量或断言失效"
    );
    drop(store);
    let _ = fs::remove_dir_all(&copy);
}

/// #7 幂等边：重复 upsert 同三元组不重复计数（`get_edge_by_triple` 守卫，store.rs P5）。
#[test]
fn edge_upsert_is_idempotent() {
    let _g = common::db_guard();
    let dir = fresh_dir("idem");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");
    store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: "a".to_string(),
            props: BTreeMap::new(),
            dense_vector: None,
        })
        .unwrap();
    store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: "b".to_string(),
            props: BTreeMap::new(),
            dense_vector: None,
        })
        .unwrap();
    let edge = Query::UpsertEdge {
        from: NodeRef {
            label: NodeLabel::EpisodeNode,
            key: "a".to_string(),
        },
        to: NodeRef {
            label: NodeLabel::EpisodeNode,
            key: "b".to_string(),
        },
        label: EdgeLabel::Mentions,
        props: BTreeMap::new(),
    };
    store.execute(&edge).unwrap();
    let c1 = store.stats().unwrap().edge_count;
    store.execute(&edge).unwrap(); // 重复 upsert 同三元组
    let c2 = store.stats().unwrap().edge_count;
    assert_eq!(
        c1, c2,
        "重复 upsert 同三元组不得重复计数（get_edge_by_triple 守卫缺失）"
    );
    assert_eq!(c1, 1, "两条节点 + 一条 MENTIONS 边应恰好 1 条边");
    drop(store);
    let _ = fs::remove_dir_all(&dir);
}
