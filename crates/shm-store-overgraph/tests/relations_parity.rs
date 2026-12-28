//! R5-03 `relations` / `relations/neighbors` 对拍集成测试（TASK-20261228-19，design §5-A）。
//!
//! 读 golden（`fixtures/relations_parity.json`：合成夹具的 Python 真值 + fingerprint + write_set），
//! 在唯一 tmp 空 DB 上经冻结 `Store::execute` 施加写集（4 EntityNode + 6 REL 边），再用
//! `GetEdges`（出边）+ `IncomingEdges`（入边）重建 relations / neighbors，逐面断言 == golden
//! `python_side` 的固化子集（`confidence` ≤1e-6，其余精确）。
//!
//! - golden 缺失 → 响亮 skip；`fixture_fingerprint` 不符 → FAIL（漂移闸）。
//! - 漂移 D1：不读 `rels_json` 侧车；夹具不写侧车，Python `get_entity_relations` 返回的正是
//!   「空侧车 + 固化边」= 固化子集。
//! - 漂移 D2：Python GQL 返回序非确定；两侧统一按 `(dst_id, predicate)` 升序后比较。

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};
use shm_store::{
    EdgeLabel, EdgeRef, NodeLabel, NodeRef, PropValue, Props, Query, QueryResult, Store, StoreError,
};
use shm_store_overgraph::OverGraphStore;

// ─────────────────────────── 路径 ───────────────────────────

fn golden_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("relations_parity.json")
}

fn read_golden_or_skip() -> Option<Value> {
    let gp = golden_path();
    if !gp.is_file() {
        eprintln!(
            "SKIP: 对拍 golden 缺失（{}），跳过 relations_parity。先跑 `python3 scripts/capture_relations_parity.py`。",
            gp.display()
        );
        return None;
    }
    Some(serde_json::from_str(&fs::read_to_string(&gp).expect("read golden")).expect("golden JSON"))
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

struct WsNode {
    label: NodeLabel,
    key: String,
    props: Props,
}

struct WsEdge {
    from: NodeRef,
    to: NodeRef,
    label: EdgeLabel,
    props: Props,
}

struct WriteSet {
    nodes: Vec<WsNode>,
    edges: Vec<WsEdge>,
}

fn parse_write_set(v: &Value) -> WriteSet {
    let nodes = v["nodes"]
        .as_array()
        .expect("write_set.nodes")
        .iter()
        .map(|n| WsNode {
            label: match n["label"].as_str().expect("node label") {
                "EntityNode" => NodeLabel::EntityNode,
                other => panic!("unexpected write_set node label: {other}"),
            },
            key: n["key"].as_str().expect("node key").to_string(),
            props: props_from_json(&n["props"]),
        })
        .collect();
    let edges = v["edges"]
        .as_array()
        .expect("write_set.edges")
        .iter()
        .map(|e| {
            let fl = match e["from_label"].as_str().expect("from_label") {
                "EntityNode" => NodeLabel::EntityNode,
                other => panic!("unexpected from_label: {other}"),
            };
            let tl = match e["to_label"].as_str().expect("to_label") {
                "EntityNode" => NodeLabel::EntityNode,
                other => panic!("unexpected to_label: {other}"),
            };
            let elabel_str = e["label"].as_str().expect("edge label");
            // 只接受 `REL_<pred>`（对拍集不含固定 label 边）。
            let pred = elabel_str
                .strip_prefix("REL_")
                .unwrap_or_else(|| panic!("expected REL_<pred> edge label, got {elabel_str}"));
            WsEdge {
                from: NodeRef {
                    label: fl,
                    key: e["from_key"].as_str().expect("from_key").to_string(),
                },
                to: NodeRef {
                    label: tl,
                    key: e["to_key"].as_str().expect("to_key").to_string(),
                },
                label: EdgeLabel::Rel(pred.to_string()),
                props: props_from_json(&e["props"]),
            }
        })
        .collect();
    WriteSet { nodes, edges }
}

fn apply_write_set(store: &mut OverGraphStore, ws: &WriteSet) {
    for n in &ws.nodes {
        store
            .execute(&Query::UpsertNode {
                label: n.label,
                key: n.key.clone(),
                props: n.props.clone(),
                dense_vector: None,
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

// ─────────────────────────── 读逻辑（镜像 shm_http::read_entity_relations / read_rel_neighbors） ───────────────────────────

/// 每向读边上限（对齐 Python 出/入各 `LIMIT 200`、neighbors 出边 `LIMIT 200`）。
const RELATION_EDGE_LIMIT: usize = 200;

fn read_edges(store: &mut OverGraphStore, query: &Query) -> Vec<EdgeRef> {
    match store.execute(query) {
        // 先 LIMIT 200 再按 predicate 过滤（镜像 `shm_http::read_relations` 消费侧截断）。
        Ok(QueryResult::Edges(edges)) => edges.into_iter().take(RELATION_EDGE_LIMIT).collect(),
        // 未知节点 → `resolve_node_id` 返 NotFound；对齐 Python `except` → 空（不 404/500）。
        Err(StoreError::NotFound(_)) => Vec::new(),
        other => panic!("unexpected query result: {other:?}"),
    }
}

/// 固化 REL 边 → `(predicate, confidence)`：只认 `EdgeLabel::Rel(_)` 且 `props["predicate"]`
/// 非空字符串；`confidence` 缺失/非数值 → 0.0。
fn rel_edge_pred_confidence(edge: &EdgeRef) -> Option<(String, f64)> {
    if !matches!(&edge.label, EdgeLabel::Rel(_)) {
        return None;
    }
    let pred = match edge.props.get("predicate") {
        Some(PropValue::Str(s)) if !s.is_empty() => s.clone(),
        _ => return None,
    };
    let confidence = match edge.props.get("confidence") {
        Some(PropValue::Float(f)) => *f,
        Some(PropValue::Int(i)) => *i as f64,
        _ => 0.0,
    };
    Some((pred, confidence))
}

fn recompute_relations(store: &mut OverGraphStore, entity_id: &str) -> Value {
    let node = NodeRef {
        label: NodeLabel::EntityNode,
        key: entity_id.to_string(),
    };
    let mut rels: BTreeMap<String, BTreeMap<String, (f64, bool)>> = BTreeMap::new();
    for edge in read_edges(
        store,
        &Query::GetEdges {
            node: node.clone(),
            label: None,
        },
    ) {
        if let Some((pred, confidence)) = rel_edge_pred_confidence(&edge) {
            rels.entry(pred)
                .or_default()
                .insert(edge.to.key.clone(), (confidence, false));
        }
    }
    for edge in read_edges(store, &Query::IncomingEdges { node, label: None }) {
        if let Some((pred, confidence)) = rel_edge_pred_confidence(&edge) {
            // 入边：dst = 源端点（`from`），覆盖同 (pred, dst) 槽位并标 direction="in"。
            rels.entry(pred)
                .or_default()
                .insert(edge.from.key.clone(), (confidence, true));
        }
    }
    let mut root = Map::new();
    for (pred, dsts) in rels {
        let mut dmap = Map::new();
        for (dst, (confidence, is_in)) in dsts {
            let mut smap = Map::new();
            smap.insert("confidence".to_string(), json!(confidence));
            smap.insert("solidified".to_string(), json!(true));
            if is_in {
                smap.insert("direction".to_string(), json!("in"));
            }
            dmap.insert(dst, Value::Object(smap));
        }
        root.insert(pred, Value::Object(dmap));
    }
    Value::Object(root)
}

fn recompute_neighbors(
    store: &mut OverGraphStore,
    entity_id: &str,
    predicates: Option<&[String]>,
) -> Value {
    let node = NodeRef {
        label: NodeLabel::EntityNode,
        key: entity_id.to_string(),
    };
    let mut out: Vec<(String, String, f64)> = Vec::new();
    for edge in read_edges(store, &Query::GetEdges { node, label: None }) {
        if let Some((pred, confidence)) = rel_edge_pred_confidence(&edge) {
            if predicates.is_some_and(|ps| !ps.is_empty() && !ps.iter().any(|p| p == &pred)) {
                continue;
            }
            out.push((edge.to.key.clone(), pred, confidence));
        }
    }
    out.sort_by(|a, b| (a.0.as_str(), a.1.as_str()).cmp(&(b.0.as_str(), b.1.as_str())));
    Value::Array(
        out.into_iter()
            .map(|(dst_id, predicate, confidence)| {
                json!({"dst_id": dst_id, "predicate": predicate, "confidence": confidence})
            })
            .collect(),
    )
}

// ─────────────────────────── 断言工具 ───────────────────────────

const CONF_TOL: f64 = 1e-6;

fn assert_relations_eq(computed: &Value, expected: &Value, entity_id: &str) {
    let c = computed
        .as_object()
        .unwrap_or_else(|| panic!("{entity_id}: computed not object"));
    let e = expected
        .as_object()
        .unwrap_or_else(|| panic!("{entity_id}: golden not object"));
    assert_eq!(
        c.keys().collect::<BTreeSet<_>>(),
        e.keys().collect::<BTreeSet<_>>(),
        "{entity_id}: predicate keys mismatch"
    );
    for (pred, e_slots) in e {
        let c_slots = c
            .get(pred)
            .and_then(Value::as_object)
            .unwrap_or_else(|| panic!("{entity_id}/{pred}: computed slot map missing"));
        let e_slots = e_slots.as_object().expect("golden slot map");
        assert_eq!(
            c_slots.keys().collect::<BTreeSet<_>>(),
            e_slots.keys().collect::<BTreeSet<_>>(),
            "{entity_id}/{pred}: dst keys mismatch"
        );
        for (dst, e_slot) in e_slots {
            let c_slot = c_slots.get(dst).expect("computed slot");
            // direction：出边无键（None），入边 "in"；精确匹配。
            assert_eq!(
                c_slot.get("direction"),
                e_slot.get("direction"),
                "{entity_id}/{pred}/{dst}: direction mismatch"
            );
            // solidified 恒 true。
            assert_eq!(
                c_slot.get("solidified").and_then(Value::as_bool),
                Some(true),
                "{entity_id}/{pred}/{dst}: solidified 必须 true"
            );
            assert_eq!(
                e_slot.get("solidified").and_then(Value::as_bool),
                Some(true),
                "{entity_id}/{pred}/{dst}: golden solidified 必须 true"
            );
            // confidence：容差 1e-6。
            let cc = c_slot["confidence"].as_f64().expect("computed confidence");
            let ec = e_slot["confidence"].as_f64().expect("golden confidence");
            assert!(
                (cc - ec).abs() <= CONF_TOL,
                "{entity_id}/{pred}/{dst}: confidence 超差 computed={cc} golden={ec}"
            );
        }
    }
}

fn assert_neighbors_eq(computed: &Value, expected: &Value, entity_id: &str) {
    let c = computed.as_array().expect("computed neighbors array");
    let e = expected.as_array().expect("golden neighbors array");
    assert_eq!(c.len(), e.len(), "{entity_id}: neighbors len mismatch");
    for (ci, ei) in c.iter().zip(e.iter()) {
        assert_eq!(ci["dst_id"], ei["dst_id"], "{entity_id}: dst_id mismatch");
        assert_eq!(
            ci["predicate"], ei["predicate"],
            "{entity_id}: predicate mismatch"
        );
        let cc = ci["confidence"].as_f64().expect("computed confidence");
        let ec = ei["confidence"].as_f64().expect("golden confidence");
        assert!(
            (cc - ec).abs() <= CONF_TOL,
            "{entity_id}: confidence 超差 computed={cc} golden={ec}"
        );
    }
}

fn entity_key_by_name(ws: &WriteSet, name: &str) -> String {
    ws.nodes
        .iter()
        .find(|n| n.props.get("name") == Some(&PropValue::Str(name.to_string())))
        .map(|n| n.key.clone())
        .unwrap_or_else(|| panic!("entity {name} not in write_set"))
}

// ─────────────────────────── 测试 ───────────────────────────

/// A#3/#4/#5/#6/#7/#8：两路由（relations / neighbors）对拍 == golden `python_side`。
#[test]
fn relations_parity_matches_python_golden() {
    let _g = common::db_guard();
    let Some(gj) = read_golden_or_skip() else {
        return;
    };

    // captured_at 必须 null（hermetic / 无墙钟）。
    assert!(
        gj.get("captured_at").map(Value::is_null).unwrap_or(false),
        "golden.captured_at 必须为 null"
    );

    // fingerprint 漂移闸：manifest_sha256 = sha256(规范化 write_set)。
    let fp = &gj["fixture_fingerprint"];
    let canonical = serde_json::to_string(&gj["write_set"]).expect("canonical write_set");
    assert_eq!(
        fp["manifest_sha256"].as_str().expect("manifest_sha256"),
        sha256_hex(canonical.as_bytes()),
        "fingerprint.manifest_sha256 不符（write_set 变了，重跑 capture_relations_parity.py）"
    );
    let ws = parse_write_set(&gj["write_set"]);
    assert_eq!(
        fp["node_count_open"].as_u64(),
        Some(ws.nodes.len() as u64),
        "fingerprint.node_count_open 必须 == write_set 实体数"
    );
    assert_eq!(
        fp["node_count_segments"].as_u64(),
        Some(1),
        "fingerprint.node_count_segments 必须 == 1（合成夹具 close 后 1 段）"
    );

    // 唯一 tmp 空 DB 施加写集。
    let dir = common::fresh_dir("relations_parity");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense fresh");
    apply_write_set(&mut store, &ws);

    // A#3/#4/#5：逐实体 relations 面（含入边 direction="in"、出边无 direction、confidence 容差）。
    let golden_relations = gj["python_side"]["relations"]
        .as_object()
        .expect("python_side.relations");
    for (entity_id, expected) in golden_relations {
        let computed = recompute_relations(&mut store, entity_id);
        assert_relations_eq(&computed, expected, entity_id);
    }

    // A#6/#7/#8：neighbors 面（["LIKES"] 只含 LIKES；None 不过滤；未知实体 []）。
    for q in gj["python_side"]["neighbors"]
        .as_array()
        .expect("python_side.neighbors")
    {
        let entity_id = q["entity_id"].as_str().expect("entity_id");
        let predicates: Option<Vec<String>> = q["predicates"].as_array().map(|a| {
            a.iter()
                .map(|v| v.as_str().expect("predicate").to_string())
                .collect()
        });
        let computed = recompute_neighbors(&mut store, entity_id, predicates.as_deref());
        assert_neighbors_eq(&computed, &q["neighbors"], entity_id);
    }

    // A#8：未知 entity → relations `{}` / neighbors `[]`（不 Err/404）。
    assert_eq!(recompute_relations(&mut store, "ent_unknown"), json!({}));
    assert_eq!(
        recompute_neighbors(&mut store, "ent_unknown", None),
        json!([])
    );

    // D2 自证：Alice 的 neighbors 已按 (dst_id, predicate) 升序（两侧同排序后对拍）。
    let alice = entity_key_by_name(&ws, "Alice");
    let alice_neighbors = recompute_neighbors(&mut store, &alice, None);
    let keys: Vec<(String, String)> = alice_neighbors
        .as_array()
        .expect("array")
        .iter()
        .map(|n| {
            (
                n["dst_id"].as_str().unwrap().to_string(),
                n["predicate"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(keys, sorted, "neighbors 必须按 (dst_id, predicate) 升序");

    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

/// A#2：fingerprint 闸能抓 write_set 漂移（改一条边 confidence → 摘要必不同）。
#[test]
fn fingerprint_gate_catches_write_set_drift() {
    let Some(gj) = read_golden_or_skip() else {
        return;
    };
    let recorded = gj["fixture_fingerprint"]["manifest_sha256"]
        .as_str()
        .expect("manifest_sha256")
        .to_string();
    let mut drifted = gj["write_set"].clone();
    drifted["edges"][0]["props"]["confidence"] = json!(0.91);
    let drifted_hash = sha256_hex(
        serde_json::to_string(&drifted)
            .expect("canonical")
            .as_bytes(),
    );
    assert_ne!(
        drifted_hash, recorded,
        "fingerprint 闸失效：改写 write_set 后 manifest_sha256 不应仍等于 golden 记录值"
    );
    // 未改写时必须相等（否则闸本身坏了）。
    let clean = serde_json::to_string(&gj["write_set"]).expect("canonical");
    assert_eq!(sha256_hex(clean.as_bytes()), recorded);
}

/// 测试内置 SHA-256 自检（与 Python hashlib 同算法；防手写实现错误）。
#[test]
fn sha256_known_vector() {
    assert_eq!(
        sha256_hex(b"abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(
        sha256_hex(b""),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
}

/// A#10：`IncomingEdges` 只返回 `from` 指向被查节点的边（方向不混入出边）。
#[test]
fn incoming_edges_only_return_edges_pointing_to_node() {
    let _g = common::db_guard();
    let Some(gj) = read_golden_or_skip() else {
        return;
    };
    let ws = parse_write_set(&gj["write_set"]);
    let alice_key = entity_key_by_name(&ws, "Alice");
    let bob_key = entity_key_by_name(&ws, "Bob");
    let carol_key = entity_key_by_name(&ws, "Carol");
    let dave_key = entity_key_by_name(&ws, "Dave");
    let alice = NodeRef {
        label: NodeLabel::EntityNode,
        key: alice_key.clone(),
    };

    let dir = common::fresh_dir("relations_incoming");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense fresh");
    apply_write_set(&mut store, &ws);

    // Alice 入边：Bob→Alice LIKES(0.3)、Carol→Alice WORKS_WITH(0.7)、Dave→Alice LIKES(0.2)。
    let incoming = match store
        .execute(&Query::IncomingEdges {
            node: alice.clone(),
            label: None,
        })
        .expect("IncomingEdges")
    {
        QueryResult::Edges(edges) => edges,
        other => panic!("expected Edges, got {other:?}"),
    };
    assert_eq!(incoming.len(), 3, "Alice 应有 3 条入边");
    for e in &incoming {
        assert_eq!(e.to, alice, "入边 EdgeRef.to 必须是被查节点");
        assert_ne!(
            e.from, alice,
            "入边 EdgeRef.from 必须是源端点（≠ 被查节点）"
        );
    }
    let froms: BTreeSet<String> = incoming.iter().map(|e| e.from.key.clone()).collect();
    assert_eq!(
        froms,
        BTreeSet::from([bob_key.clone(), carol_key.clone(), dave_key.clone()]),
        "Alice 入边源端点集合不符"
    );

    // 出边（GetEdges）只含 Alice→Bob / Alice→Carol（2 条），不含入边。
    let outgoing = match store
        .execute(&Query::GetEdges {
            node: alice.clone(),
            label: None,
        })
        .expect("GetEdges")
    {
        QueryResult::Edges(edges) => edges,
        other => panic!("expected Edges, got {other:?}"),
    };
    assert_eq!(outgoing.len(), 2, "Alice 应有 2 条出边");
    for e in &outgoing {
        assert_eq!(e.from, alice, "出边 EdgeRef.from 必须是被查节点");
        assert_ne!(e.to, alice);
    }
    let tos: BTreeSet<String> = outgoing.iter().map(|e| e.to.key.clone()).collect();
    assert_eq!(
        tos,
        BTreeSet::from([bob_key.clone(), carol_key.clone()]),
        "Alice 出边目标集合不符"
    );

    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

/// A#9：重复 `UpsertEdge` 同三元组幂等（`get_edge_by_triple` 守卫，不重复建边）。
#[test]
fn duplicate_upsert_edge_triple_is_idempotent() {
    let _g = common::db_guard();
    let dir = common::fresh_dir("relations_idem");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense fresh");

    let a = NodeRef {
        label: NodeLabel::EntityNode,
        key: "ent_a".to_string(),
    };
    let b = NodeRef {
        label: NodeLabel::EntityNode,
        key: "ent_b".to_string(),
    };
    for n in [&a, &b] {
        store
            .execute(&Query::UpsertNode {
                label: NodeLabel::EntityNode,
                key: n.key.clone(),
                props: Props::new(),
                dense_vector: None,
            })
            .expect("upsert node");
    }
    let mut props = Props::new();
    props.insert("predicate".to_string(), PropValue::Str("LIKES".to_string()));
    props.insert("confidence".to_string(), PropValue::Float(0.8));
    let edge = Query::UpsertEdge {
        from: a.clone(),
        to: b.clone(),
        label: EdgeLabel::Rel("LIKES".to_string()),
        props,
    };
    store.execute(&edge).expect("upsert edge #1");
    store.execute(&edge).expect("upsert edge #2 (幂等)");

    let edges = match store
        .execute(&Query::GetEdges {
            node: a.clone(),
            label: None,
        })
        .expect("GetEdges")
    {
        QueryResult::Edges(edges) => edges,
        other => panic!("expected Edges, got {other:?}"),
    };
    assert_eq!(edges.len(), 1, "重复 UpsertEdge 同三元组不得重复建边");

    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

/// B1：`IncomingEdges` 的 `NeighborOptions.limit = Some(200)`（对齐 Python 入边 `LIMIT 200`）。
#[test]
fn incoming_edges_are_limited_to_200() {
    let _g = common::db_guard();
    let dir = common::fresh_dir("relations_in_limit");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense fresh");

    let target = NodeRef {
        label: NodeLabel::EntityNode,
        key: "ent_target".to_string(),
    };
    store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EntityNode,
            key: target.key.clone(),
            props: Props::new(),
            dense_vector: None,
        })
        .expect("upsert target");
    for i in 0..250 {
        let key = format!("ent_src_{i:03}");
        store
            .execute(&Query::UpsertNode {
                label: NodeLabel::EntityNode,
                key: key.clone(),
                props: Props::new(),
                dense_vector: None,
            })
            .expect("upsert src");
        let mut props = Props::new();
        props.insert("predicate".to_string(), PropValue::Str("LIKES".to_string()));
        props.insert("confidence".to_string(), PropValue::Float(0.5));
        store
            .execute(&Query::UpsertEdge {
                from: NodeRef {
                    label: NodeLabel::EntityNode,
                    key,
                },
                to: target.clone(),
                label: EdgeLabel::Rel("LIKES".to_string()),
                props,
            })
            .expect("upsert edge");
    }

    let incoming = match store
        .execute(&Query::IncomingEdges {
            node: target.clone(),
            label: None,
        })
        .expect("IncomingEdges")
    {
        QueryResult::Edges(edges) => edges,
        other => panic!("expected Edges, got {other:?}"),
    };
    assert_eq!(
        incoming.len(),
        200,
        "入边超过 200 条必须截断到 200（Python 入边 LIMIT 200）"
    );
    for e in &incoming {
        assert_eq!(e.to, target);
        assert_ne!(e.from, target);
    }

    drop(store);
    let _ = fs::remove_dir_all(&dir);
}

// ─────────────────────────── 测试内置 SHA-256（零新依赖） ───────────────────────────

/// 标准 SHA-256（FIPS 180-4）→ 64 位小写十六进制。仅测试用：对拍 `manifest_sha256`
/// 与 Python `hashlib.sha256` 对齐，避免为测试新增/改动依赖。
fn sha256_hex(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64) * 8;
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    let (msg_chunks, _) = msg.as_chunks::<64>();
    for chunk in msg_chunks {
        let mut w = [0u32; 64];
        for (i, c) in chunk.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes(*c);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (slot, v) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *slot = slot.wrapping_add(v);
        }
    }
    h.iter().map(|v| format!("{v:08x}")).collect()
}
