//! TASK-20261228-19 — R5-03 `GET /ontology/entity/{entity_id}/relations` +
//! `GET /ontology/entity/{entity_id}/relations/neighbors`（design §5-B #11–#18）。
//!
//! 断言：
//! - #11 默认 `InMemoryStoreBackend` → 两路由 503 `{"detail":"Not supported by backend"}`。
//! - #12 fake backend 返回确定性 relations → 200 + 形状 `{pred:{dst:{confidence,solidified:true,direction?}}}`。
//! - #13 `predicates="a, b"` → 解析为 `["a","b"]` + 只含 a/b。
//! - #14 `predicates=""` / 缺参 → 不过滤（None）。
//! - #15 `predicates="a,"` → 解析为 `["a",""]` + 只含 a。
//! - #16 neighbors 响应 `{"entity_id":..., "neighbors":[...]}` 且 `entity_id` 回显。
//! - #17 `confidence` 缺失边 → 0.0（`read_entity_relations` / `read_rel_neighbors`）。
//! - #18 `predicate` 缺失/空 → 跳过（不产生空 pred 邻居/关系）。
//!
//! 另：`read_entity_relations` 合并顺序（出边先、入边覆盖且 `direction="in"`）。
//!
//! hermetic：纯内存 fake backend / fake Store；不起 socket、不碰 DB 文件。

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use serde_json::Value;
use shm_http::{
    AppContext, Clock, EntityRelationSlot, EntityRelations, FixedClock, HttpConfig, HttpRequest,
    HttpResponse, InMemoryRetrievalBackend, InMemoryStoreBackend, InMemoryWriterBackend,
    RateLimitConfig, RateLimiter, RelNeighbor, StoreBackend, TokenInfo, WorkingMemory, handle,
    read_entity_relations, read_rel_neighbors,
};
use shm_store::{
    EdgeLabel, EdgeRef, NodeLabel, NodeRef, PropValue, Props, Query, QueryResult, Store,
    StoreError, StoreStats,
};

// ─────────────────────────── 公共 fixture ───────────────────────────

fn admin_cfg() -> HttpConfig {
    let mut cfg = HttpConfig::default();
    cfg.auth.tokens.insert(
        "secret".to_string(),
        TokenInfo {
            scope: "admin".to_string(),
        },
    );
    cfg.rate_limit = RateLimitConfig {
        window: 60,
        max: 100_000,
        retry_after: 60,
    };
    cfg
}

fn clock() -> Arc<dyn Clock> {
    Arc::new(FixedClock::new(0))
}

fn make_ctx(store: Box<dyn StoreBackend>) -> AppContext {
    AppContext {
        store,
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(admin_cfg().rate_limit, clock()),
        working_memory: WorkingMemory::new(),
        dream: shm_http::DreamShared::default(),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}

fn get(path: &str) -> HttpRequest {
    HttpRequest::new("GET", path).header("Authorization", "Bearer secret")
}

fn json_body(resp: &HttpResponse) -> Value {
    serde_json::from_str(&resp.body).unwrap_or_else(|e| panic!("non-JSON body: {e}\n{}", resp.body))
}

/// fake `StoreBackend`：返回注入的 relations / neighbors；记录最近一次收到的 `predicates`
/// （验证 handler 的 predicates 解析）；`get_rel_neighbors` 按 predicates 过滤（镜像真实后端语义）。
/// 最近一次 `get_rel_neighbors` 收到的 `predicates`（`None` = 尚未调用；`Some(None)` = 不过滤）。
type SeenPredicates = Arc<Mutex<Option<Option<Vec<String>>>>>;

struct FakeBackend {
    relations: Option<EntityRelations>,
    neighbors: Option<Vec<RelNeighbor>>,
    seen_predicates: SeenPredicates,
}

impl FakeBackend {
    fn new(
        relations: Option<EntityRelations>,
        neighbors: Option<Vec<RelNeighbor>>,
    ) -> (Self, SeenPredicates) {
        let seen = Arc::new(Mutex::new(None));
        (
            Self {
                relations,
                neighbors,
                seen_predicates: seen.clone(),
            },
            seen,
        )
    }
}

impl StoreBackend for FakeBackend {
    fn node_exists(&self, _id: &str) -> bool {
        false
    }

    fn get_entity_relations(&self, _id: &str) -> Option<EntityRelations> {
        self.relations.clone()
    }

    fn get_rel_neighbors(
        &self,
        _id: &str,
        predicates: Option<Vec<String>>,
    ) -> Option<Vec<RelNeighbor>> {
        *self.seen_predicates.lock().unwrap() = Some(predicates.clone());
        let all = self.neighbors.as_ref()?;
        let out: Vec<RelNeighbor> = all
            .iter()
            .filter(|n| {
                predicates
                    .as_ref()
                    .is_none_or(|ps| ps.is_empty() || ps.contains(&n.predicate))
            })
            .cloned()
            .collect();
        Some(out)
    }
}

fn slot(confidence: f64, direction: Option<&str>) -> EntityRelationSlot {
    EntityRelationSlot {
        confidence,
        direction: direction.map(str::to_string),
        solidified: true,
    }
}

fn neighbor(dst_id: &str, predicate: &str, confidence: f64) -> RelNeighbor {
    RelNeighbor {
        dst_id: dst_id.to_string(),
        predicate: predicate.to_string(),
        confidence,
    }
}

// ─────────────────────────── #11 默认 backend → 503 ───────────────────────────

#[test]
fn default_in_memory_backend_returns_503_for_both_routes() {
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(InMemoryStoreBackend::default()));

    for path in [
        "/ontology/entity/ent_1/relations",
        "/ontology/entity/ent_1/relations/neighbors",
    ] {
        let resp = handle(get(path), &cfg, &ctx);
        assert_eq!(resp.status, 503, "{path}: {}", resp.body);
        assert_eq!(
            resp.body, "{\"detail\":\"Not supported by backend\"}",
            "{path}"
        );
    }
}

// ─────────────────────────── #12 relations JSON 形状 ───────────────────────────

#[test]
fn relations_response_shape_and_solidified_true() {
    let mut rels: EntityRelations = BTreeMap::new();
    let mut likes: BTreeMap<String, EntityRelationSlot> = BTreeMap::new();
    likes.insert("ent_b".to_string(), slot(0.9, None)); // 出边：无 direction 键
    likes.insert("ent_d".to_string(), slot(0.2, Some("in"))); // 入边：direction="in"
    rels.insert("LIKES".to_string(), likes);
    let mut works: BTreeMap<String, EntityRelationSlot> = BTreeMap::new();
    works.insert("ent_c".to_string(), slot(0.7, Some("in")));
    rels.insert("WORKS_WITH".to_string(), works);

    let (backend, _) = FakeBackend::new(Some(rels), None);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(backend));

    let resp = handle(get("/ontology/entity/ent_a/relations"), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let body = json_body(&resp);

    // 顶层 = {pred: {dst: slot}}。
    assert_eq!(
        body.pointer("/LIKES/ent_b/confidence")
            .and_then(Value::as_f64),
        Some(0.9)
    );
    assert_eq!(
        body.pointer("/LIKES/ent_b/solidified")
            .and_then(Value::as_bool),
        Some(true)
    );
    // 出边槽不写 direction 键。
    assert!(
        body.pointer("/LIKES/ent_b/direction").is_none(),
        "out slot must not have direction key: {}",
        resp.body
    );
    // 入边槽带 direction="in" + solidified:true。
    assert_eq!(
        body.pointer("/LIKES/ent_d/direction")
            .and_then(Value::as_str),
        Some("in")
    );
    assert_eq!(
        body.pointer("/LIKES/ent_d/solidified")
            .and_then(Value::as_bool),
        Some(true)
    );
    assert_eq!(
        body.pointer("/WORKS_WITH/ent_c/direction")
            .and_then(Value::as_str),
        Some("in")
    );
    // 精确整体形状（3 个顶层键：LIKES / WORKS_WITH；slot 只有 confidence+solidified(+direction)）。
    assert_eq!(
        body,
        serde_json::json!({
            "LIKES": {
                "ent_b": {"confidence": 0.9, "solidified": true},
                "ent_d": {"confidence": 0.2, "direction": "in", "solidified": true}
            },
            "WORKS_WITH": {
                "ent_c": {"confidence": 0.7, "direction": "in", "solidified": true}
            }
        })
    );
}

/// entity 不存在 / 空后端 → `200 {}`（不 404）。
#[test]
fn relations_empty_map_returns_200_empty_object() {
    let (backend, _) = FakeBackend::new(Some(BTreeMap::new()), None);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(backend));
    let resp = handle(get("/ontology/entity/ent_missing/relations"), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(resp.body, "{}");
}

// ─────────────────────────── #13/#14/#15 predicates 解析 ───────────────────────────

fn neighbors_fixture_backend() -> (FakeBackend, SeenPredicates) {
    let neighbors = vec![
        neighbor("ent_1", "a", 0.9),
        neighbor("ent_2", "b", 0.8),
        neighbor("ent_3", "c", 0.7),
        neighbor("ent_4", "d", 0.6),
    ];
    FakeBackend::new(None, Some(neighbors))
}

#[test]
fn predicates_are_trimmed_and_filter() {
    let (backend, seen) = neighbors_fixture_backend();
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(backend));

    let req = get("/ontology/entity/ent_a/relations/neighbors").with_query("predicates", "a, b");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    // 解析结果：trim 后 ["a","b"]（"a, b" 的空格不得残留）。
    assert_eq!(
        *seen.lock().unwrap(),
        Some(Some(vec!["a".to_string(), "b".to_string()])),
        "predicates 解析必须是 trim 后的 [\"a\",\"b\"]"
    );
    let body = json_body(&resp);
    let preds: Vec<&str> = body["neighbors"]
        .as_array()
        .expect("neighbors array")
        .iter()
        .map(|n| n["predicate"].as_str().unwrap())
        .collect();
    assert_eq!(preds, vec!["a", "b"], "只应剩 a/b：{}", resp.body);
}

#[test]
fn empty_or_missing_predicates_means_no_filter() {
    let cfg = admin_cfg();

    // 缺参 → None（不过滤）。
    let (backend, seen) = neighbors_fixture_backend();
    let ctx = make_ctx(Box::new(backend));
    let resp = handle(
        get("/ontology/entity/ent_a/relations/neighbors"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(*seen.lock().unwrap(), Some(None), "缺 predicates → None");
    assert_eq!(
        json_body(&resp)["neighbors"].as_array().unwrap().len(),
        4,
        "缺参不过滤：{}",
        resp.body
    );

    // "" → falsy → 不过滤（None）。
    let (backend, seen) = neighbors_fixture_backend();
    let ctx = make_ctx(Box::new(backend));
    let req = get("/ontology/entity/ent_a/relations/neighbors").with_query("predicates", "");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        *seen.lock().unwrap(),
        Some(None),
        "predicates=\"\" → None（不过滤）"
    );
    assert_eq!(
        json_body(&resp)["neighbors"].as_array().unwrap().len(),
        4,
        "空串不过滤：{}",
        resp.body
    );
}

#[test]
fn trailing_comma_yields_empty_literal_and_matches_only_a() {
    let (backend, seen) = neighbors_fixture_backend();
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(backend));

    let req = get("/ontology/entity/ent_a/relations/neighbors").with_query("predicates", "a,");
    let resp = handle(req, &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    // `"a,"` → ["a",""]（空串惰性：因 pred 永非空，不会匹配到任何邻居）。
    assert_eq!(
        *seen.lock().unwrap(),
        Some(Some(vec!["a".to_string(), String::new()])),
        "predicates=\"a,\" 解析必须是 [\"a\",\"\"]"
    );
    let body = json_body(&resp);
    let preds: Vec<&str> = body["neighbors"]
        .as_array()
        .expect("neighbors array")
        .iter()
        .map(|n| n["predicate"].as_str().unwrap())
        .collect();
    assert_eq!(
        preds,
        vec!["a"],
        "只应含 a（空串不匹配空 predicate 之外的任何项）"
    );
}

// ─────────────────────────── #16 neighbors 响应形状 + entity_id 回显 ───────────────────────────

#[test]
fn neighbors_response_shape_and_entity_id_echo() {
    let (backend, _) = neighbors_fixture_backend();
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(backend));

    let resp = handle(
        get("/ontology/entity/ent_echo_42/relations/neighbors"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let body = json_body(&resp);
    assert_eq!(
        body["entity_id"].as_str(),
        Some("ent_echo_42"),
        "entity_id 必须回显路径参数：{}",
        resp.body
    );
    assert_eq!(
        body,
        serde_json::json!({
            "entity_id": "ent_echo_42",
            "neighbors": [
                {"dst_id": "ent_1", "predicate": "a", "confidence": 0.9},
                {"dst_id": "ent_2", "predicate": "b", "confidence": 0.8},
                {"dst_id": "ent_3", "predicate": "c", "confidence": 0.7},
                {"dst_id": "ent_4", "predicate": "d", "confidence": 0.6}
            ]
        })
    );
}

/// 空邻居（含未知 entity）→ `200 {"entity_id":..., "neighbors":[]}`（不 404）。
#[test]
fn neighbors_empty_returns_200_with_echoed_entity_id() {
    let (backend, _) = FakeBackend::new(None, Some(vec![]));
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(backend));
    let resp = handle(
        get("/ontology/entity/ent_unknown/relations/neighbors"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        json_body(&resp),
        serde_json::json!({"entity_id": "ent_unknown", "neighbors": []})
    );
}

// ─────────────────────────── #17/#18 读逻辑（fake Store） ───────────────────────────

/// 最小 fake `Store`：只有边；`GetEdges` 出边过滤 / `IncomingEdges` 入边过滤。
struct FakeStore {
    edges: Vec<EdgeRef>,
}

impl Store for FakeStore {
    type Tx = shm_store::InMemoryTx;

    fn begin_tx(&mut self) -> Result<Self::Tx, StoreError> {
        Ok(shm_store::InMemoryTx::new(Arc::new(Mutex::new(Vec::new()))))
    }

    fn execute(&mut self, query: &Query) -> Result<QueryResult, StoreError> {
        match query {
            Query::GetEdges { node, label } => Ok(QueryResult::Edges(
                self.edges
                    .iter()
                    .filter(|e| e.from == *node)
                    .filter(|e| label.as_ref().is_none_or(|l| &e.label == l))
                    .cloned()
                    .collect(),
            )),
            Query::IncomingEdges { node, label } => Ok(QueryResult::Edges(
                self.edges
                    .iter()
                    .filter(|e| e.to == *node)
                    .filter(|e| label.as_ref().is_none_or(|l| &e.label == l))
                    .cloned()
                    .collect(),
            )),
            _ => Err(StoreError::Other(
                "FakeStore: unsupported query".to_string(),
            )),
        }
    }

    fn stats(&self) -> Result<StoreStats, StoreError> {
        Ok(StoreStats::default())
    }
}

fn entity(key: &str) -> NodeRef {
    NodeRef {
        label: NodeLabel::EntityNode,
        key: key.to_string(),
    }
}

fn rel_edge(from: &str, to: &str, pred: &str, props_kv: &[(&str, PropValue)]) -> EdgeRef {
    let mut props: Props = BTreeMap::new();
    for (k, v) in props_kv {
        props.insert((*k).to_string(), v.clone());
    }
    EdgeRef {
        from: entity(from),
        to: entity(to),
        label: EdgeLabel::Rel(pred.to_string()),
        props,
    }
}

#[test]
fn missing_confidence_defaults_to_zero() {
    // #17：REL 边缺 confidence prop → 0.0（不 Err、不跳过）。
    let store = FakeStore {
        edges: vec![rel_edge(
            "ent_a",
            "ent_b",
            "LIKES",
            &[("predicate", PropValue::Str("LIKES".to_string()))],
        )],
    };
    let mut s = store;
    let neighbors = read_rel_neighbors(&mut s, "ent_a", None);
    assert_eq!(neighbors.len(), 1, "缺 confidence 的边仍应成邻居");
    assert_eq!(neighbors[0].dst_id, "ent_b");
    assert_eq!(neighbors[0].predicate, "LIKES");
    assert_eq!(neighbors[0].confidence, 0.0, "confidence 缺省必须是 0.0");

    let rels = read_entity_relations(&mut s, "ent_a");
    assert_eq!(
        rels.get("LIKES")
            .and_then(|m| m.get("ent_b"))
            .map(|sl| sl.confidence),
        Some(0.0),
        "relations 侧 confidence 缺省也必须是 0.0"
    );
}

#[test]
fn missing_or_empty_predicate_edge_is_skipped() {
    // #18：REL 边缺 predicate（或空串）→ 跳过（不产生空 pred 邻居/关系）。
    let mut s = FakeStore {
        edges: vec![
            rel_edge(
                "ent_a",
                "ent_b",
                "LIKES",
                &[("confidence", PropValue::Float(0.9))],
            ),
            rel_edge(
                "ent_a",
                "ent_c",
                "LIKES",
                &[
                    ("predicate", PropValue::Str(String::new())),
                    ("confidence", PropValue::Float(0.8)),
                ],
            ),
            rel_edge(
                "ent_a",
                "ent_d",
                "LIKES",
                &[
                    ("predicate", PropValue::Str("LIKES".to_string())),
                    ("confidence", PropValue::Float(0.7)),
                ],
            ),
        ],
    };
    let neighbors = read_rel_neighbors(&mut s, "ent_a", None);
    assert_eq!(
        neighbors.len(),
        1,
        "缺/空 predicate 的边必须跳过，只剩 ent_d：{neighbors:?}"
    );
    assert_eq!(neighbors[0].dst_id, "ent_d");
    assert!(neighbors.iter().all(|n| !n.predicate.is_empty()));

    let rels = read_entity_relations(&mut s, "ent_a");
    assert!(
        !rels.contains_key(""),
        "relations 不得出现空 predicate 键：{rels:?}"
    );
    assert_eq!(rels.get("LIKES").map(BTreeMap::len), Some(1));
    assert!(rels["LIKES"].contains_key("ent_d"));
}

#[test]
fn read_entity_relations_merges_out_then_in_overrides() {
    // 合并顺序：出边先、入边后；入边覆盖同 (pred, dst) 槽位并标 direction="in"。
    let mut s = FakeStore {
        edges: vec![
            rel_edge(
                "ent_a",
                "ent_b",
                "LIKES",
                &[
                    ("predicate", PropValue::Str("LIKES".to_string())),
                    ("confidence", PropValue::Float(0.9)),
                ],
            ),
            rel_edge(
                "ent_b",
                "ent_a",
                "LIKES",
                &[
                    ("predicate", PropValue::Str("LIKES".to_string())),
                    ("confidence", PropValue::Float(0.3)),
                ],
            ),
            rel_edge(
                "ent_a",
                "ent_c",
                "LIKES",
                &[
                    ("predicate", PropValue::Str("LIKES".to_string())),
                    ("confidence", PropValue::Float(0.4)),
                ],
            ),
        ],
    };
    let rels = read_entity_relations(&mut s, "ent_a");
    let likes = rels.get("LIKES").expect("LIKES bucket");
    // ent_b：出边 0.9 被入边 0.3 覆盖，且 direction="in"。
    let b = likes.get("ent_b").expect("ent_b slot");
    assert_eq!(b.confidence, 0.3, "入边必须覆盖同 (pred,dst) 的出边槽位");
    assert_eq!(b.direction.as_deref(), Some("in"));
    // ent_c：仅出边 → 无 direction。
    let c = likes.get("ent_c").expect("ent_c slot");
    assert_eq!(c.confidence, 0.4);
    assert_eq!(c.direction, None, "出边槽不得带 direction");
}

// ─────────────────────────── B1：每向 LIMIT 200（对齐 Python LIMIT 200） ───────────────────────────

/// 250 条同谓词 REL 出边 → `read_rel_neighbors` 返回 200 条且结果 ⊆ 输入集
/// （Python `get_rel_neighbors` 出边 `LIMIT 200`）。
#[test]
fn neighbors_limit_200_truncates_out_edges() {
    let edges: Vec<EdgeRef> = (0..250)
        .map(|i| {
            rel_edge(
                "ent_a",
                &format!("ent_dst_{i:03}"),
                "LIKES",
                &[
                    ("predicate", PropValue::Str("LIKES".to_string())),
                    ("confidence", PropValue::Float(0.5)),
                ],
            )
        })
        .collect();
    let input_dsts: BTreeSet<String> = edges.iter().map(|e| e.to.key.clone()).collect();
    let mut store = FakeStore { edges };

    let neighbors = read_rel_neighbors(&mut store, "ent_a", None);
    assert_eq!(
        neighbors.len(),
        200,
        "250 条出边必须截断到 200（Python LIMIT 200）"
    );
    for n in &neighbors {
        assert!(
            input_dsts.contains(&n.dst_id),
            "结果必须 ⊆ 输入集：{}",
            n.dst_id
        );
        assert_eq!(n.predicate, "LIKES");
    }
}

/// 出向 250 条不同 dst 的 REL 边 → `read_entity_relations` 展开后 out 槽位数 == 200（不 250）
/// （Python `get_entity_relations` 出边 `LIMIT 200`）。
#[test]
fn relations_limit_200_truncates_out_slots() {
    let edges: Vec<EdgeRef> = (0..250)
        .map(|i| {
            rel_edge(
                "ent_a",
                &format!("ent_dst_{i:03}"),
                "LIKES",
                &[
                    ("predicate", PropValue::Str("LIKES".to_string())),
                    ("confidence", PropValue::Float(0.5)),
                ],
            )
        })
        .collect();
    let input_dsts: BTreeSet<String> = edges.iter().map(|e| e.to.key.clone()).collect();
    let mut store = FakeStore { edges };

    let rels = read_entity_relations(&mut store, "ent_a");
    let slots: usize = rels.values().map(BTreeMap::len).sum();
    assert_eq!(
        slots, 200,
        "出向 250 条不同 dst 的 REL 边展开后必须只剩 200 个 out 槽位（Python LIMIT 200）"
    );
    assert_eq!(rels.len(), 1, "只有一个谓词桶");
    for dst in rels["LIKES"].keys() {
        assert!(input_dsts.contains(dst), "槽位 dst 必须 ⊆ 输入集：{dst}");
    }
}
