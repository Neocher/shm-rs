//! TASK-20261228-23 — B / B′ 组（communities / hyperedges / conflicts / ontology 其余 19 条）。
//!
//! 断言 #14–#30（design §4 表）+ 补充：query 参数域校验、503 detail 文案逐条、错误体仅 `detail`。
//! hermetic：dev_mode 跳过鉴权与限流，直接经 `shm_http::handle` 打纯函数 handler。

use std::sync::Arc;

use serde_json::{Value, json};
use shm_http::{AppContext, FixedClock, HttpConfig, HttpRequest, HttpResponse, handle};

fn ctx() -> AppContext {
    shm_http::test_context(Arc::new(FixedClock::new(0)))
}

fn cfg() -> HttpConfig {
    let mut c = HttpConfig::default();
    c.auth.dev_mode = true;
    c
}

fn call(ctx: &AppContext, req: HttpRequest) -> HttpResponse {
    handle(req, &cfg(), ctx)
}

fn get(ctx: &AppContext, path: &str) -> HttpResponse {
    call(ctx, HttpRequest::new("GET", path))
}

fn post(ctx: &AppContext, path: &str, body: &str) -> HttpResponse {
    call(ctx, HttpRequest::new("POST", path).json(body))
}

fn json_body(resp: &HttpResponse) -> Value {
    serde_json::from_str(&resp.body)
        .unwrap_or_else(|e| panic!("body is not JSON: {} ({e})", resp.body))
}

fn assert_only_detail(resp: &HttpResponse, code: u16, needle: &str) {
    assert_eq!(resp.status, code, "body={}", resp.body);
    let v = json_body(resp);
    let obj = v
        .as_object()
        .unwrap_or_else(|| panic!("body not object: {}", resp.body));
    let keys: Vec<&str> = obj.keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        vec!["detail"],
        "error body must only have `detail`: {}",
        resp.body
    );
    let detail = obj["detail"].as_str().expect("detail must be a string");
    assert!(
        detail.contains(needle),
        "detail {detail:?} must contain {needle:?}"
    );
}

// ---------------------------------------------------------------- #14/#15 GET /communities

#[test]
fn communities_limit_offset_validation() {
    let ctx = ctx();
    for (k, v) in [
        ("limit", "0"),
        ("limit", "501"),
        ("limit", "abc"),
        ("limit", "-1"),
    ] {
        let resp = call(
            &ctx,
            HttpRequest::new("GET", "/communities").with_query(k, v),
        );
        assert_only_detail(&resp, 422, "");
    }
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/communities").with_query("offset", "-1"),
    );
    assert_only_detail(&resp, 422, "");
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/communities").with_query("offset", "abc"),
    );
    assert_only_detail(&resp, 422, "");
}

#[test]
fn communities_valid_returns_503_store_not_available() {
    let ctx = ctx();
    let resp = get(&ctx, "/communities");
    assert_only_detail(&resp, 503, "GraphLite store not available");

    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/communities")
            .with_query("limit", "500")
            .with_query("offset", "0"),
    );
    assert_only_detail(&resp, 503, "GraphLite store not available");
}

// ---------------------------------------------------------------- #16 GET /communities/{id} → 503（非 404）

#[test]
fn community_get_returns_503_not_404() {
    let ctx = ctx();
    let resp = get(&ctx, "/communities/comm-1");
    assert_only_detail(&resp, 503, "GraphLite store not available");
}

// ---------------------------------------------------------------- #17 GET /hyperedges

#[test]
fn hyperedges_list_limit_validation_and_503() {
    let ctx = ctx();
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/hyperedges").with_query("limit", "0"),
    );
    assert_only_detail(&resp, 422, "");
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/hyperedges").with_query("limit", "501"),
    );
    assert_only_detail(&resp, 422, "");
    let resp = get(&ctx, "/hyperedges");
    assert_only_detail(&resp, 503, "Hyperedge system not available");
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/hyperedges").with_query("limit", "50"),
    );
    assert_only_detail(&resp, 503, "Hyperedge system not available");
}

// ---------------------------------------------------------------- #18 POST /hyperedges

#[test]
fn create_hyperedge_validation_then_503() {
    let ctx = ctx();
    // member_ids 长度 1 → 422
    let resp = post(
        &ctx,
        "/hyperedges",
        &json!({"type": "episode", "member_ids": ["a"]}).to_string(),
    );
    assert_only_detail(&resp, 422, "");
    // 缺 member_ids → 422
    let resp = post(&ctx, "/hyperedges", &json!({"type": "episode"}).to_string());
    assert_only_detail(&resp, 422, "");
    // type 非法 → 422
    let resp = post(
        &ctx,
        "/hyperedges",
        &json!({"type": "bad", "member_ids": ["a", "b"]}).to_string(),
    );
    assert_only_detail(&resp, 422, "");
    // 缺 type → 422
    let resp = post(
        &ctx,
        "/hyperedges",
        &json!({"member_ids": ["a", "b"]}).to_string(),
    );
    assert_only_detail(&resp, 422, "");
    // metadata 非对象 → 422
    let resp = post(
        &ctx,
        "/hyperedges",
        &json!({"type": "semantic", "member_ids": ["a", "b"], "metadata": "x"}).to_string(),
    );
    assert_only_detail(&resp, 422, "");

    // 合法 → 503 "Hyperedge manager not available"（三种 type 都合法）
    for ty in ["episode", "semantic", "temporal"] {
        let body = json!({
            "type": ty,
            "member_ids": ["a", "b"],
            "topic": "t",
            "conclusion": "c",
            "start_time": 1.5,
            "end_time": 2.5,
            "metadata": {"k": 1}
        });
        let resp = post(&ctx, "/hyperedges", &body.to_string());
        assert_only_detail(&resp, 503, "Hyperedge manager not available");
    }
}

// ---------------------------------------------------------------- #19 3 条 hyperedge 读路由 → 503

#[test]
fn hyperedge_read_routes_return_503() {
    let ctx = ctx();
    let resp = get(&ctx, "/hyperedges/h-1");
    assert_only_detail(&resp, 503, "Hyperedge manager not available");
    let resp = get(&ctx, "/hyperedges/by-node/n-1");
    assert_only_detail(&resp, 503, "HyperedgeManager not available");
    let resp = get(&ctx, "/nodes/n-1/hyperedges");
    assert_only_detail(&resp, 503, "Hyperedge manager not available");
}

// ---------------------------------------------------------------- #20/#21 GET /conflicts 与 resolve

#[test]
fn conflicts_include_resolved_bool_and_503() {
    let ctx = ctx();
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/conflicts").with_query("include_resolved", "notabool"),
    );
    assert_only_detail(&resp, 422, "");
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/conflicts").with_query("limit", "0"),
    );
    assert_only_detail(&resp, 422, "");

    let resp = get(&ctx, "/conflicts");
    assert_only_detail(&resp, 503, "GraphLite store not available");
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/conflicts").with_query("include_resolved", "true"),
    );
    assert_only_detail(&resp, 503, "GraphLite store not available");
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/conflicts").with_query("include_resolved", "1"),
    );
    assert_only_detail(&resp, 503, "GraphLite store not available");
}

#[test]
fn conflicts_resolve_routes_return_503() {
    let ctx = ctx();
    let resp = post(&ctx, "/conflicts/c-1/resolve", "{}");
    assert_only_detail(&resp, 503, "GraphLite store not available");
    let resp = post(&ctx, "/conflicts/resolve-all", "{}");
    assert_only_detail(&resp, 503, "GraphLite store not available");
}

// ---------------------------------------------------------------- #22 POST /conflicts/reconcile

#[test]
fn conflicts_reconcile_validation_then_503() {
    let ctx = ctx();
    // 缺 data
    let resp = post(
        &ctx,
        "/conflicts/reconcile",
        &json!({"node_id": "n"}).to_string(),
    );
    assert_only_detail(&resp, 400, "node_id and data are required");
    // 缺 node_id
    let resp = post(
        &ctx,
        "/conflicts/reconcile",
        &json!({"data": {"a": 1}}).to_string(),
    );
    assert_only_detail(&resp, 400, "node_id and data are required");
    // data 为空对象（Python `not data`）→ 400
    let resp = post(
        &ctx,
        "/conflicts/reconcile",
        &json!({"node_id": "n", "data": {}}).to_string(),
    );
    assert_only_detail(&resp, 400, "node_id and data are required");
    // strategy 非法 → 400（文案逐字对齐 Python）
    let resp = post(
        &ctx,
        "/conflicts/reconcile",
        &json!({"node_id": "n", "data": {"a": 1}, "strategy": "bad"}).to_string(),
    );
    assert_only_detail(
        &resp,
        400,
        "Unknown strategy 'bad'. Use one of: lww, merge, additive",
    );
    // body 非对象 → 422
    let resp = post(&ctx, "/conflicts/reconcile", "[1,2]");
    assert_only_detail(&resp, 422, "");

    // 合法 → 503 "Write reconciler not available"
    for strategy in ["lww", "merge", "additive"] {
        let resp = post(
            &ctx,
            "/conflicts/reconcile",
            &json!({"node_id": "n", "data": {"a": 1}, "strategy": strategy}).to_string(),
        );
        assert_only_detail(&resp, 503, "Write reconciler not available");
    }
    let resp = post(
        &ctx,
        "/conflicts/reconcile",
        &json!({"node_id": "n", "data": {"a": 1}}).to_string(),
    );
    assert_only_detail(&resp, 503, "Write reconciler not available");
}

// ---------------------------------------------------------------- #23 GET /conflicts/reconcile/log（B′ 200 空）

#[test]
fn conflicts_reconcile_log_returns_200_empty_shape() {
    let ctx = ctx();
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/conflicts/reconcile/log").with_query("limit", "1001"),
    );
    assert_only_detail(&resp, 422, "");
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/conflicts/reconcile/log").with_query("limit", "0"),
    );
    assert_only_detail(&resp, 422, "");

    let resp = get(&ctx, "/conflicts/reconcile/log");
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let v = json_body(&resp);
    assert_eq!(
        v,
        json!({
            "reconciler_log": [],
            "reconciler_stats": {},
            "tx_manager_log": [],
            "total_reconciler": 0,
            "total_tx_manager": 0
        })
    );
    // 5 键全在（按键集合）
    let mut keys: Vec<&str> = v.as_object().unwrap().keys().map(String::as_str).collect();
    keys.sort();
    assert_eq!(
        keys,
        vec![
            "reconciler_log",
            "reconciler_stats",
            "total_reconciler",
            "total_tx_manager",
            "tx_manager_log"
        ]
    );

    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/conflicts/reconcile/log").with_query("limit", "1000"),
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
}

// ---------------------------------------------------------------- #24 GET /ontology/export

#[test]
fn ontology_export_format_validation_then_503() {
    let ctx = ctx();
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/ontology/export").with_query("format", "owl"),
    );
    assert_only_detail(&resp, 400, "Unsupported format 'owl', only turtle");

    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/ontology/export").with_query("format", "turtle"),
    );
    assert_only_detail(&resp, 503, "OWL export not implemented");
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/ontology/export").with_query("format", "TTL"),
    );
    assert_only_detail(&resp, 503, "OWL export not implemented");
    // 缺省 format=turtle → 503
    let resp = get(&ctx, "/ontology/export");
    assert_only_detail(&resp, 503, "OWL export not implemented");
}

// ---------------------------------------------------------------- #25 POST /ontology/match

#[test]
fn ontology_match_validation_then_503() {
    let ctx = ctx();
    // other_ontology 缺失 → 422
    let resp = post(&ctx, "/ontology/match", &json!({}).to_string());
    assert_only_detail(&resp, 422, "");
    // other_ontology 非对象 → 422
    let resp = post(
        &ctx,
        "/ontology/match",
        &json!({"other_ontology": "x"}).to_string(),
    );
    assert_only_detail(&resp, 422, "");
    // max_types 越界 → 422
    for mt in [0, 1001, -5] {
        let resp = post(
            &ctx,
            "/ontology/match",
            &json!({"other_ontology": {}, "max_types": mt}).to_string(),
        );
        assert_only_detail(&resp, 422, "");
    }
    // max_types 非整数 → 422
    let resp = post(
        &ctx,
        "/ontology/match",
        &json!({"other_ontology": {}, "max_types": "abc"}).to_string(),
    );
    assert_only_detail(&resp, 422, "");

    // 坏 other_ontology（实体类型缺 name）→ 400 "Invalid other_ontology: ..."
    let bad = json!({"other_ontology": {"entity_types": [{"description": "no name"}]}});
    let resp = post(&ctx, "/ontology/match", &bad.to_string());
    assert_only_detail(&resp, 400, "Invalid other_ontology: ");

    // 坏 other_ontology（边的类型未注册 → register_edge_type ValueError）→ 400
    let bad = json!({
        "other_ontology": {"edge_types": [{"name": "E", "source_types": ["GhostType"]}]}
    });
    let resp = post(&ctx, "/ontology/match", &bad.to_string());
    assert_only_detail(&resp, 400, "Invalid other_ontology: ");

    // 合法 → 503 "Ontology matcher not implemented"
    let resp = post(
        &ctx,
        "/ontology/match",
        &json!({"other_ontology": {"entity_types": [{"name": "T"}], "edge_types": []}}).to_string(),
    );
    assert_only_detail(&resp, 503, "Ontology matcher not implemented");
    let resp = post(
        &ctx,
        "/ontology/match",
        &json!({"other_ontology": {}, "max_types": 10}).to_string(),
    );
    assert_only_detail(&resp, 503, "Ontology matcher not implemented");
}

// ---------------------------------------------------------------- #26 POST /ontology/relations/extract

#[test]
fn ontology_relations_extract_validation_then_503() {
    let ctx = ctx();
    let resp = post(
        &ctx,
        "/ontology/relations/extract",
        &json!({"text": ""}).to_string(),
    );
    assert_only_detail(&resp, 422, "");
    let resp = post(&ctx, "/ontology/relations/extract", &json!({}).to_string());
    assert_only_detail(&resp, 422, "");
    let resp = post(
        &ctx,
        "/ontology/relations/extract",
        &json!({"text": 5}).to_string(),
    );
    assert_only_detail(&resp, 422, "");
    let resp = post(
        &ctx,
        "/ontology/relations/extract",
        &json!({"text": "hello"}).to_string(),
    );
    assert_only_detail(&resp, 503, "Relation extractor not implemented");
}

// ---------------------------------------------------------------- #27 POST /ontology/evolve

#[test]
fn ontology_evolve_valid_returns_503() {
    let ctx = ctx();
    let resp = post(&ctx, "/ontology/evolve", "{}");
    assert_only_detail(&resp, 503, "Schema evolution not supported by backend");
    let resp = post(
        &ctx,
        "/ontology/evolve",
        &json!({"episode_ids": ["e1"], "entity_ids": ["n1"], "dry_run": true}).to_string(),
    );
    assert_only_detail(&resp, 503, "Schema evolution not supported by backend");
    // schema 错 → 422（episode_ids 非数组）
    let resp = post(
        &ctx,
        "/ontology/evolve",
        &json!({"episode_ids": "e1"}).to_string(),
    );
    assert_only_detail(&resp, 422, "");
    // dry_run 非 bool → 422
    let resp = post(
        &ctx,
        "/ontology/evolve",
        &json!({"dry_run": "yes"}).to_string(),
    );
    assert_only_detail(&resp, 422, "");
}

// ---------------------------------------------------------------- #28 GET /ontology/entity/{id}/attributes

#[test]
fn ontology_entity_attributes_returns_503() {
    let ctx = ctx();
    let resp = get(&ctx, "/ontology/entity/e-1/attributes");
    assert_only_detail(&resp, 503, "Not supported by backend");
}

// ---------------------------------------------------------------- #29 discover / discover/apply

#[test]
fn ontology_discover_routes_return_503() {
    let ctx = ctx();
    let resp = post(&ctx, "/ontology/discover", "{}");
    assert_only_detail(&resp, 503, "Entity discovery not supported by backend");
    let resp = post(&ctx, "/ontology/discover/apply", "{}");
    assert_only_detail(&resp, 503, "Entity discovery not supported by backend");
}

// ---------------------------------------------------------------- #30 错误体顶层键只含 detail（不混 error）

#[test]
fn every_error_body_has_only_detail_key() {
    let ctx = ctx();
    let cases: Vec<(HttpRequest, u16)> = vec![
        // A 组 400/404/422
        (HttpRequest::new("POST", "/ontology/types").json("{}"), 422),
        (
            HttpRequest::new("POST", "/ontology/types")
                .json(r#"{"name":"R","attributes":[{"name":"content"}]}"#),
            400,
        ),
        (
            HttpRequest::new("POST", "/ontology/types").json(r#"{"name":"C","parent":"Nope"}"#),
            400,
        ),
        (HttpRequest::new("GET", "/ontology/types/nope"), 404),
        (HttpRequest::new("DELETE", "/ontology/types/Person"), 400),
        (HttpRequest::new("GET", "/ontology/edges/nope"), 404),
        (
            HttpRequest::new("POST", "/ontology/edges")
                .json(r#"{"name":"E","source_types":["Nope"]}"#),
            400,
        ),
        // B 组 400/422/503
        (
            HttpRequest::new("GET", "/communities").with_query("limit", "0"),
            422,
        ),
        (HttpRequest::new("GET", "/communities"), 503),
        (HttpRequest::new("GET", "/communities/c1"), 503),
        (
            HttpRequest::new("GET", "/hyperedges").with_query("limit", "0"),
            422,
        ),
        (HttpRequest::new("GET", "/hyperedges"), 503),
        (
            HttpRequest::new("POST", "/hyperedges")
                .json(r#"{"type":"episode","member_ids":["a"]}"#),
            422,
        ),
        (
            HttpRequest::new("POST", "/hyperedges")
                .json(r#"{"type":"episode","member_ids":["a","b"]}"#),
            503,
        ),
        (HttpRequest::new("GET", "/hyperedges/h1"), 503),
        (HttpRequest::new("GET", "/hyperedges/by-node/n1"), 503),
        (HttpRequest::new("GET", "/nodes/n1/hyperedges"), 503),
        (
            HttpRequest::new("GET", "/conflicts").with_query("include_resolved", "x"),
            422,
        ),
        (HttpRequest::new("GET", "/conflicts"), 503),
        (HttpRequest::new("POST", "/conflicts/c1/resolve"), 503),
        (HttpRequest::new("POST", "/conflicts/resolve-all"), 503),
        (
            HttpRequest::new("POST", "/conflicts/reconcile").json(r#"{"node_id":"n"}"#),
            400,
        ),
        (
            HttpRequest::new("POST", "/conflicts/reconcile")
                .json(r#"{"node_id":"n","data":{"a":1},"strategy":"x"}"#),
            400,
        ),
        (
            HttpRequest::new("POST", "/conflicts/reconcile")
                .json(r#"{"node_id":"n","data":{"a":1}}"#),
            503,
        ),
        (
            HttpRequest::new("GET", "/conflicts/reconcile/log").with_query("limit", "0"),
            422,
        ),
        (
            HttpRequest::new("GET", "/ontology/export").with_query("format", "owl"),
            400,
        ),
        (HttpRequest::new("GET", "/ontology/export"), 503),
        (
            HttpRequest::new("POST", "/ontology/match").json(r#"{"other_ontology":"x"}"#),
            422,
        ),
        (
            HttpRequest::new("POST", "/ontology/match")
                .json(r#"{"other_ontology":{"entity_types":[{"description":"x"}]}}"#),
            400,
        ),
        (
            HttpRequest::new("POST", "/ontology/match").json(r#"{"other_ontology":{}}"#),
            503,
        ),
        (
            HttpRequest::new("POST", "/ontology/relations/extract").json(r#"{"text":""}"#),
            422,
        ),
        (
            HttpRequest::new("POST", "/ontology/relations/extract").json(r#"{"text":"hi"}"#),
            503,
        ),
        (HttpRequest::new("POST", "/ontology/evolve").json("{}"), 503),
        (
            HttpRequest::new("GET", "/ontology/entity/e1/attributes"),
            503,
        ),
        (
            HttpRequest::new("POST", "/ontology/discover").json("{}"),
            503,
        ),
        (
            HttpRequest::new("POST", "/ontology/discover/apply").json("{}"),
            503,
        ),
    ];

    for (req, want) in cases {
        let label = format!("{} {}", req.method, req.path);
        let resp = call(&ctx, req);
        assert_eq!(resp.status, want, "{label}: body={}", resp.body);
        let v = json_body(&resp);
        let obj = v
            .as_object()
            .unwrap_or_else(|| panic!("{label}: body not object: {}", resp.body));
        let keys: Vec<&str> = obj.keys().map(String::as_str).collect();
        assert_eq!(
            keys,
            vec!["detail"],
            "{label}: error body must only have `detail` (not `error`): {}",
            resp.body
        );
    }
}

// ---------------------------------------------------------------- 补充：query 参数通经 req.query（limit/offset/format）

#[test]
fn query_params_are_read_from_request_query() {
    let ctx = ctx();
    // offset 合法值通过；limit 合法值通过（503 而非 422）
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/communities")
            .with_query("limit", "1")
            .with_query("offset", "0"),
    );
    assert_eq!(resp.status, 503, "{}", resp.body);
    // offset 极大但仍 >=0 合法 → 503
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/communities").with_query("offset", "1000000"),
    );
    assert_eq!(resp.status, 503, "{}", resp.body);
    // 不同 format 值走同一 handler（query 路由参数传递）
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/ontology/export").with_query("format", "ttl"),
    );
    assert_eq!(resp.status, 503, "{}", resp.body);
    // include_resolved=false 合法
    let resp = call(
        &ctx,
        HttpRequest::new("GET", "/conflicts").with_query("include_resolved", "false"),
    );
    assert_eq!(resp.status, 503, "{}", resp.body);
}
