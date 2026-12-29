//! TASK-20261228-23 — A 组（/ontology/types、/ontology/edges、/ontology/stats 真实内存注册表）。
//!
//! 断言 #1–#13（design §4 表）+ 补充：保留名/父类型/继承删除/回显形状（D5）/基线 11+7。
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

fn json_body(resp: &HttpResponse) -> Value {
    serde_json::from_str(&resp.body)
        .unwrap_or_else(|e| panic!("body is not JSON: {} ({e})", resp.body))
}

fn post_json(ctx: &AppContext, path: &str, body: &Value) -> HttpResponse {
    call(ctx, HttpRequest::new("POST", path).json(&body.to_string()))
}

fn get(ctx: &AppContext, path: &str) -> HttpResponse {
    call(ctx, HttpRequest::new("GET", path))
}

fn delete(ctx: &AppContext, path: &str) -> HttpResponse {
    call(ctx, HttpRequest::new("DELETE", path))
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

// ---------------------------------------------------------------- #1 register + get roundtrip

#[test]
fn register_entity_type_then_get_roundtrip() {
    let ctx = ctx();
    let body = json!({
        "name": "Rocket",
        "description": "航天器",
        "attributes": [{"name": "thrust", "type": "float", "required": true}]
    });
    let resp = post_json(&ctx, "/ontology/types", &body);
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let v = json_body(&resp);
    assert_eq!(v["name"], "Rocket");
    assert_eq!(v["description"], "航天器");
    assert_eq!(v["parent"], Value::Null);
    assert_eq!(v["attributes"][0]["name"], "thrust");

    let resp = get(&ctx, "/ontology/types/Rocket");
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let v = json_body(&resp);
    assert_eq!(v["name"], "Rocket");
    assert_eq!(v["description"], "航天器");
    assert_eq!(v["attributes"][0]["name"], "thrust");
    assert_eq!(v["attributes"][0]["type"], "float");
    assert_eq!(v["attributes"][0]["required"], true);
    assert_eq!(v["attributes"][0]["indexed"], false);
    assert_eq!(v["attributes"][0]["description"], "");

    // GET /ontology/types 列表含新类型
    let resp = get(&ctx, "/ontology/types");
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let v = json_body(&resp);
    let names: Vec<&str> = v["entity_types"]
        .as_array()
        .expect("entity_types array")
        .iter()
        .map(|t| t["name"].as_str().expect("name"))
        .collect();
    assert!(names.contains(&"Rocket"), "names={names:?}");
    assert_eq!(v["total"], 12);
}

// ---------------------------------------------------------------- #2 同名覆盖

#[test]
fn register_entity_type_overwrites_same_name() {
    let ctx = ctx();
    let resp = post_json(
        &ctx,
        "/ontology/types",
        &json!({"name": "Ov", "description": "first"}),
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let resp = post_json(
        &ctx,
        "/ontology/types",
        &json!({"name": "Ov", "description": "second"}),
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);

    let resp = get(&ctx, "/ontology/types/Ov");
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(json_body(&resp)["description"], "second");

    let resp = get(&ctx, "/ontology/types");
    let v = json_body(&resp);
    let count = v["entity_types"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|t| t["name"] == "Ov")
        .count();
    assert_eq!(count, 1, "同名覆盖后只应有一条 Ov: {}", resp.body);
}

// ---------------------------------------------------------------- #3 缺 name → 422

#[test]
fn register_entity_type_missing_name_422() {
    let ctx = ctx();
    let resp = post_json(&ctx, "/ontology/types", &json!({"description": "no name"}));
    assert_only_detail(&resp, 422, "");

    // name 类型错（非字符串）→ 422
    let resp = post_json(&ctx, "/ontology/types", &json!({"name": 123}));
    assert_only_detail(&resp, 422, "");
}

// ---------------------------------------------------------------- #4 保留属性名 → 400

#[test]
fn register_entity_type_reserved_attribute_name_400() {
    let ctx = ctx();
    for reserved in [
        "id",
        "content",
        "embedding",
        "created_at",
        "tau_initial",
        "tau_value",
        "trust_score",
        "ontology_type",
        "source",
    ] {
        let body = json!({"name": "R", "attributes": [{"name": reserved}]});
        let resp = post_json(&ctx, "/ontology/types", &body);
        assert_only_detail(
            &resp,
            400,
            &format!("Attribute name '{reserved}' is reserved"),
        );
    }
}

// ---------------------------------------------------------------- #5 parent 未注册 → 400

#[test]
fn register_entity_type_unknown_parent_400() {
    let ctx = ctx();
    let body = json!({"name": "Child", "parent": "NoSuchParent"});
    let resp = post_json(&ctx, "/ontology/types", &body);
    assert_only_detail(
        &resp,
        400,
        "Parent type 'NoSuchParent' not found. Register it first.",
    );

    // 已注册 parent → 200
    let body = json!({"name": "Child", "parent": "Person"});
    let resp = post_json(&ctx, "/ontology/types", &body);
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(json_body(&resp)["parent"], "Person");
}

// ---------------------------------------------------------------- #6 baseline 删除 → 400

#[test]
fn delete_baseline_entity_type_400() {
    let ctx = ctx();
    for name in ["Person", "_BaseNode"] {
        let resp = delete(&ctx, &format!("/ontology/types/{name}"));
        assert_only_detail(&resp, 400, &format!("Cannot delete baseline type '{name}'"));
    }
    // baseline 仍在
    assert_eq!(get(&ctx, "/ontology/types/Person").status, 200);
}

// ---------------------------------------------------------------- #7 被继承类型删除 → 400

#[test]
fn delete_inherited_entity_type_400() {
    let ctx = ctx();
    let resp = post_json(
        &ctx,
        "/ontology/types",
        &json!({"name": "Base", "description": "b"}),
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let resp = post_json(
        &ctx,
        "/ontology/types",
        &json!({"name": "Sub", "parent": "Base"}),
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);

    let resp = delete(&ctx, "/ontology/types/Base");
    assert_only_detail(&resp, 400, "Cannot delete 'Base': 'Sub' inherits from it");

    // 先删子类型后可删父类型
    let resp = delete(&ctx, "/ontology/types/Sub");
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(json_body(&resp)["deleted"], true);
    let resp = delete(&ctx, "/ontology/types/Base");
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(json_body(&resp)["deleted"], true);
}

// ---------------------------------------------------------------- #8 DELETE 未注册 → 200 deleted=false

#[test]
fn delete_unknown_entity_type_200_false() {
    let ctx = ctx();
    let resp = delete(&ctx, "/ontology/types/never-registered");
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(
        json_body(&resp),
        json!({"deleted": false, "name": "never-registered"})
    );
}

// ---------------------------------------------------------------- #9 GET 未注册 → 404

#[test]
fn get_unknown_entity_type_404() {
    let ctx = ctx();
    let resp = get(&ctx, "/ontology/types/nope");
    assert_only_detail(&resp, 404, "Entity type 'nope' not found");
}

// ---------------------------------------------------------------- #10 edge source/target 未注册 → 400

#[test]
fn register_edge_type_unknown_source_or_target_400() {
    let ctx = ctx();
    let resp = post_json(
        &ctx,
        "/ontology/edges",
        &json!({"name": "E1", "source_types": ["GhostType"]}),
    );
    assert_only_detail(&resp, 400, "Source type 'GhostType' not registered");

    let resp = post_json(
        &ctx,
        "/ontology/edges",
        &json!({"name": "E2", "target_types": ["GhostType"]}),
    );
    assert_only_detail(&resp, 400, "Target type 'GhostType' not registered");

    // 空 src/tgt（= 全部允许）合法；合法类型也合法
    let resp = post_json(
        &ctx,
        "/ontology/edges",
        &json!({"name": "E3", "source_types": ["Person"], "target_types": ["Organization"]}),
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let v = json_body(&resp);
    assert_eq!(v["name"], "E3");
    assert_eq!(v["description"], "");
    assert_eq!(v["source_types"], json!(["Person"]));
    assert_eq!(v["target_types"], json!(["Organization"]));
    assert_eq!(v["symmetry"], false);
}

// ---------------------------------------------------------------- #11 edges 响应不含 attributes 键

#[test]
fn edge_responses_have_empty_attributes_array() {
    // B1（孔明返修裁定）：对齐 Python `EdgeTypeDefModel.attributes = []` —— register / list / get
    // 均输出 `"attributes": []`（不回显请求里的 attributes）。
    let ctx = ctx();
    let resp = post_json(
        &ctx,
        "/ontology/edges",
        &json!({
            "name": "Weighted",
            "description": "带属性",
            "source_types": ["Person"],
            "target_types": ["Person"],
            "attributes": [{"name": "weight", "type": "float"}],
            "symmetry": true
        }),
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let v = json_body(&resp);
    assert_eq!(
        v.get("attributes"),
        Some(&json!([])),
        "register edge must echo attributes as []: {}",
        resp.body
    );
    assert_eq!(v["symmetry"], true);

    let resp = get(&ctx, "/ontology/edges");
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let v = json_body(&resp);
    let arr = v["edge_types"].as_array().expect("edge_types array");
    for item in arr {
        assert_eq!(
            item.get("attributes"),
            Some(&json!([])),
            "edge type item must have attributes == []: {item}"
        );
    }
    let weighted = arr
        .iter()
        .find(|t| t["name"] == "Weighted")
        .expect("Weighted listed");
    assert_eq!(weighted["description"], "带属性");
    assert_eq!(weighted["source_types"], json!(["Person"]));
    assert_eq!(weighted["target_types"], json!(["Person"]));
    assert_eq!(weighted["symmetry"], true);
    assert_eq!(v["total"], 8);

    // get 单个同样 `"attributes": []`
    let resp = get(&ctx, "/ontology/edges/Weighted");
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let v = json_body(&resp);
    assert_eq!(
        v.get("attributes"),
        Some(&json!([])),
        "get edge must have attributes == []: {}",
        resp.body
    );
    assert_eq!(v["name"], "Weighted");
}

// ---------------------------------------------------------------- #12 DELETE edge 未注册 → 200 false（无 400）

#[test]
fn delete_edge_unknown_200_false_and_existing_true() {
    let ctx = ctx();
    let resp = delete(&ctx, "/ontology/edges/nope");
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(json_body(&resp), json!({"deleted": false, "name": "nope"}));

    let resp = post_json(&ctx, "/ontology/edges", &json!({"name": "TmpEdge"}));
    assert_eq!(resp.status, 200, "body={}", resp.body);
    let resp = delete(&ctx, "/ontology/edges/TmpEdge");
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(
        json_body(&resp),
        json!({"deleted": true, "name": "TmpEdge"})
    );
    // 再删一次 → 200 deleted=false（无 400）
    let resp = delete(&ctx, "/ontology/edges/TmpEdge");
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(json_body(&resp)["deleted"], false);

    // get 未注册 edge → 404
    let resp = get(&ctx, "/ontology/edges/nope");
    assert_only_detail(&resp, 404, "Edge type 'nope' not found");
}

// ---------------------------------------------------------------- #13 基线 11 实体 / 7 边 / baseline_loaded

#[test]
fn stats_show_baseline_11_entities_7_edges() {
    let ctx = ctx();
    let resp = get(&ctx, "/ontology/stats");
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(
        json_body(&resp),
        json!({"entity_type_count": 11, "edge_type_count": 7, "baseline_loaded": true})
    );

    // 基线实体类型逐一存在（11 个）
    let resp = get(&ctx, "/ontology/types");
    let v = json_body(&resp);
    let mut names: Vec<String> = v["entity_types"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect();
    names.sort();
    assert_eq!(
        names,
        vec![
            "Agent",
            "Concept",
            "Document",
            "Event",
            "Framework",
            "Hardware",
            "Location",
            "MlModel",
            "Organization",
            "Person",
            "_BaseNode",
        ]
    );
    assert_eq!(v["total"], 11);
    // Agent 继承 Person
    let agent = v["entity_types"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "Agent")
        .unwrap();
    assert_eq!(agent["parent"], "Person");

    // 基线边类型 src/tgt 与 core/ontology_v2.py 逐条一致
    let resp = get(&ctx, "/ontology/edges");
    let v = json_body(&resp);
    let arr = v["edge_types"].as_array().unwrap();
    assert_eq!(v["total"], 7);
    let find = |n: &str| -> &Value {
        arr.iter()
            .find(|e| e["name"] == n)
            .unwrap_or_else(|| panic!("baseline edge {n} missing"))
    };
    let follows = find("FOLLOWS");
    assert_eq!(follows["source_types"], json!(["Person", "Agent"]));
    assert_eq!(
        follows["target_types"],
        json!(["Person", "Organization", "Agent"])
    );
    let replies = find("REPLIES_TO");
    assert_eq!(replies["source_types"], json!(["Person", "Agent"]));
    assert_eq!(replies["target_types"], json!(["Person", "Agent"]));
    let mentions = find("MENTIONS");
    assert_eq!(mentions["source_types"], json!(["Person", "Agent"]));
    assert_eq!(
        mentions["target_types"],
        json!(["Person", "Organization", "Concept"])
    );
    let belongs = find("BELONGS_TO");
    assert_eq!(belongs["source_types"], json!(["Person", "Organization"]));
    assert_eq!(belongs["target_types"], json!(["Organization", "Location"]));
    let located = find("LOCATED_IN");
    assert_eq!(
        located["source_types"],
        json!(["Person", "Organization", "Event"])
    );
    assert_eq!(located["target_types"], json!(["Location"]));
    let created = find("CREATED");
    assert_eq!(created["source_types"], json!(["Person", "Agent"]));
    assert_eq!(created["target_types"], json!(["Document", "Concept"]));
    let relates = find("RELATES_TO");
    assert_eq!(relates["source_types"], json!([]));
    assert_eq!(relates["target_types"], json!([]));
}

// ---------------------------------------------------------------- 补充：D5 回显类型（register 原样 vs list/get 归一）

#[test]
fn attribute_type_echo_raw_on_register_normalized_on_list_and_get() {
    let ctx = ctx();
    let body = json!({
        "name": "EchoType",
        "attributes": [{"name": "weird", "type": "not_a_real_type"}]
    });
    let resp = post_json(&ctx, "/ontology/types", &body);
    assert_eq!(resp.status, 200, "body={}", resp.body);
    // register 回显请求 attributes 原样（原始 type 字符串）
    assert_eq!(json_body(&resp)["attributes"][0]["type"], "not_a_real_type");

    // list/get 回显归一后的类型字符串（未知枚举 → "string"）
    let resp = get(&ctx, "/ontology/types/EchoType");
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(json_body(&resp)["attributes"][0]["type"], "string");
    let resp = get(&ctx, "/ontology/types");
    let v = json_body(&resp);
    let t = v["entity_types"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "EchoType")
        .unwrap();
    assert_eq!(t["attributes"][0]["type"], "string");
}

// ---------------------------------------------------------------- 补充：schema 422 边界

#[test]
fn entity_and_edge_schema_validation_422() {
    let ctx = ctx();

    // attributes 非数组 → 422
    let resp = post_json(
        &ctx,
        "/ontology/types",
        &json!({"name": "X", "attributes": "nope"}),
    );
    assert_only_detail(&resp, 422, "");
    // attribute 缺 name → 422
    let resp = post_json(
        &ctx,
        "/ontology/types",
        &json!({"name": "X", "attributes": [{"type": "string"}]}),
    );
    assert_only_detail(&resp, 422, "");
    // required 非 bool → 422
    let resp = post_json(
        &ctx,
        "/ontology/types",
        &json!({"name": "X", "attributes": [{"name": "a", "required": "yes"}]}),
    );
    assert_only_detail(&resp, 422, "");
    // body 非对象 → 422
    let resp = post_json(&ctx, "/ontology/types", &json!([1, 2]));
    assert_only_detail(&resp, 422, "");

    // edge 缺 name → 422
    let resp = post_json(&ctx, "/ontology/edges", &json!({"description": "x"}));
    assert_only_detail(&resp, 422, "");
    // source_types 元素非字符串 → 422
    let resp = post_json(
        &ctx,
        "/ontology/edges",
        &json!({"name": "E", "source_types": [1]}),
    );
    assert_only_detail(&resp, 422, "");
    // symmetry 非 bool → 422
    let resp = post_json(
        &ctx,
        "/ontology/edges",
        &json!({"name": "E", "symmetry": "true"}),
    );
    assert_only_detail(&resp, 422, "");
}
