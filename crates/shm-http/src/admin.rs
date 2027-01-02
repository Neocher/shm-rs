//! 管理类端点：`/query`、`/hyperedges` 创建、`/conflicts*`、`/index/rebuild`、`/conceptual/analyze`。

use serde_json::{Map, Value, json};
use shm_store_overgraph::QueryError;

use crate::handlers::{
    bad_request, body_object, has_credentials, hyperedge_json, need_str_field, not_found,
    not_readonly_blocked, opt_nullable_f64_field, opt_nullable_str_field, parse_json,
    python_truthy, query_bool, query_int_range, unavailable, unprocessable,
};
use crate::request::HttpRequest;
use crate::response::{HttpResponse, json_escape};
use crate::whitelist::{QueryBlock, validate_readonly_query};
use crate::{
    AppContext, ConflictWrite, HyperedgeOutcome, HyperedgeSpec, IndexRebuild, ReconcileOutcome,
    ReconcileRequest, ReconcileStrategy,
};

const CREDENTIAL_FIELD: &str = "Content rejected: credential-like pattern detected";

fn ok(body: Value) -> HttpResponse {
    HttpResponse::json(200, body.to_string())
}

fn detail(status: u16, msg: &str) -> HttpResponse {
    HttpResponse::json(status, format!("{{\"detail\":\"{}\"}}", json_escape(msg)))
}

/// `POST /query`：只读白名单在前，引擎 `ReadOnly` 模式在后。
pub fn query(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    let body = match parse_json(req) {
        Ok(v) => v,
        // /query 冻结契约无 422（仅 200/400/503）；解析失败按空查询 → 400。
        Err(_) => return not_readonly_blocked(),
    };
    let params = match body.get("params") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(m)) => m.clone(),
        Some(_) => return bad_request("params must be an object"),
    };
    let q = body.get("query").and_then(Value::as_str).unwrap_or("");
    match validate_readonly_query(q) {
        Ok(()) => {}
        Err(QueryBlock::NotReadOnly) => return not_readonly_blocked(),
        Err(QueryBlock::WriteKeyword(kw)) => {
            return bad_request(&format!("Write query blocked: {kw}"));
        }
    }
    match ctx.store.query_read_only(q, &params) {
        None => unavailable("Query execution is not implemented in this server"),
        Some(Err(QueryError::Rejected(msg))) => bad_request(&msg),
        Some(Err(QueryError::Store(msg))) => unavailable(&msg),
        Some(Ok(result)) => {
            let mut out = json!({"rows": result.rows, "count": result.rows.len()});
            if result.truncated {
                out["truncated"] = json!(true);
            }
            ok(out)
        }
    }
}

/// `POST /hyperedges`。
pub fn hyperedges_create(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    let map = match body_object(req) {
        Ok(m) => m,
        Err(r) => return r,
    };
    let ty = match need_str_field(&map, "type") {
        Ok(v) => v,
        Err(r) => return r,
    };
    if !matches!(ty.as_str(), "episode" | "semantic" | "temporal") {
        return unprocessable("type must be one of: episode, semantic, temporal");
    }
    let raw_members = match map.get("member_ids") {
        Some(Value::Array(a)) => {
            let mut out = Vec::with_capacity(a.len());
            for item in a {
                match item {
                    Value::String(s) => out.push(s.clone()),
                    _ => return unprocessable("member_ids items must be strings"),
                }
            }
            out
        }
        _ => return unprocessable("member_ids field required and must be an array"),
    };
    if raw_members.len() < 2 {
        return unprocessable("Hyperedge must have at least 2 member nodes");
    }
    match map.get("metadata") {
        None | Some(Value::Null) | Some(Value::Object(_)) => {}
        _ => return unprocessable("metadata must be an object"),
    }
    let topic = match opt_nullable_str_field(&map, "topic") {
        Ok(v) => v,
        Err(r) => return r,
    };
    let conclusion = match opt_nullable_str_field(&map, "conclusion") {
        Ok(v) => v,
        Err(r) => return r,
    };
    let start = match opt_nullable_f64_field(&map, "start_time") {
        Ok(v) => v,
        Err(r) => return r,
    };
    let end = match opt_nullable_f64_field(&map, "end_time") {
        Ok(v) => v,
        Err(r) => return r,
    };
    if has_credentials(topic.iter().chain(conclusion.iter()).map(String::as_str)) {
        return unprocessable(CREDENTIAL_FIELD);
    }

    let mut member_ids: Vec<String> = Vec::new();
    for id in raw_members {
        if !member_ids.contains(&id) {
            member_ids.push(id);
        }
    }
    if member_ids.len() < 2 {
        return bad_request(&format!(
            "Hyperedge must have at least 2 member nodes, got {}",
            member_ids.len()
        ));
    }
    let now = ctx.now() as f64;
    let metadata = match ty.as_str() {
        "episode" => match topic.filter(|t| !t.is_empty()) {
            Some(t) => json!({"topic": t}),
            None => json!({}),
        },
        "semantic" => json!({"conclusion": conclusion.unwrap_or_default()}),
        _ => json!({"start_time": start.unwrap_or(now), "end_time": end.unwrap_or(now)}),
    };
    let spec = HyperedgeSpec {
        hyperedge_type: ty,
        member_ids,
        metadata,
    };
    match ctx.writer.create_hyperedge_from(&spec, now) {
        HyperedgeOutcome::Created(view) => ok(hyperedge_json(&view)),
        HyperedgeOutcome::MemberNotFound(id) => not_found(&format!("Member node {id} not found")),
        HyperedgeOutcome::Unavailable(msg) => unavailable(&msg),
    }
}

/// `GET /conflicts`。
pub fn conflicts_list(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    let limit = match query_int_range(req, "limit", 50, 1, 500) {
        Ok(v) => v as usize,
        Err(r) => return r,
    };
    let include_resolved = match query_bool(req, "include_resolved", false) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let rows = match ctx.store.list_conflicts(limit, include_resolved) {
        Ok(rows) => rows,
        Err(msg) => return unavailable(&msg),
    };
    let stats = ctx
        .writer
        .reconcile_log(1)
        .map_or_else(|| json!({}), |log| log.stats);
    let conflicts: Vec<Value> = rows
        .iter()
        .map(|c| {
            json!({
                "id": c.id,
                "episode_a": c.episode_a,
                "episode_b": c.episode_b,
                "rule_id": c.rule_id,
                "detected_at": c.detected_at,
                "resolved": c.resolved,
                "episode_a_version": c.episode_a_version,
                "episode_b_version": c.episode_b_version,
            })
        })
        .collect();
    ok(json!({"conflicts": conflicts, "total": conflicts.len(), "occ_conflict_stats": stats}))
}

fn conflict_write_error(w: ConflictWrite) -> HttpResponse {
    match w {
        ConflictWrite::NotFound => not_found("Conflict not found"),
        ConflictWrite::Unavailable(msg) => unavailable(&msg),
        ConflictWrite::Done(_) => unreachable!("handled by caller"),
    }
}

/// `POST /conflicts/{conflict_id}/resolve`。
pub fn conflict_resolve(id: &str, _req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match ctx.writer.resolve_conflict(id) {
        ConflictWrite::Done(_) => ok(json!({"status": "resolved", "conflict_id": id})),
        other => conflict_write_error(other),
    }
}

/// `POST /conflicts/resolve-all`。
pub fn conflicts_resolve_all(_req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match ctx.writer.resolve_all_conflicts() {
        ConflictWrite::Done(n) => ok(json!({"status": "all resolved", "resolved": n})),
        other => conflict_write_error(other),
    }
}

/// `POST /conflicts/reconcile`。
pub fn conflicts_reconcile(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    let map = match body_object(req) {
        Ok(m) => m,
        Err(r) => return r,
    };
    if !python_truthy(map.get("node_id")) || !python_truthy(map.get("data")) {
        return bad_request("node_id and data are required");
    }
    let default_strategy = Value::String("lww".to_string());
    let strategy_val = map.get("strategy").unwrap_or(&default_strategy);
    let Some(strategy) = strategy_val.as_str().and_then(ReconcileStrategy::parse) else {
        let shown = match strategy_val {
            Value::String(s) => s.clone(),
            Value::Null => "None".to_string(),
            Value::Bool(true) => "True".to_string(),
            Value::Bool(false) => "False".to_string(),
            other => other.to_string(),
        };
        return bad_request(&format!(
            "Unknown strategy '{shown}'. Use one of: lww, merge, additive"
        ));
    };
    let Some(node_id) = map.get("node_id").and_then(Value::as_str) else {
        return unprocessable("node_id must be a string");
    };
    let Some(Value::Object(data)) = map.get("data") else {
        return unprocessable("data must be an object");
    };
    let expected_version = match map.get("expected_version") {
        None => 1,
        Some(v) => match v.as_i64() {
            Some(n) => n,
            None => return unprocessable("expected_version must be an integer"),
        },
    };
    let force = match map.get("force") {
        None => false,
        Some(Value::Bool(b)) => *b,
        Some(_) => return unprocessable("force must be a boolean"),
    };
    let texts = ["content", "source", "visibility"]
        .into_iter()
        .filter_map(|k| data.get(k).and_then(Value::as_str));
    if has_credentials(texts) {
        return unprocessable(CREDENTIAL_FIELD);
    }

    let request = ReconcileRequest {
        node_id: node_id.to_string(),
        data: data.clone(),
        expected_version,
        strategy,
        force,
    };
    let audit = ctx.store.audit_backend();
    match ctx.writer.reconcile(&request, audit.as_deref()) {
        ReconcileOutcome::Done(r) => ok(json!({
            "conflict": r.conflict,
            "resolved": r.resolved,
            "strategy": r.strategy.as_str(),
            "data": r.data,
            "expected_version": r.expected_version,
            "current_version": r.current_version,
            "written": r.written,
        })),
        ReconcileOutcome::NotFound { id } => not_found(&format!("Memory {id} not found")),
        ReconcileOutcome::Refused { reason } => unprocessable(&reason),
        ReconcileOutcome::Unavailable { message } => unavailable(&message),
    }
}

/// `GET /conflicts/reconcile/log`。
pub fn conflicts_reconcile_log(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    let limit = match query_int_range(req, "limit", 50, 1, 1000) {
        Ok(v) => v as usize,
        Err(r) => return r,
    };
    let Some(log) = ctx.writer.reconcile_log(limit) else {
        return unavailable("Write reconciler not available");
    };
    let records: Vec<Value> = log
        .records
        .iter()
        .map(|r| {
            json!({
                "node_id": r.node_id,
                "expected_version": r.expected_version,
                "current_version": r.current_version,
                "strategy": r.strategy.as_str(),
                "resolved": r.resolved,
                "timestamp": r.timestamp,
                "detail": r.detail,
            })
        })
        .collect();
    ok(json!({
        "reconciler_log": records,
        "reconciler_stats": log.stats,
        "tx_manager_log": [],
        "total_reconciler": records.len(),
        "total_tx_manager": 0,
    }))
}

/// `POST /index/rebuild`：给没有向量的记忆补向量，已有的不重算。
pub fn index_rebuild(_req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match ctx.writer.rebuild_index() {
        IndexRebuild::Done {
            indexed,
            missing,
            remaining: 0,
            total_nodes,
        } => ok(json!({
            "status": "ok",
            "indexed_count": indexed,
            "missing_count": missing,
            "total_nodes": total_nodes,
            "dimension": shm_store_overgraph::DENSE_DIM,
        })),
        IndexRebuild::Done {
            indexed, remaining, ..
        } => unavailable(&format!(
            "{remaining} memories still have no vector (embed failed); {indexed} were filled"
        )),
        IndexRebuild::Busy => detail(409, "Index rebuild already running"),
        IndexRebuild::NoEncoder => unavailable("Text encoder not available"),
        IndexRebuild::Unavailable { message } => unavailable(&message),
    }
}

/// `POST /conceptual/analyze`：只算不存。
pub fn conceptual_analyze(_req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    let analysis = match ctx.store.analyze_concepts() {
        Ok(a) => a,
        Err(msg) => return unavailable(&msg),
    };
    let now = ctx.now();
    let concepts: Vec<Value> = analysis
        .concepts
        .iter()
        .map(|c| {
            json!({
                "concept_name": c.concept_name,
                "description": c.description,
                "abstraction_level": c.abstraction_level,
                "confidence": c.confidence,
                "created_at": now,
                "source_communities": json!(c.source_communities).to_string(),
            })
        })
        .collect();
    let mut out = json!({"concepts_found": analysis.total, "concepts": concepts});
    if analysis.total > concepts.len() {
        out["truncated"] = json!(true);
    }
    ok(out)
}
