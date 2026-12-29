//! TASK-20261228-22 — R6 `/dream/candidates*` 4 路由（design §4 断言 #1–#11 + 附加）。
//!
//! hermetic：`FixedClock` 驱动、无真 sleep、不读 `$HOME`、不写 `data/`、不联网。

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::sync::Arc;

use serde_json::Value;
use shm_http::{
    AppContext, Clock, DreamCandidateRecord, DreamShared, FixedClock, HttpConfig, HttpRequest,
    InMemoryDreamCandidateStore, InMemoryRetrievalBackend, InMemoryStoreBackend,
    InMemoryWriterBackend, RateLimitConfig, RateLimiter, TokenInfo, handle, sync_spawner,
};

fn admin_cfg() -> HttpConfig {
    let mut cfg = HttpConfig::default();
    cfg.auth.tokens.insert(
        "secret".to_string(),
        TokenInfo {
            scope: "admin".to_string(),
        },
    );
    cfg
}

fn make_ctx(clock: Rc<dyn Clock>, dream: DreamShared) -> AppContext {
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(
            RateLimitConfig {
                window: 60,
                max: 100,
                retry_after: 60,
            },
            clock,
        ),
        working_memory: shm_http::WorkingMemory::new(),
        // R9-4：同步 spawner（trigger 在 handle 内联收口；候选断言不变）。
        dream: dream.with_spawner(sync_spawner()),
        candidates: Arc::new(InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
    }
}

fn clock_at(t: u64) -> Rc<dyn Clock> {
    Rc::new(FixedClock::new(t))
}

fn authed(method: &str, path: &str) -> HttpRequest {
    HttpRequest::new(method, path).header("Authorization", "Bearer secret")
}

fn post(path: &str, body: &str) -> HttpRequest {
    authed("POST", path)
        .header("Content-Length", body.len().to_string())
        .json(body)
}

fn json(resp_body: &str) -> Value {
    serde_json::from_str(resp_body).expect("JSON body")
}

fn make_record(dream_id: &str, created_at: f64) -> DreamCandidateRecord {
    let mut stats: BTreeMap<String, i64> = BTreeMap::new();
    stats.insert("created".to_string(), 1);
    stats.insert("updated".to_string(), 0);
    stats.insert("deleted".to_string(), 0);
    DreamCandidateRecord {
        dream_id: dream_id.to_string(),
        created_at,
        trigger_mode: "explicit".to_string(),
        stats,
        community_count: 1,
        prune_count: 0,
        conflict_count: 0,
        community_summaries: Vec::new(),
        prune_ops: Vec::new(),
        merge_ops: Vec::new(),
        applied: false,
        discarded: false,
    }
}

// ───────────────────────── #1 空 store → 200 {"candidates":[],"total":0} ──

#[test]
fn empty_store_lists_empty_candidates_total_zero() {
    let ctx = make_ctx(clock_at(0), DreamShared::new(0.0));
    let resp = handle(authed("GET", "/dream/candidates"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp.body);
    assert_eq!(v["candidates"], serde_json::json!([]));
    assert_eq!(v["total"], 0);
}

// ───────────────────────── #2 显式 trigger 产候选且 id 一致 ─────────────

#[test]
fn trigger_success_writes_candidate_with_same_id() {
    let ctx = make_ctx(clock_at(7), DreamShared::new(0.0));
    let trig = handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    assert_eq!(trig.status, 200, "{}", trig.body);
    let t = json(&trig.body);
    let id = t["dream_id"].as_str().expect("dream_id").to_string();
    assert_eq!(id, "dream_7_1");

    let resp = handle(authed("GET", "/dream/candidates"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp.body);
    assert_eq!(v["total"], 1, "{}", resp.body);
    let cands = v["candidates"].as_array().expect("array");
    assert_eq!(cands.len(), 1);
    assert_eq!(cands[0]["dream_id"], id, "候选 id 必须 == trigger 响应 id");
}

// ───────────────────────── #3 detail 命中（12 字段） ───────────────────

#[test]
fn candidate_detail_has_all_twelve_fields() {
    let ctx = make_ctx(clock_at(7), DreamShared::new(0.0));
    let trig = handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    let id = json(&trig.body)["dream_id"].as_str().unwrap().to_string();

    let resp = handle(
        authed("GET", &format!("/dream/candidates/{id}")),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp.body);
    let keys: BTreeSet<&str> = v
        .as_object()
        .expect("object")
        .keys()
        .map(|s| s.as_str())
        .collect();
    let expected: BTreeSet<&str> = [
        "dream_id",
        "created_at",
        "trigger_mode",
        "stats",
        "community_count",
        "prune_count",
        "conflict_count",
        "community_summaries",
        "prune_ops",
        "merge_ops",
        "applied",
        "discarded",
    ]
    .into_iter()
    .collect();
    // DreamCandidateDetail 13 字段（created_at 等 12 个名字 + 见下）
    assert_eq!(keys.len(), 12);
    assert_eq!(keys, expected, "detail 字段集漂移");
    assert_eq!(v["dream_id"], id);
    assert_eq!(v["trigger_mode"], "explicit");
    assert_eq!(v["applied"], false);
    assert_eq!(v["discarded"], false);
    assert_eq!(v["community_count"], 1);
    assert_eq!(v["prune_count"], 0);
    assert_eq!(v["conflict_count"], 0);
    assert_eq!(
        v["stats"],
        serde_json::json!({"created":1,"updated":0,"deleted":0}),
        "stats 形状 {{created, updated, deleted}}"
    );
    assert_eq!(v["created_at"].as_f64(), Some(7.0));
    // 空节点集：单社区 c0、0 成员（D5：仅 id/member_count/member_ids）。
    let comms = v["community_summaries"].as_array().expect("array");
    assert_eq!(comms.len(), 1);
    assert_eq!(comms[0]["id"], "c0");
    assert_eq!(comms[0]["member_count"], 0);
    assert_eq!(comms[0]["member_ids"], serde_json::json!([]));
    assert_eq!(v["prune_ops"], serde_json::json!([]));
    assert_eq!(v["merge_ops"], serde_json::json!([]));
}

// ───────────────────────── #4 detail 缺失 → 404 ────────────────────────

#[test]
fn candidate_detail_missing_returns_404() {
    let ctx = make_ctx(clock_at(0), DreamShared::new(0.0));
    let resp = handle(
        authed("GET", "/dream/candidates/dream_missing_1"),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 404, "{}", resp.body);
    assert_eq!(
        json(&resp.body)["detail"],
        "Dream candidate dream_missing_1 not found"
    );
}

// ───────────────────────── #5 apply 命中 → success:true + applied:true ──

#[test]
fn apply_hit_marks_applied_and_returns_success() {
    let ctx = make_ctx(clock_at(7), DreamShared::new(0.0));
    let trig = handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    let id = json(&trig.body)["dream_id"].as_str().unwrap().to_string();

    let resp = handle(
        post(&format!("/dream/candidates/{id}/apply"), "{}"),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp.body);
    assert_eq!(v["success"], true);
    assert_eq!(v["dream_id"], id);
    assert_eq!(v["message"], "Dream applied to production");

    let detail = handle(
        authed("GET", &format!("/dream/candidates/{id}")),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(json(&detail.body)["applied"], true);
}

// ───────────────────────── #6 apply 缺失 → 200 success:false（非 404）──

#[test]
fn apply_missing_returns_200_false_not_404() {
    let ctx = make_ctx(clock_at(0), DreamShared::new(0.0));
    let resp = handle(
        post("/dream/candidates/dream_missing_1/apply", "{}"),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "apply 恒 200（P6/D3）: {}", resp.body);
    let v = json(&resp.body);
    assert_eq!(v["success"], false);
    assert_eq!(v["dream_id"], "dream_missing_1");
    assert_eq!(v["message"], "Apply failed (see logs)");
}

// ───────────────────────── #7 discard 命中 + 幂等二次 ──────────────────

#[test]
fn discard_hit_marks_discarded_and_is_idempotent() {
    let ctx = make_ctx(clock_at(7), DreamShared::new(0.0));
    let trig = handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    let id = json(&trig.body)["dream_id"].as_str().unwrap().to_string();

    let resp = handle(
        post(&format!("/dream/candidates/{id}/discard"), "{}"),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp.body);
    assert_eq!(v["status"], "ok");
    assert_eq!(v["dream_id"], id);
    assert_eq!(v["message"], "Dream candidate discarded");

    let detail = handle(
        authed("GET", &format!("/dream/candidates/{id}")),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(json(&detail.body)["discarded"], true);

    // P6/D10：二次 discard 仍 200 ok（幂等，不 404）。
    let again = handle(
        post(&format!("/dream/candidates/{id}/discard"), "{}"),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(again.status, 200, "{}", again.body);
    assert_eq!(json(&again.body)["status"], "ok");
}

// ───────────────────────── #8 discard 缺失 → 404 ───────────────────────

#[test]
fn discard_missing_returns_404() {
    let ctx = make_ctx(clock_at(0), DreamShared::new(0.0));
    let resp = handle(
        post("/dream/candidates/dream_missing_1/discard", "{}"),
        &admin_cfg(),
        &ctx,
    );
    assert_eq!(resp.status, 404, "{}", resp.body);
    assert_eq!(
        json(&resp.body)["detail"],
        "Dream candidate dream_missing_1 not found"
    );
}

// ───────────────────────── #9/#10 list 过滤 applied / discarded ────────

#[test]
fn list_filters_out_applied_and_discarded() {
    let ctx = make_ctx(clock_at(0), DreamShared::new(0.0));
    for id in ["dream_1_1", "dream_2_1", "dream_3_1"] {
        ctx.candidates.save(make_record(id, 0.0));
    }
    handle(
        post("/dream/candidates/dream_1_1/apply", "{}"),
        &admin_cfg(),
        &ctx,
    );
    handle(
        post("/dream/candidates/dream_2_1/discard", "{}"),
        &admin_cfg(),
        &ctx,
    );

    let resp = handle(authed("GET", "/dream/candidates"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp.body);
    assert_eq!(v["total"], 1, "只剩 pending 的 dream_3_1: {}", resp.body);
    let cands = v["candidates"].as_array().expect("array");
    assert_eq!(cands.len(), 1);
    assert_eq!(cands[0]["dream_id"], "dream_3_1");
}

// ───────────────────────── #11 list(50) 截断 + total==50 ───────────────

#[test]
fn list_caps_at_fifty_and_orders_descending() {
    let ctx = make_ctx(clock_at(0), DreamShared::new(0.0));
    for i in 0..60 {
        ctx.candidates
            .save(make_record(&format!("dream_{i}_1"), i as f64));
    }
    let resp = handle(authed("GET", "/dream/candidates"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v = json(&resp.body);
    let cands = v["candidates"].as_array().expect("array");
    assert_eq!(cands.len(), 50, "只返 50 条");
    assert_eq!(v["total"], 50, "total == len(candidates)（对齐 Python）");
    // dream_id 字典序倒序：lexicographic 最大是 "dream_9_1"。
    assert_eq!(cands[0]["dream_id"], "dream_9_1");
    let ids: Vec<&str> = cands
        .iter()
        .map(|c| c["dream_id"].as_str().unwrap())
        .collect();
    let mut sorted = ids.clone();
    sorted.sort();
    sorted.reverse();
    assert_eq!(ids, sorted, "dream_id 字典序倒序");
}

// ───────────────────────── summary 7 字段 + trigger 后摘要内容 ─────────

#[test]
fn candidate_summary_has_seven_fields() {
    let ctx = make_ctx(clock_at(7), DreamShared::new(0.0));
    handle(post("/memories/dream/trigger", "{}"), &admin_cfg(), &ctx);
    let resp = handle(authed("GET", "/dream/candidates"), &admin_cfg(), &ctx);
    let v = json(&resp.body);
    let item = &v["candidates"][0];
    let keys: BTreeSet<&str> = item
        .as_object()
        .expect("object")
        .keys()
        .map(|s| s.as_str())
        .collect();
    let expected: BTreeSet<&str> = [
        "dream_id",
        "created_at",
        "trigger_mode",
        "community_count",
        "prune_count",
        "conflict_count",
        "stats",
    ]
    .into_iter()
    .collect();
    assert_eq!(keys, expected, "summary 7 字段漂移");
    assert_eq!(
        item["stats"],
        serde_json::json!({"created":1,"updated":0,"deleted":0})
    );
}
