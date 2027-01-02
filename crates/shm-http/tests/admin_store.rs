//! 管理类端点（/query、/hyperedges 创建、/conflicts*、/index/rebuild、/conceptual/analyze）
//! 对真实 OverGraph 后端的行为。DB 落 temp_dir，embed 用内存 mock；DB 测试串行。

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use serde_json::{Value, json};
use shm_engine::PipelineOutcome;
use shm_http::bm25::Bm25Index;
use shm_http::{
    AppContext, AuditChainFile, Clock, Embed, EmbedError, FixedClock, HttpConfig, HttpRequest,
    InMemoryRetrievalBackend, OverGraphStoreBackend, OverGraphWriterBackend, RateLimitConfig,
    RateLimiter, TokenInfo, WriteInput, WriterBackend, WriterOptions, handle,
};
use shm_model::SourceType;
use shm_store::{NodeLabel, PropValue, Props};
use shm_store_overgraph::{DENSE_DIM, OverGraphStore};

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);
static DB_SERIAL: Mutex<()> = Mutex::new(());

fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

fn one_hot(i: usize) -> Vec<f32> {
    let mut v = vec![0.0f32; DENSE_DIM];
    v[i % DENSE_DIM] = 1.0;
    v
}

struct MapEmbed(BTreeMap<String, Vec<f32>>);

impl Embed for MapEmbed {
    fn embed(&self, key: &str) -> Result<Vec<f32>, EmbedError> {
        self.0
            .get(key)
            .cloned()
            .ok_or_else(|| EmbedError::UnknownKey(key.to_string()))
    }
}

struct Fx {
    dir: PathBuf,
    store: Arc<OverGraphStore>,
    bm25: Arc<RwLock<Bm25Index>>,
    writer: Arc<OverGraphWriterBackend>,
    ctx: AppContext,
    cfg: HttpConfig,
}

impl Drop for Fx {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct SharedWriter(Arc<OverGraphWriterBackend>);

impl WriterBackend for SharedWriter {
    fn run_pipeline(&self, input: &WriteInput) -> shm_http::WriteResult {
        self.0.run_pipeline(input)
    }
    fn create_hyperedge_from(
        &self,
        spec: &shm_http::HyperedgeSpec,
        now: f64,
    ) -> shm_http::HyperedgeOutcome {
        self.0.create_hyperedge_from(spec, now)
    }
    fn reconcile(
        &self,
        req: &shm_http::ReconcileRequest,
        audit: Option<&dyn shm_http::AuditBackend>,
    ) -> shm_http::ReconcileOutcome {
        self.0.reconcile(req, audit)
    }
    fn reconcile_log(&self, limit: usize) -> Option<shm_http::ReconcileLog> {
        self.0.reconcile_log(limit)
    }
    fn resolve_conflict(&self, id: &str) -> shm_http::ConflictWrite {
        self.0.resolve_conflict(id)
    }
    fn resolve_all_conflicts(&self) -> shm_http::ConflictWrite {
        self.0.resolve_all_conflicts()
    }
    fn archive(
        &self,
        id: &str,
        audit: Option<&dyn shm_http::AuditBackend>,
    ) -> shm_http::ArchiveOutcome {
        self.0.archive(id, audit)
    }
    fn restore(&self, id: &str) -> shm_http::RestoreOutcome {
        self.0.restore(id)
    }
    fn rebuild_index(&self) -> shm_http::IndexRebuild {
        self.0.rebuild_index()
    }
}

fn fixture(name: &str, embeds: &[(&str, usize)]) -> Fx {
    let n = DIR_SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("shm_admin_{}_{}_{}", std::process::id(), name, n));
    std::fs::create_dir_all(&dir).unwrap();
    let store = Arc::new(OverGraphStore::open_dense(dir.join("db")).unwrap());
    let audit_path = dir.join("audit_chain.json");
    std::fs::write(&audit_path, "[]").unwrap();
    let audit: Arc<dyn shm_http::AuditBackend> = Arc::new(AuditChainFile::new(&audit_path));
    let bm25 = Arc::new(RwLock::new(Bm25Index::default()));
    let embed: Arc<dyn Embed> = Arc::new(MapEmbed(
        embeds
            .iter()
            .map(|(k, i)| (k.to_string(), one_hot(*i)))
            .collect(),
    ));
    let writer = Arc::new(OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            embed: Some(embed),
            bm25: Some(Arc::clone(&bm25)),
            write_gate: Some(Arc::new(Mutex::new(()))),
            id_base: Some("t".to_string()),
            ..WriterOptions::default()
        },
    ));
    let clock = Arc::new(FixedClock::new(1000));
    let ctx = AppContext {
        store: Box::new(OverGraphStoreBackend::with_audit(Arc::clone(&store), audit)),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer: Box::new(SharedWriter(Arc::clone(&writer))),
        rate_limiter: RateLimiter::new(
            RateLimitConfig {
                window: 60,
                max: 10000,
                retry_after: 60,
            },
            clock as Arc<dyn Clock>,
        ),
        working_memory: shm_http::WorkingMemory::new(),
        dream: shm_http::DreamShared::default(),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    };
    let mut cfg = HttpConfig::default();
    cfg.auth.tokens.insert(
        "secret".to_string(),
        TokenInfo {
            scope: "admin".to_string(),
        },
    );
    Fx {
        dir,
        store,
        bm25,
        writer,
        ctx,
        cfg,
    }
}

impl Fx {
    fn post(&self, path: &str, body: Value) -> (u16, Value) {
        self.call(
            HttpRequest::new("POST", path)
                .json(&body.to_string())
                .header("Authorization", "Bearer secret"),
        )
    }

    fn get(&self, path: &str) -> (u16, Value) {
        self.call(HttpRequest::new("GET", path).header("Authorization", "Bearer secret"))
    }

    fn call(&self, req: HttpRequest) -> (u16, Value) {
        let resp = handle(req, &self.cfg, &self.ctx);
        let v = serde_json::from_str(&resp.body).unwrap_or(Value::Null);
        (resp.status, v)
    }

    fn remember(&self, content: &str) -> String {
        let res = self.writer.run_pipeline(&WriteInput {
            content: content.to_string(),
            source: "t".to_string(),
            force_promote: false,
            source_type: SourceType::Direct,
            namespace: None,
            visibility: "private".to_string(),
            metadata: None,
            created_at: 1.0,
            supersedes: Vec::new(),
            amends: Vec::new(),
        });
        assert_eq!(res.outcome, PipelineOutcome::Created);
        res.episode_id
    }

    fn node(&self, label: NodeLabel, id: &str) -> Option<Props> {
        self.store.get_node(label, id).unwrap().map(|(_, p)| p)
    }

    fn put(&self, label: NodeLabel, id: &str, props: &[(&str, PropValue)]) {
        let mut p = Props::new();
        p.insert("id".to_string(), PropValue::Str(id.to_string()));
        for (k, v) in props {
            p.insert(k.to_string(), v.clone());
        }
        self.store.upsert_node(label, id, &p, None).unwrap();
    }

    fn vector_hits(&self, slot: usize) -> Vec<String> {
        self.store
            .vector_search_dense(&one_hot(slot), 10, None)
            .unwrap()
            .into_iter()
            .filter(|(_, score)| *score > 0.99)
            .map(|(id, _)| id)
            .collect()
    }
}

fn s(v: &str) -> PropValue {
    PropValue::Str(v.to_string())
}

fn hyperedge_count(fx: &Fx) -> usize {
    fx.store
        .count_nodes(Some(NodeLabel::HyperedgeNode))
        .unwrap()
}

#[test]
fn query_runs_read_only_gql_with_params_and_rejects_bad_input() {
    let _g = db_guard();
    let fx = fixture("query", &[("alpha", 1), ("beta", 2)]);
    let a = fx.remember("alpha");
    fx.remember("beta");

    let (st, v) = fx.post(
        "/query",
        json!({"query": "MATCH (n:EpisodeNode) WHERE n.content = $c RETURN n.id AS id, n.content AS content",
               "params": {"c": "alpha"}}),
    );
    assert_eq!(st, 200, "{v}");
    assert_eq!(v["count"], 1);
    assert_eq!(v["rows"][0], json!({"id": a, "content": "alpha"}));
    assert!(v.get("truncated").is_none());

    let (st, v) = fx.post(
        "/query",
        json!({"query": "MATCH (n:EpisodeNode) RETURN n", "params": {}}),
    );
    assert_eq!(st, 200, "{v}");
    assert_eq!(v["count"], 2);
    let text = v["rows"][0]["n"].to_string();
    assert!(text.contains("\"props\""), "{text}");
    assert!(!text.contains("dense"), "vectors must not leak: {text}");

    let (st, _) = fx.post("/query", json!({"query": "MATCH (n RETURN n"}));
    assert_eq!(st, 400);
    let (st, _) = fx.post("/query", json!({"query": "MATCH (n) DELETE n"}));
    assert_eq!(st, 400);
    let (st, _) = fx.post(
        "/query",
        json!({"query": "MATCH (n:EpisodeNode) RETURN n", "params": [1]}),
    );
    assert_eq!(st, 400);
    assert_eq!(
        fx.store.count_nodes(Some(NodeLabel::EpisodeNode)).unwrap(),
        2
    );
}

#[test]
fn query_over_row_cap_reports_truncated() {
    let _g = db_guard();
    let fx = fixture("cap", &[]);
    for i in 0..1001 {
        fx.put(NodeLabel::ConflictNode, &format!("c{i}"), &[]);
    }
    let (st, v) = fx.post(
        "/query",
        json!({"query": "MATCH (n:ConflictNode) RETURN n.id AS id"}),
    );
    assert_eq!(st, 200, "{v}");
    assert_eq!(v["count"], 1000);
    assert_eq!(v["truncated"], true);
}

#[test]
fn hyperedge_create_dedupes_links_members_and_is_readable() {
    let _g = db_guard();
    let fx = fixture("hedge", &[("a", 1), ("b", 2)]);
    let a = fx.remember("a");
    let b = fx.remember("b");

    let (st, v) = fx.post(
        "/hyperedges",
        json!({"type": "semantic", "member_ids": [a, b, a], "conclusion": "both"}),
    );
    assert_eq!(st, 200, "{v}");
    assert_eq!(v["member_ids"], json!([a, b]));
    let id = v["id"].as_str().unwrap().to_string();

    let (st, got) = fx.get(&format!("/hyperedges/{id}"));
    assert_eq!(st, 200, "{got}");
    assert_eq!(got["member_ids"], json!([a, b]));
    assert_eq!(got["type"], "semantic");

    let before = hyperedge_count(&fx);
    let (st, _) = fx.post(
        "/hyperedges",
        json!({"type": "episode", "member_ids": [a, a]}),
    );
    assert_eq!(st, 400);
    let (st, v) = fx.post(
        "/hyperedges",
        json!({"type": "episode", "member_ids": [a, "ghost"]}),
    );
    assert_eq!(st, 404);
    assert!(v["detail"].as_str().unwrap().contains("ghost"));
    assert_eq!(hyperedge_count(&fx), before);
    let (st, _) = fx.post(
        "/hyperedges",
        json!({"type": "episode", "member_ids": [a, b], "topic": "password=hunter2hunter2"}),
    );
    assert_eq!(st, 422);
}

#[test]
fn conflicts_list_resolve_and_resolve_all() {
    let _g = db_guard();
    let fx = fixture("conf", &[]);
    for (id, at, resolved) in [("k1", 10.0, false), ("k2", 20.0, false), ("k3", 30.0, true)] {
        fx.put(
            NodeLabel::ConflictNode,
            id,
            &[
                ("episode_a", s("ea")),
                ("episode_b", s("eb")),
                ("rule_id", s("r")),
                ("detected_at", PropValue::Float(at)),
                ("resolved", PropValue::Bool(resolved)),
            ],
        );
    }
    let (st, v) = fx.get("/conflicts");
    assert_eq!(st, 200, "{v}");
    let ids: Vec<&str> = v["conflicts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["k2", "k1"]);
    let (_, v) = fx.call(
        HttpRequest::new("GET", "/conflicts")
            .with_query("include_resolved", "true")
            .header("Authorization", "Bearer secret"),
    );
    assert_eq!(v["total"], 3);

    let (st, _) = fx.post("/conflicts/nope/resolve", json!({}));
    assert_eq!(st, 404);
    let (st, v) = fx.post("/conflicts/k1/resolve", json!({}));
    assert_eq!(st, 200, "{v}");
    assert_eq!(v["conflict_id"], "k1");
    assert_eq!(
        fx.node(NodeLabel::ConflictNode, "k1")
            .unwrap()
            .get("resolved"),
        Some(&PropValue::Bool(true))
    );

    let (st, v) = fx.post("/conflicts/resolve-all", json!({}));
    assert_eq!(st, 200, "{v}");
    assert_eq!(v["resolved"], 1);
    let (_, v) = fx.get("/conflicts");
    assert_eq!(v["total"], 0);
    let (_, v) = fx.post("/conflicts/resolve-all", json!({}));
    assert_eq!(v["resolved"], 0);
}

#[test]
fn reconcile_writes_content_vector_and_bm25_only_when_versions_agree() {
    let _g = db_guard();
    let fx = fixture("rec", &[("old text", 1), ("fresh words", 9)]);
    let id = fx.remember("old text");
    assert_eq!(fx.vector_hits(1), std::slice::from_ref(&id));

    // 版本不符：只返回消解结果，什么都不写。
    let (st, v) = fx.post(
        "/conflicts/reconcile",
        json!({"node_id": id, "data": {"content": "fresh words"}, "expected_version": 5, "strategy": "lww"}),
    );
    assert_eq!(st, 200, "{v}");
    assert_eq!(v["conflict"], true);
    assert_eq!(v["current_version"], 1);
    assert_eq!(v["written"], json!([]));
    let props = fx.node(NodeLabel::EpisodeNode, &id).unwrap();
    assert_eq!(props.get("content"), Some(&s("old text")));

    // 版本相符：写入并带动向量与 BM25，version +1。
    let (st, v) = fx.post(
        "/conflicts/reconcile",
        json!({"node_id": id, "data": {"content": "fresh words", "extra": 1}, "expected_version": 1}),
    );
    assert_eq!(st, 200, "{v}");
    assert_eq!(v["conflict"], false);
    let props = fx.node(NodeLabel::EpisodeNode, &id).unwrap();
    assert_eq!(props.get("content"), Some(&s("fresh words")));
    assert_eq!(props.get("version"), Some(&PropValue::Int(2)));
    assert!(!props.contains_key("extra"));
    assert_eq!(fx.vector_hits(9), std::slice::from_ref(&id));
    assert!(fx.vector_hits(1).is_empty());
    let hits = fx.bm25.read().unwrap().query("fresh", 5);
    assert_eq!(hits.len(), 1);
    assert!(fx.bm25.read().unwrap().query("old", 5).is_empty());

    // 旧版本号再来一次 = 冲突，不覆盖；force 才覆盖。
    let (_, v) = fx.post(
        "/conflicts/reconcile",
        json!({"node_id": id, "data": {"source": "other"}, "expected_version": 1}),
    );
    assert_eq!(v["conflict"], true);
    assert_eq!(
        fx.node(NodeLabel::EpisodeNode, &id).unwrap().get("source"),
        Some(&s("t"))
    );
    let (st, _) = fx.post(
        "/conflicts/reconcile",
        json!({"node_id": id, "data": {"source": "other"}, "expected_version": 1, "force": true}),
    );
    assert_eq!(st, 200);
    assert_eq!(
        fx.node(NodeLabel::EpisodeNode, &id).unwrap().get("source"),
        Some(&s("other"))
    );

    let (st, v) = fx.get("/conflicts/reconcile/log");
    assert_eq!(st, 200, "{v}");
    assert_eq!(v["total_reconciler"], 4);
    assert_eq!(v["reconciler_log"][0]["detail"], "force_write");
}

#[test]
fn reconcile_refuses_protected_missing_and_bad_input() {
    let _g = db_guard();
    let fx = fixture("rec2", &[("keep me", 1)]);
    let id = fx.remember("keep me");
    fx.store
        .patch_node_props(
            NodeLabel::EpisodeNode,
            &id,
            &Props::from([("protected".to_string(), PropValue::Bool(true))]),
        )
        .unwrap();
    let (st, _) = fx.post(
        "/conflicts/reconcile",
        json!({"node_id": id, "data": {"content": "x"}, "expected_version": 1}),
    );
    assert_eq!(st, 422);
    assert_eq!(
        fx.node(NodeLabel::EpisodeNode, &id).unwrap().get("content"),
        Some(&s("keep me"))
    );
    let (st, _) = fx.post(
        "/conflicts/reconcile",
        json!({"node_id": "ghost", "data": {"content": "x"}}),
    );
    assert_eq!(st, 404);
    let (st, _) = fx.post("/conflicts/reconcile", json!({"node_id": id, "data": {}}));
    assert_eq!(st, 400);
    let (st, _) = fx.post(
        "/conflicts/reconcile",
        json!({"node_id": id, "data": {"content": "x"}, "strategy": "nope"}),
    );
    assert_eq!(st, 400);
    let (st, _) = fx.post(
        "/conflicts/reconcile",
        json!({"node_id": id, "data": {"content": "token=sk-abcdefghijklmnopqrstuvwxyz123456"}}),
    );
    assert_eq!(st, 422);
}

#[test]
fn index_rebuild_fills_only_missing_vectors() {
    let _g = db_guard();
    let fx = fixture("idx", &[("one", 3), ("two", 4), ("three", 5)]);
    let keep = fx.remember("one");
    for (id, text) in [("m1", "two"), ("m2", "three")] {
        fx.put(NodeLabel::EpisodeNode, id, &[("content", s(text))]);
    }
    let (st, v) = fx.post("/index/rebuild", json!({}));
    assert_eq!(st, 200, "{v}");
    assert_eq!(v["indexed_count"], 2);
    assert_eq!(v["missing_count"], 2);
    assert_eq!(v["total_nodes"], 3);
    assert_eq!(fx.vector_hits(4), ["m1"]);
    assert_eq!(fx.vector_hits(3), [keep]);

    let (_, v) = fx.post("/index/rebuild", json!({}));
    assert_eq!(v["indexed_count"], 0);
    assert_eq!(v["missing_count"], 0);
}

#[test]
fn index_rebuild_is_503_while_embed_fails() {
    let _g = db_guard();
    let fx = fixture("idx503", &[]);
    fx.put(NodeLabel::EpisodeNode, "m1", &[("content", s("unknown"))]);
    let (st, v) = fx.post("/index/rebuild", json!({}));
    assert_eq!(st, 503, "{v}");
}

#[test]
fn conceptual_analyze_counts_shared_keywords_across_communities_without_storing() {
    let _g = db_guard();
    let fx = fixture("conc", &[]);
    for (id, kws) in [
        ("c1", r#"["Rust","db"]"#),
        ("c2", r#"["rust"]"#),
        ("c3", r#"["rust","db"]"#),
        ("c4", "[]"),
    ] {
        fx.put(NodeLabel::CommunityNode, id, &[("keywords", s(kws))]);
    }
    let (st, v) = fx.post("/conceptual/analyze", json!({}));
    assert_eq!(st, 200, "{v}");
    assert_eq!(v["concepts_found"], 2);
    assert_eq!(v["concepts"][0]["concept_name"], "rust");
    assert_eq!(v["concepts"][0]["abstraction_level"], "theory");
    assert_eq!(fx.store.count_nodes(None).unwrap(), 4);
}

#[test]
fn archive_only_marks_audits_first_and_is_undone_by_restore() {
    let _g = db_guard();
    let mut fx = fixture("arch", &[("noise", 1), ("keep me", 2)]);
    let id = fx.remember("noise");
    let path = format!("/episodes/{id}/archive");
    let before = fx.node(NodeLabel::EpisodeNode, &id).unwrap();
    let blocks = |fx: &Fx| {
        let text = std::fs::read_to_string(fx.dir.join("audit_chain.json")).unwrap();
        let v: Value = serde_json::from_str(&text).unwrap();
        v.as_array().unwrap().len()
    };

    let (st, v) = fx.post(&path, json!({}));
    assert_eq!((st, &v["status"]), (200, &json!("archived")), "{v}");
    assert_eq!(v["episode_id"], json!(id));
    let mut after = fx.node(NodeLabel::EpisodeNode, &id).unwrap();
    assert_eq!(after.remove("archived"), Some(PropValue::Bool(true)));
    let mut expect = before;
    expect.remove("archived");
    assert_eq!(after, expect, "只加标记");
    assert_eq!(fx.vector_hits(1), std::slice::from_ref(&id));
    assert_eq!(blocks(&fx), 1);

    let (st, v) = fx.post(&path, json!({}));
    assert_eq!((st, &v["status"]), (200, &json!("already_archived")));
    assert_eq!(blocks(&fx), 1, "重复归档不再写审计");

    let (st, _) = fx.post(&format!("/episodes/{id}/restore"), json!({}));
    assert_eq!(st, 200);
    let props = fx.node(NodeLabel::EpisodeNode, &id).unwrap();
    assert_eq!(props.get("archived"), Some(&s("false")));
    assert_eq!(props.get("content"), Some(&s("noise")));

    assert_eq!(fx.post("/episodes/ghost/archive", json!({})).0, 404);
    let locked = fx.remember("keep me");
    let mark = Props::from([("protected".to_string(), PropValue::Bool(true))]);
    fx.store
        .patch_node_props(NodeLabel::EpisodeNode, &locked, &mark)
        .unwrap();
    let locked_path = format!("/episodes/{locked}/archive");
    assert_eq!(fx.post(&locked_path, json!({})).0, 422);

    // 没有审计后端：503，且不改库。
    fx.ctx.store = Box::new(OverGraphStoreBackend::new(Arc::clone(&fx.store)));
    assert_eq!(fx.post(&path, json!({})).0, 503);
    let props = fx.node(NodeLabel::EpisodeNode, &id).unwrap();
    assert_eq!(props.get("archived"), Some(&s("false")));
}
