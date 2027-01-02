//! `POST /ontology/evolve` 落库：可读性、幂等、跳过非现行记忆、先审计、干跑不写。
//!
//! hermetic：DB 在 temp_dir，不联网；overgraph 全局池 → 用全局 Mutex 串行。

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::{Value, json};
use shm_governance::audit::{AuditOperation, AuditTrace, BlockStats};
use shm_http::{
    AppContext, AuditBackend, Clock, DreamShared, Embed, EmbedError, FixedClock, HttpConfig,
    HttpRequest, InMemoryDreamCandidateStore, OverGraphRetrievalBackend, OverGraphStoreBackend,
    OverGraphWriterBackend, RateLimitConfig, RateLimiter, SidecarError, TokenInfo, WriterOptions,
    handle,
};
use shm_store::{EdgeLabel, NodeLabel, NodeRef, PropValue, Props};
use shm_store_overgraph::OverGraphStore;

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);
static DB_SERIAL: Mutex<()> = Mutex::new(());

fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

struct NoEmbed;

impl Embed for NoEmbed {
    fn embed(&self, _key: &str) -> Result<Vec<f32>, EmbedError> {
        Err(EmbedError::Unavailable("mock".to_string()))
    }
}

#[derive(Default)]
struct Spy {
    blocks: Mutex<Vec<Vec<AuditOperation>>>,
    /// 审计时 Tim Cook 的侧车还没被改写。
    sidecar_seen_at_audit: Mutex<Vec<Option<String>>>,
    store: Mutex<Option<Arc<OverGraphStore>>>,
}

impl AuditBackend for Spy {
    fn trace(&self, _node_id: &str) -> Option<AuditTrace> {
        None
    }
    fn append(&self, ops: &[AuditOperation], _s: &BlockStats) -> Result<String, SidecarError> {
        if let Some(store) = self.store.lock().unwrap().as_ref() {
            let v = store
                .get_prop_json(NodeLabel::EntityNode, "tim", "attrs_json")
                .unwrap();
            self.sidecar_seen_at_audit.lock().unwrap().push(v);
        }
        self.blocks.lock().unwrap().push(ops.to_vec());
        Ok("h".into())
    }
}

struct Fixture {
    store: Arc<OverGraphStore>,
    ctx: AppContext,
    spy: Arc<Spy>,
    dir: std::path::PathBuf,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn strs(pairs: &[(&str, &str)]) -> Props {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), PropValue::Str(v.to_string())))
        .collect()
}

fn fixture(with_audit: bool) -> Fixture {
    let n = DIR_SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("shm_evolve_{}_{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let store = Arc::new(OverGraphStore::open_dense(dir.join("db")).unwrap());
    let spy = Arc::new(Spy::default());
    *spy.store.lock().unwrap() = Some(Arc::clone(&store));
    let audit: Option<Arc<dyn AuditBackend>> = with_audit.then(|| spy.clone() as _);
    let store_backend = match audit {
        Some(a) => OverGraphStoreBackend::with_audit(Arc::clone(&store), a),
        None => OverGraphStoreBackend::new(Arc::clone(&store)),
    };
    let writer = OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            id_base: Some("evo".into()),
            write_gate: Some(Arc::new(Mutex::new(()))),
            ..WriterOptions::default()
        },
    );
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(1000));
    let ctx = AppContext {
        store: Box::new(store_backend),
        retrieval: Box::new(OverGraphRetrievalBackend::new(
            Arc::clone(&store),
            Box::new(NoEmbed),
        )),
        writer: Box::new(writer),
        rate_limiter: RateLimiter::new(
            RateLimitConfig {
                window: 60,
                max: 1000,
                retry_after: 60,
            },
            clock,
        ),
        working_memory: shm_http::WorkingMemory::new(),
        dream: DreamShared::default(),
        candidates: Arc::new(InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    };
    Fixture {
        store,
        ctx,
        spy,
        dir,
    }
}

const TEXT: &str = "Tim Cook is the CEO of Apple Inc.";
const TEXT_CN: &str = "Tim Cook 现任CEO。";

fn seed(f: &Fixture, ep: &str, content: &str, extra: &[(&str, PropValue)]) {
    let mut p = strs(&[("id", ep), ("content", content)]);
    p.extend(extra.iter().map(|(k, v)| (k.to_string(), v.clone())));
    f.store
        .upsert_node(NodeLabel::EpisodeNode, ep, &p, None)
        .unwrap();
    for (id, name, ty) in [
        ("tim", "Tim Cook", "Person"),
        ("apple", "Apple Inc", "Organization"),
    ] {
        f.store
            .upsert_node(
                NodeLabel::EntityNode,
                id,
                &strs(&[("id", id), ("name", name), ("entity_type", ty)]),
                None,
            )
            .unwrap();
        f.store
            .upsert_edge(
                &NodeRef {
                    label: NodeLabel::EntityNode,
                    key: id.into(),
                },
                &NodeRef {
                    label: NodeLabel::EpisodeNode,
                    key: ep.into(),
                },
                &EdgeLabel::Mentions,
                &Props::new(),
            )
            .unwrap();
    }
}

fn call(f: &Fixture, method: &str, path: &str, body: &str) -> (u16, Value) {
    let mut cfg = HttpConfig::default();
    cfg.auth.tokens.insert(
        "secret".into(),
        TokenInfo {
            scope: "admin".into(),
        },
    );
    let req = HttpRequest::new(method, path)
        .header("Authorization", "Bearer secret")
        .header("Content-Length", body.len().to_string())
        .json(body);
    let resp = handle(req, &cfg, &f.ctx);
    (
        resp.status,
        serde_json::from_str(&resp.body).unwrap_or(Value::Null),
    )
}

fn evolve(f: &Fixture, body: Value) -> (u16, Value) {
    call(f, "POST", "/ontology/evolve", &body.to_string())
}

#[test]
fn evolve_writes_readable_state_and_is_idempotent() {
    let _g = db_guard();
    let f = fixture(true);
    seed(&f, "e1", TEXT, &[]);
    seed(&f, "e2", TEXT_CN, &[]);

    let (status, stats) = evolve(&f, json!({"dry_run": true}));
    assert_eq!(status, 200, "{stats}");
    assert_eq!(stats["solidified_attrs"], 1, "{stats}");
    assert_eq!(stats["solidified_rels"], 1);
    assert!(f.spy.blocks.lock().unwrap().is_empty(), "干跑不写审计");
    assert_eq!(
        f.store
            .count_nodes(Some(NodeLabel::PropertyVerNode))
            .unwrap(),
        0
    );
    assert!(
        f.store
            .get_prop_json(NodeLabel::EntityNode, "tim", "attrs_json")
            .unwrap()
            .is_none()
    );

    let (status, stats) = evolve(&f, json!({}));
    assert_eq!(status, 200, "{stats}");
    assert_eq!(stats["solidified_attrs"], 1);
    assert_eq!(stats["solidified_rels"], 1);

    let blocks = f.spy.blocks.lock().unwrap();
    assert_eq!(blocks.len(), 1);
    assert!(
        f.spy.sidecar_seen_at_audit.lock().unwrap()[0].is_none(),
        "审计先于落库"
    );
    drop(blocks);

    let (status, attrs) = call(&f, "GET", "/ontology/entity/tim/attributes", "");
    assert_eq!(status, 200);
    assert_eq!(attrs["title"]["solidified"]["value"], "CEO");
    assert_eq!(attrs["title"]["solidified"]["active"], true);

    assert_eq!(
        f.store
            .count_nodes(Some(NodeLabel::PropertyVerNode))
            .unwrap(),
        1
    );
    let (status, rels) = call(&f, "GET", "/ontology/entity/tim/relations", "");
    assert_eq!(status, 200);
    assert_eq!(rels["LEADS"]["apple"]["solidified"], true);
    let (_, neighbors) = call(&f, "GET", "/ontology/entity/tim/relations/neighbors", "");
    assert_eq!(neighbors["neighbors"][0]["dst_id"], "apple");

    let before = f
        .store
        .get_prop_json(NodeLabel::EntityNode, "tim", "attrs_json")
        .unwrap();
    let (_, again) = evolve(&f, json!({}));
    assert_eq!(again["solidified_attrs"], 0);
    assert_eq!(again["solidified_rels"], 0);
    assert_eq!(
        f.spy.blocks.lock().unwrap().len(),
        1,
        "第二次没有变化，不再写审计"
    );
    assert_eq!(
        f.store
            .get_prop_json(NodeLabel::EntityNode, "tim", "attrs_json")
            .unwrap(),
        before,
        "同一证据不重复计票"
    );
}

#[test]
fn evolve_skips_archived_superseded_and_quarantined() {
    let _g = db_guard();
    for extra in [
        ("archived", PropValue::Bool(true)),
        ("quarantine", PropValue::Bool(true)),
        ("superseded_by", PropValue::Str("newer".into())),
    ] {
        let f = fixture(true);
        seed(&f, "e1", TEXT, std::slice::from_ref(&extra));
        let (status, stats) = evolve(&f, json!({}));
        assert_eq!(status, 200);
        assert_eq!(stats["attrs_extracted"], 0, "{extra:?}");
        let (status, stats) = evolve(&f, json!({"episode_ids": ["e1"]}));
        assert_eq!(status, 200);
        assert_eq!(stats["entities_scanned"], 0, "{extra:?}");
        assert!(f.spy.blocks.lock().unwrap().is_empty());
    }
}

#[test]
fn evolve_without_audit_backend_refuses_and_changes_nothing() {
    let _g = db_guard();
    let f = fixture(false);
    seed(&f, "e1", TEXT, &[]);
    let (status, body) = evolve(&f, json!({}));
    assert_eq!(status, 503, "{body}");
    assert!(
        f.store
            .get_prop_json(NodeLabel::EntityNode, "tim", "attrs_json")
            .unwrap()
            .is_none()
    );
    let (status, _) = evolve(&f, json!({"dry_run": true}));
    assert_eq!(status, 200);
}

#[test]
fn placeholder_backend_returns_503() {
    let ctx = shm_http::test_context(Arc::new(FixedClock::new(0)));
    let mut cfg = HttpConfig::default();
    cfg.auth.dev_mode = true;
    let r = handle(
        HttpRequest::new("POST", "/ontology/evolve").json("{}"),
        &cfg,
        &ctx,
    );
    assert_eq!(r.status, 503);
    let r = handle(
        HttpRequest::new("POST", "/ontology/discover").json("{}"),
        &cfg,
        &ctx,
    );
    assert_eq!(r.status, 503);
    let r = handle(
        HttpRequest::new("GET", "/ontology/entity/x/attributes"),
        &cfg,
        &ctx,
    );
    assert_eq!(r.status, 503);
}

#[test]
fn discover_and_apply_use_live_episodes_and_register_in_process() {
    let _g = db_guard();
    let f = fixture(true);
    for (i, c) in [
        "Steve Jobs founded Apple Inc. Steve Jobs met Tim Cook.",
        "Tim Cook leads Apple Inc. GPT-4 and BERT are models. Steve Jobs.",
    ]
    .iter()
    .enumerate()
    {
        f.store
            .upsert_node(
                NodeLabel::EpisodeNode,
                &format!("d{i}"),
                &strs(&[("id", &format!("d{i}")), ("content", c)]),
                None,
            )
            .unwrap();
    }
    f.store
        .upsert_node(
            NodeLabel::EpisodeNode,
            "old",
            &strs(&[("id", "old"), ("content", "Zed Quux Zed Quux Zed Quux")]),
            None,
        )
        .unwrap();
    f.store
        .patch_node_props(
            NodeLabel::EpisodeNode,
            "old",
            &[("archived".to_string(), PropValue::Bool(true))]
                .into_iter()
                .collect(),
        )
        .unwrap();

    let (status, v) = call(&f, "POST", "/ontology/discover", "{}");
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["total_nodes_scanned"], 2);
    let names: Vec<_> = v["entities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["name"].as_str().unwrap())
        .collect();
    assert!(
        names.contains(&"Steve Jobs") && !names.contains(&"Zed Quux"),
        "{names:?}"
    );

    let (_, stats) = call(&f, "GET", "/ontology/stats", "");
    let before = stats["entity_type_count"].as_u64().unwrap();
    let (status, v) = call(&f, "POST", "/ontology/discover/apply", "{}");
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["types_registered"], 2);
    let (_, stats) = call(&f, "GET", "/ontology/stats", "");
    assert_eq!(stats["entity_type_count"].as_u64().unwrap(), before + 2);
    let (_, v) = call(&f, "POST", "/ontology/discover/apply", "{}");
    assert!(
        v["skipped_existing"].as_u64().unwrap() >= 1,
        "已注册的类型要跳过：{v}"
    );
}
