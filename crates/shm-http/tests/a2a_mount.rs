//! A2A 路由挂在主端口：真实 OverGraph + 真实 handler（DB 落 temp_dir，embed 为 mock）。

use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use serde_json::{Value, json};
use shm_http::a2a_gateway::{A2aConfig, serve_with};
use shm_http::{
    AppContext, Bm25Index, Embed, EmbedError, FixedClock, HttpConfig, HttpRequest,
    OverGraphRetrievalBackend, OverGraphStoreBackend, OverGraphWriterBackend, WriterOptions,
    handle, test_context,
};
use shm_store_overgraph::OverGraphStore;

static DB: Mutex<()> = Mutex::new(());

struct Mock;

impl Embed for Mock {
    fn embed(&self, _text: &str) -> Result<Vec<f32>, EmbedError> {
        let mut v = vec![0.0; 512];
        v[0] = 1.0;
        Ok(v)
    }
    fn embed_batch(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, EmbedError> {
        texts.iter().map(|t| self.embed(t)).collect()
    }
}

struct Fx {
    ctx: AppContext,
    cfg: HttpConfig,
    _g: MutexGuard<'static, ()>,
}

impl Fx {
    fn new(name: &str) -> Self {
        let g = DB.lock().unwrap_or_else(|p| p.into_inner());
        let dir = std::env::temp_dir().join(format!("shm_a2a_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = OverGraphStore::open_dense(dir.join("db")).expect("open");
        let bm25 = Arc::new(RwLock::new(Bm25Index::default()));
        let mut ctx = test_context(Arc::new(FixedClock::new(100)));
        ctx.store = Box::new(OverGraphStoreBackend::new(Arc::new(store.clone())));
        ctx.retrieval = Box::new(OverGraphRetrievalBackend::with_bm25(
            Arc::new(store.clone()),
            Box::new(Mock),
            Arc::clone(&bm25),
            100,
        ));
        ctx.writer = Box::new(OverGraphWriterBackend::with_options(
            store.clone(),
            WriterOptions {
                embed: Some(Arc::new(Mock)),
                write_gate: Some(Arc::new(Mutex::new(()))),
                bm25: Some(bm25),
                ..WriterOptions::default()
            },
        ));
        let mut cfg = HttpConfig::default();
        cfg.auth.dev_mode = true;
        Self { ctx, cfg, _g: g }
    }

    fn call(&self, method: &str, path: &str, body: Value) -> (u16, Value) {
        let mut req = HttpRequest::new(method, path);
        if method == "POST" {
            req = req.json(&body.to_string());
        }
        let r = handle(req, &self.cfg, &self.ctx);
        (
            r.status,
            serde_json::from_str(&r.body).unwrap_or(Value::Null),
        )
    }
}

#[test]
fn store_then_retrieve_and_search_round_trip() {
    let fx = Fx::new("rt");
    let (s, v) = fx.call(
        "POST",
        "/memory/store_episode",
        json!({"content": "alpha fact", "source": "t"}),
    );
    assert_eq!((s, &v["status"]), (200, &json!("created")), "{v}");
    let id = v["episode_id"].as_str().unwrap().to_string();
    assert!(v["created_at"].is_f64());

    let (s, v) = fx.call("POST", "/memory/retrieve", json!({"query": "alpha"}));
    assert_eq!(s, 200, "{v}");
    let ids: Vec<&str> = v["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["node_id"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&id.as_str()), "{v}");

    let (s, v) = fx.call("POST", "/memory/search", json!({"query": "alpha"}));
    assert_eq!(s, 200, "{v}");
    assert_eq!(v["total_found"], json!(1));
}

#[test]
fn write_creates_a_real_memory() {
    let fx = Fx::new("write");
    let (s, v) = fx.call("POST", "/memory/write", json!({"content": "beta fact"}));
    assert_eq!(s, 200, "{v}");
    let id = v["record_id"].as_str().unwrap();
    assert!(!id.is_empty());
    let (s, v) = fx.call("GET", &format!("/memories/episodes/{id}"), json!(null));
    assert_eq!((s, &v["content"]), (200, &json!("beta fact")), "{v}");
}

#[test]
fn credential_content_is_rejected_and_not_stored() {
    let fx = Fx::new("cred");
    let secret = "password: Abcd1234efgh";
    for path in ["/memory/write", "/memory/store_episode"] {
        let (s, v) = fx.call("POST", path, json!({"content": secret}));
        assert_eq!(s, 400, "{path}: {v}");
        assert!(!v.to_string().contains("Abcd1234"), "{v}");
    }
    let (_, v) = fx.call("POST", "/memory/retrieve", json!({"query": "key"}));
    assert_eq!(v["total_found"], json!(0), "{v}");
}

#[test]
fn top_k_follows_main_route_limits() {
    let fx = Fx::new("topk");
    for (path, k) in [
        ("/memory/retrieve", 0),
        ("/memory/retrieve", 201),
        ("/memory/search", 0),
        ("/memory/search", -1),
        ("/memory/search", 201),
    ] {
        let (s, v) = fx.call("POST", path, json!({"query": "q", "top_k": k}));
        assert_eq!(s, 422, "{path} {k}: {v}");
    }
    let (s, _) = fx.call(
        "POST",
        "/memory/retrieve",
        json!({"query": "q", "top_k": 200}),
    );
    assert_eq!(s, 200);
}

#[test]
fn health_reports_real_store_and_dream_reports_unavailable() {
    let mut fx = Fx::new("health");
    let (s, v) = fx.call("GET", "/memory/health", json!(null));
    assert_eq!((s, &v["graph_connected"]), (200, &json!(true)), "{v}");
    assert_eq!(v["stats"]["version"], json!(shm_http::VERSION));

    fx.ctx.dream = shm_http::DreamShared::unavailable();
    let (s, v) = fx.call("POST", "/memory/dream", json!({}));
    assert_eq!(s, 503, "{v}");
}

#[test]
fn a2a_key_is_enforced_and_card_shows_real_address() {
    let fx = Fx::new("auth");
    let cfg = A2aConfig {
        api_key: Some("k1".into()),
        url: "http://10.0.0.5:8000".into(),
        version: "9.9.9".into(),
    };
    let req = HttpRequest::new("GET", "/.well-known/agent-card.json");
    assert_eq!(serve_with(&req, &fx.ctx, &cfg).status, 401);
    let ok = serve_with(&req.clone().header("x-api-key", "k1"), &fx.ctx, &cfg);
    assert_eq!(ok.status, 200);
    let card: Value = serde_json::from_str(&ok.body).unwrap();
    assert_eq!(card["url"], json!("http://10.0.0.5:8000"));
    assert_eq!(card["version"], json!("9.9.9"));
}

#[test]
fn main_auth_still_applies_in_front() {
    let mut fx = Fx::new("mainauth");
    fx.cfg.auth.dev_mode = false;
    let r = handle(HttpRequest::new("GET", "/memory/health"), &fx.cfg, &fx.ctx);
    assert_eq!(r.status, 401);
}
