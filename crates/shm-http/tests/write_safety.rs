//! 写入保障：凭证拦截、向量补录、来源校验（hermetic：DB 落 `temp_dir()`）。

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::{Value, json};
use shm_http::{
    AppContext, Embed, EmbedError, FixedClock, HttpConfig, HttpRequest, OverGraphStoreBackend,
    OverGraphWriterBackend, VectorBackfill, WriterOptions, handle, test_context,
};
use shm_store::{NodeLabel, PropValue, Props};
use shm_store_overgraph::OverGraphStore;

static DB: Mutex<()> = Mutex::new(());

/// `up=false` → 模拟 embed 服务不可用；内容含 "bad" → 单条失败。
struct SwitchEmbed {
    up: AtomicBool,
}

impl Embed for SwitchEmbed {
    fn embed(&self, text: &str) -> Result<Vec<f32>, EmbedError> {
        if !self.up.load(Ordering::SeqCst) {
            return Err(EmbedError::Unavailable("down".into()));
        }
        if text.contains("bad") {
            return Err(EmbedError::InvalidResponse("bad".into()));
        }
        let mut v = vec![0.0; 512];
        v[text.len() % 512] = 1.0;
        Ok(v)
    }
}

struct Fx {
    ctx: AppContext,
    cfg: HttpConfig,
    store: OverGraphStore,
    embed: Arc<SwitchEmbed>,
    job: VectorBackfill,
    dir: PathBuf,
    _guard: MutexGuard<'static, ()>,
}

impl Fx {
    fn new(name: &str) -> Self {
        let guard = DB.lock().unwrap_or_else(|p| p.into_inner());
        let dir = std::env::temp_dir().join(format!("shm_safety_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = OverGraphStore::open_dense(dir.join("db")).expect("open");
        let embed = Arc::new(SwitchEmbed {
            up: AtomicBool::new(true),
        });
        let pending = Arc::new(AtomicBool::new(false));
        let gate = Arc::new(Mutex::new(()));
        let mut ctx = test_context(Arc::new(FixedClock::new(0)));
        ctx.store = Box::new(OverGraphStoreBackend::new(Arc::new(store.clone())));
        ctx.writer = Box::new(OverGraphWriterBackend::with_options(
            store.clone(),
            WriterOptions {
                embed: Some(Arc::clone(&embed) as Arc<dyn Embed>),
                media_dir: Some(dir.join("media")),
                write_gate: Some(Arc::clone(&gate)),
                vector_pending: Some(Arc::clone(&pending)),
                ..WriterOptions::default()
            },
        ));
        let job = VectorBackfill {
            store: store.clone(),
            embed: Arc::clone(&embed) as Arc<dyn Embed>,
            write_gate: Some(gate),
            pending,
            on_write: None,
        };
        let mut cfg = HttpConfig::default();
        cfg.auth.dev_mode = true;
        Self {
            ctx,
            cfg,
            store,
            embed,
            job,
            dir,
            _guard: guard,
        }
    }

    fn post(&self, path: &str, body: Value) -> (u16, Value) {
        let req = HttpRequest::new("POST", path).json(&body.to_string());
        let resp = handle(req, &self.cfg, &self.ctx);
        (resp.status, serde_json::from_str(&resp.body).expect("json"))
    }

    fn write(&self, content: &str) -> String {
        let (status, v) = self.post("/memories/episodes", json!({ "content": content }));
        assert_eq!((status, &v["status"]), (200, &json!("created")), "{v}");
        v["episode_id"].as_str().unwrap().to_string()
    }

    fn episodes(&self) -> usize {
        self.store
            .count_nodes(Some(NodeLabel::EpisodeNode))
            .unwrap()
    }

    fn missing(&self) -> usize {
        self.store
            .nodes_missing_dense_page(NodeLabel::EpisodeNode, 1000, None)
            .unwrap()
            .0
            .len()
    }

    fn backfill(&self) -> Option<(usize, usize, usize)> {
        self.job
            .run_once(&AtomicBool::new(false))
            .unwrap()
            .map(|r| (r.missing, r.filled, r.remaining))
    }
}

impl Drop for Fx {
    fn drop(&mut self) {
        let _ = self.store.close();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn secret() -> String {
    format!("sk-{}", "a1B2c3D4e5".repeat(3))
}

#[test]
fn credentials_are_rejected_everywhere_and_never_echoed() {
    let fx = Fx::new("cred");
    let s = secret();
    for (path, body) in [
        ("/memories/episodes", json!({"content": format!("key {s}")})),
        (
            "/memories/episodes",
            json!({"content": "ok", "metadata": {"k": s}}),
        ),
        ("/memories/episodes", json!({"content": "ok", "source": s})),
        ("/memories/sensory", json!({"content": s})),
    ] {
        let (status, v) = fx.post(path, body);
        assert_eq!(status, 200);
        assert_eq!(v["status"], "rejected_credential", "{path}");
        assert_eq!(v["episode_id"], "");
        assert!(v["error"].as_str().unwrap().contains("credential-like"));
        assert!(!v.to_string().contains(&s), "{path} echoed the secret");
    }
    // batch：坏的一条被拒，其余照写。
    let (_, v) = fx.post(
        "/memories/episodes/batch",
        json!({"episodes": [{"content": s}, {"content": "普通内容"}]}),
    );
    assert_eq!(v["created"], 1);
    assert_eq!(v["results"][0]["status"], "rejected_credential");
    assert_eq!(v["results"][1]["status"], "created");
    assert_eq!(fx.episodes(), 1);

    // multimodal：连媒体文件也不落盘。
    let (status, v) = fx.post(
        "/memories/multimodal",
        json!({"text": s, "images": ["aGVsbG8="]}),
    );
    assert_eq!(status, 200);
    assert_eq!(v["episode_id"], "");
    assert!(v["error"].as_str().unwrap().contains("credential-like"));
    assert!(!fx.dir.join("media").exists());
    assert_eq!(fx.episodes(), 1);
}

#[test]
fn relation_with_credential_is_skipped_and_counted() {
    let fx = Fx::new("rel");
    let (status, v) = fx.post(
        "/batch/relations",
        json!({"relations": [
            {"subject": "A", "relation": "uses", "object": secret()},
            {"subject": "A", "relation": "uses", "object": "B"},
        ]}),
    );
    assert_eq!(status, 200, "{v}");
    assert_eq!(
        (&v["total"], &v["created"], &v["errors"]),
        (&json!(2), &json!(1), &json!(1))
    );
    assert!(!v.to_string().contains(&secret()));
}

#[test]
fn backfill_fills_vectors_after_embed_recovers() {
    let fx = Fx::new("fill");
    fx.write("with vector");
    assert_eq!(fx.backfill(), None, "no pending work -> no scan");

    fx.embed.up.store(false, Ordering::SeqCst);
    let id = fx.write("written while embed was down");
    fx.write("another one");
    assert_eq!(fx.missing(), 2);
    assert_eq!(fx.backfill(), Some((2, 0, 2)), "still down -> keep pending");

    let before = fx.store.get_node(NodeLabel::EpisodeNode, &id).unwrap();
    fx.embed.up.store(true, Ordering::SeqCst);
    assert_eq!(fx.backfill(), Some((2, 2, 0)));
    assert_eq!(fx.missing(), 0);
    assert_eq!(
        fx.store.get_node(NodeLabel::EpisodeNode, &id).unwrap(),
        before,
        "props untouched"
    );
    let mut q = vec![0.0; 512];
    q["written while embed was down".len()] = 1.0;
    let hits = fx.store.vector_search_dense(&q, 1, None).unwrap();
    assert_eq!(hits[0].0, id);
    assert_eq!(fx.backfill(), None);
}

#[test]
fn one_bad_item_does_not_block_the_rest() {
    let fx = Fx::new("bad");
    fx.embed.up.store(false, Ordering::SeqCst);
    fx.write("bad item");
    fx.write("good item");
    fx.embed.up.store(true, Ordering::SeqCst);
    assert_eq!(fx.backfill(), Some((2, 1, 1)));
    assert_eq!(fx.backfill(), Some((1, 0, 1)), "retried next time");
}

#[test]
fn fill_refuses_stale_deleted_or_already_vectored_nodes() {
    let fx = Fx::new("stale");
    let label = NodeLabel::EpisodeNode;
    let mut p = Props::new();
    p.insert("content".into(), PropValue::Str("new".into()));
    fx.store.upsert_node(label, "e", &p, None).unwrap();
    let v = {
        let mut v = vec![0.0; 512];
        v[0] = 1.0;
        v
    };
    let fill = |key: &str, text: &str| {
        fx.store
            .fill_missing_dense(label, key, "content", text, &v)
            .unwrap()
    };
    assert!(!fill("e", "old"), "content changed");
    assert!(!fill("gone", "new"), "node deleted");
    assert_eq!(fx.episodes(), 1, "must not resurrect");
    assert!(fill("e", "new"));
    assert!(!fill("e", "new"), "already has a vector");
}

#[test]
fn browser_cross_site_requests_are_blocked_even_in_dev_mode() {
    let fx = Fx::new("origin");
    let send = |cfg: &HttpConfig, headers: &[(&str, &str)]| {
        let mut req = HttpRequest::new("POST", "/memories/episodes");
        for (k, v) in headers {
            req = req.header(k, *v);
        }
        handle(req.json("{\"content\":\"x\"}"), cfg, &fx.ctx).status
    };
    let local = ("Host", "127.0.0.1:8000");
    let cases: &[(&[(&str, &str)], u16)] = &[
        (&[], 200),
        (&[local], 200),
        (&[("Host", "[::1]:8000")], 200),
        (&[local, ("Origin", "http://localhost:8000")], 200),
        (
            &[
                ("Host", "localhost:9000"),
                ("Origin", "http://localhost:9000"),
            ],
            200,
        ),
        (&[local, ("Origin", "https://evil.example")], 403),
        (&[local, ("Origin", "null")], 403),
        (&[local, ("Origin", "http://localhost:3000")], 403),
        (
            &[local, ("Origin", "http://127.0.0.1:8000.evil.example")],
            403,
        ),
        // DNS 重绑定：浏览器眼里是同源。
        (
            &[
                ("Host", "evil.example:8000"),
                ("Origin", "http://evil.example:8000"),
            ],
            403,
        ),
        (&[("Host", "evil.example:8000")], 403),
        (&[("Host", "127.0.0.1.evil.example")], 403),
    ];
    for (headers, want) in cases {
        assert_eq!(send(&fx.cfg, headers), *want, "{headers:?}");
    }

    // 对外监听：不查 Host，但 Origin 必须在名单里（同源不算数）。
    let mut open = HttpConfig::default();
    open.auth.dev_mode = true;
    open.origin.loopback_only = false;
    assert_eq!(send(&open, &[("Host", "nas.lan:8000")]), 200);
    let rebind = [("Host", "evil.example"), ("Origin", "http://evil.example")];
    assert_eq!(send(&open, &rebind), 403);

    let mut any = HttpConfig::default();
    any.auth.dev_mode = true;
    any.origin.allowed = vec!["*".into()];
    assert_eq!(
        send(&any, &[local, ("Origin", "https://evil.example")]),
        200
    );
}
