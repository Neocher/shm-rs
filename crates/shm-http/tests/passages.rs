//! 段落检索（真实 OverGraph + 真实路由，hermetic：DB 落 `temp_dir()`，embed / sidecar 为 mock）。

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use serde_json::{Value, json};
use shm_http::{
    AppContext, Bm25Index, Embed, EmbedError, FixedClock, HttpConfig, HttpEmbed, HttpRequest,
    OverGraphRetrievalBackend, OverGraphStoreBackend, OverGraphWriterBackend, PassageIndex,
    PassageSearch, PassageSync, SidecarReranker, SyncReport, WriterOptions, handle, split,
    test_context,
};
use shm_store::{NodeLabel, PropValue, Props};
use shm_store_overgraph::OverGraphStore;

static DB: Mutex<()> = Mutex::new(());

/// 与查询 "q" 的相似度由文本决定：含 "far" 0；短文本含 ANSWER 0.9 / MID 0.6；其余 0.3。
#[derive(Default)]
struct Mock {
    down: AtomicBool,
    texts: AtomicUsize,
    batches: Mutex<Vec<usize>>,
}

impl Embed for Mock {
    fn embed(&self, text: &str) -> Result<Vec<f32>, EmbedError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(EmbedError::Unavailable("down".into()));
        }
        if text.contains("POISON") {
            return Err(EmbedError::InvalidVector("nan".into()));
        }
        self.texts.fetch_add(1, Ordering::SeqCst);
        let short = text.chars().count() <= 200;
        let sim: f32 = match text {
            "q" => 1.0,
            t if t.contains("far") => 0.0,
            t if short && t.contains("ANSWER") => 0.9,
            t if short && t.contains("MID") => 0.6,
            _ => 0.3,
        };
        let mut v = vec![0.0; 512];
        v[0] = sim;
        v[1] = (1.0 - sim * sim).max(0.0).sqrt();
        Ok(v)
    }

    fn embed_batch(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, EmbedError> {
        self.batches.lock().unwrap().push(texts.len());
        texts.iter().map(|t| self.embed(t)).collect()
    }
}

/// mock `/rerank`：`answer(documents)` → 分数；记录每次请求的文档数。
fn sidecar(
    answer: impl Fn(&[String]) -> Vec<f64> + Send + 'static,
) -> (String, Arc<Mutex<Vec<usize>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr").to_string();
    let sizes = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&sizes);
    std::thread::spawn(move || {
        for mut s in listener.incoming().flatten() {
            let (mut buf, mut tmp) = (Vec::new(), [0u8; 4096]);
            let json = loop {
                let n = s.read(&mut tmp).unwrap_or(0);
                buf.extend_from_slice(&tmp[..n]);
                if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                    && let Ok(v) = serde_json::from_slice::<Value>(&buf[p + 4..])
                {
                    break v;
                }
                assert!(n > 0, "request ended early");
            };
            let docs: Vec<String> = serde_json::from_value(json["documents"].clone()).unwrap();
            log.lock().unwrap().push(docs.len());
            let body = json!({ "scores": answer(&docs) }).to_string();
            let _ = write!(
                s,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
        }
    });
    (addr, sizes)
}

struct Fx {
    ctx: AppContext,
    cfg: HttpConfig,
    store: OverGraphStore,
    embed: Arc<Mock>,
    index: Arc<PassageIndex>,
    dir: PathBuf,
    _guard: MutexGuard<'static, ()>,
}

impl Fx {
    fn new(name: &str) -> Self {
        Self::build(name, None)
    }

    fn with_reranker(name: &str, endpoint: &str) -> Self {
        Self::build(name, Some(endpoint))
    }

    fn build(name: &str, rerank: Option<&str>) -> Self {
        let guard = DB.lock().unwrap_or_else(|p| p.into_inner());
        let dir = std::env::temp_dir().join(format!("shm_pas_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = OverGraphStore::open_dense(dir.join("db")).expect("open");
        let bm25 = Arc::new(RwLock::new(Bm25Index::default()));
        let mut ctx = test_context(Arc::new(FixedClock::new(100)));
        ctx.store = Box::new(OverGraphStoreBackend::new(Arc::new(store.clone())));
        // 写入与整条记忆检索用另一个 embed：只让段落自己的 embed 出故障。
        ctx.retrieval = Box::new(OverGraphRetrievalBackend::with_bm25(
            Arc::new(store.clone()),
            Box::new(Mock::default()),
            Arc::clone(&bm25),
            100,
        ));
        ctx.writer = Box::new(OverGraphWriterBackend::with_options(
            store.clone(),
            WriterOptions {
                embed: Some(Arc::new(Mock::default())),
                write_gate: Some(Arc::new(Mutex::new(()))),
                bm25: Some(bm25),
                dream_apply_enabled: true,
                ..WriterOptions::default()
            },
        ));
        let embed = Arc::new(Mock::default());
        let index = Arc::new(PassageIndex::default());
        let shared = Arc::new(store.clone());
        let reranker = rerank.map(|e| SidecarReranker::new(Arc::clone(&shared), HttpEmbed::new(e)));
        ctx.passages = Some(Box::new(PassageSearch::new(
            shared,
            Arc::clone(&index),
            Arc::clone(&embed) as Arc<dyn Embed>,
            reranker,
        )));
        let mut cfg = HttpConfig::default();
        cfg.auth.dev_mode = true;
        Self {
            ctx,
            cfg,
            store,
            embed,
            index,
            dir,
            _guard: guard,
        }
    }

    fn post(&self, path: &str, body: Value) -> (u16, Value) {
        let req = HttpRequest::new("POST", path).json(&body.to_string());
        let resp = handle(req, &self.cfg, &self.ctx);
        (resp.status, serde_json::from_str(&resp.body).expect("json"))
    }

    fn write(&self, body: Value) -> String {
        let (status, v) = self.post("/memories/episodes", body);
        assert_eq!((status, &v["status"]), (200, &json!("created")), "{v}");
        v["episode_id"].as_str().unwrap().to_string()
    }

    fn put(&self, content: &str) -> String {
        self.write(json!({ "content": content }))
    }

    fn sync(&self) -> SyncReport {
        let job = PassageSync {
            store: self.store.clone(),
            embed: Arc::clone(&self.embed) as Arc<dyn Embed>,
            index: Arc::clone(&self.index),
        };
        job.run_once(&AtomicBool::new(false)).expect("sync")
    }

    /// 问 "q"，返回 (degraded, 段列表)。
    fn ask(&self, extra: Value) -> (bool, Vec<Value>) {
        let mut body = json!({ "query": "q" });
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let (status, v) = self.post("/memories/passages", body);
        assert_eq!(status, 200, "{v}");
        assert_eq!(v["query"], json!("q"));
        (
            v["degraded"].as_bool().unwrap(),
            v["passages"].as_array().unwrap().clone(),
        )
    }

    fn texts(&self, extra: Value) -> Vec<String> {
        let (_, ps) = self.ask(extra);
        ps.iter()
            .map(|p| p["text"].as_str().unwrap().to_string())
            .collect()
    }

    fn patch(&self, id: &str, key: &str, value: PropValue) {
        let props: Props = [(key.to_string(), value)].into();
        assert!(
            self.store
                .patch_node_props(NodeLabel::EpisodeNode, id, &props)
                .unwrap()
        );
    }
}

impl Drop for Fx {
    fn drop(&mut self) {
        let _ = self.store.close();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn filler(n: usize) -> String {
    (0..n).map(|i| format!("w{i:04} ")).collect()
}

// ─────────────────────────────────────────────── 切段

#[test]
fn split_matches_the_reference_formula() {
    let reference = |c: &str| -> Vec<String> {
        let cs: Vec<char> = c.chars().collect();
        let end = cs.len().saturating_sub(50).max(1);
        (0..end)
            .step_by(150)
            .map(|i| cs[i..(i + 200).min(cs.len())].iter().collect::<String>())
            .filter(|s| !s.trim().is_empty())
            .collect()
    };
    for n in [
        0, 1, 49, 50, 51, 149, 150, 199, 200, 201, 350, 351, 500, 1234,
    ] {
        for unit in ["a", "中"] {
            let c = unit.repeat(n);
            let got: Vec<String> = split(&c).into_iter().map(|r| c[r].to_string()).collect();
            assert_eq!(got, reference(&c), "n={n} unit={unit}");
        }
    }
    let mixed = format!("{}{}", "x".repeat(170), "  ".repeat(200));
    let got: Vec<String> = split(&mixed)
        .into_iter()
        .map(|r| mixed[r].to_string())
        .collect();
    assert_eq!(got, reference(&mixed));
    assert_eq!(
        got.len(),
        2,
        "segments that are only whitespace are skipped"
    );
}

// ─────────────────────────────────────────────── 检索

#[test]
fn answer_in_the_middle_of_a_long_memory_comes_back_as_its_own_passage() {
    let fx = Fx::new("middle");
    let long = format!("{}ANSWER 42 {}", filler(900), filler(900));
    assert!(long.chars().count() > 10_000);
    let id = fx.put(&long);
    for i in 0..3 {
        fx.put(&format!("unrelated note {i}"));
    }
    fx.sync();

    let (degraded, ps) = fx.ask(json!({ "max_chars": 1000 }));
    assert!(!degraded);
    assert_eq!(ps[0]["node_id"], json!(id));
    let text = ps[0]["text"].as_str().unwrap();
    assert!(text.contains("ANSWER 42"), "{text}");
    assert!(text.chars().count() <= 200, "a passage, not the memory");
    assert!(long.contains(text));
    for key in ["node_id", "text", "score", "source", "created_at"] {
        assert!(ps[0].get(key).is_some(), "missing {key}");
    }
}

#[test]
fn a_fresh_memory_is_returned_before_the_index_has_seen_it() {
    let fx = Fx::new("fresh");
    let id = fx.put("ANSWER brand new");
    assert_eq!(fx.index.stats(), (0, 0));
    let (degraded, ps) = fx.ask(json!({}));
    assert!(!degraded);
    assert_eq!(ps.len(), 1);
    assert_eq!(ps[0]["node_id"], json!(id));
    assert_eq!(ps[0]["text"], json!("ANSWER brand new"));
}

#[test]
fn a_fresh_memory_is_not_pushed_out_by_indexed_ones() {
    let fx = Fx::new("fresh_among_old");
    for i in 0..6 {
        fx.put(&format!("MID {i} {}", "x".repeat(150)));
    }
    fx.sync();
    let id = fx.put(&format!("ANSWER {}", "y".repeat(150)));
    let (_, ps) = fx.ask(json!({ "max_chars": 200 }));
    assert_eq!(ps.len(), 1);
    assert_eq!(ps[0]["node_id"], json!(id));
}

#[test]
fn one_memory_that_cannot_be_embedded_does_not_block_the_rest() {
    let fx = Fx::new("poison");
    fx.put("MID before");
    fx.put("POISON");
    fx.put("MID after");
    let r = fx.sync();
    assert!(r.complete);
    assert_eq!(r.memories, 2);
}

#[test]
fn a_fresh_long_memory_falls_back_to_its_first_passage() {
    let fx = Fx::new("fresh_long");
    let long = format!("HEAD {}", filler(300));
    fx.put(&long);
    let texts = fx.texts(json!({ "max_chars": 20000 }));
    assert_eq!(texts.len(), 1);
    assert_eq!(texts[0].chars().count(), 200);
    assert!(texts[0].starts_with("HEAD"));
}

#[test]
fn old_content_never_comes_back_while_the_index_lags() {
    type Change = Box<dyn Fn(&Fx, &str)>;
    let changes: Vec<(&str, Change)> = vec![
        (
            "deleted",
            Box::new(|fx, id| {
                fx.store.delete_node(NodeLabel::EpisodeNode, id).unwrap();
            }),
        ),
        (
            "archived",
            Box::new(|fx, id| fx.patch(id, "archived", PropValue::Bool(true))),
        ),
        (
            "rewritten",
            Box::new(|fx, id| fx.patch(id, "content", PropValue::Str("far rewritten".into()))),
        ),
        (
            "superseded",
            Box::new(|fx, id| {
                let new = fx.put("far newer version");
                let (s, v) = fx.post("/memories/supersede", json!({ "old": id, "new": new }));
                assert_eq!(s, 200, "{v}");
            }),
        ),
    ];
    for (name, change) in changes {
        let fx = Fx::new(&format!("stale_{name}"));
        let old = fx.put("ANSWER OLDTEXT here");
        let keep = fx.put("ANSWER keeper");
        fx.sync();
        assert_eq!(
            fx.texts(json!({})).len(),
            2,
            "{name}: both before the change"
        );

        change(&fx, &old);
        let (_, ps) = fx.ask(json!({}));
        let all = serde_json::to_string(&ps).unwrap();
        assert!(!all.contains("OLDTEXT"), "{name}: {all}");
        assert!(
            ps.iter().any(|p| p["node_id"] == json!(keep)),
            "{name}: {all}"
        );
    }
}

#[test]
fn stale_index_entries_outside_the_retrieval_head_are_checked_and_skipped() {
    let fx = Fx::new("stale_ranked");
    let rewritten = fx.put("MID OLDTEXT kept in the index");
    let dead: Vec<String> = (0..25)
        .map(|i| fx.put(&format!("ANSWER dead {i}")))
        .collect();
    let live: Vec<String> = (0..12)
        .map(|i| fx.put(&format!("ANSWER live {i}")))
        .collect();
    fx.sync();
    for id in &dead {
        fx.store.delete_node(NodeLabel::EpisodeNode, id).unwrap();
    }
    // 旧向量还在，所以整条记忆检索里它仍排在 MID 一档，但挤不进前 10。
    // 新内容的字符边界与旧切段位置对不上：拿旧位置去切会 panic 或切出错位的文本。
    let now = "远".repeat(30);
    fx.patch(&rewritten, "content", PropValue::Str(now.clone()));

    let (_, ps) = fx.ask(json!({ "max_chars": 20000 }));
    let all = serde_json::to_string(&ps).unwrap();
    assert!(!all.contains("OLDTEXT") && !all.contains("dead"), "{all}");
    assert!(
        ps.iter()
            .all(|p| p["node_id"] != json!(rewritten) || p["text"] == json!(now)),
        "{all}"
    );
    let ids: Vec<&str> = ps.iter().map(|p| p["node_id"].as_str().unwrap()).collect();
    for id in &live {
        assert!(
            ids.contains(&id.as_str()),
            "a live memory was crowded out by stale entries: {all}"
        );
    }
}

#[test]
fn namespaces_are_isolated_and_cannot_crowd_the_answer_out() {
    let fx = Fx::new("ns");
    for i in 0..30 {
        fx.write(json!({ "content": format!("ANSWER other {i}"), "namespace": "other" }));
    }
    let mine = fx.write(json!({ "content": "plain mine", "namespace": "mine" }));
    let shared = fx.write(json!({
        "content": "ANSWER shared", "namespace": "other", "visibility": "shared"
    }));
    fx.sync();

    let (_, ps) = fx.ask(json!({ "namespace": "mine", "max_chars": 20000 }));
    let ids: Vec<&str> = ps.iter().map(|p| p["node_id"].as_str().unwrap()).collect();
    assert!(ids.contains(&mine.as_str()), "{ids:?}");
    assert!(
        ids.contains(&shared.as_str()),
        "shared is visible by default"
    );
    assert_eq!(ids.len(), 2, "{ids:?}");

    let (_, ps) = fx.ask(json!({ "namespace": "mine", "include_shared": false }));
    let ids: Vec<&str> = ps.iter().map(|p| p["node_id"].as_str().unwrap()).collect();
    assert_eq!(ids, [mine.as_str()]);
}

#[test]
fn max_chars_is_counted_in_characters_not_bytes() {
    let fx = Fx::new("chars");
    let content: String = (0..600u32)
        .map(|i| char::from_u32(0x4e00 + i).unwrap())
        .collect();
    fx.put(&content);
    fx.sync();

    let texts = fx.texts(json!({ "max_chars": 450 }));
    let chars: usize = texts.iter().map(|t| t.chars().count()).sum();
    let bytes: usize = texts.iter().map(|t| t.len()).sum();
    assert!(texts.len() >= 2, "{texts:?}");
    assert!(chars <= 450, "{chars}");
    assert!(bytes > 450, "counting bytes would have stopped earlier");

    let tight = fx.texts(json!({ "max_chars": 200 }));
    assert_eq!(tight.len(), 1);
    assert!(tight[0].chars().count() <= 200);
}

#[test]
fn overlapping_passages_are_not_returned_twice() {
    let fx = Fx::new("overlap");
    let t: String = (0..40).map(|i| format!("w{i:03} ")).collect();
    assert_eq!(t.chars().count(), 200);
    // 两条记忆的段：完全相同 / 只有段尾相同（后 60 字出现在另一段里）。
    fx.put(&t);
    fx.put(&t);
    let tail_only = format!("{}{}", "x".repeat(100), &t[100..]);
    fx.put(&tail_only);
    fx.put("plain unrelated");
    fx.sync();

    let texts = fx.texts(json!({ "max_chars": 20000 }));
    assert_eq!(texts.len(), 2, "{texts:?}");
    assert!(texts.iter().any(|s| s == "plain unrelated"));
    assert!(texts.iter().any(|s| *s == t || *s == tail_only));
}

#[test]
fn a_dead_embed_service_still_yields_passages_and_says_degraded() {
    let fx = Fx::new("embed_down");
    let id = fx.put("ANSWER kept");
    fx.sync();
    fx.embed.down.store(true, Ordering::SeqCst);

    let (degraded, ps) = fx.ask(json!({}));
    assert!(degraded);
    assert_eq!(ps.len(), 1);
    assert_eq!(ps[0]["node_id"], json!(id));
    assert_eq!(ps[0]["text"], json!("ANSWER kept"));
}

#[test]
fn a_dead_reranker_falls_back_to_cosine_order() {
    let fx = Fx::with_reranker("rerank_down", "127.0.0.1:1");
    fx.put("MID middling");
    fx.put("ANSWER best");
    fx.put("plain worst");
    fx.sync();
    let (degraded, ps) = fx.ask(json!({ "max_chars": 20000 }));
    assert!(!degraded);
    let texts: Vec<&str> = ps.iter().map(|p| p["text"].as_str().unwrap()).collect();
    assert_eq!(texts, ["ANSWER best", "MID middling", "plain worst"]);
    let scores: Vec<f64> = ps.iter().map(|p| p["score"].as_f64().unwrap()).collect();
    assert!(scores.is_sorted_by(|a, b| a >= b), "{scores:?}");
}

#[test]
fn reranker_scores_decide_the_order_and_batches_stay_small() {
    let (addr, sizes) = sidecar(|docs| {
        docs.iter()
            .map(|d| if d.contains("PREFERRED") { 1.0 } else { 0.0 })
            .collect()
    });
    let fx = Fx::with_reranker("rerank_ok", &addr);
    for i in 0..19 {
        fx.put(&format!("ANSWER filler {i}"));
    }
    fx.put("ANSWER PREFERRED");
    fx.sync();
    let texts = fx.texts(json!({ "max_chars": 20000 }));
    assert_eq!(texts[0], "ANSWER PREFERRED");
    let sizes = sizes.lock().unwrap().clone();
    assert_eq!(sizes, [15, 5]);
    assert!(sizes.iter().all(|n| *n <= 15), "{sizes:?}");
}

// ─────────────────────────────────────────────── 校验

#[test]
fn request_validation() {
    let fx = Fx::new("validate");
    fx.put("ANSWER x");
    for body in [
        json!({}),
        json!({ "query": 5 }),
        json!({ "query": "q", "max_chars": 199 }),
        json!({ "query": "q", "max_chars": 20001 }),
        json!({ "query": "q", "max_chars": -1 }),
        json!({ "query": "q", "max_chars": 1000.5 }),
        json!({ "query": "q", "max_chars": "1000" }),
        json!({ "query": "q", "max_chars": null }),
        json!({ "query": "q", "namespace": 3 }),
        json!({ "query": "q", "include_shared": "yes" }),
    ] {
        let (status, v) = fx.post("/memories/passages", body.clone());
        assert_eq!(status, 422, "{body}: {v}");
    }
    let bad = handle(
        HttpRequest::new("POST", "/memories/passages").json("not json"),
        &fx.cfg,
        &fx.ctx,
    );
    assert_eq!(bad.status, 422);
    for max in [200, 1000, 20000] {
        let (status, _) = fx.post(
            "/memories/passages",
            json!({ "query": "q", "max_chars": max }),
        );
        assert_eq!(status, 200, "max_chars={max}");
    }
}

#[test]
fn without_a_backend_the_route_answers_503() {
    let mut fx = Fx::new("no_backend");
    fx.ctx.passages = None;
    let (status, v) = fx.post("/memories/passages", json!({ "query": "q" }));
    assert_eq!(status, 503, "{v}");
    assert!(v["detail"].is_string());
}

// ─────────────────────────────────────────────── 同步

#[test]
fn sync_only_recomputes_what_changed() {
    let fx = Fx::new("sync");
    let a = fx.put("ANSWER a");
    let b = fx.put("ANSWER b");
    let long = fx.put(&filler(400));
    let segments = split(&filler(400)).len() + 2;

    let first = fx.sync();
    assert_eq!((first.memories, first.passages), (3, segments));
    assert!(first.changed && first.complete);
    assert_eq!(fx.embed.texts.load(Ordering::SeqCst), segments);
    assert!(fx.embed.batches.lock().unwrap().iter().all(|n| *n <= 16));

    let again = fx.sync();
    assert!(!again.changed && again.complete);
    assert_eq!(
        fx.embed.texts.load(Ordering::SeqCst),
        segments,
        "nothing to redo"
    );

    fx.patch(&a, "content", PropValue::Str("MID a rewritten".into()));
    let after_edit = fx.sync();
    assert!(after_edit.changed);
    assert_eq!(fx.embed.texts.load(Ordering::SeqCst), segments + 1);

    fx.store.delete_node(NodeLabel::EpisodeNode, &b).unwrap();
    fx.patch(&long, "archived", PropValue::Bool(true));
    let after_drop = fx.sync();
    assert!(after_drop.changed && after_drop.complete);
    assert_eq!((after_drop.memories, after_drop.passages), (1, 1));
    assert_eq!(
        fx.embed.texts.load(Ordering::SeqCst),
        segments + 1,
        "removal needs no embed"
    );
}

#[test]
fn sync_stops_quietly_when_embed_is_down_and_resumes_later() {
    let fx = Fx::new("sync_down");
    fx.put("ANSWER a");
    fx.embed.down.store(true, Ordering::SeqCst);
    let down = fx.sync();
    assert!(!down.complete && !down.changed);
    assert_eq!(fx.index.stats(), (0, 0));

    fx.embed.down.store(false, Ordering::SeqCst);
    let up = fx.sync();
    assert!(up.complete && up.changed);
    assert_eq!(fx.index.stats(), (1, 1));
}

#[test]
fn sync_observes_the_stop_flag_between_batches() {
    let fx = Fx::new("sync_stop");
    fx.put(&filler(1500));
    let job = PassageSync {
        store: fx.store.clone(),
        embed: Arc::clone(&fx.embed) as Arc<dyn Embed>,
        index: Arc::clone(&fx.index),
    };
    let report = job.run_once(&AtomicBool::new(true)).unwrap();
    assert!(!report.complete);
    assert_eq!(fx.embed.texts.load(Ordering::SeqCst), 0);
}

#[test]
fn an_amended_memory_is_still_returned_with_a_note() {
    let fx = Fx::new("amended");
    let old = fx.put("ANSWER port 80, host x");
    let new = fx.put("far port is now 90");
    fx.sync();
    let strip = |ps: &[Value]| -> Vec<Value> {
        let mut ps = ps.to_vec();
        for p in &mut ps {
            p.as_object_mut().unwrap().remove("amended_by");
        }
        ps
    };
    let (_, before) = fx.ask(json!({}));
    let (s, v) = fx.post("/memories/amend", json!({ "old": old, "new": new }));
    assert_eq!(s, 200, "{v}");
    let (_, after) = fx.ask(json!({}));
    assert_eq!(strip(&before), before);
    assert_eq!(strip(&after), before, "内容、顺序、分数都不变");
    for p in &after {
        let noted = p.get("amended_by") == Some(&json!([new]));
        assert_eq!(noted, p["node_id"] == json!(old), "{p}");
    }
}
