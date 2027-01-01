//! 记忆取代：标记、检索排序、撤销（真实 OverGraph，hermetic：DB 落 `temp_dir()`）。

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

use serde_json::{Value, json};
use shm_http::{
    AppContext, Bm25Index, DreamApplyOps, DreamApplyOutcome, Embed, EmbedError, FixedClock,
    HttpConfig, HttpRequest, OverGraphRetrievalBackend, OverGraphStoreBackend,
    OverGraphWriterBackend, WriterOptions, handle, test_context,
};
use shm_store::{NodeLabel, PropValue};
use shm_store_overgraph::OverGraphStore;

static DB: Mutex<()> = Mutex::new(());

/// 含 "far" 的文本与查询正交，其余与查询越短越近。
struct ByLength;
impl Embed for ByLength {
    fn embed(&self, text: &str) -> Result<Vec<f32>, EmbedError> {
        let sim = match text {
            "q" => 1.0,
            t if t.contains("far") => 0.0,
            t => 0.99 - 0.01 * t.len() as f32,
        };
        let mut v = vec![0.0; 512];
        v[0] = sim;
        v[1] = (1.0 - sim * sim).max(0.0).sqrt();
        Ok(v)
    }
}

struct Fx {
    ctx: AppContext,
    cfg: HttpConfig,
    store: OverGraphStore,
    dir: PathBuf,
    _guard: MutexGuard<'static, ()>,
}

impl Fx {
    fn new(name: &str) -> Self {
        let guard = DB.lock().unwrap_or_else(|p| p.into_inner());
        let dir = std::env::temp_dir().join(format!("shm_sup_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = OverGraphStore::open_dense(dir.join("db")).expect("open");
        let bm25 = Arc::new(RwLock::new(Bm25Index::default()));
        let mut ctx = test_context(Arc::new(FixedClock::new(100)));
        ctx.store = Box::new(OverGraphStoreBackend::new(Arc::new(store.clone())));
        ctx.retrieval = Box::new(OverGraphRetrievalBackend::with_bm25(
            Arc::new(store.clone()),
            Box::new(ByLength),
            Arc::clone(&bm25),
            100,
        ));
        ctx.writer = Box::new(OverGraphWriterBackend::with_options(
            store.clone(),
            WriterOptions {
                embed: Some(Arc::new(ByLength)),
                write_gate: Some(Arc::new(Mutex::new(()))),
                bm25: Some(bm25),
                dream_apply_enabled: true,
                ..WriterOptions::default()
            },
        ));
        let mut cfg = HttpConfig::default();
        cfg.auth.dev_mode = true;
        Self {
            ctx,
            cfg,
            store,
            dir,
            _guard: guard,
        }
    }

    fn post(&self, path: &str, body: Value) -> (u16, Value) {
        let req = HttpRequest::new("POST", path).json(&body.to_string());
        let resp = handle(req, &self.cfg, &self.ctx);
        (resp.status, serde_json::from_str(&resp.body).expect("json"))
    }

    fn write(&self, body: Value) -> (String, Value) {
        let (status, v) = self.post("/memories/episodes", body);
        assert_eq!((status, &v["status"]), (200, &json!("created")), "{v}");
        (v["episode_id"].as_str().unwrap().to_string(), v)
    }

    fn put(&self, content: &str) -> String {
        self.write(json!({ "content": content })).0
    }

    fn mark(&self, old: &str, new: Value) -> (u16, Value) {
        self.post("/memories/supersede", json!({ "old": old, "new": new }))
    }

    /// 检索 "q" → 每条的 (node_id, superseded_by)；顺带断言分数降序。
    fn find(&self, extra: Value) -> Vec<(String, Option<String>)> {
        let mut body = json!({ "query": "q", "include_archived": true });
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let (status, v) = self.post("/memories/retrieve", body);
        assert_eq!((status, &v["degraded"]), (200, &json!(false)), "{v}");
        let items = v["results"].as_array().unwrap();
        let scores: Vec<f64> = items.iter().map(|i| i["score"].as_f64().unwrap()).collect();
        assert!(scores.is_sorted_by(|a, b| a >= b), "{scores:?}");
        let text = |v: &Value| v.as_str().map(str::to_string);
        items
            .iter()
            .map(|i| (text(&i["node_id"]).unwrap(), text(&i["superseded_by"])))
            .collect()
    }

    fn content(&self, id: &str) -> Option<PropValue> {
        let node = self.store.get_node(NodeLabel::EpisodeNode, id).unwrap();
        node.map(|(_, p)| p["content"].clone())
    }
}

impl Drop for Fx {
    fn drop(&mut self) {
        let _ = self.store.close();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn plain(id: &str) -> (String, Option<String>) {
    (id.to_string(), None)
}

fn stale(id: &str, by: &str) -> (String, Option<String>) {
    (id.to_string(), Some(by.to_string()))
}

#[test]
fn writing_a_correction_puts_it_first_and_keeps_the_old_one() {
    let fx = Fx::new("write");
    let old = fx.put("port 80");
    let other = fx.put("unrelated note");
    assert_eq!(fx.find(json!({})), [plain(&old), plain(&other)]);

    let (new, v) = fx.write(json!({ "content": "far: port is now 90", "supersedes": old }));
    assert_eq!(
        v["superseded"],
        json!([{ "node_id": old, "status": "superseded", "detail": null }])
    );
    let expect = [plain(&new), plain(&other), stale(&old, &new)];
    assert_eq!(fx.find(json!({})), expect);
    assert_eq!(fx.content(&old), Some(PropValue::Str("port 80".into())));
}

#[test]
fn newest_is_returned_even_when_only_the_old_one_is_recalled() {
    let fx = Fx::new("top1");
    let a = fx.put("a");
    let b = fx.put("far b");
    let c = fx.put("far c");
    let d = fx.put("dddd");
    assert_eq!(fx.mark(&a, json!(b)).0, 200);
    assert_eq!(fx.mark(&b, json!(c)).0, 200);
    assert_eq!(fx.find(json!({ "top_k": 1 })), [plain(&c)]);
    // 过时条目让位后仍凑满 top_k。
    assert_eq!(fx.find(json!({ "top_k": 2 })), [plain(&c), plain(&d)]);
}

#[test]
fn clearing_the_mark_restores_the_original_order() {
    let fx = Fx::new("undo");
    let a = fx.put("a");
    let b = fx.put("bbbb");
    let before = fx.find(json!({}));
    assert_eq!(fx.mark(&a, json!(b)).0, 200);
    assert_eq!(fx.mark(&a, json!(b)).0, 200, "repeat is a no-op");
    assert_eq!(fx.find(json!({})), [plain(&b), stale(&a, &b)]);
    assert_eq!(fx.mark(&a, Value::Null).0, 200);
    assert_eq!(fx.find(json!({})), before);
}

#[test]
fn invalid_marks_are_refused_and_change_nothing() {
    let fx = Fx::new("refuse");
    let a = fx.put("a");
    let b = fx.put("bbbb");
    let c = fx.put("cccccc");
    let team = json!({ "content": "far team", "namespace": "team" });
    let (team, _) = fx.write(team);
    let before = fx.find(json!({}));
    assert_eq!(fx.mark(&a, json!(a)).0, 422);
    assert_eq!(fx.mark(&a, json!(team)).0, 422);
    assert_eq!(fx.mark(&a, json!("nope")).0, 404);
    assert_eq!(fx.mark("nope", json!(a)).0, 404);
    let (status, _) = fx.post("/memories/supersede", json!({ "old": a }));
    assert_eq!(status, 422, "a missing `new` must not clear the mark");
    assert_eq!(fx.find(json!({})), before);

    assert_eq!(fx.mark(&a, json!(b)).0, 200);
    assert_eq!(fx.mark(&a, json!(c)).0, 422, "already superseded");
    assert_eq!(fx.mark(&b, json!(c)).0, 200);
    assert_eq!(fx.mark(&c, json!(a)).0, 422, "cycle");
    assert_eq!(fx.find(json!({}))[0], plain(&c));
}

#[test]
fn a_bad_reference_does_not_lose_the_write() {
    let fx = Fx::new("badref");
    let (id, v) = fx.write(json!({ "content": "kept", "supersedes": ["nope"] }));
    assert_eq!(v["superseded"][0]["status"], "not_found");
    assert_eq!(fx.find(json!({})), [plain(&id)]);
    for bad in [json!(5), json!([1]), json!([""])] {
        let body = json!({ "content": "x", "supersedes": bad });
        assert_eq!(fx.post("/memories/episodes", body).0, 422);
    }
    let (_, v) = fx.write(json!({ "content": "no reference" }));
    assert!(v.get("superseded").is_none());
}

#[test]
fn a_deleted_newest_memory_no_longer_hides_the_old_one() {
    let fx = Fx::new("deleted");
    let a = fx.put("a");
    let b = fx.put("bbbb");
    let c = fx.put("cccccc");
    assert_eq!(fx.mark(&a, json!(b)).0, 200);
    fx.store.delete_node(NodeLabel::EpisodeNode, &b).unwrap();
    assert_eq!(fx.find(json!({}))[0], plain(&a));
    assert_eq!(fx.mark(&a, json!(c)).0, 200, "can be marked again");
}

#[test]
fn dream_merge_leaves_superseded_memories_alone() {
    let fx = Fx::new("dream");
    let old = fx.put("port 80");
    let new = fx.put("port 80, later 90");
    let longer = fx.put("port 80, later 90, then 91");
    assert_eq!(fx.mark(&old, json!(new)).0, 200);
    let ops = DreamApplyOps {
        merge: vec![(old.clone(), longer.clone()), (new.clone(), longer.clone())],
        ..DreamApplyOps::default()
    };
    let outcome = fx.ctx.writer.apply_dream(&ops, false, None);
    assert_eq!(outcome, DreamApplyOutcome::Applied);
    for id in [&old, &new] {
        let (_, props) = fx
            .store
            .get_node(NodeLabel::EpisodeNode, id)
            .unwrap()
            .unwrap();
        assert!(!props.contains_key("merged_into"), "{props:?}");
    }
    assert!(fx.find(json!({})).contains(&stale(&old, &new)));
}

impl Fx {
    fn history(&self, id: &str, query: &str) -> (u16, Value) {
        let path = format!("/memories/history/{}", id.replace(':', "%3A"));
        let mut req = HttpRequest::new("GET", &path);
        if let Some((key, value)) = query.split_once('=') {
            req = req.with_query(key, value);
        }
        let resp = handle(req, &self.cfg, &self.ctx);
        (resp.status, serde_json::from_str(&resp.body).expect("json"))
    }
}

fn ids(history: &Value) -> Vec<&str> {
    let versions = history["versions"].as_array().unwrap();
    versions
        .iter()
        .map(|v| v["node_id"].as_str().unwrap())
        .collect()
}

#[test]
fn history_lists_every_version_from_any_of_them() {
    let fx = Fx::new("history");
    let (a, b) = (fx.put("port 80"), fx.put("host x"));
    let (c, _) = fx.write(json!({ "content": "port 81, host y", "supersedes": [a, b] }));
    let (d, _) = fx.write(json!({ "content": "port 82, host y", "supersedes": c }));
    let alone = fx.put("other");

    for id in [&a, &b, &c, &d] {
        let (status, h) = fx.history(id, "");
        assert_eq!((status, &h["current"]), (200, &json!(d)), "{h}");
        let mut got = ids(&h);
        assert_eq!(got.last(), Some(&d.as_str()), "最新的在最后");
        got.sort_unstable();
        let mut want = vec![a.as_str(), &b, &c, &d];
        want.sort_unstable();
        assert_eq!(got, want);
        let old = h["versions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["node_id"] == json!(a))
            .unwrap();
        assert_eq!(old["content"], "port 80", "原文保留");
        assert_eq!(old["superseded_by"], json!(c));
        assert_eq!(old["superseded_at"], 100.0);
        assert_eq!(
            (&h["missing"], &h["truncated"]),
            (&json!([]), &json!(false))
        );
    }
    let (_, h) = fx.history(&alone, "");
    assert_eq!(
        (ids(&h), &h["current"]),
        (vec![alone.as_str()], &json!(alone))
    );
    assert_eq!(fx.history("ep:none:1", "").0, 404);
}

#[test]
fn history_reports_archived_deleted_and_unmarked_versions() {
    let fx = Fx::new("history_gaps");
    let (a, b) = (fx.put("v1"), fx.put("v2"));
    let (c, _) = fx.write(json!({ "content": "v3", "supersedes": [a, b] }));
    let archived = [("archived".to_string(), PropValue::Bool(true))].into();
    fx.store
        .patch_node_props(NodeLabel::EpisodeNode, &a, &archived)
        .unwrap();
    fx.store.delete_node(NodeLabel::EpisodeNode, &b).unwrap();

    let (_, h) = fx.history(&c, "");
    assert_eq!(ids(&h), [a.as_str(), &c]);
    assert_eq!(h["versions"][0]["archived"], true);
    assert_eq!(h["missing"], json!([b]), "已删除的要说明，不能当作没有");

    assert_eq!(fx.mark(&a, Value::Null).0, 200);
    assert_eq!(ids(&fx.history(&a, "").1), [a.as_str()], "撤销后互不相关");
    assert_eq!(ids(&fx.history(&c, "").1), [c.as_str()]);
}

#[test]
fn history_respects_namespace() {
    let fx = Fx::new("history_ns");
    let (a, _) = fx.write(json!({ "content": "v1", "namespace": "one" }));
    let (b, _) = fx.write(json!({ "content": "v2", "namespace": "one", "supersedes": a }));
    assert_eq!(ids(&fx.history(&b, "namespace=one").1), [a.as_str(), &b]);
    assert_eq!(fx.history(&b, "namespace=two").0, 404);
    assert_eq!(fx.history(&b, "include_shared=maybe").0, 422);
}

impl Fx {
    fn amend(&self, old: &str, new: &str, remove: bool) -> u16 {
        let body = json!({ "old": old, "new": new, "remove": remove });
        self.post("/memories/amend", body).0
    }

    /// 检索 "q" → (node_id, 分数) 与 (node_id, amended_by)。
    fn amended(&self) -> (Scores, Notes) {
        let (_, v) = self.post("/memories/retrieve", json!({ "query": "q" }));
        let items = v["results"].as_array().unwrap();
        let id = |i: &Value| i["node_id"].as_str().unwrap().to_string();
        (
            items
                .iter()
                .map(|i| (id(i), i["score"].as_f64().unwrap()))
                .collect(),
            items
                .iter()
                .filter(|i| i.get("amended_by").is_some())
                .map(|i| (id(i), i["amended_by"].clone()))
                .collect(),
        )
    }
}

type Scores = Vec<(String, f64)>;
type Notes = Vec<(String, Value)>;

fn amendments(history: &Value) -> Vec<&str> {
    let list = history["amendments"].as_array().unwrap();
    list.iter()
        .map(|v| v["node_id"].as_str().unwrap())
        .collect()
}

#[test]
fn an_amendment_is_noted_without_changing_the_order() {
    let fx = Fx::new("amend");
    let old = fx.put("port 80, host x");
    let (new, v) = fx.write(json!({ "content": "far: port is now 90", "amends": old }));
    assert_eq!(
        v["amended"],
        json!([{ "node_id": old, "status": "amended", "detail": null }])
    );
    let (order, notes) = fx.amended();
    assert_eq!(notes, [(old.clone(), json!([new]))]);
    assert_eq!(order[0].0, old, "旧记忆仍有效，不降名次");

    assert_eq!(fx.amend(&old, &new, true), 200);
    assert_eq!(fx.amended(), (order.clone(), vec![]), "撤销后只少标注");
    assert_eq!(fx.amend(&old, &new, false), 200);
    assert_eq!(fx.amend(&old, &new, false), 200, "重复标记无副作用");
    assert_eq!(fx.amended(), (order, vec![(old, json!([new]))]));
}

#[test]
fn amendments_are_traceable_from_both_sides() {
    let fx = Fx::new("amend_history");
    let a = fx.put("port 80, host x");
    let (b, _) = fx.write(json!({ "content": "port is 81", "amends": [a] }));
    let (c, _) = fx.write(json!({ "content": "host is y", "amends": [a] }));
    let (d, _) = fx.write(json!({ "content": "port is 82", "supersedes": b }));
    let (e, _) = fx.write(json!({ "content": "about c only", "amends": c }));

    let (_, h) = fx.history(&a, "");
    assert_eq!((ids(&h), &h["current"]), (vec![a.as_str()], &json!(a)));
    let mut got = amendments(&h);
    got.sort_unstable();
    let mut want = vec![b.as_str(), &c, &d];
    want.sort_unstable();
    assert_eq!(got, want, "含取代了更正者的 d，不含只和 c 有关的 e");
    assert_eq!(h["versions"][0]["amended_by"], json!([b, c]));
    let notes = fx.amended().1;
    assert!(notes.contains(&(a.clone(), json!([d, c]))), "指向最新");

    let (_, h) = fx.history(&b, "");
    assert_eq!(amendments(&h), [a.as_str()]);
    assert_eq!(h["amendments"][0]["content"], "port 80, host x");

    // 旧记忆后来整条被取代，仍能看到它的更正；更正者被删除时要说明。
    let (f, _) = fx.write(json!({ "content": "port 82, host y", "supersedes": a }));
    fx.store.delete_node(NodeLabel::EpisodeNode, &c).unwrap();
    let (_, h) = fx.history(&f, "");
    assert_eq!(ids(&h), [a.as_str(), &f]);
    assert_eq!(amendments(&h).len(), 2);
    assert_eq!(h["missing"], json!([c]));
    assert_eq!(fx.amend(&a, &c, true), 200, "更正者已删除也能撤销");
    assert_eq!(fx.history(&e, "").1["missing"], json!([c]));
}

#[test]
fn invalid_amendments_are_refused_and_do_not_lose_the_write() {
    let fx = Fx::new("amend_refuse");
    let (a, b, c) = (fx.put("a"), fx.put("bbbb"), fx.put("cccccc"));
    let (team, _) = fx.write(json!({ "content": "far team", "namespace": "team" }));
    assert_eq!(fx.amend(&a, &a, false), 422);
    assert_eq!(fx.amend(&a, &team, false), 422);
    assert_eq!(fx.amend(&a, "nope", false), 404);
    assert_eq!(fx.amend("nope", &a, false), 404);
    assert_eq!(fx.post("/memories/amend", json!({ "old": a })).0, 422);
    assert_eq!(fx.amend(&a, &b, false), 200);
    assert_eq!(fx.amend(&b, &a, false), 422, "互相更正");
    assert_eq!(fx.mark(&a, json!(c)).0, 200);
    assert_eq!(fx.amend(&a, &b, true), 200);
    assert_eq!(fx.amend(&a, &b, false), 422, "已整条被取代");

    let (_, v) = fx.write(json!({ "content": "kept", "amends": ["nope", b] }));
    assert_eq!(v["amended"][0]["status"], "not_found");
    assert_eq!(v["amended"][1]["status"], "amended");
    let body = json!({ "content": "x", "amends": 5 });
    assert_eq!(fx.post("/memories/episodes", body).0, 422);
}

#[test]
fn dream_merge_leaves_amended_memories_alone() {
    let fx = Fx::new("amend_dream");
    let old = fx.put("port 80");
    let (new, _) = fx.write(json!({ "content": "port 90", "amends": old }));
    let longer = fx.put("port 80, port 90");
    let ops = DreamApplyOps {
        merge: vec![(old.clone(), longer.clone()), (new.clone(), longer)],
        ..DreamApplyOps::default()
    };
    let outcome = fx.ctx.writer.apply_dream(&ops, false, None);
    assert_eq!(outcome, DreamApplyOutcome::Applied);
    let (_, h) = fx.history(&old, "");
    assert_eq!(h["versions"][0]["archived"], false);
    assert_eq!(h["amendments"][0]["archived"], false);
}
