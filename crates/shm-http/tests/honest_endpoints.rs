//! 「写入后能读回」与路径参数解码（真实 OverGraph，hermetic：DB 落 `temp_dir()`）。

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::{Value, json};
use shm_http::{
    AppContext, DreamCandidateStore, FileDreamCandidateStore, FixedClock, HttpConfig, HttpRequest,
    OverGraphStoreBackend, OverGraphWriterBackend, TokenInfo, handle, test_context,
};
use shm_store::{EdgeLabel, NodeLabel, NodeRef, PropValue, Props};
use shm_store_overgraph::OverGraphStore;

static DB: Mutex<()> = Mutex::new(());

struct Fx {
    ctx: AppContext,
    cfg: HttpConfig,
    store: Arc<OverGraphStore>,
    dir: PathBuf,
    _guard: MutexGuard<'static, ()>,
}

impl Fx {
    fn new(name: &str) -> Self {
        let guard = DB.lock().unwrap_or_else(|p| p.into_inner());
        let dir = std::env::temp_dir().join(format!("shm_honest_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = Arc::new(OverGraphStore::open_dense(dir.join("db")).expect("open"));
        let mut ctx = test_context(Arc::new(FixedClock::new(0)));
        ctx.store = Box::new(OverGraphStoreBackend::new(Arc::clone(&store)));
        ctx.writer = Box::new(OverGraphWriterBackend::new(store.as_ref().clone()));
        let mut cfg = HttpConfig::default();
        cfg.auth.tokens.insert(
            "secret".into(),
            TokenInfo {
                scope: "admin".into(),
            },
        );
        Self {
            ctx,
            cfg,
            store,
            dir,
            _guard: guard,
        }
    }

    fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        let mut req = HttpRequest::new(method, path).header("Authorization", "Bearer secret");
        if let Some(b) = body {
            req = req.json(&b.to_string());
        }
        let resp = handle(req, &self.cfg, &self.ctx);
        let v = serde_json::from_str(&resp.body).expect("json");
        (resp.status, v)
    }

    fn node(&self, label: NodeLabel, id: &str, props: &[(&str, &str)]) {
        let mut p = Props::new();
        p.insert("id".into(), PropValue::Str(id.into()));
        for (k, v) in props {
            p.insert((*k).into(), PropValue::Str((*v).into()));
        }
        self.store.upsert_node(label, id, &p, None).expect("seed");
    }
}

impl Drop for Fx {
    fn drop(&mut self) {
        let _ = self.store.as_ref().clone().close();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn rel(s: &str, r: &str, o: &str, ty: Option<&str>) -> Value {
    let mut v = json!({"subject": s, "relation": r, "object": o});
    if let Some(ty) = ty {
        v["edge_type"] = json!(ty);
    }
    v
}

#[test]
fn relations_written_can_be_read_back_and_none_is_dropped() {
    let f = Fx::new("relations");
    let batch = json!({"relations": [
        rel("张三", "认识", "李四", None),
        rel("张三", "雇佣", "李四", None),
        rel("张三", "导致", "李四", Some("CAUSES")),
        rel("张三", "认识", "李四", None),
    ]});
    let (status, v) = f.call("POST", "/batch/relations", Some(batch.clone()));
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["created"], 3, "{v}");
    assert_eq!(v["existing"], 1, "{v}");
    assert_eq!(v["errors"], 0, "{v}");

    // 重跑：不重复写，也不虚报。
    let (_, v) = f.call("POST", "/batch/relations", Some(batch));
    assert_eq!((&v["created"], &v["existing"]), (&json!(0), &json!(4)));

    let zhang = "/ontology/entity/%E5%BC%A0%E4%B8%89/relations";
    let (status, v) = f.call("GET", zhang, None);
    assert_eq!(status, 200);
    for pred in ["认识", "雇佣", "导致"] {
        assert_eq!(
            v[pred]["李四"]["solidified"], false,
            "缺 {pred} 或误报为已固化: {v}"
        );
    }
    let (status, v) = f.call("GET", &format!("{zhang}/neighbors"), None);
    assert_eq!(status, 200);
    for pred in ["认识", "雇佣", "导致"] {
        assert_eq!(v.to_string().matches(pred).count(), 1, "{pred}: {v}");
    }
    // 对端能看到入边。
    let (_, v) = f.call("GET", "/ontology/entity/%E6%9D%8E%E5%9B%9B/relations", None);
    assert!(v.to_string().contains("雇佣"), "{v}");
}

#[test]
fn relation_read_reports_503_when_store_is_closed() {
    let f = Fx::new("closed");
    let _ = f.store.as_ref().clone().close();
    let (status, _) = f.call("GET", "/ontology/entity/a/relations", None);
    assert_eq!(status, 503);
    let (status, _) = f.call("DELETE", "/memories/namespace/a", None);
    assert_eq!(status, 503);
}

#[test]
fn chinese_namespace_can_be_listed_and_deleted_without_touching_others() {
    let f = Fx::new("ns");
    f.node(
        NodeLabel::EpisodeNode,
        "m1",
        &[("namespace", "中文"), ("content", "甲")],
    );
    f.node(
        NodeLabel::EpisodeNode,
        "m2",
        &[("namespace", "中文"), ("content", "乙")],
    );
    f.node(NodeLabel::EpisodeNode, "other", &[("namespace", "别的")]);
    f.node(NodeLabel::EpisodeNode, "none", &[]);
    // 旧数据：只经 SessionNode 关联。
    f.node(NodeLabel::EpisodeNode, "legacy", &[("content", "丙")]);
    f.node(NodeLabel::SessionNode, "中文", &[]);
    f.store
        .upsert_edge(
            &NodeRef {
                label: NodeLabel::SessionNode,
                key: "中文".into(),
            },
            &NodeRef {
                label: NodeLabel::EpisodeNode,
                key: "legacy".into(),
            },
            &EdgeLabel::SessionMember,
            &Props::new(),
        )
        .expect("edge");

    let list = "/sessions/%E4%B8%AD%E6%96%87/memories";
    let (status, v) = f.call("GET", list, None);
    assert_eq!(status, 200);
    assert_eq!(v["session_id"], "中文");
    assert_eq!(v["total"], 3, "{v}");

    let (status, v) = f.call("DELETE", "/memories/namespace/%E4%B8%AD%E6%96%87", None);
    assert_eq!(status, 200);
    assert_eq!(v["deleted"], 3, "{v}");
    assert_eq!(v["namespace"], "中文");
    assert_eq!(f.call("GET", list, None).1["total"], 0);
    let left = f.store.count_nodes(Some(NodeLabel::EpisodeNode)).unwrap();
    assert_eq!(left, 2, "其他命名空间与无命名空间的记忆不受影响");
}

#[test]
fn path_params_decode_but_never_change_routing_or_escape_the_candidate_dir() {
    let f = Fx::new("decode");
    let id = |raw: &str| {
        f.call("GET", &format!("/sessions/{raw}/memories"), None).1["session_id"].clone()
    };
    assert_eq!(id("a%2Fb"), "a/b", "%2F 不拆分路径段");
    assert_eq!(id("a+b"), "a+b", "路径里 + 是字面量");
    assert_eq!(id("50%"), "50%", "非法转义原样保留");
    assert_eq!(id("%zz"), "%zz");
    assert_eq!(id("%FF"), "%FF", "非 UTF-8 不解码");

    // 候选目录外放一个合法候选文件：经 `..%2F` 也读不到、改不到。
    let outside = FileDreamCandidateStore::new(&f.dir);
    let rec = shm_http::DreamCandidateRecord {
        dream_id: "secret".into(),
        created_at: 0.0,
        trigger_mode: "explicit".into(),
        stats: Default::default(),
        community_count: 0,
        prune_count: 0,
        conflict_count: 0,
        community_summaries: vec![],
        prune_ops: vec![],
        merge_ops: vec![],
        applied: false,
        discarded: false,
    };
    outside.save(rec);
    assert!(outside.get("secret").is_some());
    let inside = FileDreamCandidateStore::new(f.dir.join("dream_candidates"));
    std::fs::create_dir_all(f.dir.join("dream_candidates")).unwrap();
    assert!(inside.get("../secret").is_none());
    assert!(!inside.apply("../secret"));
}
