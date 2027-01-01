//! namespace / visibility / archived 隔离（真实 OverGraph，hermetic：DB 落 `temp_dir()`）。

use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};

use shm_http::{
    Bm25Index, Embed, EmbedError, OverGraphRetrievalBackend, RetrievalBackend, RetrieveRequest,
    RetrieveScope,
};
use shm_store::{NodeLabel, PropValue, Props, Query, Store};
use shm_store_overgraph::{DENSE_DIM, OverGraphStore};

static DB: Mutex<()> = Mutex::new(());

fn db_guard() -> MutexGuard<'static, ()> {
    DB.lock().unwrap_or_else(|p| p.into_inner())
}

/// 查询向量恒为 e0。
struct Q;
impl Embed for Q {
    fn embed(&self, _: &str) -> Result<Vec<f32>, EmbedError> {
        Ok(vector(1.0))
    }
}

/// 与 e0 的余弦随 `sim` 递增。
fn vector(sim: f32) -> Vec<f32> {
    let mut v = vec![0.0; DENSE_DIM];
    v[0] = sim;
    v[1] = (1.0 - sim * sim).max(0.0).sqrt();
    v
}

struct Fixture {
    store: Arc<OverGraphStore>,
    bm25: Bm25Index,
    dir: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("shm_ns_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self {
            store: Arc::new(OverGraphStore::open_dense(dir.join("db")).expect("open")),
            bm25: Bm25Index::new(1.2, 0.75),
            dir,
        }
    }

    fn add(&mut self, id: &str, sim: f32, props: &[(&str, PropValue)]) {
        let mut p = Props::new();
        p.insert("id".into(), PropValue::Str(id.into()));
        p.insert("content".into(), PropValue::Str("needle".into()));
        for (k, v) in props {
            p.insert((*k).into(), v.clone());
        }
        self.store
            .as_ref()
            .clone()
            .execute(&Query::UpsertNode {
                label: NodeLabel::EpisodeNode,
                key: id.into(),
                props: p,
                dense_vector: Some(vector(sim)),
            })
            .expect("seed");
        self.bm25.add(id, "needle");
    }

    fn backend(&mut self) -> OverGraphRetrievalBackend {
        let bm25 = std::mem::replace(&mut self.bm25, Bm25Index::new(1.2, 0.75));
        OverGraphRetrievalBackend::with_bm25(
            Arc::clone(&self.store),
            Box::new(Q),
            Arc::new(std::sync::RwLock::new(bm25)),
            100,
        )
    }

    fn close(self, backend: OverGraphRetrievalBackend) {
        drop(backend);
        let _ = self.store.as_ref().clone().close();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn s(v: &str) -> PropValue {
    PropValue::Str(v.into())
}

fn ids(
    b: &OverGraphRetrievalBackend,
    ns: Option<&str>,
    shared: bool,
    archived: bool,
) -> Vec<String> {
    let res = b.retrieve(&RetrieveRequest {
        query: "needle".into(),
        top_k: 10,
        strategy: shm_http::Strategy::Auto,
        include_shared: shared,
        include_archived: archived,
        namespace: ns.map(str::to_string),
        session_ts: None,
        include_audit: false,
    });
    assert!(!res.degraded);
    let mut out: Vec<String> = res.results.into_iter().map(|r| r.node_id).collect();
    out.sort();
    out
}

#[test]
fn retrieve_respects_namespace_visibility_and_archived() {
    let _g = db_guard();
    let mut f = Fixture::new("rules");
    f.add("a", 0.9, &[("namespace", s("A"))]);
    f.add("b", 0.9, &[("namespace", s("B"))]);
    f.add(
        "b_shared",
        0.9,
        &[("namespace", s("B")), ("visibility", s("shared"))],
    );
    f.add("legacy", 0.9, &[]);
    f.add(
        "a_arch_bool",
        0.9,
        &[("namespace", s("A")), ("archived", PropValue::Bool(true))],
    );
    f.add(
        "a_arch_str",
        0.9,
        &[("namespace", s("A")), ("archived", s("true"))],
    );
    f.add(
        "a_live_str",
        0.9,
        &[("namespace", s("A")), ("archived", s("false"))],
    );
    let b = f.backend();

    assert_eq!(
        ids(&b, Some("A"), true, false),
        ["a", "a_live_str", "b_shared"]
    );
    assert_eq!(ids(&b, Some("A"), false, false), ["a", "a_live_str"]);
    assert_eq!(
        ids(&b, Some("A"), false, true),
        ["a", "a_arch_bool", "a_arch_str", "a_live_str"]
    );
    assert_eq!(ids(&b, Some("nope"), true, false), ["b_shared"]);
    // 不带 namespace（含空串）= 搜全部，旧数据仍可见。
    let all = ["a", "a_live_str", "b", "b_shared", "legacy"];
    assert_eq!(ids(&b, None, true, false), all);
    assert_eq!(ids(&b, Some(""), true, false), all);

    let scope = RetrieveScope::new(Some("B"), false, false);
    let hits = b.search_vector_in("needle", 10, &scope).expect("search");
    assert_eq!(hits.results.len(), 1);
    assert_eq!(hits.results[0].node_id, "b");
    // 不带 namespace 的向量搜索同样不返回归档的记忆。
    let hits = b.search_vector("needle", 10).expect("search");
    let mut found: Vec<_> = hits.results.into_iter().map(|r| r.node_id).collect();
    found.sort();
    assert_eq!(found, all);
    f.close(b);
}

/// 目标 namespace 的记忆全排在 300 条别处记忆之后（超过单路默认深度 100）仍能召回。
#[test]
fn recall_deepens_past_other_namespaces() {
    let _g = db_guard();
    let mut f = Fixture::new("deepen");
    for i in 0..300 {
        f.add(&format!("noise{i:03}"), 0.95, &[("namespace", s("noise"))]);
    }
    for i in 0..5 {
        f.add(&format!("mine{i}"), 0.3, &[("namespace", s("mine"))]);
    }
    let b = f.backend();
    let want = ["mine0", "mine1", "mine2", "mine3", "mine4"];
    assert_eq!(ids(&b, Some("mine"), true, false), want);
    let scope = RetrieveScope::new(Some("mine"), true, false);
    assert_eq!(
        b.search_vector_in("needle", 5, &scope)
            .unwrap()
            .results
            .len(),
        5
    );
    f.close(b);
}
