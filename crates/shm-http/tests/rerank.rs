//! 重排（真实 OverGraph + 进程内 mock sidecar，hermetic：DB 落 `temp_dir()`）。

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use shm_http::{
    Embed, EmbedError, HttpEmbed, OverGraphRetrievalBackend, RetrievalBackend, RetrieveRequest,
    SidecarReranker,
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

fn vector(sim: f32) -> Vec<f32> {
    let mut v = vec![0.0; DENSE_DIM];
    v[0] = sim;
    v[1] = (1.0 - sim * sim).max(0.0).sqrt();
    v
}

/// mock `/rerank`：`answer(documents)` → (状态码, body)；`None` = 收下请求但不回。
fn sidecar(
    answer: impl Fn(Vec<String>) -> Option<(u16, String)> + Send + 'static,
) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr").to_string();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for mut s in listener.incoming().flatten() {
            let (mut buf, mut tmp) = (Vec::new(), [0u8; 4096]);
            let json = loop {
                let n = s.read(&mut tmp).unwrap_or(0);
                buf.extend_from_slice(&tmp[..n]);
                if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                    && let Ok(v) = serde_json::from_slice::<serde_json::Value>(&buf[p + 4..])
                {
                    break v;
                }
                assert!(n > 0, "request ended early");
            };
            assert!(buf.starts_with(b"POST /rerank "));
            let docs: Vec<String> = serde_json::from_value(json["documents"].clone()).unwrap();
            log.lock().unwrap().extend(docs.clone());
            match answer(docs) {
                Some((code, body)) => {
                    let _ = write!(
                        s,
                        "HTTP/1.1 {code} X\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                }
                None => held.push(s),
            }
        }
    });
    (addr, seen)
}

/// 写入 `n` 条记忆 `m00..`，融合顺序即编号顺序；经重排检索后返回 (id, score) 与是否降级。
fn run(name: &str, n: usize, endpoint: &str) -> (Vec<(String, f64)>, bool) {
    let dir: PathBuf = std::env::temp_dir().join(format!("shm_rr_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let store = Arc::new(OverGraphStore::open_dense(dir.join("db")).expect("open"));
    for i in 0..n {
        let id = format!("m{i:02}");
        let mut p = Props::new();
        p.insert("id".into(), PropValue::Str(id.clone()));
        p.insert("content".into(), PropValue::Str(format!("doc {i:02}")));
        store
            .as_ref()
            .clone()
            .execute(&Query::UpsertNode {
                label: NodeLabel::EpisodeNode,
                key: id,
                props: p,
                dense_vector: Some(vector(0.95 - 0.02 * i as f32)),
            })
            .expect("seed");
    }
    let backend =
        OverGraphRetrievalBackend::new(Arc::clone(&store), Box::new(Q)).with_reranker(Box::new(
            SidecarReranker::new(Arc::clone(&store), HttpEmbed::new(endpoint)),
        ));
    let res = backend.retrieve(&RetrieveRequest {
        query: "q".into(),
        top_k: 50,
        strategy: shm_http::Strategy::Auto,
        include_shared: true,
        include_archived: false,
        namespace: None,
        session_ts: None,
        include_audit: false,
    });
    drop(backend);
    let _ = store.as_ref().clone().close();
    let _ = std::fs::remove_dir_all(&dir);
    let items = res.results.into_iter().map(|r| (r.node_id, r.score));
    (items.collect(), res.degraded)
}

fn names(r: &[(String, f64)]) -> Vec<&str> {
    r.iter().map(|(id, _)| id.as_str()).collect()
}

#[test]
fn head_follows_reranker_tail_stays_put() {
    let _g = db_guard();
    // 越靠后的文档分越高 → 池（融合头 8 + 向量高分补满 15）整体倒序；分数为负也不影响。
    let (addr, seen) = sidecar(|docs| {
        let s: Vec<f64> = (0..docs.len()).map(|i| i as f64 - 100.0).collect();
        Some((200, serde_json::json!({ "scores": s }).to_string()))
    });
    let (got, degraded) = run("order", 18, &addr);
    let want: Vec<String> = (0..15)
        .rev()
        .chain(15..18)
        .map(|i| format!("m{i:02}"))
        .collect();
    assert_eq!(names(&got), want);
    assert!(!degraded);
    assert!(got.windows(2).all(|w| w[0].1 >= w[1].1), "分数须仍为降序");
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 15);
    assert_eq!(seen[0], "doc 00", "送去打分的是正文");
}

#[test]
fn equal_scores_keep_fusion_order() {
    let _g = db_guard();
    let (addr, _) = sidecar(|d| {
        Some((
            200,
            serde_json::json!({ "scores": vec![0.5; d.len()] }).to_string(),
        ))
    });
    assert_eq!(names(&run("tie", 4, &addr).0), ["m00", "m01", "m02", "m03"]);
}

#[test]
fn any_sidecar_failure_keeps_fusion_results() {
    let _g = db_guard();
    let answers = [
        (503, r#"{"detail":"reranker not loaded"}"#),
        (404, r#"{"detail":"not found"}"#),
        (200, "not json"),
        (200, r#"{"scores":[1.0]}"#),
        (200, r#"{"scores":[1.0,null,2.0]}"#),
    ];
    for (code, body) in answers {
        let (addr, _) = sidecar(move |_| Some((code, body.to_string())));
        let (got, degraded) = run("fail", 3, &addr);
        assert_eq!(names(&got), ["m00", "m01", "m02"], "{code} {body}");
        assert!(!degraded);
    }
    // 端口没有服务。
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    assert_eq!(
        names(&run("down", 3, &port.to_string()).0),
        ["m00", "m01", "m02"]
    );
}

#[test]
fn hung_sidecar_is_cut_off() {
    let _g = db_guard();
    let (addr, _) = sidecar(|_| None);
    let t = Instant::now();
    assert_eq!(names(&run("hang", 3, &addr).0), ["m00", "m01", "m02"]);
    assert!(t.elapsed() < Duration::from_secs(3), "{:?}", t.elapsed());
}
