//! dream 分组摘要：送出去的内容、失败与停止的处理、进候选文件再落库。

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use shm_engine::MemberNode;
use shm_http::dream_summary::summarize_communities;
use shm_http::{
    CommunitySummarizer, CommunityText, DreamCandidateStore, DreamDataSource, DreamRun,
    FileDreamCandidateStore, candidate_record, run_dream_pipeline,
};

fn node(id: &str, content: &str, axis: usize, created_at: f64) -> MemberNode {
    let mut v = vec![0.0f32; 16];
    v[axis] = 1.0;
    MemberNode {
        id: id.to_string(),
        content: content.to_string(),
        created_at,
        tau_value: 0.0,
        protected: false,
        quarantine: false,
        superseded: false,
        scope: String::new(),
        embedding: Some(v),
    }
}

struct Source(Vec<MemberNode>);
impl DreamDataSource for Source {
    fn load_nodes(&self) -> Vec<MemberNode> {
        self.0.clone()
    }
}

fn run(nodes: Vec<MemberNode>) -> DreamRun {
    let sink = Arc::new(Mutex::new(Vec::new()));
    run_dream_pipeline(1000.0, &Source(nodes), &sink).expect("pipeline")
}

/// 记录收到的内容；`ok=false` 时总是失败。
struct Fake {
    ok: bool,
    seen: Mutex<Vec<Vec<String>>>,
    calls: AtomicUsize,
}
impl Fake {
    fn new(ok: bool) -> Self {
        Self {
            ok,
            seen: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
        }
    }
}
impl CommunitySummarizer for Fake {
    fn summarize(&self, contents: &[String]) -> Result<CommunityText, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.seen.lock().unwrap().push(contents.to_vec());
        if !self.ok {
            return Err("down".to_string());
        }
        Ok(CommunityText {
            report: format!("概括 \"{}\" 条", contents.len()),
            keywords: vec!["键".to_string()],
            patterns: Vec::new(),
            contradictions: vec!["甲\n乙".to_string()],
        })
    }
}

/// `n` 个互不相干的组，每组两条。
fn groups(n: usize) -> Vec<MemberNode> {
    (0..n)
        .flat_map(|i| {
            [
                node(&format!("a{i}"), &format!("first {i}"), i, 1.0),
                node(&format!("b{i}"), &format!("second {i}"), i, 2.0),
            ]
        })
        .collect()
}

#[test]
fn unsafe_or_outdated_members_are_not_sent() {
    let mut old = node("old", "superseded text", 0, 9.0);
    old.superseded = true;
    let mut bad = node("bad", "quarantined text", 0, 8.0);
    bad.quarantine = true;
    // 第二组去掉含密钥的那条后只剩一条，整组不送。
    let secret = format!("password: {}", "Abcd1234Efgh5678");
    let mut r = run(vec![
        old,
        bad,
        node("k", &secret, 0, 7.0),
        node("x", "older fact", 0, 1.0),
        node("y", "newer fact", 0, 2.0),
        node("s", &secret, 1, 1.0),
        node("t", "alone", 1, 2.0),
    ]);
    assert_eq!(r.ctx.communities.len(), 2);
    let fake = Fake::new(true);
    summarize_communities(&mut r, &fake, &|| false);
    assert_eq!(
        *fake.seen.lock().unwrap(),
        vec![vec!["newer fact".to_string(), "older fact".to_string()]]
    );
    assert_eq!(r.texts.len(), 1);
}

#[test]
fn repeated_failures_stop_requests_and_leave_no_text() {
    let mut r = run(groups(16));
    assert_eq!(r.ctx.communities.len(), 16);
    let fake = Fake::new(false);
    summarize_communities(&mut r, &fake, &|| false);
    // 3 次连败即停；其余 3 个线程最多各有一个请求已经在途。
    let calls = fake.calls.load(Ordering::SeqCst);
    assert!((3..=6).contains(&calls), "calls={calls}");
    assert!(r.texts.is_empty());
    let rec = candidate_record("d".to_string(), 0.0, &r);
    assert_eq!(rec.community_summaries.len(), 16, "分组本身不受影响");
    assert!(rec.community_summaries.iter().all(|c| c.text.is_none()));
}

#[test]
fn cancelled_run_sends_nothing() {
    let mut r = run(groups(2));
    let fake = Fake::new(true);
    summarize_communities(&mut r, &fake, &|| true);
    assert_eq!(fake.calls.load(Ordering::SeqCst), 0);
}

#[test]
fn text_survives_candidate_file_and_detail_json() {
    let mut r = run(groups(1));
    summarize_communities(&mut r, &Fake::new(true), &|| false);
    let rec = candidate_record("dream_1_1".to_string(), 0.0, &r);
    let expected: BTreeMap<_, _> = r.texts.clone();
    assert_eq!(
        rec.community_summaries[0].text,
        expected.values().next().cloned()
    );

    let dir = std::env::temp_dir().join(format!("shm-dream-summary-{}", std::process::id()));
    let store = FileDreamCandidateStore::new(&dir);
    store.save(rec.clone());
    assert_eq!(store.get("dream_1_1").as_ref(), Some(&rec));
    let _ = std::fs::remove_dir_all(&dir);

    let v: serde_json::Value =
        serde_json::from_str(&shm_http::dream_candidate::detail_json(&rec)).expect("json");
    assert_eq!(v["community_summaries"][0]["contradictions"][0], "甲\n乙");
}
