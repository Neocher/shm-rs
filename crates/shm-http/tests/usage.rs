//! 使用记录：带 `caller` 才记；记录失败不影响检索；并发不坏行；文件有上限。

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{Value, json};
use shm_http::usage::{Retrieval, UsageLog};
use shm_http::{
    AppContext, FixedClock, HttpConfig, HttpRequest, PassageBackend, PassageRequest, PassageResult,
    RetrievalBackend, handle, test_context,
};

struct NoPassages;

impl PassageBackend for NoPassages {
    fn passages(&self, _: &PassageRequest, _: &dyn RetrievalBackend) -> PassageResult {
        PassageResult {
            passages: Vec::new(),
            degraded: false,
        }
    }
}

fn tmp(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("shm_usage_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn ctx(log: Option<UsageLog>) -> AppContext {
    let mut ctx = test_context(Arc::new(FixedClock::new(100)));
    ctx.passages = Some(Box::new(NoPassages));
    ctx.usage = log;
    ctx
}

fn post(ctx: &AppContext, path: &str, body: Value) -> (u16, String) {
    let mut cfg = HttpConfig::default();
    cfg.auth.dev_mode = true;
    let resp = handle(
        HttpRequest::new("POST", path).json(&body.to_string()),
        &cfg,
        ctx,
    );
    (resp.status, resp.body)
}

fn lines(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter(|l| !l.is_empty())
        .map(|l| serde_json::from_str(l).expect("每行都是完整 JSON"))
        .collect()
}

#[test]
fn only_requests_with_a_caller_are_recorded() {
    let dir = tmp("caller");
    let path = dir.join("usage.jsonl");
    let (on, off) = (ctx(Some(UsageLog::new(path.clone()))), ctx(None));
    for route in ["/memories/retrieve", "/memories/passages"] {
        let plain = post(&on, route, json!({"query": "q"}));
        assert_eq!(plain, post(&off, route, json!({"query": "q"})));
        assert!(!plain.1.contains("retrieval_id"));
        assert!(lines(&path).is_empty(), "不带 caller 不记录");
    }
    for (i, route) in ["/memories/retrieve", "/memories/passages"]
        .iter()
        .enumerate()
    {
        let (status, body) = post(&on, route, json!({"query": "问题", "caller": "hermes"}));
        assert_eq!(status, 200);
        let id = serde_json::from_str::<Value>(&body).unwrap()["retrieval_id"].clone();
        let entry = &lines(&path)[i];
        assert!(id.is_string());
        assert_eq!(entry["id"], id);
        assert_eq!(entry["query"], "问题");
        assert_eq!(entry["caller"], "hermes");
        assert!(entry["hits"].is_array());
    }
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    for bad in [json!(""), json!(3), json!("x".repeat(65))] {
        let (status, _) = post(
            &on,
            "/memories/retrieve",
            json!({"query": "q", "caller": bad}),
        );
        assert_eq!(status, 422);
    }
}

#[test]
fn feedback_is_validated_and_recorded() {
    let dir = tmp("feedback");
    let path = dir.join("usage.jsonl");
    let ctx = ctx(Some(UsageLog::new(path.clone())));
    let fb = |body| post(&ctx, "/memories/feedback", body).0;
    assert_eq!(
        fb(json!({"retrieval_id": "r:1", "useful": "n1", "overlap": {"n1": 0.5}})),
        200
    );
    assert_eq!(
        fb(json!({"retrieval_id": "r:1", "useful": [], "missing": "端口"})),
        200
    );
    for bad in [
        json!({"useful": ["n1"]}),
        json!({"retrieval_id": "r:1"}),
        json!({"retrieval_id": "r:1", "useful": [1]}),
        json!({"retrieval_id": "r:1", "missing": " "}),
        json!({"retrieval_id": "r:1", "overlap": {"n1": 1.5}}),
    ] {
        assert_eq!(fb(bad.clone()), 422, "{bad}");
    }
    let got = lines(&path);
    assert_eq!(got.len(), 2);
    assert_eq!(got[0]["useful"], json!(["n1"]));
    assert_eq!(got[1]["useful"], json!([]));
    assert_eq!(got[1]["missing"], "端口");
}

#[test]
fn secrets_are_not_written() {
    let dir = tmp("secret");
    let path = dir.join("usage.jsonl");
    let ctx = ctx(Some(UsageLog::new(path.clone())));
    let secret = "password: Abcd1234efgh";
    post(
        &ctx,
        "/memories/retrieve",
        json!({"query": secret, "caller": "a"}),
    );
    post(
        &ctx,
        "/memories/feedback",
        json!({"retrieval_id": "r:1", "missing": secret}),
    );
    assert!(
        !std::fs::read_to_string(&path)
            .unwrap()
            .contains("Abcd1234efgh")
    );
    let got = lines(&path);
    assert_eq!(
        (&got[0]["query"], &got[1]["missing"]),
        (&json!(null), &json!(null))
    );
}

#[test]
fn write_failure_leaves_retrieval_working() {
    let dir = tmp("fail");
    let broken = ctx(Some(UsageLog::new(dir.join("missing_dir/usage.jsonl"))));
    let with = post(
        &broken,
        "/memories/retrieve",
        json!({"query": "q", "caller": "a"}),
    );
    assert_eq!(
        with,
        post(&ctx(None), "/memories/retrieve", json!({"query": "q"}))
    );
    let (status, _) = post(
        &broken,
        "/memories/feedback",
        json!({"retrieval_id": "r:1", "useful": []}),
    );
    assert_eq!(status, 503);
}

#[test]
fn concurrent_writes_rotate_without_broken_lines() {
    let dir = tmp("rotate");
    let path = dir.join("usage.jsonl");
    std::fs::write(&path, "{\"half\":").unwrap();
    let log = UsageLog::with_max_bytes(path.clone(), 30_000);
    std::thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                for _ in 0..40 {
                    let id = log.retrieval(&Retrieval {
                        kind: "retrieve",
                        caller: "a",
                        query: "并发写入",
                        namespace: None,
                        hits: vec![("n1", 0.5)],
                        degraded: false,
                    });
                    assert!(id.is_some());
                }
            });
        }
    });
    let old = std::fs::read_to_string(dir.join("usage.jsonl.1")).expect("应已轮换一次");
    let new = std::fs::read_to_string(&path).unwrap();
    let all = old + &new;
    let (good, bad): (Vec<_>, Vec<_>) = all
        .lines()
        .filter(|l| !l.is_empty())
        .partition(|l| serde_json::from_str::<Value>(l).is_ok());
    assert_eq!((good.len(), bad.len()), (320, 1), "只有预置的半行是坏的");
    let ids: std::collections::HashSet<String> = good
        .iter()
        .map(|l| serde_json::from_str::<Value>(l).unwrap()["id"].to_string())
        .collect();
    assert_eq!(ids.len(), 320, "id 不重复");
    assert!(new.len() <= 30_000);
}
