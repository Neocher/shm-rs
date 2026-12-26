//! CLI dispatch/render 测试（hermetic：请求形状 + --json 渲染 + 人读样例 + SHM_BASE_URL 注入）。

use serde_json::{Value, json};
use shm_cli::{CliConfig, Command, Method, build_request, parse, render};

fn s(args: &[&str]) -> Vec<String> {
    args.iter().map(|x| x.to_string()).collect()
}

fn body_keys(body: &Option<Value>) -> Vec<&str> {
    match body {
        Some(Value::Object(map)) => {
            let mut keys: Vec<&str> = map.keys().map(|k| k.as_str()).collect();
            keys.sort_unstable();
            keys
        }
        _ => vec![],
    }
}

#[test]
fn write_request_shape() {
    let cmd = parse(&s(&["write", "今天学MCP"])).unwrap();
    let req = build_request(&cmd, &CliConfig::default());
    assert_eq!(req.method, Method::Post);
    assert_eq!(req.path, "http://127.0.0.1:8000/memories/sensory");
    let b = req.body.unwrap();
    assert_eq!(
        body_keys(&Some(b.clone())),
        vec!["content", "namespace", "source"]
    );
    assert_eq!(b["content"], "今天学MCP");
    assert_eq!(b["source"], "api");
    assert_eq!(b["namespace"], Value::Null);
}

#[test]
fn episode_request_shape() {
    let cmd = parse(&s(&["episode", "meeting", "--source", "meet", "--force"])).unwrap();
    match &cmd {
        Command::Episode {
            force_promote,
            source,
            ..
        } => {
            assert!(*force_promote);
            assert_eq!(source, "meet");
        }
        _ => panic!("应为 Episode"),
    }
    let req = build_request(&cmd, &CliConfig::default());
    assert_eq!(req.path, "http://127.0.0.1:8000/memories/episodes");
    let b = req.body.unwrap();
    assert_eq!(
        body_keys(&Some(b.clone())),
        vec!["content", "force_promote", "namespace", "source"]
    );
    assert_eq!(b["source"], "meet");
    assert_eq!(b["force_promote"], true);
    assert_eq!(b["namespace"], Value::Null);
}

#[test]
fn retrieve_request_shape() {
    let cmd = parse(&s(&["retrieve", "q"])).unwrap();
    let req = build_request(&cmd, &CliConfig::default());
    assert_eq!(req.path, "http://127.0.0.1:8000/memories/retrieve");
    let b = req.body.unwrap();
    assert_eq!(b["query"], "q");
    assert_eq!(b["top_k"], 20);
    assert_eq!(b["include_shared"], true);
    assert_eq!(b["strategy"], "auto");
    assert_eq!(b["namespace"], Value::Null);
}

#[test]
fn search_maps_top_k_to_limit() {
    // drift-09：CLI 正确把 --top-k 映射为 limit。
    let cmd = parse(&s(&["search", "q", "--top-k", "7"])).unwrap();
    let req = build_request(&cmd, &CliConfig::default());
    assert_eq!(req.path, "http://127.0.0.1:8000/search/vector");
    let b = req.body.unwrap();
    assert_eq!(b["query"], "q");
    assert_eq!(b["limit"], 7);
    assert!(b.get("top_k").is_none(), "search 不应发 top_k（发 limit）");
}

#[test]
fn health_and_dream_shape() {
    let health = build_request(&Command::Health, &CliConfig::default());
    assert_eq!(health.method, Method::Get);
    assert_eq!(health.path, "http://127.0.0.1:8000/health");
    assert!(health.body.is_none());

    let dream = build_request(&Command::Dream, &CliConfig::default());
    assert_eq!(dream.method, Method::Post);
    assert_eq!(dream.path, "http://127.0.0.1:8000/memories/dream/trigger");
    assert_eq!(dream.body, Some(json!({})));
}

#[test]
fn communities_and_hyperedges_shape() {
    let com = parse(&s(&["communities", "--limit", "30"])).unwrap();
    let r = build_request(&com, &CliConfig::default());
    assert_eq!(r.method, Method::Get);
    assert_eq!(r.path, "http://127.0.0.1:8000/communities?limit=30");
    assert!(r.body.is_none());

    let he = parse(&s(&["hyperedges"])).unwrap();
    let r = build_request(&he, &CliConfig::default());
    assert_eq!(r.path, "http://127.0.0.1:8000/hyperedges?limit=50");

    let he_node = parse(&s(&["hyperedges", "--node-id", "n1"])).unwrap();
    let r = build_request(&he_node, &CliConfig::default());
    assert_eq!(r.path, "http://127.0.0.1:8000/nodes/n1/hyperedges");
}

#[test]
fn cypher_request_shape() {
    let cmd = parse(&s(&["cypher", "MATCH (n) RETURN n"])).unwrap();
    let req = build_request(&cmd, &CliConfig::default());
    assert_eq!(req.method, Method::Post);
    assert_eq!(req.path, "http://127.0.0.1:8000/query");
    let b = req.body.unwrap();
    assert_eq!(b["query"], "MATCH (n) RETURN n");
    assert_eq!(b["params"], json!({}));

    // --params JSON 解析。
    let cmd2 = parse(&s(&[
        "cypher",
        "MATCH (n) RETURN n",
        "--params",
        r#"{"limit":5}"#,
    ]))
    .unwrap();
    let req2 = build_request(&cmd2, &CliConfig::default());
    assert_eq!(req2.body.unwrap()["params"], json!({"limit": 5}));
}

#[test]
fn json_render_preserves_non_ascii() {
    // --json：ensure_ascii=false + indent=2（中文原样，不转 \uXXXX）。
    let cmd = Command::Write {
        content: "hi".into(),
        source: "api".into(),
        namespace: None,
    };
    let resp = json!({"record_id": "rec-1", "buffer_usage": "你好世界"});
    let out = render(&cmd, &resp, true);
    assert!(out.contains("你好世界"), "非 ASCII 应原样输出");
    assert!(!out.contains("\\u"), "不得转义为 \\uXXXX");
    assert!(out.contains('\n'), "indent=2 应换行");
}

#[test]
fn human_render_samples() {
    // write 人读。
    let cmd = Command::Write {
        content: "hi".into(),
        source: "api".into(),
        namespace: None,
    };
    let out = render(&cmd, &json!({"record_id": "r1", "buffer_usage": 3}), false);
    assert_eq!(out, "  record_id: r1\n  buffer_usage: 3");

    // retrieve 人读（含 _format_results 格式）。
    let cmd = Command::Retrieve {
        query: "q".into(),
        top_k: 2,
        namespace: None,
        strategy: "auto".into(),
    };
    let resp = json!({
        "strategy_used": "hybrid", "degraded": false, "latency_ms": 12.0, "total_found": 1,
        "results": [{"content": "line1\nline2", "score": 0.5}]
    });
    let out = render(&cmd, &resp, false);
    assert!(out.starts_with("Query: 'q'\n"), "got: {out}");
    assert!(
        out.contains("[0.500] line1 line2"),
        "结果行格式化 .3f + 换行折叠，got: {out}"
    );

    // dream 人读。
    let cmd = Command::Dream;
    let out = render(&cmd, &json!({"accepted": true, "message": "ok"}), false);
    assert_eq!(out, "Dream triggered: accepted=true, message=ok");
}

#[test]
fn shm_base_url_injectable() {
    // 可注入 lookup，不读全局 env。
    let cfg = CliConfig::from_env_lookup(|k| match k {
        "SHM_BASE_URL" => Some("http://alt:9000/".to_string()),
        _ => None,
    });
    assert_eq!(cfg.base_url, "http://alt:9000/");
    let req = build_request(&Command::Health, &cfg);
    // rstrip("/") 后拼接。
    assert_eq!(req.path, "http://alt:9000/health");
}

#[test]
fn unknown_subcommand_errs() {
    let e = parse(&s(&["nope"])).unwrap_err();
    assert!(e.to_string().contains("nope"));
}
