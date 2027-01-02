//! 仪表盘 5 条路由：真实 OverGraph（temp_dir），鉴权/转义/分页/日志上限/归档排除。

use std::sync::{Arc, Mutex, MutexGuard};

use serde_json::Value;
use shm_http::dashboard::{DashboardConfig, serve_with};
use shm_http::{AppContext, FixedClock, HttpRequest, OverGraphStoreBackend, test_context};
use shm_store::{NodeLabel, PropValue};
use shm_store_overgraph::OverGraphStore;

static DB: Mutex<()> = Mutex::new(());

struct Fx {
    ctx: AppContext,
    store: Arc<OverGraphStore>,
    dir: std::path::PathBuf,
    _g: MutexGuard<'static, ()>,
}

fn fx(name: &str) -> Fx {
    let g = DB.lock().unwrap_or_else(|p| p.into_inner());
    let dir = std::env::temp_dir().join(format!("shm_dash_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("logs")).unwrap();
    let store = Arc::new(OverGraphStore::open_dense(dir.join("db")).expect("open"));
    let mut ctx = test_context(Arc::new(FixedClock::new(100)));
    ctx.store = Box::new(OverGraphStoreBackend::new(Arc::clone(&store)));
    Fx {
        ctx,
        store,
        dir,
        _g: g,
    }
}

fn put(f: &Fx, id: &str, content: &str, created: f64, archived: bool) {
    let mut props = vec![
        ("id", PropValue::Str(id.into())),
        ("content", PropValue::Str(content.into())),
        ("created_at", PropValue::Float(created)),
    ];
    if archived {
        props.push(("archived", PropValue::Str("true".into())));
    }
    f.store
        .upsert_node(
            NodeLabel::EpisodeNode,
            id,
            &props.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
            None,
        )
        .expect("upsert");
}

fn cfg(f: &Fx, key: Option<&str>) -> DashboardConfig {
    DashboardConfig {
        api_key: key.map(String::from),
        log_dir: f.dir.join("logs"),
    }
}

fn get(f: &Fx, c: &DashboardConfig, path: &str, q: &[(&str, &str)]) -> (u16, Value, String) {
    let mut req = HttpRequest::new("GET", path);
    for (k, v) in q {
        req.query.insert(k.to_string(), v.to_string());
    }
    let r = serve_with(&req, &f.ctx, c);
    (
        r.status,
        serde_json::from_str(&r.body).unwrap_or(Value::Null),
        r.body,
    )
}

#[test]
fn memories_newest_first_true_total_archived_excluded() {
    let f = fx("mem");
    for i in 0..5 {
        put(&f, &format!("m{i}"), &format!("c{i}"), i as f64, false);
    }
    put(&f, "gone", "archived", 99.0, true);
    let c = cfg(&f, None);
    let (s, v, _) = get(
        &f,
        &c,
        "/dashboard/api/memories",
        &[("limit", "2"), ("offset", "1")],
    );
    assert_eq!(s, 200);
    assert_eq!(v["total"], 5);
    let ids: Vec<&str> = v["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["m3", "m2"]);
    let (_, ov, _) = get(&f, &c, "/dashboard/api/overview", &[]);
    assert_eq!(ov["memory_count"], 5);
    assert!(ov["faiss_size"].is_null() && ov["encoder_loaded"].is_null());
}

#[test]
fn limit_and_offset_are_validated() {
    let f = fx("lim");
    let c = cfg(&f, None);
    for (k, v) in [
        ("limit", "0"),
        ("limit", "501"),
        ("limit", "x"),
        ("offset", "-1"),
    ] {
        assert_eq!(
            get(&f, &c, "/dashboard/api/memories", &[(k, v)]).0,
            422,
            "{k}={v}"
        );
    }
    assert_eq!(
        get(&f, &c, "/dashboard/api/memories", &[("limit", "500")]).0,
        200
    );
}

#[test]
fn api_key_via_header_or_query_else_401() {
    let f = fx("auth");
    let c = cfg(&f, Some("k"));
    assert_eq!(get(&f, &c, "/dashboard", &[]).0, 401);
    assert_eq!(
        get(&f, &c, "/dashboard/api/logs", &[("api_key", "bad")]).0,
        401
    );
    assert_eq!(
        get(&f, &c, "/dashboard/api/logs", &[("api_key", "k")]).0,
        200
    );
    let req = HttpRequest::new("GET", "/dashboard/api/dreams").header("X-API-Key", "k");
    assert_eq!(serve_with(&req, &f.ctx, &c).status, 200);
}

#[test]
fn page_is_offline_and_passes_key_to_fetches() {
    let f = fx("page");
    let r = serve_with(
        &HttpRequest::new("GET", "/dashboard"),
        &f.ctx,
        &cfg(&f, None),
    );
    assert_eq!(r.status, 200);
    assert!(!r.body.contains("cdn.jsdelivr") && !r.body.contains("Chart("));
    assert!(!r.body.contains("__SHM_VERSION__") && r.body.contains(shm_http::VERSION));
    assert!(r.body.contains("api_key"));
}

#[test]
fn memory_text_is_json_not_html_so_page_escapes_it() {
    let f = fx("xss");
    put(&f, "x", "<img src=x onerror=alert(1)>", 1.0, false);
    let (_, v, _) = get(&f, &cfg(&f, None), "/dashboard/api/memories", &[]);
    assert_eq!(v["items"][0]["content"], "<img src=x onerror=alert(1)>");
    let page = include_str!("../src/dashboard.html");
    assert!(page.contains("esc(item.content)") && page.contains("esc(log.message)"));
}

#[test]
fn logs_are_tailed_and_capped() {
    let f = fx("log");
    let body: String = (0..3000).map(|i| format!("line{i}\n")).collect();
    std::fs::write(f.dir.join("logs/a.log"), body).unwrap();
    let c = cfg(&f, None);
    let (_, v, _) = get(&f, &c, "/dashboard/api/logs", &[("lines", "99999")]);
    let logs = v["logs"].as_array().unwrap();
    assert_eq!(logs.len(), 1000);
    assert_eq!(logs[999]["message"], "line2999");
    let (_, v, _) = get(&f, &c, "/dashboard/api/logs", &[("lines", "2")]);
    assert_eq!(v["logs"][0]["message"], "line2998");
}

#[test]
fn missing_log_dir_is_empty_and_unsupported_store_is_503() {
    let f = fx("miss");
    let c = DashboardConfig {
        api_key: None,
        log_dir: f.dir.join("nope"),
    };
    let (s, v, _) = get(&f, &c, "/dashboard/api/logs", &[]);
    assert_eq!((s, v["total"].as_u64()), (200, Some(0)));
    let plain = shm_http::test_context(Arc::new(FixedClock::new(1)));
    let r = serve_with(
        &HttpRequest::new("GET", "/dashboard/api/overview"),
        &plain,
        &c,
    );
    assert_eq!(r.status, 503);
}
