//! TASK-20261228-15 — R4 `/memories/promote` + `/memories/visual` + `/memories/multimodal`
//! 断言：design §8 #1–#21 + 裁定 1–8。
//!
//! hermetic：`OverGraphStore` 与 media dir 各落 tmp 目录（硬拒绝生产 `data/shm_overgraph_db`）；
//! 不联网、不起 socket（直接 `handle()` + 注入 `FixedClock`）。
//! overgraph 全局参与者池 + 异步 drop → DB 打开测试用全局 Mutex 串行化。

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use serde_json::Value;
use shm_http::{
    AppContext, Clock, FixedClock, HttpConfig, HttpRequest, InMemoryRetrievalBackend,
    InMemoryStoreBackend, OverGraphWriterBackend, RateLimitConfig, RateLimiter, TokenInfo,
    WriterBackend, WriterOptions, handle,
};
use shm_store::{NodeLabel, PropValue, Props, Query, QueryResult, Store};
use shm_store_overgraph::OverGraphStore;

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);
static DB_SERIAL: Mutex<()> = Mutex::new(());

/// 串行化 DB open/close（见模块 doc）。
fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

/// 唯一 tmp 目录（不预创建）；硬拒绝生产 `data/shm_overgraph_db` 路径。
fn fresh_dir(name: &str) -> PathBuf {
    let n = DIR_SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("shm_r4_15_{}_{}_{}", std::process::id(), name, n));
    let comps: Vec<String> = dir
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => s.to_str().map(str::to_string),
            _ => None,
        })
        .collect();
    assert!(
        !comps
            .windows(2)
            .any(|w| w[0] == "data" && w[1] == "shm_overgraph_db"),
        "测试目录必须落在 tmp，不得指向生产 data/"
    );
    dir
}

fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

fn admin_cfg() -> HttpConfig {
    let mut cfg = HttpConfig::default();
    cfg.auth.tokens.insert(
        "secret".to_string(),
        TokenInfo {
            scope: "admin".to_string(),
        },
    );
    cfg
}

fn make_ctx(writer: Box<dyn WriterBackend>) -> AppContext {
    let clock: Rc<dyn Clock> = Rc::new(FixedClock::new(0));
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer,
        rate_limiter: RateLimiter::new(
            RateLimitConfig {
                window: 60,
                max: 100,
                retry_after: 60,
            },
            clock,
        ),
        working_memory: shm_http::WorkingMemory::new(),
        dream: shm_http::DreamShared::default(),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
    }
}

fn post(path: &str, body: &str) -> HttpRequest {
    HttpRequest::new("POST", path)
        .json(body)
        .header("Authorization", "Bearer secret")
}

/// 打开 tmp store + 真实 writer；`with_media` 为真时注入 tmp media dir。
/// 返回 `(writer, store 句柄, store 目录, media 目录)`。
fn open_backend(
    name: &str,
    with_media: bool,
) -> (
    OverGraphWriterBackend,
    Rc<RefCell<OverGraphStore>>,
    PathBuf,
    Option<PathBuf>,
) {
    let dir = fresh_dir(name);
    let store = OverGraphStore::open(&dir).expect("open tmp OverGraphStore");
    let media_dir = with_media.then(|| fresh_dir(&format!("{name}_media")));
    let writer = OverGraphWriterBackend::with_options(
        store,
        WriterOptions {
            media_dir: media_dir.clone(),
            ..WriterOptions::default()
        },
    );
    let store_handle = writer.store();
    (writer, store_handle, dir, media_dir)
}

fn get_node(store: &Rc<RefCell<OverGraphStore>>, id: &str) -> Option<Props> {
    let mut s = store.borrow_mut();
    match s
        .execute(&Query::GetNode {
            label: NodeLabel::EpisodeNode,
            key: id.to_string(),
        })
        .expect("GetNode")
    {
        QueryResult::Nodes(rows) => rows.into_iter().next().map(|(_, props)| props),
        QueryResult::Empty => None,
        other => panic!("unexpected GetNode result: {other:?}"),
    }
}

fn count_nodes(store: &Rc<RefCell<OverGraphStore>>, label: NodeLabel) -> usize {
    let mut s = store.borrow_mut();
    match s
        .execute(&Query::CountNodes { label: Some(label) })
        .expect("CountNodes")
    {
        QueryResult::Count(n) => n,
        other => panic!("unexpected CountNodes result: {other:?}"),
    }
}

fn prop_str<'a>(props: &'a Props, key: &str) -> Option<&'a str> {
    match props.get(key) {
        Some(PropValue::Str(s)) => Some(s.as_str()),
        _ => None,
    }
}

fn prop_f64(props: &Props, key: &str) -> Option<f64> {
    match props.get(key) {
        Some(PropValue::Float(f)) => Some(*f),
        _ => None,
    }
}

fn body_keys(v: &Value) -> BTreeSet<String> {
    v.as_object()
        .expect("response body should be JSON object")
        .keys()
        .cloned()
        .collect()
}

/// 字符串数组字段 → `Vec<String>`。
fn string_array(v: &Value, key: &str) -> Vec<String> {
    v[key]
        .as_array()
        .unwrap_or_else(|| panic!("{key} should be array: {v}"))
        .iter()
        .map(|x| x.as_str().expect("array item str").to_string())
        .collect()
}

/// 标准 base64（RFC 4648）编码（测试侧造合法 base64 输入）。
fn b64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(ALPHABET[((n >> 18) & 63) as usize] as char);
        out.push(ALPHABET[((n >> 12) & 63) as usize] as char);
        match chunk.len() {
            3 => {
                out.push(ALPHABET[((n >> 6) & 63) as usize] as char);
                out.push(ALPHABET[(n & 63) as usize] as char);
            }
            2 => {
                out.push(ALPHABET[((n >> 6) & 63) as usize] as char);
                out.push('=');
            }
            _ => {
                out.push('=');
                out.push('=');
            }
        }
    }
    out
}

/// 经 `POST /memories/episodes` 落一条 layer1 记录并返回其 `episode_id`。
fn seed_episode(ctx: &AppContext, cfg: &HttpConfig, content: &str) -> String {
    let body = format!(r#"{{"content":"{content}","source":"user"}}"#);
    let resp = handle(post("/memories/episodes", &body), cfg, ctx);
    assert_eq!(resp.status, 200, "seed failed: {}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).expect("seed JSON");
    v["episode_id"]
        .as_str()
        .expect("seed episode_id")
        .to_string()
}

// ═══════════════════════════════════════════════════════════════════════════
// promote（#1–#9）
// ═══════════════════════════════════════════════════════════════════════════

// ── #1：缺 episode_id → 422 {"detail":"episode_id field required"} ───────────
#[test]
fn promote_missing_episode_id_422() {
    let _g = db_guard();
    let (writer, store, dir, _m) = open_backend("promote_422", false);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    for body in ["{}", r#"{"force":true}"#, r#"{"episode_id":123}"#] {
        let resp = handle(post("/memories/promote", body), &cfg, &ctx);
        assert_eq!(resp.status, 422, "body={body} resp={}", resp.body);
        let v: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(body_keys(&v), BTreeSet::from(["detail".to_string()]));
        assert_eq!(v["detail"], "episode_id field required");
    }
    assert_eq!(count_nodes(&store, NodeLabel::EpisodeNode), 0);

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #2：Layer1 记录不存在 → 404 {"detail":"Episode X not found"} ─────────────
#[test]
fn promote_unknown_episode_404() {
    let _g = db_guard();
    let (writer, store, dir, _m) = open_backend("promote_404", false);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let resp = handle(
        post("/memories/promote", r#"{"episode_id":"does-not-exist"}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 404, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(body_keys(&v), BTreeSet::from(["detail".to_string()]));
    assert_eq!(v["detail"], "Episode does-not-exist not found");
    assert_eq!(count_nodes(&store, NodeLabel::EpisodeNode), 0);

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #3–#7、#9：promote 新建 Layer2（新 id / content 复制 / source / source_type /
//    tau_initial=1.0 / status=ok+error=null） ─────────────────────────────────
#[test]
fn promote_creates_new_layer2_episode() {
    let _g = db_guard();
    let (writer, store, dir, _m) = open_backend("promote_new", false);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let layer1_id = seed_episode(&ctx, &cfg, "layer1 content");
    let resp = handle(
        post(
            "/memories/promote",
            &format!(r#"{{"episode_id":"{layer1_id}"}}"#),
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();

    // #9：响应恰好 3 字段，status=ok 且 error=null。
    assert_eq!(
        body_keys(&v),
        BTreeSet::from([
            "episode_id".to_string(),
            "status".to_string(),
            "error".to_string(),
        ])
    );
    assert_eq!(v["status"], "ok");
    assert_eq!(v["error"], Value::Null);

    // #3：episode_id 是新 id ≠ 输入 id（新建 Layer2，非改现节点）。
    let new_id = v["episode_id"].as_str().unwrap().to_string();
    assert!(!new_id.is_empty());
    assert_ne!(new_id, layer1_id, "promote must create a new episode id");

    // #4：读回新节点 content == 原记录 content。
    let props = get_node(&store, &new_id).expect("promoted node must be persisted");
    assert_eq!(prop_str(&props, "content"), Some("layer1 content"));
    // #5：source == "promoted"。
    assert_eq!(prop_str(&props, "source"), Some("promoted"));
    // #6：source_type == "inferred"。
    assert_eq!(prop_str(&props, "source_type"), Some("inferred"));
    // #7：tau_initial == 1.0。
    assert_eq!(prop_f64(&props, "tau_initial"), Some(1.0));

    // 原 Layer1 节点仍在（promote 是新建，不删原记录）。
    assert!(get_node(&store, &layer1_id).is_some());
    assert_eq!(count_nodes(&store, NodeLabel::EpisodeNode), 2);

    // D5：`force` 接受并忽略 → 仍 200。
    let resp2 = handle(
        post(
            "/memories/promote",
            &format!(r#"{{"episode_id":"{layer1_id}","force":true}}"#),
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp2.status, 200, "{}", resp2.body);

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #8：两次 promote 不同记录 → 两个 episode_id 互异 ─────────────────────────
#[test]
fn promote_two_records_get_distinct_ids() {
    let _g = db_guard();
    let (writer, store, dir, _m) = open_backend("promote_distinct", false);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let a = seed_episode(&ctx, &cfg, "rec-a");
    let b = seed_episode(&ctx, &cfg, "rec-b");

    let mut ids = BTreeSet::new();
    for src in [&a, &b] {
        let resp = handle(
            post("/memories/promote", &format!(r#"{{"episode_id":"{src}"}}"#)),
            &cfg,
            &ctx,
        );
        assert_eq!(resp.status, 200, "{}", resp.body);
        let v: Value = serde_json::from_str(&resp.body).unwrap();
        let id = v["episode_id"].as_str().unwrap().to_string();
        assert!(ids.insert(id.clone()), "duplicate promoted id: {id}");
        assert_eq!(
            prop_str(&get_node(&store, &id).expect("promoted node"), "content"),
            Some(if src == &a { "rec-a" } else { "rec-b" })
        );
    }
    assert_eq!(ids.len(), 2);

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── 硬要求 7：promote store 关闭 → 真触发 503 {"detail":...} ─────────────────
#[test]
fn promote_store_closed_503() {
    let _g = db_guard();
    let (writer, store, dir, _m) = open_backend("promote_503", false);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let layer1_id = seed_episode(&ctx, &cfg, "before close");
    store.borrow_mut().close().expect("close tmp store");

    let resp = handle(
        post(
            "/memories/promote",
            &format!(r#"{{"episode_id":"{layer1_id}"}}"#),
        ),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 503, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(body_keys(&v), BTreeSet::from(["detail".to_string()]));
    assert!(
        v["detail"].as_str().unwrap().contains("closed"),
        "detail: {}",
        v["detail"]
    );

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// multimodal（#10–#17b）
// ═══════════════════════════════════════════════════════════════════════════

fn multimodal_keys() -> BTreeSet<String> {
    BTreeSet::from([
        "episode_id".to_string(),
        "visual_node_id".to_string(),
        "text".to_string(),
        "media_paths".to_string(),
        "unembedded_paths".to_string(),
        "transcription".to_string(),
        "created_at".to_string(),
        "error".to_string(),
    ])
}

// ── #10：纯文本 {text:"hi"} → 200、读回 content=="hi"、media_paths==[] ───────
#[test]
fn multimodal_text_only_persists_episode() {
    let _g = db_guard();
    let (writer, store, dir, _m) = open_backend("mm_text", false);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let resp = handle(post("/memories/multimodal", r#"{"text":"hi"}"#), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(body_keys(&v), multimodal_keys());
    assert_eq!(v["text"], "hi");
    assert!(string_array(&v, "media_paths").is_empty());
    assert!(string_array(&v, "unembedded_paths").is_empty());
    assert_eq!(v["error"], Value::Null);
    assert_eq!(v["created_at"].as_f64().unwrap(), 0.0);

    let id = v["episode_id"].as_str().unwrap().to_string();
    assert!(!id.is_empty());
    let props = get_node(&store, &id).expect("multimodal episode persisted");
    assert_eq!(prop_str(&props, "content"), Some("hi"));
    assert_eq!(prop_str(&props, "source"), Some("user"));
    assert_eq!(prop_str(&props, "source_type"), Some("direct"));
    assert_eq!(prop_f64(&props, "tau_initial"), Some(1.0));
    assert_eq!(count_nodes(&store, NodeLabel::EpisodeNode), 1);

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #11/#12/#13：带 1 图像 → 落盘 1 文件（字节一致）、unembedded 含该路径、
//    transcription==null、visual_node_id==null ──────────────────────────────
#[test]
fn multimodal_image_saved_and_unembedded() {
    let _g = db_guard();
    let (writer, store, dir, media_dir) = open_backend("mm_image", true);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let img = b"PNGDATA-1234567890";
    let body = format!(r#"{{"text":"with image","images":["{}"]}}"#, b64(img));
    let resp = handle(post("/memories/multimodal", &body), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();

    let paths = string_array(&v, "media_paths");
    assert_eq!(paths.len(), 1, "media_paths: {paths:?}");
    let unembedded = string_array(&v, "unembedded_paths");
    assert_eq!(unembedded, paths, "CLIP 不可用 → 已落盘媒体全记 unembedded");
    // 文件真的落盘且字节 == 输入字节。
    let on_disk = std::fs::read(&paths[0]).expect("media file must exist");
    assert_eq!(on_disk, img);
    let media_root = media_dir.expect("media dir");
    assert!(
        Path::new(&paths[0]).starts_with(&media_root),
        "path {} must be under media dir {}",
        paths[0],
        media_root.display()
    );

    // #12：transcription == null。
    assert_eq!(v["transcription"], Value::Null);
    // #13：visual_node_id == null（无假 CLIP 建 VisualNode）。
    assert_eq!(v["visual_node_id"], Value::Null);
    assert_eq!(count_nodes(&store, NodeLabel::VisualNode), 0);

    // 文本已落库：content == "with image"。
    let id = v["episode_id"].as_str().unwrap().to_string();
    let props = get_node(&store, &id).expect("episode persisted");
    assert_eq!(prop_str(&props, "content"), Some("with image"));

    drop(ctx);
    drop(store);
    cleanup(&dir);
    cleanup(&media_root);
}

// ── #11b：同一次/多次调用写媒体 → 文件名互异且内容各自正确（不互相覆盖） ─────
#[test]
fn multimodal_media_files_do_not_overwrite() {
    let _g = db_guard();
    let (writer, store, dir, media_dir) = open_backend("mm_unique", true);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let a = b"FIRST-MEDIA-A";
    let b = b"SECOND-MEDIA-BB";
    let c = b"THIRD-MEDIA-CCC";

    // 同一次调用：2 张图像。
    let body = format!(
        r#"{{"text":"two images","images":["{}","{}"]}}"#,
        b64(a),
        b64(b)
    );
    let resp = handle(post("/memories/multimodal", &body), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    let paths1 = string_array(&v, "media_paths");
    assert_eq!(paths1.len(), 2);
    assert_ne!(paths1[0], paths1[1], "same-call media paths must differ");
    let id1 = v["episode_id"].as_str().unwrap().to_string();

    // 第二次调用：1 张图像（不同 kind/内容）。
    let body2 = format!(r#"{{"text":"one more","images":["{}"]}}"#, b64(c));
    let resp2 = handle(post("/memories/multimodal", &body2), &cfg, &ctx);
    assert_eq!(resp2.status, 200, "{}", resp2.body);
    let v2: Value = serde_json::from_str(&resp2.body).unwrap();
    let paths2 = string_array(&v2, "media_paths");
    assert_eq!(paths2.len(), 1);
    assert_ne!(paths2[0], paths1[0], "cross-call media paths must differ");
    assert_ne!(paths2[0], paths1[1], "cross-call media paths must differ");
    // 同毫秒多次调用：episode_id 互不相同（seq 单调、确定性唯一）。
    let id2 = v2["episode_id"].as_str().unwrap().to_string();
    assert!(!id1.is_empty() && !id2.is_empty());
    assert_ne!(id1, id2, "same-ms multimodal episode_ids must not collide");

    // 内容各自正确（互不覆盖）。
    assert_eq!(std::fs::read(&paths1[0]).unwrap(), a);
    assert_eq!(std::fs::read(&paths1[1]).unwrap(), b);
    assert_eq!(std::fs::read(&paths2[0]).unwrap(), c);

    drop(ctx);
    drop(store);
    cleanup(&dir);
    cleanup(&media_dir.expect("media dir"));
}

// ── #14：坏 base64 图像 → skip（media_paths 不含）、响应 200 ─────────────────
#[test]
fn multimodal_bad_base64_skipped() {
    let _g = db_guard();
    let (writer, store, dir, media_dir) = open_backend("mm_badb64", true);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let body = r#"{"text":"bad media","images":["not-base64"]}"#;
    let resp = handle(post("/memories/multimodal", body), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert!(
        string_array(&v, "media_paths").is_empty(),
        "bad base64 must be skipped"
    );
    assert!(string_array(&v, "unembedded_paths").is_empty());
    // 文本仍写库。
    let id = v["episode_id"].as_str().unwrap().to_string();
    assert_eq!(
        prop_str(&get_node(&store, &id).expect("episode"), "content"),
        Some("bad media")
    );

    drop(ctx);
    drop(store);
    cleanup(&dir);
    cleanup(&media_dir.expect("media dir"));
}

// ── #15（裁定 6）：source 默认 user、declared 默认 direct；agent+direct→inferred，
//    user+direct→direct ───────────────────────────────────────────────────────
#[test]
fn multimodal_resolves_source_type() {
    let _g = db_guard();
    let (writer, store, dir, _m) = open_backend("mm_sourcetype", false);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    for (body, exp_source, exp_type) in [
        // agent + 缺省 direct → inferred
        (
            r#"{"text":"agent text","source":"agent"}"#,
            "agent",
            "inferred",
        ),
        // user + 缺省 direct → direct
        (r#"{"text":"user text","source":"user"}"#, "user", "direct"),
        // 缺省 source == "user" + 缺省 direct → direct
        (r#"{"text":"defaults"}"#, "user", "direct"),
    ] {
        let resp = handle(post("/memories/multimodal", body), &cfg, &ctx);
        assert_eq!(resp.status, 200, "body={body} resp={}", resp.body);
        let v: Value = serde_json::from_str(&resp.body).unwrap();
        let id = v["episode_id"].as_str().unwrap().to_string();
        let props = get_node(&store, &id).expect("episode persisted");
        assert_eq!(prop_str(&props, "source"), Some(exp_source), "body={body}");
        assert_eq!(
            prop_str(&props, "source_type"),
            Some(exp_type),
            "body={body}"
        );
    }

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #16：text 超 200 → 响应 text 截断 200、落库 content 不截断 ────────────────
#[test]
fn multimodal_truncates_response_text_not_stored_content() {
    let _g = db_guard();
    let (writer, store, dir, _m) = open_backend("mm_trunc", false);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let long = "y".repeat(2500);
    let body = format!(r#"{{"text":"{long}"}}"#);
    let resp = handle(post("/memories/multimodal", &body), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(
        v["text"].as_str().unwrap().chars().count(),
        200,
        "response text must be truncated to 200"
    );
    let id = v["episode_id"].as_str().unwrap().to_string();
    let props = get_node(&store, &id).expect("episode persisted");
    assert_eq!(
        prop_str(&props, "content").unwrap().chars().count(),
        2500,
        "stored content must NOT be truncated"
    );

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #17：空 text + 空媒体 → 200、不新增节点、但响应 episode_id 仍有值 ─────────
#[test]
fn multimodal_empty_request_no_node_but_episode_id() {
    let _g = db_guard();
    let (writer, store, dir, _m) = open_backend("mm_empty", false);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let before = count_nodes(&store, NodeLabel::EpisodeNode);
    for body in [
        "{}",
        r#"{"text":""}"#,
        r#"{"images":[],"audio":[],"video":[]}"#,
    ] {
        let resp = handle(post("/memories/multimodal", body), &cfg, &ctx);
        assert_eq!(resp.status, 200, "body={body} resp={}", resp.body);
        let v: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(body_keys(&v), multimodal_keys());
        let id = v["episode_id"]
            .as_str()
            .expect("episode_id must be a string");
        assert!(
            !id.is_empty(),
            "episode_id must be non-empty even when empty"
        );
        assert_eq!(v["text"], Value::Null);
        assert_eq!(v["error"], Value::Null);
    }
    assert_eq!(
        count_nodes(&store, NodeLabel::EpisodeNode),
        before,
        "empty multimodal request must not persist any EpisodeNode"
    );

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #17b（裁定 1）：非空媒体 && media_dir == None → 503 fail-closed ──────────
#[test]
fn multimodal_media_without_media_dir_503() {
    let _g = db_guard();
    let (writer, store, dir, media_dir) = open_backend("mm_503", false);
    assert!(media_dir.is_none());
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let img = b64(b"image-bytes");
    for body in [
        format!(r#"{{"text":"x","images":["{img}"]}}"#),
        format!(r#"{{"text":"x","audio":["{img}"]}}"#),
        format!(r#"{{"text":"x","video":["{img}"]}}"#),
    ] {
        let resp = handle(post("/memories/multimodal", &body), &cfg, &ctx);
        assert_eq!(resp.status, 503, "body={body} resp={}", resp.body);
        let v: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(body_keys(&v), BTreeSet::from(["detail".to_string()]));
        assert_eq!(v["detail"], "media store not configured");
    }
    assert_eq!(
        count_nodes(&store, NodeLabel::EpisodeNode),
        0,
        "fail-closed must not persist anything"
    );
    assert_eq!(count_nodes(&store, NodeLabel::VisualNode), 0);

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── 硬要求 7：multimodal store 关闭 → 真触发 503 {"detail":...} ──────────────
#[test]
fn multimodal_store_closed_503() {
    let _g = db_guard();
    let (writer, store, dir, _m) = open_backend("mm_closed", false);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    store.borrow_mut().close().expect("close tmp store");
    let resp = handle(
        post("/memories/multimodal", r#"{"text":"after close"}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 503, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(body_keys(&v), BTreeSet::from(["detail".to_string()]));
    assert!(
        v["detail"].as_str().unwrap().contains("closed"),
        "detail: {}",
        v["detail"]
    );

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ═══════════════════════════════════════════════════════════════════════════
// visual（#18–#21）
// ═══════════════════════════════════════════════════════════════════════════

// ── #18：缺 image_base64/caption → 400 原文 ─────────────────────────────────
#[test]
fn visual_missing_fields_400() {
    let _g = db_guard();
    let (writer, store, dir, _m) = open_backend("visual_400", true);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    for body in [
        "{}",
        r#"{"image_base64":"QQ=="}"#,
        r#"{"caption":"a cat"}"#,
        r#"{"image_base64":"","caption":"a cat"}"#,
    ] {
        let resp = handle(post("/memories/visual", body), &cfg, &ctx);
        assert_eq!(resp.status, 400, "body={body} resp={}", resp.body);
        let v: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(body_keys(&v), BTreeSet::from(["detail".to_string()]));
        assert_eq!(v["detail"], "image_base64 and caption required");
    }

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #19：坏 base64 → 400 {"detail":"Invalid base64 image data"} ──────────────
#[test]
fn visual_bad_base64_400() {
    let _g = db_guard();
    let (writer, store, dir, _m) = open_backend("visual_badb64", true);
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    for bad in ["not-base64", "%%%%", "QQ=", "QQ==QQ=="] {
        let body = format!(r#"{{"image_base64":"{bad}","caption":"c"}}"#);
        let resp = handle(post("/memories/visual", &body), &cfg, &ctx);
        assert_eq!(resp.status, 400, "bad={bad} resp={}", resp.body);
        let v: Value = serde_json::from_str(&resp.body).unwrap();
        assert_eq!(body_keys(&v), BTreeSet::from(["detail".to_string()]));
        assert_eq!(v["detail"], "Invalid base64 image data");
    }

    drop(ctx);
    drop(store);
    cleanup(&dir);
}

// ── #20 + #21：合法 image+caption → 503 CLIP 不可用；且不写 VisualNode/文件 ──
#[test]
fn visual_valid_returns_503_clip_unavailable_and_writes_nothing() {
    let _g = db_guard();
    let (writer, store, dir, media_dir) = open_backend("visual_503", true);
    let media_root = media_dir.expect("media dir");
    let cfg = admin_cfg();
    let ctx = make_ctx(Box::new(writer));

    let body = format!(
        r#"{{"image_base64":"{}","caption":"a cat"}}"#,
        b64(b"IMAGE")
    );
    let resp = handle(post("/memories/visual", &body), &cfg, &ctx);
    assert_eq!(resp.status, 503, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(body_keys(&v), BTreeSet::from(["detail".to_string()]));
    assert_eq!(v["detail"], "CLIP embedder not available");

    // #21：fail-closed —— 无新增 VisualNode、无文件落盘。
    assert_eq!(count_nodes(&store, NodeLabel::VisualNode), 0);
    let wrote_files = std::fs::read_dir(&media_root)
        .map(|it| it.count() > 0)
        .unwrap_or(false);
    assert!(!wrote_files, "visual 503 must not write media files");

    drop(ctx);
    drop(store);
    cleanup(&dir);
    cleanup(&media_root);
}
