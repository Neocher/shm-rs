//! TASK-20261228-13 — `/health` + `/api/health` + `/api/version` + `/metrics` 端点断言
//! （design §6 #1–#8、#12；孔明拍板 P2=A、P3=False、P4、P5=7 family）。
//!
//! hermetic：不 bind 端口、不读 `$HOME`、不联网；直接 `handle()` + 注入 `FixedClock`。

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde_json::Value;
use shm_http::{
    AppContext, Clock, FixedClock, HttpConfig, HttpRequest, InMemoryRetrievalBackend,
    InMemoryStoreBackend, InMemoryWriterBackend, RateLimitConfig, RateLimiter, TokenInfo, VERSION,
    VERSION_NAME, handle,
};

fn default_clock() -> (Arc<FixedClock>, Arc<dyn Clock>) {
    let c = Arc::new(FixedClock::new(0));
    let d: Arc<dyn Clock> = c.clone();
    (c, d)
}

fn make_ctx(clock: Arc<dyn Clock>) -> AppContext {
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer: Box::new(InMemoryWriterBackend::default()),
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

// ── golden/health.json（真读 golden，不硬编码键集） ──────────────────────────

fn golden_health() -> Value {
    serde_json::from_str(include_str!("../../../golden/health.json")).expect("golden/health.json")
}

/// `record_if_present` 通配匹配：`community_metrics.*` 匹配 `community_metrics.<seg>`。
fn is_optional(patterns: &[&str], path: &str) -> bool {
    patterns.iter().any(|pat| match pat.strip_suffix(".*") {
        Some(prefix) => path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('.') && rest.len() > 1),
        None => *pat == path,
    })
}

/// golden 键集（去掉 optional 前缀后）→ 期望的**必现**键。
fn required_keys() -> Vec<String> {
    let g = golden_health();
    let optional: Vec<&str> = g["record_if_present"]
        .as_array()
        .map(|a| a.iter().filter_map(|x| x.as_str()).collect())
        .unwrap_or_default();
    g["keys"]
        .as_array()
        .expect("keys")
        .iter()
        .map(|k| k.as_str().unwrap().to_string())
        .filter(|p| !is_optional(&optional, p))
        .collect()
}

/// 把 golden 键集建成 trie（按 '.' 分段）：`trie` 每层含子键集合 + 是否 leaf。
fn golden_trie() -> BTreeMap<String, (BTreeSet<String>, bool)> {
    let mut trie: BTreeMap<String, (BTreeSet<String>, bool)> = BTreeMap::new();
    for path in required_keys() {
        let segs: Vec<&str> = path.split('.').collect();
        // 顶层容器
        let mut prefix = String::new();
        for (i, seg) in segs.iter().enumerate() {
            let parent = prefix.clone();
            if !prefix.is_empty() {
                prefix.push('.');
            }
            prefix.push_str(seg);
            let entry = trie
                .entry(parent)
                .or_insert_with(|| (BTreeSet::new(), false));
            entry.0.insert((*seg).to_string());
            if i == segs.len() - 1 {
                let leaf = trie
                    .entry(prefix.clone())
                    .or_insert_with(|| (BTreeSet::new(), false));
                leaf.1 = true;
            }
        }
    }
    trie
}

/// 递归比对：从 root 按 trie 逐层走实际 JSON，返回 (访问到的 leaf 路径集, 多余路径列表)。
///
/// 抓：漏发/多发键（顶层/`stats`/`stats.memory` 任一层级都查）、深/浅层键缺失。
fn walk_trie(
    value: &Value,
    prefix: &str,
    trie: &BTreeMap<String, (BTreeSet<String>, bool)>,
    leaves: &mut BTreeSet<String>,
    extras: &mut Vec<String>,
) {
    let Some((children, is_leaf)) = trie.get(prefix) else {
        return;
    };
    let Some(obj) = value.as_object() else {
        // trie 期望容器但不是对象 → 记为缺失叶子（由调用方按 required 判定）
        return;
    };
    // 逐层检查「多发的键」
    for key in obj.keys() {
        if !children.contains(key) {
            let path = if prefix.is_empty() {
                key.clone()
            } else {
                format!("{prefix}.{key}")
            };
            extras.push(path);
        }
    }
    for child in children {
        let path = if prefix.is_empty() {
            child.clone()
        } else {
            format!("{prefix}.{child}")
        };
        let Some(child_val) = obj.get(child) else {
            continue; // 缺失由 required 断言抓
        };
        let (grand_children, child_is_leaf) = trie.get(&path).cloned().unwrap_or_default();
        if child_is_leaf {
            leaves.insert(path);
            // opaque leaf（如 stats.circuit_breaker 是对象）不向下要求/不遍历
            let _ = grand_children;
        } else {
            // 容器：递归（其子键属于 children 集）
            walk_trie(child_val, &path, trie, leaves, extras);
        }
    }
    let _ = is_leaf;
}

// ── #1 / #2: /health 键集（P2=A：18 必现 + community 三键可缺/本实现缺） ──────

#[test]
fn health_keyset_matches_golden_recursively() {
    let (_c, clock) = default_clock();
    let cfg = HttpConfig::default();
    let ctx = make_ctx(clock);
    let resp = handle(HttpRequest::new("GET", "/health"), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: Value = serde_json::from_str(&resp.body).expect("health body is JSON");

    let trie = golden_trie();
    let mut leaves = BTreeSet::new();
    let mut extras = Vec::new();
    walk_trie(&v, "", &trie, &mut leaves, &mut extras);

    // R9-11（孔明裁定 A）：`stats.memory.rss_mb` / `stats.memory.vms_mb` 是两个「易变真值」字段——
    // golden/health.json 生成时把 `stats.memory` 折叠为 `memory_status`（易变），但 Python 真值
    // 确实返回 rss_mb/vms_mb（observability/health.py:205-206）。恰好这两条允许为额外键；
    // 其余任何层级的多发键仍失败。
    const VOLATILE_MEMORY_EXTRAS: [&str; 2] = ["stats.memory.rss_mb", "stats.memory.vms_mb"];
    let extras: Vec<String> = extras
        .into_iter()
        .filter(|p| !VOLATILE_MEMORY_EXTRAS.contains(&p.as_str()))
        .collect();

    // 不多：除上面两条易变真值外，任何层级都不允许多发键（含 stats.* / stats.memory.* 深层）
    assert!(
        extras.is_empty(),
        "unexpected extra health keys: {extras:?}"
    );
    // 不少：18 个必现键全部在
    let required: BTreeSet<String> = required_keys().into_iter().collect();
    assert_eq!(leaves, required, "health keyset drift");

    // 顶层恰好 6 个键（对齐 golden 的顶层分布）
    let top: BTreeSet<&str> = v.as_object().unwrap().keys().map(String::as_str).collect();
    let expected_top: BTreeSet<&str> = [
        "status",
        "graph_connected",
        "faiss_loaded",
        "dream_scheduler_running",
        "timestamp",
        "stats",
    ]
    .into_iter()
    .collect();
    assert_eq!(top, expected_top, "top-level key set drift");

    // 深层键确实存在（抓「只比顶层」的假绿）
    // P6（R9-11）：memory 接真值 → Linux 读 /proc/self/status 得 rss_mb/vms_mb；
    // 测试进程 RSS ≪ 6144MB → memory_status "ok"（原 "unknown" 是 R3 占位）。
    assert_eq!(v["stats"]["memory"]["memory_status"].as_str(), Some("ok"));
    assert!(
        v["stats"]["memory"]["rss_mb"]
            .as_f64()
            .is_some_and(|x| x > 0.0),
        "rss_mb must be > 0: {}",
        v["stats"]["memory"]
    );
    assert!(
        v["stats"]["memory"]["vms_mb"]
            .as_f64()
            .is_some_and(|x| x > 0.0),
        "vms_mb must be > 0: {}",
        v["stats"]["memory"]
    );
    assert!(v["stats"]["circuit_breaker"].is_object());
    assert!(v["stats"]["write_queue"].is_object());
}

#[test]
fn health_has_18_required_keys_and_no_community_metrics() {
    let g = golden_health();
    let optional: Vec<&str> = g["record_if_present"]
        .as_array()
        .map(|a| a.iter().filter_map(|x| x.as_str()).collect())
        .unwrap_or_default();
    assert_eq!(
        required_keys().len(),
        18,
        "golden/health.json must yield 18 required keys"
    );
    assert_eq!(optional, vec!["community_metrics.*"]);

    let (_c, clock) = default_clock();
    let cfg = HttpConfig::default();
    let ctx = make_ctx(clock);
    let resp = handle(HttpRequest::new("GET", "/health"), &cfg, &ctx);
    let v: Value = serde_json::from_str(&resp.body).unwrap();

    // 必现 18 键全在
    for path in required_keys() {
        let mut cur = &v;
        for seg in path.split('.') {
            cur = cur
                .get(seg)
                .unwrap_or_else(|| panic!("missing required health key: {path}"));
        }
    }
    // P2=A：三个 community_metrics.* 键均缺（顶层无 community_metrics 对象）
    assert!(
        v.get("community_metrics").is_none(),
        "community_metrics must be omitted when no community backend (P2=A)"
    );

    // stats.version / stats.version_name 来自单一常量（P4）
    assert_eq!(v["stats"]["version"].as_str(), Some(VERSION));
    assert_eq!(v["stats"]["version_name"].as_str(), Some(VERSION_NAME));
    assert_eq!(VERSION, "6.28.2");
    assert_eq!(VERSION_NAME, "StateRestore");
}

// ── #3: /api/health 恰好 3 键且 200（P3=False） ─────────────────────────────

#[test]
fn api_health_exactly_three_keys_and_200() {
    let (_c, clock) = default_clock();
    let cfg = HttpConfig::default();
    let ctx = make_ctx(clock);
    let resp = handle(HttpRequest::new("GET", "/api/health"), &cfg, &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    assert_eq!(
        resp.headers.get("content-type").map(String::as_str),
        Some("application/json")
    );
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    let obj = v.as_object().expect("object");
    let keys: BTreeSet<&str> = obj.keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        ["status", "graph_connected", "faiss_loaded"]
            .into_iter()
            .collect(),
        "api/health key set drift"
    );
    assert_eq!(v["status"].as_str(), Some("ok"));
    // P3=False：无 graph/faiss 后端 → 回退 false（不是占位 true）
    assert_eq!(v["graph_connected"].as_bool(), Some(false));
    assert_eq!(v["faiss_loaded"].as_bool(), Some(false));
}

// ── #4: /api/version 恰好 2 键（P4：来自 version.rs 常量） ───────────────────

#[test]
fn api_version_exactly_two_keys_from_constants() {
    let (_c, clock) = default_clock();
    let cfg = HttpConfig::default();
    let ctx = make_ctx(clock);
    let resp = handle(HttpRequest::new("GET", "/api/version"), &cfg, &ctx);
    assert_eq!(resp.status, 200);
    let v: Value = serde_json::from_str(&resp.body).unwrap();
    let obj = v.as_object().expect("object");
    let keys: BTreeSet<&str> = obj.keys().map(String::as_str).collect();
    assert_eq!(
        keys,
        ["version", "version_name"].into_iter().collect(),
        "api/version key set drift"
    );
    assert_eq!(v["version"].as_str(), Some(VERSION));
    assert_eq!(v["version_name"].as_str(), Some(VERSION_NAME));
    assert!(!VERSION.is_empty() && !VERSION_NAME.is_empty());

    // 与 /health 的 stats.version / version_name 同一来源
    let health = handle(HttpRequest::new("GET", "/health"), &cfg, &ctx);
    let hv: Value = serde_json::from_str(&health.body).unwrap();
    assert_eq!(hv["stats"]["version"].as_str(), Some(VERSION));
    assert_eq!(hv["stats"]["version_name"].as_str(), Some(VERSION_NAME));
}

// ── #5: /metrics content-type 逐字节 + 7 family 的 HELP/TYPE/零值样本 ───────

const FAMILIES: [&str; 7] = [
    "shm_requests_total",
    "shm_request_latency_seconds",
    "shm_errors_total",
    "shm_circuit_breaker_state",
    "shm_dream_cycles_total",
    "shm_dream_duration_seconds",
    "shm_index_size",
];

#[test]
fn metrics_content_type_and_seven_families() {
    let (_c, clock) = default_clock();
    let cfg = HttpConfig::default();
    let ctx = make_ctx(clock);
    let resp = handle(HttpRequest::new("GET", "/metrics"), &cfg, &ctx);
    assert_eq!(resp.status, 200);
    assert_eq!(
        resp.headers.get("content-type").map(String::as_str),
        Some("text/plain; charset=utf-8"),
        "content-type must be byte-identical to Python"
    );
    let body = &resp.body;
    for fam in FAMILIES {
        assert!(
            body.contains(&format!("# HELP {fam} ")),
            "missing HELP for {fam}\n{body}"
        );
        assert!(
            body.contains(&format!("# TYPE {fam} ")),
            "missing TYPE for {fam}\n{body}"
        );
    }
    // 恰好 7 个 family（不多不少），且不输出 process_*/python_* 家族
    let help_lines: Vec<&str> = body.lines().filter(|l| l.starts_with("# HELP ")).collect();
    let help_names: BTreeSet<&str> = help_lines
        .iter()
        .map(|l| l.split_whitespace().nth(2).unwrap())
        .collect();
    let expected: BTreeSet<&str> = FAMILIES.into_iter().collect();
    assert_eq!(help_names, expected, "metric family set drift");
    assert_eq!(help_lines.len(), 7, "must emit exactly 7 families");
    for forbidden in ["process_", "python_"] {
        assert!(
            !body.contains(forbidden),
            "must not emit {forbidden}* families"
        );
    }
    // 每个 family 都有零值样本（至少一条样本行，值 0）
    for fam in FAMILIES {
        let sample = body
            .lines()
            .find(|l| !l.starts_with('#') && l.starts_with(fam))
            .unwrap_or_else(|| panic!("missing zero sample for {fam}\n{body}"));
        assert!(
            sample.ends_with(" 0"),
            "zero-value sample expected for {fam}, got {sample:?}"
        );
    }
}

// ── #6: /metrics 无 500 路径（R3 无采集 → 恒 200 + 确定性） ──────────────────

#[test]
fn metrics_is_deterministic_and_never_500() {
    let (_c, clock) = default_clock();
    let cfg = HttpConfig::default();
    let ctx = make_ctx(clock);
    let a = handle(HttpRequest::new("GET", "/metrics"), &cfg, &ctx);
    let b = handle(HttpRequest::new("GET", "/metrics"), &cfg, &ctx);
    assert_eq!(a.status, 200, "{}", a.body);
    assert_eq!(a.body, b.body, "metrics output must be deterministic");
}

// ── #7/#8: 四路径免认证（无 token 200）；带错误 token 受保护路由仍 401 ───────

#[test]
fn four_paths_skip_auth_without_token_and_bad_token() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock);

    let paths = ["/health", "/api/health", "/api/version", "/metrics"];
    for path in paths {
        // 无 Authorization
        let resp = handle(HttpRequest::new("GET", path), &cfg, &ctx);
        assert_eq!(resp.status, 200, "{path} without token: {}", resp.body);
        // 带错误 token（skip_auth 命中 → 仍 200，不看 token）
        let resp = handle(
            HttpRequest::new("GET", path).header("Authorization", "Bearer wrong-token"),
            &cfg,
            &ctx,
        );
        assert_eq!(resp.status, 200, "{path} with wrong token: {}", resp.body);
    }
}

#[test]
fn protected_route_with_wrong_token_still_401_control() {
    let (_c, clock) = default_clock();
    let cfg = admin_cfg();
    let ctx = make_ctx(clock);

    // 对照：受保护路由（非 skip_paths）带错误 token → 401（免认证范围未被误扩）
    let resp = handle(
        HttpRequest::new("GET", "/communities").header("Authorization", "Bearer wrong-token"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 401, "{}", resp.body);
    assert_eq!(resp.body, "{\"error\":\"unauthorized\"}");

    // 无 token → 401
    let resp = handle(HttpRequest::new("GET", "/communities"), &cfg, &ctx);
    assert_eq!(resp.status, 401);

    // 正确 token → 过 auth 进 Router（R7-25 起无占位：episodes/{id} 已实现，默认 store → 503，不是 401/404）
    let resp = handle(
        HttpRequest::new("GET", "/memories/episodes/ep_x").header("Authorization", "Bearer secret"),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(resp.body, "{\"detail\":\"GraphLite store not available\"}");
}
