//! 配置加载契约测试（hermetic：tmp YAML + 注入 env map，不读真实进程 env）。

use std::collections::BTreeMap;
use std::path::PathBuf;

use shm_http::{Bm25Config, EntityConfig};
use shm_server::config::{
    ApiConfig, Config, ConfigError, EF_SEARCH_DEFAULT, EF_SEARCH_ENV, EF_SEARCH_MAX,
    LLM_DEFAULT_QUEUE_CAPACITY, LlmConfig, Value, bm25_config_from, coerce_value,
    ef_search_config_from, entity_config_from, llm_config_from, parse_yaml, process_env,
};

fn repo_defaults_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/defaults.yaml")
}

fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn no_env() -> BTreeMap<String, String> {
    BTreeMap::new()
}

// ------------------------------------------------------------------ 断言 #1

#[test]
fn parses_full_defaults_yaml_246_lines() {
    let path = repo_defaults_path();
    let text = std::fs::read_to_string(&path).expect("repo config/defaults.yaml");
    // R9-1 新增 write: 段（5 行 + 1 空行）→ 227 + 6 = 233；
    // R9-6 新增 api.workers / api.request_queue 两行 → 233 + 2 = 235；
    // R9-7 新增 retrieval.bm25_*（1 行注释 + 3 键 + 1 行复用说明注释 = 5 行）→ 235 + 5 = 240
    // （孔明裁定 A：随配置文档化更新该行数计数断言，非放宽；设计称「无行数断言」有误，记偏离）；
    // R9-13 在既有 `llm:` 段内新增 llm.enabled / llm.queue_capacity 两键 → 240 + 2 = 242
    // （孔明 P2 裁定：行数断言按实际行数同步，非语义放宽；design 预估 243 为「新增 llm 段」
    //  假设，实际 defaults.yaml 已有 `llm:` 段 → 复用段落，行数 242）。
    // R9-16 新增 retrieval.entity_enabled 一键 → 242 + 1 = 243
    // （孔明 P2 基线纠正：242→243；唯一改动的既有断言，语义随配置文档化更新非放宽）。
    // 新增 dream.apply_enabled 一键 → 243 + 1 = 244；dream.llm_summary → 245；dream.auto_dedupe → 246。
    assert_eq!(
        text.lines().count(),
        246,
        "true defaults.yaml must be 246 lines"
    );

    let config = Config::load(&path, &no_env()).expect("full defaults.yaml parses");
    let api = config.api().expect("api section");
    assert_eq!(api.host, "127.0.0.1");
    assert_eq!(api.port, 8000);
    assert_eq!(api.log_level, "INFO");
    assert_eq!(
        api.cors_origins,
        vec!["http://127.0.0.1:8000", "http://localhost:8000"]
    );
    // R9-6 P2：api.workers 默认 4；request_queue 默认 0（auto）。
    assert_eq!(api.workers, 4);
    assert_eq!(api.request_queue, 0);

    // 嵌套 + 类型（3 层 / bool / float / int / inline list）
    assert!(
        config
            .get("graph", "hnsw")
            .and_then(|v| v.as_map())
            .is_some()
    );
    let ef = config
        .get("graph", "hnsw")
        .and_then(|v| v.as_map())
        .and_then(|m| m.get("ef_search"))
        .and_then(|v| v.as_i64());
    assert_eq!(ef, Some(64));
    assert_eq!(
        config
            .get("retrieval", "community_expansion")
            .and_then(|v| v.as_map())
            .and_then(|m| m.get("enabled"))
            .and_then(|v| v.as_bool()),
        Some(true)
    );
    assert_eq!(
        config
            .get("retrieval", "community_expansion")
            .and_then(|v| v.as_map())
            .and_then(|m| m.get("budget_s"))
            .and_then(|v| v.as_f64()),
        Some(2.0)
    );
    assert_eq!(
        config.get("tau", "alpha").and_then(|v| v.as_f64()),
        Some(0.5)
    );
    assert_eq!(
        config.get("tau", "tau_form"),
        Some(&Value::Str("exp".to_string()))
    );
    assert_eq!(
        config.get("llm", "fallback_endpoints"),
        Some(&Value::List(Vec::new()))
    );
    assert_eq!(
        config.get("llm", "api_key"),
        Some(&Value::Str(String::new()))
    );
    assert_eq!(
        config
            .get("defense", "initial_trust")
            .and_then(|v| v.as_f64()),
        Some(1.0)
    );
    assert!(config.raw().len() >= 15, "all sections parsed");
}

// ------------------------------------------------------------------ 断言 #2

#[test]
fn api_defaults_when_section_missing() {
    let config = Config::from_yaml_str("tau:\n  alpha: 0.5\n", &no_env()).expect("parse");
    let api = config.api().expect("api defaults");
    assert_eq!(api, ApiConfig::default());
    assert_eq!(api.host, "127.0.0.1");
    assert_eq!(api.port, 8000);
    assert_eq!(api.log_level, "WARNING");
    assert_eq!(
        api.cors_origins,
        vec![
            "http://127.0.0.1:8000".to_string(),
            "http://localhost:8000".to_string()
        ]
    );
    // 空 YAML 也合法
    let empty = Config::from_yaml_str("", &no_env()).expect("empty parse");
    assert_eq!(empty.api().expect("defaults"), ApiConfig::default());
}

// ------------------------------------------------------------------ 断言 #3 / #5

#[test]
fn env_overrides_api_port_and_host() {
    let config = Config::from_yaml_str(
        "api:\n  host: \"127.0.0.1\"\n  port: 8000\n",
        &env(&[("SHM_API__PORT", "8080"), ("SHM_API__HOST", "0.0.0.0")]),
    )
    .expect("parse");
    let api = config.api().expect("api");
    assert_eq!(api.port, 8080);
    assert_eq!(api.host, "0.0.0.0");
}

#[test]
fn env_section_key_is_lowercased() {
    // 大写 KEY 也能命中 api.port
    let config = Config::from_yaml_str("api:\n  port: 8000\n", &env(&[("SHM_API__PORT", "9001")]))
        .expect("parse");
    assert_eq!(config.api().expect("api").port, 9001);
}

// ------------------------------------------------------------------ 断言 #4

#[test]
fn env_type_coercion_matches_python() {
    assert_eq!(coerce_value("true"), Value::Bool(true));
    assert_eq!(coerce_value("YES"), Value::Bool(true));
    assert_eq!(coerce_value("1"), Value::Bool(true));
    assert_eq!(coerce_value("false"), Value::Bool(false));
    assert_eq!(coerce_value("No"), Value::Bool(false));
    assert_eq!(coerce_value("0"), Value::Bool(false));
    assert_eq!(coerce_value("3600"), Value::Int(3600));
    assert_eq!(coerce_value("-5"), Value::Int(-5));
    assert_eq!(coerce_value("0.5"), Value::Float(0.5));
    assert_eq!(coerce_value("0.0.0.0"), Value::Str("0.0.0.0".to_string()));
    assert_eq!(coerce_value("exp"), Value::Str("exp".to_string()));

    let config = Config::from_yaml_str(
        "tau:\n  tau_decay_seconds: 1800\nretrieval:\n  rerank_enabled: false\n",
        &env(&[
            ("SHM_TAU__TAU_DECAY_SECONDS", "3600"),
            ("SHM_RETRIEVAL__RERANK_ENABLED", "true"),
            ("SHM_TAU__ALPHA", "0.5"),
            ("SHM_API__HOST", "0.0.0.0"),
        ]),
    )
    .expect("parse");
    assert_eq!(
        config.get("tau", "tau_decay_seconds"),
        Some(&Value::Int(3600))
    );
    assert_eq!(
        config.get("retrieval", "rerank_enabled"),
        Some(&Value::Bool(true))
    );
    assert_eq!(config.get("tau", "alpha"), Some(&Value::Float(0.5)));
    assert_eq!(
        config.get("api", "host"),
        Some(&Value::Str("0.0.0.0".to_string()))
    );
}

// ------------------------------------------------------------------ 断言 #6

#[test]
fn inline_lists_parse() {
    let config = Config::from_yaml_str(
        "api:\n  cors_origins: [\"*\"]\nllm:\n  fallback_endpoints: []\nother:\n  xs: [a, 2, \"c d\"]\n",
        &no_env(),
    )
    .expect("parse");
    assert_eq!(
        config.get("api", "cors_origins"),
        Some(&Value::List(vec![Value::Str("*".to_string())]))
    );
    assert_eq!(
        config.get("llm", "fallback_endpoints"),
        Some(&Value::List(Vec::new()))
    );
    assert_eq!(
        config.get("other", "xs"),
        Some(&Value::List(vec![
            Value::Str("a".to_string()),
            Value::Int(2),
            Value::Str("c d".to_string()),
        ]))
    );
}

// ------------------------------------------------------------------ 断言 #7

#[test]
fn unknown_section_and_key_are_ignored() {
    let config = Config::from_yaml_str(
        "api:\n  port: 8000\n  unknown_key: 1\n",
        &env(&[("SHM_FOO__BAR", "xyz"), ("SHM_API__WHATEVER", "x")]),
    )
    .expect("parse");
    // Python: 未知 section 写进 raw 但读取方不认；未知 key 被过滤 → api() 只读四键，不报错
    let api = config.api().expect("api still ok");
    assert_eq!(api.port, 8000);
    assert_eq!(
        config.get("foo", "bar"),
        Some(&Value::Str("xyz".to_string()))
    );
    assert_eq!(
        config.get("api", "whatever"),
        Some(&Value::Str("x".to_string()))
    );
}

// ------------------------------------------------------------------ 断言 #8

#[test]
fn invalid_port_is_rejected() {
    // env 非数字 → Str → InvalidApiPort
    let config = Config::from_yaml_str("api:\n  port: 8000\n", &env(&[("SHM_API__PORT", "abc")]))
        .expect("parse");
    let err = config.api().expect_err("must reject non-int port");
    assert!(matches!(err, ConfigError::InvalidApiPort(_)), "got {err:?}");
    assert!(format!("{err}").contains("api.port"));

    // YAML 越界整数 → InvalidApiPort
    let config = Config::from_yaml_str("api:\n  port: 70000\n", &no_env()).expect("parse");
    let err = config.api().expect_err("must reject out of range");
    assert!(matches!(err, ConfigError::InvalidApiPort(_)), "got {err:?}");
}

// ------------------------------------------------------------------ 断言 #9

#[test]
fn missing_config_file_is_error() {
    let path = PathBuf::from("/tmp/shm-server-definitely-missing-config-xyz/defaults.yaml");
    let err = Config::load(&path, &no_env()).expect_err("missing file must error");
    assert!(matches!(err, ConfigError::Io(_)), "got {err:?}");
}

// ------------------------------------------------------------------ env 段数（硬要求 4：只认恰好两段）

#[test]
fn env_requires_exactly_two_segments() {
    let config = Config::from_yaml_str(
        "api:\n  port: 8000\n",
        &env(&[
            ("SHM_ONLY", "1"),
            ("SHM_A__B__C", "1"),
            ("SHM___X", "1"),
            ("NOT_SHM__API__PORT", "9999"),
        ]),
    )
    .expect("parse");
    assert_eq!(
        config.api().expect("api").port,
        8000,
        "malformed / non-SHM env keys must not override api.port"
    );
    assert!(config.raw().get("only").is_none());
    assert!(config.raw().get("a").is_none());
    assert!(config.raw().get("not_shm__api").is_none());
}

// ------------------------------------------------------------------ 解析健壮性（硬要求 2）

#[test]
fn yaml_scalars_quotes_null_negative_and_comments() {
    let text = "\
# top comment
a: \"x # y\"          # trailing comment with \"quotes\"
b: 'single quoted'
c: -5
d: null
e: ~
f: \"\"
g: true
h: 1.5
i: plain # comment
";
    let config = Config::from_yaml_str(text, &no_env()).expect("parse");
    assert_eq!(config.get("a", "x"), None); // section a 不是 map
    let raw = config.raw();
    assert_eq!(raw.get("a"), Some(&Value::Str("x # y".to_string())));
    assert_eq!(raw.get("b"), Some(&Value::Str("single quoted".to_string())));
    assert_eq!(raw.get("c"), Some(&Value::Int(-5)));
    assert_eq!(raw.get("d"), Some(&Value::Null));
    assert_eq!(raw.get("e"), Some(&Value::Null));
    assert_eq!(raw.get("f"), Some(&Value::Str(String::new())));
    assert_eq!(raw.get("g"), Some(&Value::Bool(true)));
    assert_eq!(raw.get("h"), Some(&Value::Float(1.5)));
    assert_eq!(raw.get("i"), Some(&Value::Str("plain".to_string())));
}

#[test]
fn yaml_unsupported_syntax_fails_fast() {
    let cases = [
        ("anchor", "a: &anc\n  b: 1\n"),
        ("alias", "a: *anc\n"),
        ("block scalar", "a: |\n  text\n"),
        ("folded scalar", "a: >\n  text\n"),
        ("flow map", "a: {b: 1}\n"),
        ("multi-line scalar", "a: hello\n  world\n"),
        ("tab indent", "a:\n\tb: 1\n"),
        ("bad indent", "a:\n  b: 1\n c: 2\n"),
        ("block sequence", "- item\n"),
        ("no colon", "justtext\n"),
    ];
    for (name, text) in cases {
        let res = parse_yaml(text);
        assert!(res.is_err(), "{name} must be rejected, got {res:?}");
    }
}

#[test]
fn process_env_only_collects_shm_prefixed() {
    // 只检查过滤逻辑（不写进程 env）：结果中每个 key 都以 SHM_ 开头
    let env = process_env();
    assert!(env.keys().all(|k| k.starts_with("SHM_")));
}

// ------------------------------------------------------------------ R8W-2：parse_embed_endpoint

#[test]
fn parse_embed_endpoint_strips_http_scheme() {
    // 断言 #1：剥 http:// → host:port。用非默认 host:port（否则回落默认值与剥前缀
    // 结果相同，断言不可证伪）。
    assert_eq!(
        shm_server::config::parse_embed_endpoint(Some("http://10.0.0.5:19001")),
        "10.0.0.5:19001"
    );
    assert_eq!(
        shm_server::config::parse_embed_endpoint(Some("HTTP://embed.internal:19002")),
        "embed.internal:19002"
    );
}

#[test]
fn parse_embed_endpoint_https_or_other_scheme_falls_back() {
    // 断言 #2：https:// 或其它 scheme → 回落默认（sidecar 是明文 HTTP）。
    let default = shm_http::DEFAULT_EMBED_ENDPOINT;
    for raw in [
        "https://x:1",
        "https://127.0.0.1:18091",
        "ftp://127.0.0.1:1",
    ] {
        assert_eq!(
            shm_server::config::parse_embed_endpoint(Some(raw)),
            default,
            "raw={raw}"
        );
    }
}

#[test]
fn parse_embed_endpoint_none_or_blank_returns_default() {
    // 断言 #3：None / 空 / 空白 → 默认。
    let default = shm_http::DEFAULT_EMBED_ENDPOINT;
    assert_eq!(shm_server::config::parse_embed_endpoint(None), default);
    assert_eq!(shm_server::config::parse_embed_endpoint(Some("")), default);
    assert_eq!(
        shm_server::config::parse_embed_endpoint(Some("   ")),
        default
    );
}

#[test]
fn parse_embed_endpoint_host_without_port_appends_default_port() {
    // 断言 #4：裸 host 无冒号 → 补 :18091。
    assert_eq!(
        shm_server::config::parse_embed_endpoint(Some("127.0.0.1")),
        "127.0.0.1:18091"
    );
    assert_eq!(
        shm_server::config::parse_embed_endpoint(Some("localhost")),
        "localhost:18091"
    );
}

#[test]
fn parse_embed_endpoint_invalid_inputs_never_panic_and_fall_back() {
    // 表驱动 + 无 panic：非法输入（空白 / 空 host / 坏端口 / 非 ASCII 前缀 / 路径）→ 默认。
    let default = shm_http::DEFAULT_EMBED_ENDPOINT;
    let cases = [
        "a b:1",
        "http://",
        "http:///x",
        ":18091",
        "host:99999",
        "host:0",
        "host:abc",
        "::1:18091",
        "http://host:18091/path",
        "üüüüüüü",
        "ühttp://x:1",
        "http://ü",
    ];
    for raw in cases {
        assert_eq!(
            shm_server::config::parse_embed_endpoint(Some(raw)),
            default,
            "raw={raw:?}"
        );
    }
}

// ------------------------------------------------------------------ R9-7 retrieval.bm25_*

/// R9-7：`bm25_config_from` 默认值（defaults.yaml 三键 + 复用 fusion_bm25_topk=100）。
#[test]
fn bm25_config_from_defaults() {
    let config = Config::load(&repo_defaults_path(), &no_env()).expect("load defaults.yaml");
    assert_eq!(bm25_config_from(&config), Bm25Config::default());
    assert!(Bm25Config::default().enabled);
    assert_eq!(Bm25Config::default().k1, 1.2);
    assert_eq!(Bm25Config::default().b, 0.75);
    assert_eq!(Bm25Config::default().top_k, 100);
    // 缺 retrieval 段 → 全默认。
    let cfg = Config::from_yaml_str("api:\n  host: \"127.0.0.1\"\n", &no_env()).expect("parse");
    assert_eq!(bm25_config_from(&cfg), Bm25Config::default());
}

/// R9-7：`bm25_config_from` 覆盖生效（enabled / k1 / b / fusion_bm25_topk）。
#[test]
fn bm25_config_from_overrides() {
    let yaml = "retrieval:\n  bm25_enabled: false\n  bm25_k1: 2.0\n  bm25_b: 0.5\n  fusion_bm25_topk: 50\n";
    let cfg = Config::from_yaml_str(yaml, &no_env()).expect("parse");
    let got = bm25_config_from(&cfg);
    assert!(!got.enabled);
    assert_eq!(got.k1, 2.0);
    assert_eq!(got.b, 0.5);
    assert_eq!(got.top_k, 50);
    // 边界：b=0.0 / b=1.0 合法。
    let cfg0 = Config::from_yaml_str("retrieval:\n  bm25_b: 0.0\n", &no_env()).expect("parse");
    assert_eq!(bm25_config_from(&cfg0).b, 0.0);
    let cfg1 = Config::from_yaml_str("retrieval:\n  bm25_b: 1.0\n", &no_env()).expect("parse");
    assert_eq!(bm25_config_from(&cfg1).b, 1.0);
}

/// R9-7：`bm25_config_from` 非法值回落默认（k1 非有限/<=0 → 1.2；b 不在 [0,1]/非数 → 0.75；
/// top_k 非正 → 100；enabled 非 bool → true）。
#[test]
fn bm25_config_from_fallbacks() {
    let default = Bm25Config::default();
    let bad = "retrieval:\n  bm25_enabled: notabool\n  bm25_k1: -1\n  bm25_b: 1.5\n  fusion_bm25_topk: 0\n";
    let cfg = Config::from_yaml_str(bad, &no_env()).expect("parse bad");
    assert_eq!(bm25_config_from(&cfg), default, "非法值全回落默认");

    let bad_types = "retrieval:\n  bm25_k1: abc\n  bm25_b: nope\n  fusion_bm25_topk: xyz\n";
    let cfg = Config::from_yaml_str(bad_types, &no_env()).expect("parse bad types");
    assert_eq!(bm25_config_from(&cfg), default, "非法类型全回落默认");

    let zeros = "retrieval:\n  bm25_k1: 0\n  bm25_b: -0.1\n  fusion_bm25_topk: -5\n";
    let cfg = Config::from_yaml_str(zeros, &no_env()).expect("parse zeros");
    assert_eq!(
        bm25_config_from(&cfg),
        default,
        "k1=0 / b<0 / top_k<0 回落默认"
    );
}

// ------------------------------------------------------------------ R9-16 retrieval.entity_enabled

/// R9-16：`entity_config_from` 默认值（defaults.yaml `entity_enabled: true` + 复用
/// `fusion_entity_topk=100`）。
#[test]
fn entity_config_from_defaults() {
    let config = Config::load(&repo_defaults_path(), &no_env()).expect("load defaults.yaml");
    assert_eq!(entity_config_from(&config), EntityConfig::default());
    assert!(EntityConfig::default().enabled);
    assert_eq!(EntityConfig::default().top_k, 100);
    // 缺 retrieval 段 → 全默认。
    let cfg = Config::from_yaml_str("api:\n  host: \"127.0.0.1\"\n", &no_env()).expect("parse");
    assert_eq!(entity_config_from(&cfg), EntityConfig::default());
}

/// R9-16：`entity_config_from` 覆盖生效（enabled / fusion_entity_topk）+ 两段 env
/// `SHM_RETRIEVAL__ENTITY_ENABLED` 自动可覆盖。
#[test]
fn entity_config_from_overrides_and_env() {
    let yaml = "retrieval:\n  entity_enabled: false\n  fusion_entity_topk: 50\n";
    let cfg = Config::from_yaml_str(yaml, &no_env()).expect("parse");
    let got = entity_config_from(&cfg);
    assert!(!got.enabled);
    assert_eq!(got.top_k, 50);

    // env `SHM_RETRIEVAL__ENTITY_ENABLED`（两段）覆盖 YAML 值。
    let env_map = env(&[("SHM_RETRIEVAL__ENTITY_ENABLED", "false")]);
    let cfg_env = Config::from_yaml_str(
        "retrieval:\n  entity_enabled: true\n  fusion_entity_topk: 30\n",
        &env_map,
    )
    .expect("parse with env");
    let got_env = entity_config_from(&cfg_env);
    assert!(
        !got_env.enabled,
        "env SHM_RETRIEVAL__ENTITY_ENABLED=false 生效"
    );
    assert_eq!(got_env.top_k, 30);
}

/// R9-16：`entity_config_from` 非法值回落默认（enabled 非 bool → true；
/// fusion_entity_topk 非正/非整数/非数 → 100）。
#[test]
fn entity_config_from_fallbacks() {
    let default = EntityConfig::default();
    let bad = "retrieval:\n  entity_enabled: notabool\n  fusion_entity_topk: 0\n";
    let cfg = Config::from_yaml_str(bad, &no_env()).expect("parse bad");
    assert_eq!(entity_config_from(&cfg), default, "非法值全回落默认");

    let bad_types = "retrieval:\n  fusion_entity_topk: xyz\n";
    let cfg = Config::from_yaml_str(bad_types, &no_env()).expect("parse bad types");
    assert_eq!(entity_config_from(&cfg), default, "非法类型全回落默认");

    let frac = "retrieval:\n  fusion_entity_topk: 1.5\n";
    let cfg = Config::from_yaml_str(frac, &no_env()).expect("parse frac");
    assert_eq!(entity_config_from(&cfg), default, "非整数回落默认");

    let neg = "retrieval:\n  fusion_entity_topk: -5\n";
    let cfg = Config::from_yaml_str(neg, &no_env()).expect("parse neg");
    assert_eq!(entity_config_from(&cfg), default, "负数回落默认");
}

// ------------------------------------------------------------------ R9-12 ef_search（T1/T2/T3/T3b）

/// cfgr(ef_search 文本) → config（用 `graph.hnsw.ef_search` 一行文本）。
fn ef_config(yaml_ef_search: &str) -> Config {
    let text = format!("graph:\n  hnsw:\n    ef_search: {yaml_ef_search}\n");
    Config::from_yaml_str(&text, &no_env()).expect("parse ef config")
}

/// T1：缺 `graph.hnsw.ef_search`（config 无该键）→ 默认 64。
#[test]
fn t1_ef_search_defaults_to_64() {
    assert_eq!(EF_SEARCH_DEFAULT, 64);
    assert_eq!(EF_SEARCH_MAX, 1024);
    assert_eq!(EF_SEARCH_ENV, "SHM_GRAPH__HNSW__EF_SEARCH");

    let cfg = Config::from_yaml_str("tau:\n  alpha: 0.5\n", &no_env()).expect("parse");
    assert_eq!(
        ef_search_config_from(&cfg, &no_env()),
        64,
        "缺 graph.hnsw.ef_search → 默认 64"
    );
    // 有 graph 段但语法缺 ef_search 键 → 仍默认 64。
    let cfg = Config::from_yaml_str("graph:\n  hnsw:\n    m: 16\n", &no_env()).expect("parse");
    assert_eq!(ef_search_config_from(&cfg, &no_env()), 64);
}

/// T2：`graph.hnsw.ef_search` 合法/非法值（合法 1..=1024，非法回退 64）。
#[test]
fn t2_ef_search_from_config_value() {
    // 合法
    assert_eq!(ef_search_config_from(&ef_config("48"), &no_env()), 48);
    assert_eq!(ef_search_config_from(&ef_config("1"), &no_env()), 1);
    assert_eq!(ef_search_config_from(&ef_config("1024"), &no_env()), 1024);
    // 浮点整数值 32.0 → 32（整数 Float 合法）
    assert_eq!(ef_search_config_from(&ef_config("32.0"), &no_env()), 32);
    // 非法 → 64
    assert_eq!(ef_search_config_from(&ef_config("0"), &no_env()), 64);
    assert_eq!(ef_search_config_from(&ef_config("-5"), &no_env()), 64);
    assert_eq!(ef_search_config_from(&ef_config("1025"), &no_env()), 64);
    assert_eq!(ef_search_config_from(&ef_config("3.5"), &no_env()), 64);
    assert_eq!(ef_search_config_from(&ef_config("\"abc\""), &no_env()), 64);
    assert_eq!(ef_search_config_from(&ef_config("true"), &no_env()), 64);
}

/// T3：env `SHM_GRAPH__HNSW__EF_SEARCH` 显式读（三段）→ 覆盖 config；非法 env 回退默认 64。
#[test]
fn t3_env_ef_search_overrides_config() {
    let cfg = ef_config("48");
    let e96 = env(&[(EF_SEARCH_ENV, "96")]);
    assert_eq!(ef_search_config_from(&cfg, &e96), 96, "env 优先于 config");

    // 边界
    assert_eq!(
        ef_search_config_from(&ef_config("48"), &env(&[(EF_SEARCH_ENV, "1")])),
        1
    );
    assert_eq!(
        ef_search_config_from(&ef_config("48"), &env(&[(EF_SEARCH_ENV, "1024")])),
        1024
    );
    // 非法（0 / 负数 / 非整数 / 非有限 / >1024）→ 回退默认 64
    for bad in ["0", "-5", "3.5", "abc", "1025", "2048", "nan", "inf", ""] {
        assert_eq!(
            ef_search_config_from(&cfg, &env(&[(EF_SEARCH_ENV, bad)])),
            64,
            "非法 env {bad:?} 必须回退默认 64"
        );
    }
    // 环境里没有该键 → 走 config
    assert_eq!(
        ef_search_config_from(&cfg, &env(&[("OTHER", "7")])),
        48,
        "无 ef env → 读 config"
    );
}

/// T3b（负向）：三段 env 不被两段 `apply_env_overrides` 采纳（不会落到
/// `graph.hnsw.ef_search`）；`ef_search_config_from` 是**显式读**该 env。
#[test]
fn t3b_three_segment_env_not_consumed_by_two_segment_mechanism() {
    let e = env(&[(EF_SEARCH_ENV, "96")]);
    let cfg = Config::from_yaml_str("graph:\n  hnsw:\n    ef_search: 48\n", &e).expect("parse");
    // 两段机制（parts.len()==2）跳过三段 key → config 里的 48 不变。
    assert_eq!(
        cfg.get("graph", "hnsw")
            .and_then(|v| v.as_map())
            .and_then(|m| m.get("ef_search"))
            .and_then(|v| v.as_i64()),
        Some(48),
        "三段 env 不得被 apply_env_overrides 采纳"
    );
    assert!(cfg.raw().get("graph__hnsw").is_none());
    // 显式读 env 才拿到 96。
    assert_eq!(ef_search_config_from(&cfg, &e), 96);
}

// ------------------------------------------------------------------ R9-13 llm.*

#[test]
fn llm_defaults_from_full_defaults_yaml() {
    let path = repo_defaults_path();
    let cfg = Config::load(&path, &no_env()).expect("load full defaults.yaml");
    let llm = llm_config_from(&cfg);
    assert!(!llm.enabled, "llm.enabled 默认 false（零回归）");
    assert_eq!(llm.queue_capacity, 1024, "llm.queue_capacity 默认 1024");
    assert_eq!(llm.queue_capacity, LLM_DEFAULT_QUEUE_CAPACITY);
    assert_eq!(llm, LlmConfig::default());
}

#[test]
fn llm_env_overrides_and_invalid_capacity_fallback() {
    // 两段 env 机制（`SHM_LLM__<KEY>`：`apply_env_overrides` 零新解析）。
    let e = env(&[
        ("SHM_LLM__ENABLED", "true"),
        ("SHM_LLM__QUEUE_CAPACITY", "16"),
    ]);
    let cfg = Config::from_yaml_str("llm:\n  enabled: false\n  queue_capacity: 1024\n", &e)
        .expect("parse");
    let llm = llm_config_from(&cfg);
    assert!(llm.enabled);
    assert_eq!(llm.queue_capacity, 16);

    // 非法 capacity（0 / 负数 / 非整数）→ 回退 1024；非 bool enabled → false。
    let cfg2 = Config::from_yaml_str("llm:\n  enabled: 1\n  queue_capacity: 0\n", &no_env())
        .expect("parse");
    let llm2 = llm_config_from(&cfg2);
    assert!(!llm2.enabled);
    assert_eq!(llm2.queue_capacity, 1024);
    let cfg3 = Config::from_yaml_str("llm:\n  queue_capacity: -3\n", &no_env()).expect("parse");
    assert_eq!(llm_config_from(&cfg3).queue_capacity, 1024);

    // 缺 section → 默认（enabled=false / 1024）。
    let cfg4 = Config::from_yaml_str("api:\n  port: 1\n", &no_env()).expect("parse");
    assert_eq!(llm_config_from(&cfg4), LlmConfig::default());
}

#[test]
fn min_content_chars_matches_shm_llm() {
    // shm-http 不依赖 shm-llm：两处常量同源（Python `len(content) < 80`），在此侧断言相等。
    assert_eq!(shm_http::MIN_CONTENT_CHARS, shm_llm::MIN_CONTENT_CHARS);
    assert_eq!(shm_llm::MIN_CONTENT_CHARS, 80);
}
