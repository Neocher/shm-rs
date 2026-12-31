//! 配置加载：手写 YAML 子集解析 + `SHM_<SECTION>__<KEY>` env 覆盖。
//!
//! 对齐 Python `config/settings.py::load_settings` / `_env_override` / `_coerce_value`：
//! 默认值 < `config/defaults.yaml` < env；env 只认恰好两段 `SHM_<SECTION>__<KEY>`（小写化），
//! 类型推断 `true/yes/1`→Bool、`false/no/0`→Bool、int、float、否则 Str。
//!
//! 手写解析器只支持本仓 `defaults.yaml` 用到的子集（注释、`key:` 段、缩进嵌套、四型标量、
//! 内联 `[a, b]` / `[]` 列表、带引号字符串、null）；anchor/block scalar/flow map/多行 → 明确 Err。

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};

// ------------------------------------------------------------------ Value

/// 配置值（YAML 子集 + env 覆盖后的类型）。
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    List(Vec<Value>),
    Map(BTreeMap<String, Value>),
    /// YAML `null` / `~`。
    Null,
}

impl Value {
    /// 字符串视图。
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Str(s) => Some(s),
            _ => None,
        }
    }

    /// 整数视图。
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int(i) => Some(*i),
            _ => None,
        }
    }

    /// 浮点视图（整数也会转）。
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Float(f) => Some(*f),
            Value::Int(i) => Some(*i as f64),
            _ => None,
        }
    }

    /// 布尔视图。
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// 列表视图。
    pub fn as_list(&self) -> Option<&[Value]> {
        match self {
            Value::List(items) => Some(items),
            _ => None,
        }
    }

    /// map 视图（section）。
    pub fn as_map(&self) -> Option<&BTreeMap<String, Value>> {
        match self {
            Value::Map(m) => Some(m),
            _ => None,
        }
    }
}

// ------------------------------------------------------------------ errors

/// 配置错误。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// 读文件失败（缺失 / 不可读）。
    Io(String),
    /// YAML 子集解析失败（含行号）。
    Parse { line: usize, msg: String },
    /// `api.port` 非法（非整数或越界）。
    InvalidApiPort(String),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigError::Io(m) => write!(f, "config io error: {m}"),
            ConfigError::Parse { line, msg } => {
                write!(f, "config parse error at line {line}: {msg}")
            }
            ConfigError::InvalidApiPort(m) => write!(f, "invalid api.port: {m}"),
        }
    }
}

impl std::error::Error for ConfigError {}

// ------------------------------------------------------------------ ApiConfig

/// 默认 API worker 数（R9-6 P2：`api.workers` 默认 4；合法域 `1..=64`，越界/非法回退 4）。
pub const DEFAULT_API_WORKERS: usize = 4;

/// `api.*` 键（`startup_background_stagger_s` 不纳入本任务；R9-6 新增 `workers`/`request_queue`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiConfig {
    pub host: String,
    pub port: u16,
    pub log_level: String,
    pub cors_origins: Vec<String>,
    /// R9-6 P2：HTTP worker 线程数（默认 4，`1..=64`，越界回退 4）。
    pub workers: usize,
    /// R9-6 P2：有界连接队列容量（`0` = auto `workers * 256`；正数 = 固定容量）。
    pub request_queue: usize,
}

impl Default for ApiConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8000,
            log_level: "WARNING".to_string(),
            cors_origins: vec![
                "http://127.0.0.1:8000".to_string(),
                "http://localhost:8000".to_string(),
            ],
            workers: DEFAULT_API_WORKERS,
            request_queue: 0,
        }
    }
}

/// 解析 worker 数（R9-6 W1/P2）：`"4"→4`；`"0"`/`"65"`/`"-1"`/非整数/`None` → 回退默认 `4`。
///
/// 合法域严格 `1..=64`（闭区间）；env `SHM_API__WORKERS` 与测试注入均走本函数。
pub fn parse_workers(raw: Option<&str>) -> usize {
    match raw.map(str::trim).and_then(|s| s.parse::<i64>().ok()) {
        Some(n) if (1..=64).contains(&n) => n as usize,
        _ => DEFAULT_API_WORKERS,
    }
}

/// 解析有界队列容量（R9-6 W1/P2）：正数 → 固定容量；`0`/负数/非整数/`None` → `0`（auto）。
pub fn parse_request_queue(raw: Option<&str>) -> usize {
    match raw.map(str::trim).and_then(|s| s.parse::<i64>().ok()) {
        Some(n) if n > 0 => n as usize,
        _ => 0,
    }
}

// ------------------------------------------------------------------ Config

/// 加载后的配置树（section -> value）。
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    raw: BTreeMap<String, Value>,
}

impl Config {
    /// 从 YAML 文件 + env 覆盖加载。
    pub fn load(path: &Path, env: &BTreeMap<String, String>) -> Result<Config, ConfigError> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| ConfigError::Io(format!("{}: {e}", path.display())))?;
        Self::from_yaml_str(&text, env)
    }

    /// 从 YAML 文本 + env 覆盖加载（测试可注入，不读进程 env）。
    pub fn from_yaml_str(
        text: &str,
        env: &BTreeMap<String, String>,
    ) -> Result<Config, ConfigError> {
        let mut raw = parse_yaml(text)?;
        apply_env_overrides(&mut raw, env);
        Ok(Config { raw })
    }

    /// 原始配置树。
    pub fn raw(&self) -> &BTreeMap<String, Value> {
        &self.raw
    }

    /// 取 `section.key`。
    pub fn get(&self, section: &str, key: &str) -> Option<&Value> {
        self.raw
            .get(section)
            .and_then(|v| v.as_map())
            .and_then(|m| m.get(key))
    }

    /// 构造 `ApiConfig`（缺键用默认；`api.port` 非整数/越界 → `Err`）。
    pub fn api(&self) -> Result<ApiConfig, ConfigError> {
        let mut out = ApiConfig::default();
        let Some(section) = self.raw.get("api").and_then(|v| v.as_map()) else {
            return Ok(out);
        };
        if let Some(Value::Str(s)) = section.get("host") {
            out.host = s.clone();
        }
        if let Some(port_val) = section.get("port") {
            match port_val {
                Value::Int(i) if (0..=65535).contains(i) => out.port = *i as u16,
                other => {
                    return Err(ConfigError::InvalidApiPort(format!(
                        "api.port must be int in 0..=65535, got {other:?}"
                    )));
                }
            }
        }
        if let Some(Value::Str(s)) = section.get("log_level") {
            out.log_level = s.clone();
        }
        if let Some(Value::List(items)) = section.get("cors_origins") {
            out.cors_origins = items
                .iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect();
        }
        if let Some(v) = section.get("workers") {
            out.workers = match v {
                Value::Int(i) if (1..=64).contains(i) => *i as usize,
                _ => DEFAULT_API_WORKERS,
            };
        }
        if let Some(v) = section.get("request_queue") {
            out.request_queue = match v {
                Value::Int(i) if *i > 0 => *i as usize,
                _ => 0,
            };
        }
        Ok(out)
    }
}

/// 只收集进程里 `SHM_` 前缀的环境变量（对齐 Python `_env_override` 过滤）。
pub fn process_env() -> BTreeMap<String, String> {
    std::env::vars()
        .filter(|(k, _)| k.starts_with("SHM_"))
        .collect()
}

// ------------------------------------------------------------------ DEV_MODE / 鉴权 token（R3）

/// 裸 `DEV_MODE` 解析：`trim().to_ascii_lowercase() == "true"`，缺省 `false`。
///
/// 逐字对齐 Python `gateway/auth.py::is_dev_mode()`（`os.environ.get("DEV_MODE","false").lower()=="true"`）；
/// 不吃 YAML 配置键（design §2 / P4）。
pub fn dev_mode_enabled(raw: Option<&str>) -> bool {
    // 与 `s.trim().to_ascii_lowercase() == "true"` 等价（仅 ASCII 大小写折叠）。
    raw.map(|s| s.trim().eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

/// R8W-1：解析数据目录（`SHM_DATA_DIR`，缺省 `./data`）。
///
/// 纯函数（可测）：非空 `SHM_DATA_DIR` 生效；缺省/空 → `./data`。
/// `config/defaults.yaml` 的 `overgraph.database_path` 不参与（design §2，漂移 D1）。
pub fn resolve_data_dir(env: &BTreeMap<String, String>) -> PathBuf {
    match env.get("SHM_DATA_DIR") {
        Some(v) if !v.trim().is_empty() => PathBuf::from(v),
        _ => PathBuf::from("./data"),
    }
}

/// R8W-2：解析 `SHM_EMBED_URL` → `host:port`（sidecar 是明文 HTTP + `to_socket_addrs`）。
///
/// - `None` / trim 空 → 默认 `127.0.0.1:18091`；
/// - 剥 `http://`（大小写不敏感）；`https://` 或其它 scheme → 警告 + 回落默认；
/// - 裸 `host:port` 通过；无冒号（`host`）→ 追加 `:18091`；
/// - 非法（空 host / 含空白 / 端口非 1..=65535）→ 警告 + 回落默认。
///
/// 永不 panic、永不阻断启动（embed 是软依赖，回落默认后下游仍走降级）。
pub fn parse_embed_endpoint(raw: Option<&str>) -> String {
    use shm_http::DEFAULT_EMBED_ENDPOINT;
    let default = DEFAULT_EMBED_ENDPOINT.to_string();
    let Some(raw) = raw else { return default };
    let s = raw.trim();
    if s.is_empty() {
        return default;
    }
    // 剥 `http://`（大小写不敏感，ASCII 前缀长度一致）；`get(..7)` 防非 char boundary panic。
    let rest = if s
        .get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case("http://"))
    {
        s[7..].trim()
    } else if s.contains("://") {
        eprintln!(
            "shm-server: SHM_EMBED_URL invalid scheme (plain http only): {s:?}; fallback {default}"
        );
        return default;
    } else {
        s
    };
    if rest.is_empty() || !rest.is_ascii() || rest.chars().any(|c| c.is_whitespace() || c == '/') {
        eprintln!("shm-server: SHM_EMBED_URL invalid: {s:?}; fallback {default}");
        return default;
    }
    if let Some((host, port)) = rest.rsplit_once(':') {
        if host.is_empty() || host.contains(':') || port.is_empty() {
            eprintln!("shm-server: SHM_EMBED_URL invalid: {s:?}; fallback {default}");
            return default;
        }
        match port.parse::<u16>() {
            Ok(p) if p > 0 => format!("{host}:{p}"),
            _ => {
                eprintln!("shm-server: SHM_EMBED_URL invalid port: {s:?}; fallback {default}");
                default
            }
        }
    } else {
        format!("{rest}:18091")
    }
}

/// 解析 `SHM_AUTH_TOKENS`（`tok=admin,tok2=readonly`，逗号分隔；空/畸形条目跳过）。
///
/// R3 用注入式 token 源（零 `$HOME` 依赖）；`~/.shm/auth.tokens` 文件 + SHA-256 校验 defer R7/R8。
pub fn parse_auth_tokens(raw: &str) -> BTreeMap<String, shm_http::TokenInfo> {
    let mut out = BTreeMap::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let Some((token, scope)) = entry.split_once('=') else {
            continue;
        };
        let token = token.trim();
        let scope = scope.trim();
        if !token.is_empty() && !scope.is_empty() {
            out.insert(
                token.to_string(),
                shm_http::TokenInfo {
                    scope: scope.to_string(),
                },
            );
        }
    }
    out
}

/// 收集 `SHM_` 前缀 env，并附带裸 `DEV_MODE`（非 `SHM_` 前缀，照 Python 真值）。
pub fn process_env_with_dev_mode() -> BTreeMap<String, String> {
    let mut env = process_env();
    if let Ok(raw) = std::env::var("DEV_MODE") {
        env.insert("DEV_MODE".to_string(), raw);
    }
    env
}

// ------------------------------------------------------------------ env overrides

/// 类型推断（逐字对齐 Python `_coerce_value`；永不失败，落 Str 兜底）。
pub fn coerce_value(raw: &str) -> Value {
    let low = raw.to_lowercase();
    if low == "true" || low == "yes" || low == "1" {
        return Value::Bool(true);
    }
    if low == "false" || low == "no" || low == "0" {
        return Value::Bool(false);
    }
    if let Ok(i) = raw.parse::<i64>() {
        return Value::Int(i);
    }
    if let Ok(f) = raw.parse::<f64>()
        && f.is_finite()
    {
        return Value::Float(f);
    }
    Value::Str(raw.to_string())
}

/// 应用 `SHM_<SECTION>__<KEY>` env 覆盖（恰好两段、小写化；未知 section/key 保留在 raw 里，
/// 由读取方按需忽略，对齐 Python）。
pub fn apply_env_overrides(raw: &mut BTreeMap<String, Value>, env: &BTreeMap<String, String>) {
    for (env_key, env_val) in env {
        let Some(rest) = env_key.strip_prefix("SHM_") else {
            continue;
        };
        let lower = rest.to_lowercase();
        let parts: Vec<&str> = lower.split("__").collect();
        if parts.len() != 2 {
            continue;
        }
        let (section, key) = (parts[0], parts[1]);
        if section.is_empty() || key.is_empty() {
            continue;
        }
        let entry = raw
            .entry(section.to_string())
            .or_insert_with(|| Value::Map(BTreeMap::new()));
        if let Value::Map(map) = entry {
            map.insert(key.to_string(), coerce_value(env_val));
        }
    }
}

// ------------------------------------------------------------------ YAML subset parser

struct Line {
    no: usize,
    indent: usize,
    text: String,
}

fn strip_comment(line: &str) -> &str {
    let bytes = line.as_bytes();
    let mut i = 0;
    let mut in_double = false;
    let mut in_single = false;
    let mut escaped = false;
    while i < bytes.len() {
        let c = bytes[i] as char;
        if in_double {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_double = false;
            }
        } else if in_single {
            if c == '\'' {
                in_single = false;
            }
        } else {
            match c {
                '"' => in_double = true,
                '\'' => in_single = true,
                '#' => {
                    let prev_ws = i == 0 || (bytes[i - 1] as char).is_whitespace();
                    if prev_ws {
                        return &line[..i];
                    }
                }
                _ => {}
            }
        }
        i += 1;
    }
    line
}

/// 解析 YAML 子集文本为 section map。
pub fn parse_yaml(text: &str) -> Result<BTreeMap<String, Value>, ConfigError> {
    let mut lines: Vec<Line> = Vec::new();
    for (idx, raw) in text.lines().enumerate() {
        let no = idx + 1;
        let stripped = strip_comment(raw).trim_end();
        if stripped.trim().is_empty() {
            continue;
        }
        let leading_spaces = stripped.len() - stripped.trim_start_matches(' ').len();
        let rest = &stripped[leading_spaces..];
        if rest.starts_with('\t') {
            return Err(ConfigError::Parse {
                line: no,
                msg: "tab indentation not supported".to_string(),
            });
        }
        lines.push(Line {
            no,
            indent: leading_spaces,
            text: rest.trim_end().to_string(),
        });
    }
    if lines.is_empty() {
        return Ok(BTreeMap::new());
    }
    let first_indent = lines[0].indent;
    if first_indent != 0 {
        return Err(ConfigError::Parse {
            line: lines[0].no,
            msg: format!("top-level keys must start at column 0, got indent {first_indent}"),
        });
    }
    let mut i = 0;
    parse_block(&lines, &mut i, 0)
}

fn parse_block(
    lines: &[Line],
    i: &mut usize,
    indent: usize,
) -> Result<BTreeMap<String, Value>, ConfigError> {
    let mut map = BTreeMap::new();
    while *i < lines.len() {
        let line = &lines[*i];
        if line.indent < indent {
            break;
        }
        if line.indent > indent {
            return Err(ConfigError::Parse {
                line: line.no,
                msg: format!("unexpected indentation: {} > {indent}", line.indent),
            });
        }
        let (key, value_str) = split_key_value(&line.text, line.no)?;
        *i += 1;
        if value_str.is_empty() {
            if *i < lines.len() && lines[*i].indent > indent {
                let child_indent = lines[*i].indent;
                let child = parse_block(lines, i, child_indent)?;
                map.insert(key, Value::Map(child));
            } else {
                map.insert(key, Value::Map(BTreeMap::new()));
            }
        } else {
            let value = parse_scalar(value_str, line.no)?;
            map.insert(key, value);
        }
    }
    Ok(map)
}

fn split_key_value(text: &str, no: usize) -> Result<(String, &str), ConfigError> {
    if text.starts_with('-') {
        return Err(ConfigError::Parse {
            line: no,
            msg: "block sequence (`- item`) not supported".to_string(),
        });
    }
    let Some((k, v)) = text.split_once(':') else {
        return Err(ConfigError::Parse {
            line: no,
            msg: format!("expected `key: value`, got {text:?}"),
        });
    };
    let key = k.trim();
    if key.is_empty() {
        return Err(ConfigError::Parse {
            line: no,
            msg: "empty key".to_string(),
        });
    }
    if key.starts_with('"') || key.starts_with('\'') {
        return Err(ConfigError::Parse {
            line: no,
            msg: "quoted keys not supported".to_string(),
        });
    }
    Ok((key.to_string(), v.trim()))
}

fn parse_scalar(s: &str, no: usize) -> Result<Value, ConfigError> {
    let s = s.trim();
    let Some(first) = s.chars().next() else {
        return Err(ConfigError::Parse {
            line: no,
            msg: "empty scalar".to_string(),
        });
    };
    match first {
        '[' => parse_inline_list(s, no),
        '{' => Err(ConfigError::Parse {
            line: no,
            msg: "flow map (`{...}`) not supported".to_string(),
        }),
        '&' | '*' => Err(ConfigError::Parse {
            line: no,
            msg: "YAML anchor/alias (`&`/`*`) not supported".to_string(),
        }),
        '|' | '>' => Err(ConfigError::Parse {
            line: no,
            msg: "block scalar (`|`/`>`) not supported".to_string(),
        }),
        '"' => parse_double_quoted(s, no),
        '\'' => parse_single_quoted(s, no),
        _ => parse_plain(s),
    }
}

fn parse_plain(s: &str) -> Result<Value, ConfigError> {
    if s == "null" || s == "Null" || s == "NULL" || s == "~" {
        return Ok(Value::Null);
    }
    if s.eq_ignore_ascii_case("true") {
        return Ok(Value::Bool(true));
    }
    if s.eq_ignore_ascii_case("false") {
        return Ok(Value::Bool(false));
    }
    if let Ok(i) = s.parse::<i64>() {
        return Ok(Value::Int(i));
    }
    if let Ok(f) = s.parse::<f64>()
        && f.is_finite()
    {
        return Ok(Value::Float(f));
    }
    Ok(Value::Str(s.to_string()))
}

fn parse_double_quoted(s: &str, no: usize) -> Result<Value, ConfigError> {
    let mut out = String::new();
    let mut chars = s.chars();
    let _ = chars.next(); // opening quote
    let mut closed = false;
    while let Some(c) = chars.next() {
        match c {
            '\\' => match chars.next() {
                Some('n') => out.push('\n'),
                Some('t') => out.push('\t'),
                Some('\\') => out.push('\\'),
                Some('"') => out.push('"'),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => {
                    return Err(ConfigError::Parse {
                        line: no,
                        msg: "unterminated escape in double-quoted string".to_string(),
                    });
                }
            },
            '"' => {
                closed = true;
                break;
            }
            _ => out.push(c),
        }
    }
    if !closed {
        return Err(ConfigError::Parse {
            line: no,
            msg: "unterminated double-quoted string".to_string(),
        });
    }
    if chars.next().is_some() {
        return Err(ConfigError::Parse {
            line: no,
            msg: "trailing characters after quoted string".to_string(),
        });
    }
    Ok(Value::Str(out))
}

fn parse_single_quoted(s: &str, no: usize) -> Result<Value, ConfigError> {
    let rest = &s[1..];
    let Some(end) = rest.find('\'') else {
        return Err(ConfigError::Parse {
            line: no,
            msg: "unterminated single-quoted string".to_string(),
        });
    };
    if end + 1 != rest.len() {
        return Err(ConfigError::Parse {
            line: no,
            msg: "trailing characters after quoted string".to_string(),
        });
    }
    Ok(Value::Str(rest[..end].to_string()))
}

fn parse_inline_list(s: &str, no: usize) -> Result<Value, ConfigError> {
    if !s.ends_with(']') {
        return Err(ConfigError::Parse {
            line: no,
            msg: "unterminated inline list".to_string(),
        });
    }
    let inner = s[1..s.len() - 1].trim();
    if inner.is_empty() {
        return Ok(Value::List(Vec::new()));
    }
    // 按引号外的逗号切分
    let mut items: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut in_double = false;
    let mut in_single = false;
    let mut escaped = false;
    for c in inner.chars() {
        if in_double {
            current.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_double = false;
            }
            continue;
        }
        if in_single {
            current.push(c);
            if c == '\'' {
                in_single = false;
            }
            continue;
        }
        match c {
            '"' => {
                in_double = true;
                current.push(c);
            }
            '\'' => {
                in_single = true;
                current.push(c);
            }
            ',' => {
                items.push(current.trim().to_string());
                current.clear();
            }
            _ => current.push(c),
        }
    }
    items.push(current.trim().to_string());
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        if item.is_empty() {
            return Err(ConfigError::Parse {
                line: no,
                msg: "empty element in inline list".to_string(),
            });
        }
        out.push(parse_scalar(&item, no)?);
    }
    Ok(Value::List(out))
}

// ------------------------------------------------------------------ R9-1 write.flush

/// R9-1：从 `config` 的 `write` 段读周期 flush 四键（默认 30 / 1000 / 2.0 / true）。
///
/// 非法类型 / 负数 / 非有限值 → 回落默认；`0` 是合法值（禁用对应触发，P1/P4）。
/// `flush_after_batch` 非 bool → 回落默认 `true`。
pub fn flush_config_from(config: &Config) -> crate::flush::FlushSchedulerConfig {
    let default = crate::flush::FlushSchedulerConfig::default();
    let non_negative_f64 =
        |key: &str, fallback: f64| match config.get("write", key).and_then(|v| v.as_f64()) {
            Some(f) if f.is_finite() && f >= 0.0 => f,
            _ => fallback,
        };
    let flush_interval_seconds =
        non_negative_f64("flush_interval_seconds", default.flush_interval_seconds);
    let flush_quiet_seconds = non_negative_f64("flush_quiet_seconds", default.flush_quiet_seconds);
    let flush_max_writes = match config.get("write", "flush_max_writes") {
        Some(v) => {
            if let Some(n) = v.as_i64() {
                if n >= 0 {
                    n as usize
                } else {
                    default.flush_max_writes
                }
            } else if let Some(f) = v.as_f64() {
                if f.is_finite() && f >= 0.0 && f.fract() == 0.0 {
                    f as usize
                } else {
                    default.flush_max_writes
                }
            } else {
                default.flush_max_writes
            }
        }
        None => default.flush_max_writes,
    };
    let flush_after_batch = config
        .get("write", "flush_after_batch")
        .and_then(|v| v.as_bool())
        .unwrap_or(default.flush_after_batch);
    crate::flush::FlushSchedulerConfig {
        flush_interval_seconds,
        flush_max_writes,
        flush_quiet_seconds,
        flush_after_batch,
    }
}

// ------------------------------------------------------------------ R9-7 retrieval.bm25_*

/// `retrieval.rerank_enabled`（默认 `true`；sidecar 没有重排能力时自动保留融合顺序）。
pub fn rerank_enabled_from(config: &Config) -> bool {
    config
        .get("retrieval", "rerank_enabled")
        .and_then(|v| v.as_bool())
        .unwrap_or(true)
}

/// R9-7：从 `config` 的 `retrieval` 段读 BM25 配置三键（默认 `enabled=true` / `k1=1.2` /
/// `b=0.75`），`top_k` 复用 `retrieval.fusion_bm25_topk`（默认 100，不新增键）。
///
/// 非法值回落默认：`k1` 非有限 / <=0 → 1.2；`b` 非有限或不在 [0,1] → 0.75；
/// `top_k` 非正 → 100；`enabled` 非 bool → `true`。
pub fn bm25_config_from(config: &Config) -> shm_http::Bm25Config {
    let default = shm_http::Bm25Config::default();
    let enabled = config
        .get("retrieval", "bm25_enabled")
        .and_then(|v| v.as_bool())
        .unwrap_or(default.enabled);
    let k1 = match config.get("retrieval", "bm25_k1").and_then(|v| v.as_f64()) {
        Some(f) if f.is_finite() && f > 0.0 => f,
        _ => default.k1,
    };
    let b = match config.get("retrieval", "bm25_b").and_then(|v| v.as_f64()) {
        Some(f) if f.is_finite() && (0.0..=1.0).contains(&f) => f,
        _ => default.b,
    };
    let top_k = match config.get("retrieval", "fusion_bm25_topk") {
        Some(v) => {
            if let Some(n) = v.as_i64() {
                if n > 0 { n as usize } else { default.top_k }
            } else if let Some(f) = v.as_f64() {
                if f.is_finite() && f > 0.0 && f.fract() == 0.0 {
                    f as usize
                } else {
                    default.top_k
                }
            } else {
                default.top_k
            }
        }
        None => default.top_k,
    };
    shm_http::Bm25Config {
        enabled,
        k1,
        b,
        top_k,
    }
}

// ------------------------------------------------------------------ R9-16 retrieval.entity_enabled

/// R9-16：`retrieval.entity_enabled` + `fusion_entity_topk` → entity 通道配置。
///
/// - `entity_enabled` 非 bool/缺失 → 默认 `true`；
/// - `fusion_entity_topk` 非正/非整数/缺失 → 默认 100（复用深度，同 `bm25_config_from` 的
///   `top_k` 解析式）；
/// - env `SHM_RETRIEVAL__ENTITY_ENABLED` / `SHM_RETRIEVAL__FUSION_ENTITY_TOPK` 走两段
///   `apply_env_overrides` 自动生效。
pub fn entity_config_from(config: &Config) -> shm_http::EntityConfig {
    let default = shm_http::EntityConfig::default();
    let enabled = config
        .get("retrieval", "entity_enabled")
        .and_then(|v| v.as_bool())
        .unwrap_or(default.enabled);
    let top_k = match config.get("retrieval", "fusion_entity_topk") {
        Some(v) => {
            if let Some(n) = v.as_i64() {
                if n > 0 { n as usize } else { default.top_k }
            } else if let Some(f) = v.as_f64() {
                if f.is_finite() && f > 0.0 && f.fract() == 0.0 {
                    f as usize
                } else {
                    default.top_k
                }
            } else {
                default.top_k
            }
        }
        None => default.top_k,
    };
    shm_http::EntityConfig { enabled, top_k }
}

// ------------------------------------------------------------------ R9-12 graph.hnsw.ef_search

/// R9-12：`ef_search` 默认值（对齐 `config/defaults.yaml:50` `graph.hnsw.ef_search = 64`）。
pub const EF_SEARCH_DEFAULT: usize = 64;

/// R9-12：`ef_search` 合法上界（孔明 P2 裁定：合法区间 `1..=1024`；越界回退默认 64，记漂移 D2
///「上界 1024 是 Rust 侧护栏，Python 无校验」）。
pub const EF_SEARCH_MAX: usize = 1024;

/// R9-12：`ef_search` 环境变量名（**三段**，不走两段 `SHM_<SECTION>__<KEY>` 的
/// `apply_env_overrides`；本函数显式读取，记漂移 D5）。
pub const EF_SEARCH_ENV: &str = "SHM_GRAPH__HNSW__EF_SEARCH";

/// 合法区间校验：`1..=EF_SEARCH_MAX` → `Some`，否则 `None`。
fn valid_ef_search(n: i64) -> Option<usize> {
    if (1..=EF_SEARCH_MAX as i64).contains(&n) {
        Some(n as usize)
    } else {
        None
    }
}

/// R9-12：解析 `ef_search`（env 优先、再 `graph.hnsw.ef_search`、缺省 64）。
///
/// 口径（孔明 P2）：
/// - env `SHM_GRAPH__HNSW__EF_SEARCH` 显式读取（三段，非两段 `apply_env_overrides`）；
///   合法区间 `1..=1024` → 用；非法（0 / 负数 / 非整数 / 非有限 / >1024）→ 回退**默认 64**
///   + `eprintln` WARNING（不阻断启动）。
/// - 无该 env → 读 `config` 的 `graph.hnsw.ef_search`（`Int` 或整数 `Float`）；同样 `1..=1024`
///   校验，非法/缺失 → 默认 64。
pub fn ef_search_config_from(config: &Config, env: &BTreeMap<String, String>) -> usize {
    if let Some(raw) = env.get(EF_SEARCH_ENV) {
        if let Ok(n) = raw.trim().parse::<i64>()
            && let Some(v) = valid_ef_search(n)
        {
            return v;
        }
        eprintln!(
            "shm-server config: WARNING {EF_SEARCH_ENV}={raw:?} invalid -> fallback to \
             {EF_SEARCH_DEFAULT} (valid 1..={EF_SEARCH_MAX})"
        );
        return EF_SEARCH_DEFAULT;
    }
    let value = config
        .get("graph", "hnsw")
        .and_then(|v| v.as_map())
        .and_then(|m| m.get("ef_search"));
    let Some(value) = value else {
        return EF_SEARCH_DEFAULT;
    };
    let parsed = match value {
        Value::Int(i) => valid_ef_search(*i),
        Value::Float(f)
            if f.is_finite() && f.fract() == 0.0 && *f >= 1.0 && *f <= EF_SEARCH_MAX as f64 =>
        {
            Some(*f as usize)
        }
        _ => None,
    };
    match parsed {
        Some(v) => v,
        None => {
            eprintln!(
                "shm-server config: WARNING graph.hnsw.ef_search={value:?} invalid -> fallback to \
                 {EF_SEARCH_DEFAULT} (valid 1..={EF_SEARCH_MAX})"
            );
            EF_SEARCH_DEFAULT
        }
    }
}

// ------------------------------------------------------------------ R9-13 llm.*

/// R9-13：`llm.queue_capacity` 默认值（P6）。
pub const LLM_DEFAULT_QUEUE_CAPACITY: usize = 1024;

/// R9-13：`llm` 段配置（`enabled` 默认 `false` → 零回归；`queue_capacity` 默认 1024）。
///
/// `api_key` 不在配置段（由 `shm_llm::resolve_api_key` 解析：构造参数 > 六 env > `~/.hermes/.env`）。
/// 环境变量 `SHM_LLM__ENABLED` / `SHM_LLM__QUEUE_CAPACITY` 走既有两段 `apply_env_overrides`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LlmConfig {
    pub enabled: bool,
    pub queue_capacity: usize,
}

impl Default for LlmConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            queue_capacity: LLM_DEFAULT_QUEUE_CAPACITY,
        }
    }
}

/// R9-13：从 `config` 的 `llm` 段读两键（默认 `enabled=false` / `queue_capacity=1024`）。
///
/// 非法值回落默认：`enabled` 非 bool → `false`；`queue_capacity` 非正整数 → 1024（+ WARNING）。
pub fn llm_config_from(config: &Config) -> LlmConfig {
    let enabled = config
        .get("llm", "enabled")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let queue_capacity = match config.get("llm", "queue_capacity") {
        None => LLM_DEFAULT_QUEUE_CAPACITY,
        Some(Value::Int(i)) if *i > 0 => *i as usize,
        Some(Value::Float(f)) if f.is_finite() && f.fract() == 0.0 && *f > 0.0 => *f as usize,
        Some(other) => {
            eprintln!(
                "shm-server config: WARNING llm.queue_capacity={other:?} invalid -> fallback to \
                 {LLM_DEFAULT_QUEUE_CAPACITY} (must be positive integer)"
            );
            LLM_DEFAULT_QUEUE_CAPACITY
        }
    };
    LlmConfig {
        enabled,
        queue_capacity,
    }
}
