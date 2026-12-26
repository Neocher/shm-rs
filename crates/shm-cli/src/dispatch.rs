//! 9 子命令解析 → `Command` → `build_request` → `CliRequest`。
//!
//! 请求形状逐字段对齐 `gateway/cli.py`（§2 表）：method/path/body 键集合与默认值。
//! `parse` 只处理子命令及其参数；全局 `--base-url`/`--json` 由 `CliConfig` 承载。

use serde_json::{Value, json};

/// HTTP 方法（CLI 仅 GET/POST）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Get,
    Post,
}

impl Method {
    pub fn as_str(&self) -> &'static str {
        match self {
            Method::Get => "GET",
            Method::Post => "POST",
        }
    }
}

/// 解析得到的子命令 + 载荷。
#[derive(Debug, Clone, PartialEq)]
pub enum Command {
    Write {
        content: String,
        source: String,
        namespace: Option<String>,
    },
    Episode {
        content: String,
        source: String,
        namespace: Option<String>,
        force_promote: bool,
    },
    Retrieve {
        query: String,
        top_k: i64,
        namespace: Option<String>,
        strategy: String,
    },
    Search {
        query: String,
        top_k: i64,
    },
    Health,
    Dream,
    Communities {
        limit: i64,
    },
    Hyperedges {
        limit: i64,
        node_id: Option<String>,
    },
    Cypher {
        query: String,
        params: Option<Value>,
    },
}

impl Command {
    /// 子命令名（与 `registry::SUBCMD_META` 一致）。
    pub fn name(&self) -> &'static str {
        match self {
            Command::Write { .. } => "write",
            Command::Episode { .. } => "episode",
            Command::Retrieve { .. } => "retrieve",
            Command::Search { .. } => "search",
            Command::Health => "health",
            Command::Dream => "dream",
            Command::Communities { .. } => "communities",
            Command::Hyperedges { .. } => "hyperedges",
            Command::Cypher { .. } => "cypher",
        }
    }
}

/// 全局 CLI 配置：base_url + 是否 `--json`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliConfig {
    pub base_url: String,
    pub json: bool,
}

impl Default for CliConfig {
    fn default() -> Self {
        CliConfig {
            base_url: "http://127.0.0.1:8000".to_string(),
            json: false,
        }
    }
}

impl CliConfig {
    /// 通过可注入的 lookup 读取 `SHM_BASE_URL`（不读全局 env，便于 hermetic 测试）。
    pub fn from_env_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let base_url = lookup("SHM_BASE_URL")
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "http://127.0.0.1:8000".to_string());
        CliConfig {
            base_url,
            json: false,
        }
    }
}

/// 解析后的请求：method + 完整 URL（base_url 拼接）+ 可选 body。
#[derive(Debug, Clone, PartialEq)]
pub struct CliRequest {
    pub method: Method,
    pub path: String,
    pub body: Option<Value>,
}

/// CLI 解析/构造错误。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliError {
    UnknownSubcommand(String),
    MissingArgument(&'static str),
    MissingValue(&'static str),
    InvalidInteger { flag: &'static str, value: String },
    InvalidJson { flag: &'static str, value: String },
    UnexpectedArgument(String),
}

impl std::fmt::Display for CliError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CliError::UnknownSubcommand(s) => write!(f, "unknown subcommand: {s}"),
            CliError::MissingArgument(a) => write!(f, "missing required argument: {a}"),
            CliError::MissingValue(flag) => write!(f, "argument {flag} requires a value"),
            CliError::InvalidInteger { flag, value } => {
                write!(f, "argument {flag}: invalid integer value {value:?}")
            }
            CliError::InvalidJson { flag, value } => {
                write!(f, "argument {flag}: invalid JSON {value:?}")
            }
            CliError::UnexpectedArgument(a) => write!(f, "unrecognized argument: {a}"),
        }
    }
}

impl std::error::Error for CliError {}

/// 解析子命令与参数（`args[0]` 为子命令名，不含全局 `--base-url`/`--json`）。
pub fn parse(args: &[String]) -> Result<Command, CliError> {
    if args.is_empty() {
        return Err(CliError::UnknownSubcommand(String::new()));
    }
    let name = args[0].as_str();
    let rest = &args[1..];
    match name {
        "write" => parse_write(rest),
        "episode" => parse_episode(rest),
        "retrieve" => parse_retrieve(rest),
        "search" => parse_search(rest),
        "health" => parse_noarg("health", rest),
        "dream" => parse_noarg("dream", rest),
        "communities" => parse_communities(rest),
        "hyperedges" => parse_hyperedges(rest),
        "cypher" => parse_cypher(rest),
        _ => Err(CliError::UnknownSubcommand(name.to_string())),
    }
}

/// 构造请求（path 为 base_url 拼接后的完整 URL）。
pub fn build_request(cmd: &Command, cfg: &CliConfig) -> CliRequest {
    let base = cfg.base_url.trim_end_matches('/');
    let (method, rel_path, body) = request_parts(cmd);
    CliRequest {
        method,
        path: format!("{base}{rel_path}"),
        body,
    }
}

/// 相对路径 + body（不含 base_url）。
fn request_parts(cmd: &Command) -> (Method, String, Option<Value>) {
    match cmd {
        Command::Write {
            content,
            source,
            namespace,
        } => (
            Method::Post,
            "/memories/sensory".to_string(),
            Some(json!({
                "content": content,
                "source": source,
                "namespace": namespace,
            })),
        ),
        Command::Episode {
            content,
            source,
            namespace,
            force_promote,
        } => (
            Method::Post,
            "/memories/episodes".to_string(),
            Some(json!({
                "content": content,
                "source": source,
                "namespace": namespace,
                "force_promote": force_promote,
            })),
        ),
        Command::Retrieve {
            query,
            top_k,
            namespace,
            strategy,
        } => (
            Method::Post,
            "/memories/retrieve".to_string(),
            Some(json!({
                "query": query,
                "top_k": top_k,
                "namespace": namespace,
                "include_shared": true,
                "strategy": strategy,
            })),
        ),
        Command::Search { query, top_k } => (
            Method::Post,
            "/search/vector".to_string(),
            // drift-09：CLI 正确把 --top-k 映射为 limit。
            Some(json!({
                "query": query,
                "limit": top_k,
            })),
        ),
        Command::Health => (Method::Get, "/health".to_string(), None),
        Command::Dream => (
            Method::Post,
            "/memories/dream/trigger".to_string(),
            Some(json!({})),
        ),
        Command::Communities { limit } => {
            (Method::Get, format!("/communities?limit={limit}"), None)
        }
        Command::Hyperedges { limit, node_id } => match node_id {
            Some(id) => (Method::Get, format!("/nodes/{id}/hyperedges"), None),
            None => (Method::Get, format!("/hyperedges?limit={limit}"), None),
        },
        Command::Cypher { query, params } => (
            Method::Post,
            "/query".to_string(),
            Some(json!({
                "query": query,
                "params": params.clone().unwrap_or_else(|| json!({})),
            })),
        ),
    }
}

// ───────────────────────── 参数解析辅助 ─────────────────────────

struct Tokens<'a> {
    toks: &'a [String],
    i: usize,
}

impl<'a> Tokens<'a> {
    fn new(toks: &'a [String]) -> Self {
        Tokens { toks, i: 0 }
    }

    fn peek(&self) -> Option<&'a str> {
        self.toks.get(self.i).map(|s| s.as_str())
    }

    fn next(&mut self) -> Option<&'a str> {
        let v = self.toks.get(self.i).map(|s| s.as_str());
        self.i += 1;
        v
    }

    fn take_value(&mut self, flag: &'static str) -> Result<String, CliError> {
        match self.next() {
            Some(v) => Ok(v.to_string()),
            None => Err(CliError::MissingValue(flag)),
        }
    }
}

/// 取位置参数（无 `--` 前缀的下一个 token）。
fn take_positional(t: &mut Tokens<'_>, name: &'static str) -> Result<String, CliError> {
    match t.peek() {
        Some(v) if !v.starts_with('-') => {
            t.next();
            Ok(v.to_string())
        }
        _ => Err(CliError::MissingArgument(name)),
    }
}

/// 拆分 `--flag=value`；返回 `(flag, inline_value)`，未含 `=` 时 inline 为 None。
fn split_eq(token: &str) -> (&str, Option<&str>) {
    if let Some(eq) = token.find('=') {
        (&token[..eq], Some(&token[eq + 1..]))
    } else {
        (token, None)
    }
}

fn parse_write(rest: &[String]) -> Result<Command, CliError> {
    let mut t = Tokens::new(rest);
    let content = take_positional(&mut t, "content")?;
    let mut source = "api".to_string();
    let mut namespace: Option<String> = None;
    while let Some(tok) = t.next() {
        let (flag, inline) = split_eq(tok);
        match flag {
            "--source" => {
                source = inline
                    .map(str::to_string)
                    .unwrap_or(t.take_value("--source")?);
            }
            "--namespace" | "-n" => {
                namespace = Some(
                    inline
                        .map(str::to_string)
                        .unwrap_or(t.take_value("--namespace")?),
                );
            }
            _ => return Err(CliError::UnexpectedArgument(tok.to_string())),
        }
    }
    Ok(Command::Write {
        content,
        source,
        namespace,
    })
}

fn parse_episode(rest: &[String]) -> Result<Command, CliError> {
    let mut t = Tokens::new(rest);
    let content = take_positional(&mut t, "content")?;
    let mut source = "user".to_string();
    let mut namespace: Option<String> = None;
    let mut force_promote = false;
    while let Some(tok) = t.next() {
        let (flag, inline) = split_eq(tok);
        match flag {
            "--source" => {
                source = inline
                    .map(str::to_string)
                    .unwrap_or(t.take_value("--source")?);
            }
            "--namespace" | "-n" => {
                namespace = Some(
                    inline
                        .map(str::to_string)
                        .unwrap_or(t.take_value("--namespace")?),
                );
            }
            "--force" => force_promote = true,
            _ => return Err(CliError::UnexpectedArgument(tok.to_string())),
        }
    }
    Ok(Command::Episode {
        content,
        source,
        namespace,
        force_promote,
    })
}

fn parse_retrieve(rest: &[String]) -> Result<Command, CliError> {
    let mut t = Tokens::new(rest);
    let query = take_positional(&mut t, "query")?;
    let mut top_k = 20i64;
    let mut namespace: Option<String> = None;
    let mut strategy = "auto".to_string();
    while let Some(tok) = t.next() {
        let (flag, inline) = split_eq(tok);
        match flag {
            "--top-k" => {
                let raw = inline
                    .map(str::to_string)
                    .unwrap_or(t.take_value("--top-k")?);
                top_k = raw.parse().map_err(|_| CliError::InvalidInteger {
                    flag: "--top-k",
                    value: raw,
                })?;
            }
            "--namespace" | "-n" => {
                namespace = Some(
                    inline
                        .map(str::to_string)
                        .unwrap_or(t.take_value("--namespace")?),
                );
            }
            "--strategy" => {
                strategy = inline
                    .map(str::to_string)
                    .unwrap_or(t.take_value("--strategy")?);
            }
            _ => return Err(CliError::UnexpectedArgument(tok.to_string())),
        }
    }
    Ok(Command::Retrieve {
        query,
        top_k,
        namespace,
        strategy,
    })
}

fn parse_search(rest: &[String]) -> Result<Command, CliError> {
    let mut t = Tokens::new(rest);
    let query = take_positional(&mut t, "query")?;
    let mut top_k = 10i64;
    while let Some(tok) = t.next() {
        let (flag, inline) = split_eq(tok);
        match flag {
            "--top-k" => {
                let raw = inline
                    .map(str::to_string)
                    .unwrap_or(t.take_value("--top-k")?);
                top_k = raw.parse().map_err(|_| CliError::InvalidInteger {
                    flag: "--top-k",
                    value: raw,
                })?;
            }
            _ => return Err(CliError::UnexpectedArgument(tok.to_string())),
        }
    }
    Ok(Command::Search { query, top_k })
}

fn parse_noarg(name: &'static str, rest: &[String]) -> Result<Command, CliError> {
    if !rest.is_empty() {
        return Err(CliError::UnexpectedArgument(rest[0].clone()));
    }
    match name {
        "health" => Ok(Command::Health),
        "dream" => Ok(Command::Dream),
        _ => unreachable!(),
    }
}

fn parse_communities(rest: &[String]) -> Result<Command, CliError> {
    let mut t = Tokens::new(rest);
    let mut limit = 50i64;
    while let Some(tok) = t.next() {
        let (flag, inline) = split_eq(tok);
        match flag {
            "--limit" => {
                let raw = inline
                    .map(str::to_string)
                    .unwrap_or(t.take_value("--limit")?);
                limit = raw.parse().map_err(|_| CliError::InvalidInteger {
                    flag: "--limit",
                    value: raw,
                })?;
            }
            _ => return Err(CliError::UnexpectedArgument(tok.to_string())),
        }
    }
    Ok(Command::Communities { limit })
}

fn parse_hyperedges(rest: &[String]) -> Result<Command, CliError> {
    let mut t = Tokens::new(rest);
    let mut limit = 50i64;
    let mut node_id: Option<String> = None;
    while let Some(tok) = t.next() {
        let (flag, inline) = split_eq(tok);
        match flag {
            "--limit" => {
                let raw = inline
                    .map(str::to_string)
                    .unwrap_or(t.take_value("--limit")?);
                limit = raw.parse().map_err(|_| CliError::InvalidInteger {
                    flag: "--limit",
                    value: raw,
                })?;
            }
            "--node-id" => {
                node_id = Some(
                    inline
                        .map(str::to_string)
                        .unwrap_or(t.take_value("--node-id")?),
                );
            }
            _ => return Err(CliError::UnexpectedArgument(tok.to_string())),
        }
    }
    Ok(Command::Hyperedges { limit, node_id })
}

fn parse_cypher(rest: &[String]) -> Result<Command, CliError> {
    let mut t = Tokens::new(rest);
    let query = take_positional(&mut t, "query")?;
    let mut params: Option<Value> = None;
    while let Some(tok) = t.next() {
        let (flag, inline) = split_eq(tok);
        match flag {
            "--params" => {
                let raw = inline
                    .map(str::to_string)
                    .unwrap_or(t.take_value("--params")?);
                let v = serde_json::from_str::<Value>(&raw).map_err(|_| CliError::InvalidJson {
                    flag: "--params",
                    value: raw.clone(),
                })?;
                params = Some(v);
            }
            _ => return Err(CliError::UnexpectedArgument(tok.to_string())),
        }
    }
    Ok(Command::Cypher { query, params })
}
