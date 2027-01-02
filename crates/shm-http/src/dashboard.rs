//! 仪表盘：`/dashboard` 页面 + `/dashboard/api/{overview,memories,dreams,logs}`。
//!
//! 页面内嵌（离线可用，无外部脚本）；所有数字取不到时为 `null`，不用 0 冒充。

use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use serde_json::{Value, json};
use shm_store::{NodeLabel, PropValue, Props, StoreError};
use shm_store_overgraph::OverGraphStore;

use crate::request::HttpRequest;
use crate::response::{HttpResponse, json_escape};
use crate::sidecar::dream_source::prop_truthy;
use crate::{AppContext, VERSION};

const PAGE: &str = include_str!("dashboard.html");
const MAX_LIMIT: usize = 500;
const MAX_LINES: usize = 1000;
const MAX_LOG_FILES: usize = 5;
const LOG_LINE_CHARS: usize = 500;
const TAIL_BYTES_CAP: u64 = 4 * 1024 * 1024;
const SCAN_PAGE: usize = 1_000;

/// 启动时读一次的配置。
#[derive(Debug, Clone, Default)]
pub struct DashboardConfig {
    /// `SHM_DASHBOARD_API_KEY`；`None` = 不鉴权。
    pub api_key: Option<String>,
    pub log_dir: PathBuf,
}

static CONFIG: OnceLock<DashboardConfig> = OnceLock::new();

pub fn init(cfg: DashboardConfig) -> bool {
    CONFIG.set(cfg).is_ok()
}

fn config() -> &'static DashboardConfig {
    CONFIG.get_or_init(DashboardConfig::default)
}

/// 概览用的三个真实计数（不含已归档记忆）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    pub memories: usize,
    pub hyperedges: usize,
    pub communities: usize,
}

/// 记忆列表的一行。
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryRow {
    pub id: String,
    pub content: String,
    pub source: String,
    pub created_at: f64,
    pub tau: Option<f64>,
}

fn prop_str<'a>(p: &'a Props, k: &str) -> Option<&'a str> {
    match p.get(k) {
        Some(PropValue::Str(s)) => Some(s),
        _ => None,
    }
}

fn prop_f64(p: &Props, k: &str) -> Option<f64> {
    match p.get(k) {
        Some(PropValue::Float(f)) => Some(*f),
        Some(PropValue::Int(i)) => Some(*i as f64),
        _ => None,
    }
}

/// 未归档记忆的 (created_at, key)，新的在前。只留排序键，不把全部内容读进内存。
fn live_keys(store: &OverGraphStore) -> Result<Vec<(f64, String)>, StoreError> {
    let mut keys = Vec::new();
    let mut after = None;
    loop {
        let (rows, next) =
            store.get_nodes_by_label_page(NodeLabel::EpisodeNode, SCAN_PAGE, after)?;
        keys.extend(
            rows.into_iter()
                .filter(|(_, p)| !prop_truthy(p, "archived"))
                .map(|(k, p)| (prop_f64(&p, "created_at").unwrap_or(0.0), k)),
        );
        match next {
            Some(c) => after = Some(c),
            None => break,
        }
    }
    keys.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    Ok(keys)
}

pub(crate) fn store_counts(store: &OverGraphStore) -> Result<Counts, StoreError> {
    Ok(Counts {
        memories: live_keys(store)?.len(),
        hyperedges: store.count_nodes(Some(NodeLabel::HyperedgeNode))?,
        communities: store.count_nodes(Some(NodeLabel::CommunityNode))?,
    })
}

pub(crate) fn store_memories(
    store: &OverGraphStore,
    offset: usize,
    limit: usize,
) -> Result<(usize, Vec<MemoryRow>), StoreError> {
    let keys = live_keys(store)?;
    let total = keys.len();
    let page: Vec<String> = keys
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|(_, k)| k)
        .collect();
    let nodes = store.get_nodes_batch(NodeLabel::EpisodeNode, &page)?;
    let rows = page
        .iter()
        .zip(nodes)
        .filter_map(|(k, n)| n.map(|(_, p)| (k, p)))
        .map(|(k, p)| MemoryRow {
            id: prop_str(&p, "id").unwrap_or(k).to_string(),
            content: prop_str(&p, "content")
                .unwrap_or("")
                .chars()
                .take(200)
                .collect(),
            source: prop_str(&p, "source").unwrap_or("").to_string(),
            created_at: prop_f64(&p, "created_at").unwrap_or(0.0),
            tau: prop_f64(&p, "tau_initial"),
        })
        .collect();
    Ok((total, rows))
}

fn error(status: u16, msg: &str) -> HttpResponse {
    HttpResponse::json(status, format!("{{\"detail\":\"{}\"}}", json_escape(msg)))
}

fn constant_time_eq(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .fold(0u8, |acc, (x, y)| acc | (x ^ y))
            == 0
}

fn auth_error(req: &HttpRequest, cfg: &DashboardConfig) -> Option<HttpResponse> {
    let key = cfg.api_key.as_deref()?;
    let given = req
        .get_header("x-api-key")
        .filter(|v| !v.is_empty())
        .or_else(|| req.query_param("api_key"))
        .unwrap_or("");
    if constant_time_eq(given, key) {
        None
    } else {
        Some(error(
            401,
            "Invalid or missing dashboard API key. Set via SHM_DASHBOARD_API_KEY env var.",
        ))
    }
}

/// 整数查询参数：缺省 → `default`；非整数 / 越界 → 422。
fn int_param(
    req: &HttpRequest,
    name: &str,
    default: usize,
    min: usize,
    max: usize,
) -> Result<usize, HttpResponse> {
    match req.query_param(name) {
        None => Ok(default),
        Some(raw) => match raw.parse::<usize>() {
            Ok(n) if (min..=max).contains(&n) => Ok(n),
            _ => Err(error(
                422,
                &format!("{name} must be an integer in [{min}, {max}]"),
            )),
        },
    }
}

fn guarded(
    req: &HttpRequest,
    cfg: &DashboardConfig,
    run: impl FnOnce() -> HttpResponse,
) -> HttpResponse {
    auth_error(req, cfg).unwrap_or_else(run)
}

/// 路由入口：按路径分派到对应页面/接口（配置取启动时读入的那份）。
pub fn serve(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    serve_with(req, ctx, config())
}

pub fn serve_with(req: &HttpRequest, ctx: &AppContext, cfg: &DashboardConfig) -> HttpResponse {
    guarded(req, cfg, || match req.path.as_str() {
        "/dashboard" => page(),
        "/dashboard/api/overview" => overview(ctx),
        "/dashboard/api/memories" => memories(req, ctx),
        "/dashboard/api/dreams" => dreams(req, ctx),
        "/dashboard/api/logs" => logs(req, cfg),
        _ => error(404, "Not Found"),
    })
}

fn ok(body: Value) -> HttpResponse {
    HttpResponse::json(200, body.to_string())
}

fn page() -> HttpResponse {
    {
        HttpResponse::text(
            200,
            PAGE.replace("__SHM_VERSION__", &json_escape(VERSION)),
            "text/html; charset=utf-8",
        )
    }
}

fn overview(ctx: &AppContext) -> HttpResponse {
    {
        let Some(counts) = ctx.store.dashboard_counts() else {
            return error(503, "store unavailable");
        };
        let snap = ctx.dream.snapshot();
        let dream_status = if !ctx.dream.is_available() {
            "inactive"
        } else if snap.running {
            "running"
        } else {
            "idle"
        };
        ok(json!({
            "timestamp": ctx.now() as f64,
            "graphlite_connected": true,
            "encoder_loaded": null,
            "memory_count": counts.memories,
            "faiss_size": null,
            "faiss_dim": null,
            "dream_status": dream_status,
            "dream_run_count": snap.run_count,
            "last_dream": snap.last_dream_time.filter(|t| *t > 0.0),
            "hyperedge_count": counts.hyperedges,
            "community_count": counts.communities,
            "retrieval_trend": [],
        }))
    }
}

fn memories(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    {
        let limit = match int_param(req, "limit", 50, 1, MAX_LIMIT) {
            Ok(n) => n,
            Err(r) => return r,
        };
        let offset = match int_param(req, "offset", 0, 0, usize::MAX >> 1) {
            Ok(n) => n,
            Err(r) => return r,
        };
        let Some((total, rows)) = ctx.store.dashboard_memories(offset, limit) else {
            return error(503, "store unavailable");
        };
        let items: Vec<Value> = rows
            .iter()
            .map(|r| json!({"id": r.id, "content": r.content, "source": r.source, "created_at": r.created_at, "tau": r.tau}))
            .collect();
        ok(json!({"items": items, "total": total, "limit": limit, "offset": offset}))
    }
}

fn dreams(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    {
        let limit = match int_param(req, "limit", 20, 1, MAX_LIMIT) {
            Ok(n) => n,
            Err(r) => return r,
        };
        let candidates: Vec<Value> = ctx
            .candidates
            .list(limit)
            .iter()
            .map(|c| {
                json!({
                    "dream_id": c.dream_id,
                    "created_at": c.created_at,
                    "trigger_mode": c.trigger_mode,
                    "community_count": c.community_count,
                    "prune_count": c.prune_count,
                    "conflict_count": c.conflict_count,
                    "stats": c.stats,
                })
            })
            .collect();
        let snap = ctx.dream.snapshot();
        ok(json!({
            "total": candidates.len(),
            "candidates": candidates,
            "current": {
                "running": snap.running,
                "run_count": snap.run_count,
                "last_dream_time": snap.last_dream_time.filter(|t| *t > 0.0),
            },
        }))
    }
}

/// 文件末尾至多 `n` 行；最多读 [`TAIL_BYTES_CAP`] 字节，从不整文件读入。
fn tail_lines(path: &Path, n: usize) -> std::io::Result<Vec<String>> {
    let mut file = std::fs::File::open(path)?;
    let len = file.metadata()?.len();
    let mut buf: Vec<u8> = Vec::new();
    let mut pos = len;
    while pos > 0
        && (len - pos) < TAIL_BYTES_CAP
        && buf.iter().filter(|b| **b == b'\n').count() <= n
    {
        let step = pos.min(64 * 1024);
        pos -= step;
        file.seek(SeekFrom::Start(pos))?;
        let mut chunk = vec![0u8; step as usize];
        file.read_exact(&mut chunk)?;
        chunk.extend_from_slice(&buf);
        buf = chunk;
    }
    let text = String::from_utf8_lossy(&buf);
    let mut lines: Vec<&str> = text.split('\n').collect();
    if pos > 0 && !lines.is_empty() {
        lines.remove(0);
    }
    let kept: Vec<String> = lines
        .into_iter()
        .map(|l| l.trim_end_matches('\r'))
        .filter(|l| !l.is_empty())
        .map(str::to_string)
        .collect();
    let skip = kept.len().saturating_sub(n);
    Ok(kept.into_iter().skip(skip).collect())
}

fn newest_logs(dir: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut files: Vec<(std::time::SystemTime, PathBuf)> = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "log")
            && let Ok(meta) = std::fs::metadata(&path)
            && meta.is_file()
        {
            files.push((meta.modified().unwrap_or(std::time::UNIX_EPOCH), path));
        }
    }
    files.sort_by(|a, b| b.0.cmp(&a.0));
    Ok(files
        .into_iter()
        .take(MAX_LOG_FILES)
        .map(|(_, p)| p)
        .collect())
}

fn logs(req: &HttpRequest, cfg: &DashboardConfig) -> HttpResponse {
    {
        let lines = match int_param(req, "lines", 100, 1, usize::MAX >> 1) {
            Ok(n) => n.min(MAX_LINES),
            Err(r) => return r,
        };
        let files = match newest_logs(&cfg.log_dir) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return error(503, &format!("log dir unreadable: {e}")),
        };
        let mut entries: Vec<Value> = Vec::new();
        for path in files {
            let name = path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            match tail_lines(&path, lines) {
                Ok(ls) => entries.extend(ls.into_iter().map(|l| {
                    json!({"message": l.chars().take(LOG_LINE_CHARS).collect::<String>(), "source": name})
                })),
                Err(e) => entries.push(json!({"message": format!("Error reading {name}: {e}"), "source": "error"})),
            }
        }
        let total = entries.len();
        entries.truncate(lines);
        ok(json!({"logs": entries, "total": total}))
    }
}
