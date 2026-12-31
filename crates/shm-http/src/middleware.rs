//! 认证 / 限流 / 大小限制 三层纯函数中间件（可注入时钟，零真实时间 → 无 flaky）。

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::request::HttpRequest;
use crate::response::HttpResponse;

/// 可注入时钟（秒级单调，`FixedClock` 测试用）。
pub trait Clock: std::fmt::Debug + Send + Sync {
    fn now(&self) -> u64;
}

/// 固定时钟（`AtomicU64`，`&self` 可推进、跨线程安全；`set`/`advance` 语义不变）。
#[derive(Debug)]
pub struct FixedClock {
    t: AtomicU64,
}

impl FixedClock {
    pub fn new(t: u64) -> Self {
        Self {
            t: AtomicU64::new(t),
        }
    }

    pub fn set(&self, t: u64) {
        self.t.store(t, Ordering::SeqCst);
    }

    pub fn advance(&self, d: u64) {
        self.t
            .store(self.t.load(Ordering::SeqCst) + d, Ordering::SeqCst);
    }
}

impl Clock for FixedClock {
    fn now(&self) -> u64 {
        self.t.load(Ordering::SeqCst)
    }
}

/// 系统时钟（`SystemTime` 秒级；`OverGraphStoreBackend` 健康统计缓存默认时钟）。
///
/// D1：整秒粒度（`as_secs()`）vs Python `time.time()` 亚秒；TTL 判定 `<5` 语义一致。
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0)
    }
}

/// token 元信息（scope）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenInfo {
    pub scope: String,
}

/// 认证配置（`skip_paths` 命中或 `dev_mode` → 跳过认证与限流）。
#[derive(Debug, Clone)]
pub struct AuthConfig {
    pub tokens: BTreeMap<String, TokenInfo>,
    pub skip_paths: Vec<String>,
    pub dev_mode: bool,
}

/// 限流配置（滑动窗口秒 / 窗口内最大请求数 / 超限 Retry-After 秒）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimitConfig {
    pub window: u64,
    pub max: u32,
    pub retry_after: u64,
}

/// 请求体大小限制（默认 8MB，对齐 Python `SHM_MAX_BODY`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BodySizeLimit {
    pub max_body: usize,
}

impl Default for BodySizeLimit {
    fn default() -> Self {
        Self {
            max_body: 8 * 1024 * 1024,
        }
    }
}

/// 滑动窗口限流器（`Mutex` 内部可变状态，`check` 记录命中时间戳；跨线程一致，R9-6 W9）。
#[derive(Debug)]
pub struct RateLimiter {
    config: RateLimitConfig,
    clock: Arc<dyn Clock>,
    /// R9-11：构造时刻（秒，同注入时钟）→ `/health` `uptime_seconds` 起点。
    started_at: u64,
    hits: Mutex<BTreeMap<String, VecDeque<u64>>>,
}

impl RateLimiter {
    pub fn new(config: RateLimitConfig, clock: Arc<dyn Clock>) -> Self {
        // R9-11：签名不变；起点在构造时取注入时钟（生产 ≈ 进程启动）。
        let started_at = clock.now();
        Self {
            config,
            clock,
            started_at,
            hits: Mutex::new(BTreeMap::new()),
        }
    }

    /// 当前时间（秒；健康时间戳 / `created_at` 也走此注入时钟）。
    pub fn now(&self) -> u64 {
        self.clock.now()
    }

    /// 运行时长（秒；自构造时刻起；时钟回退时钳 0）。
    pub fn uptime(&self) -> u64 {
        self.now().saturating_sub(self.started_at)
    }

    pub fn retry_after(&self) -> u64 {
        self.config.retry_after
    }

    /// 滑动窗口计数：`true` = 放行（并记录本次命中），`false` = 超限。
    pub fn check(&self, ip: &str) -> bool {
        let now = self.clock.now();
        let mut hits = self
            .hits
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let q = hits.entry(ip.to_string()).or_default();
        while q
            .front()
            .is_some_and(|t| now.saturating_sub(*t) >= self.config.window)
        {
            q.pop_front();
        }
        if q.len() >= self.config.max as usize {
            return false;
        }
        q.push_back(now);
        true
    }
}

/// 请求体大小校验（`Content-Length` 超限 / 非法 / 负）。
/// 返回 `Some` 短路响应（413/400），否则 `None` 放行。
pub fn body_size_error(req: &HttpRequest, limit: &BodySizeLimit) -> Option<HttpResponse> {
    let cl = req.get_header("content-length")?;
    let cl = cl.trim();
    match cl.parse::<i64>() {
        Err(_) => Some(HttpResponse::json(
            400,
            format!(
                "{{\"error\":\"bad_request\",\"detail\":\"Invalid Content-Length: {}\"}}",
                repr_str(cl)
            ),
        )),
        Ok(n) if n < 0 => Some(HttpResponse::json(
            400,
            format!(
                "{{\"error\":\"bad_request\",\"detail\":\"Invalid Content-Length: {}\"}}",
                repr_str(cl)
            ),
        )),
        Ok(n) if (n as usize) > limit.max_body => Some(HttpResponse::json(
            413,
            format!(
                "{{\"error\":\"request_too_large\",\"detail\":\"Max body size: {} bytes\"}}",
                limit.max_body
            ),
        )),
        Ok(_) => None,
    }
}

/// 浏览器跨站请求防护。命令行、SDK、MCP 客户端不发 `Origin`，不受影响。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OriginPolicy {
    /// 允许的 `Origin`；含 `"*"` → 不校验 `Origin`。
    pub allowed: Vec<String>,
    /// 只监听回环地址时为真：`Host` 也必须是本机名或 `allowed` 里的主机，防 DNS 重绑定
    /// （恶意域名解析到 127.0.0.1 后，浏览器会把请求当作同源）。
    pub loopback_only: bool,
}

impl Default for OriginPolicy {
    fn default() -> Self {
        Self {
            allowed: vec![
                "http://127.0.0.1:8000".to_string(),
                "http://localhost:8000".to_string(),
            ],
            loopback_only: true,
        }
    }
}

/// 监听地址是否只对本机开放。
pub fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// `host[:port]` → `host`（IPv6 保留方括号）。
fn host_name(authority: &str) -> &str {
    match authority.rsplit_once(':') {
        Some((host, port)) if !port.contains(']') => host,
        _ => authority,
    }
}

/// `Origin` / `Host` 校验：`Some` 短路 403，`None` 放行。缺头放行（非浏览器客户端）。
pub fn origin_error(req: &HttpRequest, policy: &OriginPolicy) -> Option<HttpResponse> {
    let deny = |detail: &str| {
        Some(HttpResponse::json(
            403,
            format!("{{\"error\":\"forbidden_origin\",\"detail\":\"{detail}\"}}"),
        ))
    };
    let host = req.get_header("host").unwrap_or("").trim();
    if policy.loopback_only && !host.is_empty() {
        let name = host_name(host);
        let listed = policy.allowed.iter().any(|o| {
            o.split_once("://")
                .is_some_and(|(_, a)| host_name(a.trim_end_matches('/')).eq_ignore_ascii_case(name))
        });
        if !is_loopback_host(name) && !listed {
            return deny("Host not allowed");
        }
    }
    let origin = req.get_header("origin").map(str::trim)?;
    let listed = policy
        .allowed
        .iter()
        .any(|o| o == "*" || o.trim_end_matches('/').eq_ignore_ascii_case(origin));
    // 同源只在 `Host` 已核实为本机时才可信。
    let same_origin = policy.loopback_only
        && !host.is_empty()
        && origin.eq_ignore_ascii_case(&format!("http://{host}"));
    if listed || same_origin {
        None
    } else {
        deny("Origin not allowed")
    }
}

/// 认证校验：`Some` 短路 401/403，`None` 放行。
/// `dev_mode` / `skip_paths` 命中 → 放行（调用方据此决定是否也跳过限流）。
pub fn auth_error(req: &HttpRequest, cfg: &AuthConfig) -> Option<HttpResponse> {
    if cfg.dev_mode {
        return None;
    }
    if cfg.skip_paths.iter().any(|p| p == &req.path) {
        return None;
    }
    let auth = req.get_header("authorization").unwrap_or("");
    let token = auth.strip_prefix("Bearer ").unwrap_or("").trim();
    if token.is_empty() {
        return Some(HttpResponse::json(401, "{\"error\":\"unauthorized\"}"));
    }
    // 未知 token 必须 401（原先 `cfg.tokens.get(token)?` 在 `Option` 上 `?` 会返回 `None`
    // = 放行，等于「任何伪造 Bearer 串都通过鉴权」；R3-13 #8 要求带错误 token → 401）。
    let info = match cfg.tokens.get(token) {
        Some(info) => info,
        None => return Some(HttpResponse::json(401, "{\"error\":\"unauthorized\"}")),
    };
    let safe = matches!(req.method.as_str(), "GET" | "HEAD" | "OPTIONS");
    if info.scope != "admin" && !safe {
        return Some(HttpResponse::json(
            403,
            format!(
                "{{\"error\":\"insufficient_scope\",\"required\":\"admin scope for write operations\",\"got\":\"{}\"}}",
                crate::response::json_escape(&info.scope)
            ),
        ));
    }
    None
}

/// 是否应跳过认证与限流（dev_mode / skip_paths）。
pub fn skip_auth(req: &HttpRequest, cfg: &AuthConfig) -> bool {
    cfg.dev_mode || cfg.skip_paths.iter().any(|p| p == &req.path)
}

/// 限流校验：`Some` 短路 429，`None` 放行。
pub fn rate_limit_error(ip: &str, limiter: &RateLimiter) -> Option<HttpResponse> {
    if limiter.check(ip) {
        None
    } else {
        Some(
            HttpResponse::json(429, "{\"error\":\"rate_limit_exceeded\"}")
                .with_header("Retry-After", limiter.retry_after().to_string()),
        )
    }
}

/// 近似 Python `!r`（repr）：单引号包裹，转义 `\` / `'` / 控制字符。
/// 测试覆盖 "abc" / "-1" 两形；golden 只锁 `{"error":...}` 形状，不锁精确 repr。
fn repr_str(s: &str) -> String {
    let mut out = String::from("'");
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\x{:02x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('\'');
    out
}
