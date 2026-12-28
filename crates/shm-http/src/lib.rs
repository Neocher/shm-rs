//! SHM-RS M7 HTTP :8000 兼容层（纯函数 handler，不绑 socket、无异步运行时）。
//!
//! 实现 golden `http_contracts.json` 冻结的 12 个契约端点（字段/状态码/错误体全绿）。
//! 真实 :8000 socket 传输层留 M7/M8 接线（`handle(req, cfg, ctx)` 是唯一入口）。
//!
//! 中间件顺序：BodySize → Auth → RateLimit → Router（4xx/5xx 短路）。

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};

use shm_engine::PipelineOutcome;
use shm_model::SourceType;
use shm_retrieval::FusedItem;
use shm_store::IndexError;

pub mod embed;
pub mod handlers;
pub mod middleware;
pub mod request;
pub mod response;
pub mod router;
pub mod vector_search;
pub mod version;
pub mod whitelist;
pub mod writer;

pub use embed::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_EMBED_ENDPOINT, DEFAULT_READ_TIMEOUT, EMBED_DIM, Embed,
    EmbedError, FixedEmbedder, HttpEmbed,
};
pub use vector_search::{
    FlatVectorRetrievalBackend, LoadError, load_fixed_embedder, load_flat_index,
};

pub use middleware::{
    AuthConfig, BodySizeLimit, Clock, FixedClock, RateLimitConfig, RateLimiter, TokenInfo,
};
pub use request::HttpRequest;
pub use response::HttpResponse;
pub use version::{VERSION, VERSION_NAME};
pub use whitelist::{QueryBlock, validate_readonly_query};
pub use writer::{OverGraphWriterBackend, WriterOptions};

/// 节点存在性占位（restore/promote/audit 的 404 判定；真实 store 接 M7/M8）。
pub trait StoreBackend {
    fn node_exists(&self, id: &str) -> bool;
}

/// 检索占位（retrieve/search/query；真实 embedding/store 接 M7/M8）。
pub trait RetrievalBackend {
    fn retrieve(&self, query: &str) -> RetrieveResult;
    fn search_vector(&self, query: &str, limit: usize) -> Result<VectorResult, SearchError>;
}

/// vector search 错误（embed 失败 / 索引错误 → HTTP 503）。
#[derive(Debug)]
pub enum SearchError {
    /// query 向量来源失败（未知 key 等）。
    Embed(EmbedError),
    /// 索引错误（维度不匹配 / 非有限向量）。
    Index(IndexError),
}

impl fmt::Display for SearchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SearchError::Embed(e) => write!(f, "embed: {e}"),
            SearchError::Index(e) => write!(f, "index: {e}"),
        }
    }
}

impl std::error::Error for SearchError {}

/// 写请求输入（handler → writer；含落库 props 所需字段）。
#[derive(Debug, Clone, PartialEq)]
pub struct WriteInput {
    pub content: String,
    pub source: String,
    pub force_promote: bool,
    /// 解析后的来源类型（`shm_model::resolve_source_type` 结果；落库 props 用）。
    pub source_type: SourceType,
    /// 命名空间（缺省 `None` → props 落 `Null`）。
    pub namespace: Option<String>,
    /// 可见性（缺省 `"private"`，对齐 Python 默认）。
    pub visibility: String,
    /// metadata 原始 JSON 文本（缺省 `None` → props 落 `Null`）。
    pub metadata: Option<String>,
    /// 请求时间（`ctx.now()` 秒）。
    pub created_at: f64,
}

/// 写管线结果（handler 据此组装完整响应，不再硬编码 tau/ep_id）。
#[derive(Debug, Clone, PartialEq)]
pub struct WriteResult {
    pub outcome: PipelineOutcome,
    pub episode_id: String,
    pub tau_initial: f64,
}

/// 写入后端（测试可注入占位；真实实现见 [`OverGraphWriterBackend`]）。
pub trait WriterBackend {
    fn run_pipeline(&self, input: &WriteInput) -> WriteResult;
}

/// retrieve 结果（`results` 复用 shm-retrieval `FusedItem` 类型）。
#[derive(Debug, Clone)]
pub struct RetrieveResult {
    pub results: Vec<FusedItem>,
    pub degraded: bool,
    pub strategy: String,
}

/// vector search 结果。
#[derive(Debug, Clone)]
pub struct VectorResult {
    pub results: Vec<FusedItem>,
    pub faiss_id: u64,
}

/// 节点占位 store（`known` 集合内的 id 视为存在）。
#[derive(Debug, Default)]
pub struct InMemoryStoreBackend {
    pub known: BTreeSet<String>,
}

impl StoreBackend for InMemoryStoreBackend {
    fn node_exists(&self, id: &str) -> bool {
        self.known.contains(id)
    }
}

/// 检索占位（`results:[]`、`degraded:false`、`strategy:"auto"`、`faiss_id:0`）。
#[derive(Debug, Default)]
pub struct InMemoryRetrievalBackend;

impl RetrievalBackend for InMemoryRetrievalBackend {
    fn retrieve(&self, _query: &str) -> RetrieveResult {
        RetrieveResult {
            results: Vec::new(),
            degraded: false,
            strategy: "auto".to_string(),
        }
    }

    fn search_vector(&self, _query: &str, _limit: usize) -> Result<VectorResult, SearchError> {
        Ok(VectorResult {
            results: Vec::new(),
            faiss_id: 0,
        })
    }
}

/// 写入占位：`force_promote` → `Created`，否则注入的 `outcome`（默认 `Filtered`）。
/// 可注入 `BlockedByDefense{reason}` / `Error(...)` 触发 403/503。
///
/// `episode_id` 确定性单调（`ep:{source}:{seq}`）；`tau_initial` 与管线 `TauRegisterStep`
/// 同公式（`min(1.0, content_len/1000)`）。
#[derive(Debug)]
pub struct InMemoryWriterBackend {
    pub outcome: PipelineOutcome,
    counter: AtomicU64,
}

impl InMemoryWriterBackend {
    /// 指定默认 outcome（`force_promote` 仍会覆盖为 `Created`）。
    pub fn new(outcome: PipelineOutcome) -> Self {
        Self {
            outcome,
            counter: AtomicU64::new(0),
        }
    }
}

impl Default for InMemoryWriterBackend {
    fn default() -> Self {
        Self::new(PipelineOutcome::Filtered)
    }
}

impl WriterBackend for InMemoryWriterBackend {
    fn run_pipeline(&self, input: &WriteInput) -> WriteResult {
        let outcome = if input.force_promote {
            PipelineOutcome::Created
        } else {
            self.outcome.clone()
        };
        let seq = self.counter.fetch_add(1, Ordering::SeqCst) + 1;
        WriteResult {
            outcome,
            episode_id: format!("ep:{}:{}", input.source, seq),
            tau_initial: (input.content.len() as f64 / 1000.0).min(1.0),
        }
    }
}

/// 应用上下文（占位 backend + 注入时钟）。
pub struct AppContext {
    pub store: Box<dyn StoreBackend>,
    pub retrieval: Box<dyn RetrievalBackend>,
    pub writer: Box<dyn WriterBackend>,
    pub rate_limiter: RateLimiter,
}

impl AppContext {
    /// 当前时间（秒，来自注入时钟）。
    pub fn now(&self) -> u64 {
        self.rate_limiter.now()
    }
}

/// HTTP 配置（认证 / 限流 / 大小限制）。
pub struct HttpConfig {
    pub auth: AuthConfig,
    pub rate_limit: RateLimitConfig,
    pub body_size: BodySizeLimit,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            auth: AuthConfig {
                tokens: BTreeMap::new(),
                skip_paths: vec![
                    "/health".to_string(),
                    "/metrics".to_string(),
                    "/api/health".to_string(),
                    "/api/version".to_string(),
                ],
                dev_mode: false,
            },
            rate_limit: RateLimitConfig {
                window: 60,
                max: 100,
                retry_after: 60,
            },
            body_size: BodySizeLimit::default(),
        }
    }
}

/// 纯函数入口：BodySize → Auth → RateLimit → Router。
pub fn handle(req: HttpRequest, cfg: &HttpConfig, ctx: &AppContext) -> HttpResponse {
    // 1. BodySize（始终执行；413 先于 401）
    if let Some(resp) = middleware::body_size_error(&req, &cfg.body_size) {
        return resp;
    }
    // 2. Auth + RateLimit（dev_mode / skip_paths → 跳过两者；401 先于 429）
    if !middleware::skip_auth(&req, &cfg.auth) {
        if let Some(resp) = middleware::auth_error(&req, &cfg.auth) {
            return resp;
        }
        if let Some(resp) = middleware::rate_limit_error(&req.client_ip, &ctx.rate_limiter) {
            return resp;
        }
    }
    // 3. Router
    router::dispatch(&req, ctx)
}

/// 便捷构造：单一 admin token + 默认配置 + 空后端 + 注入时钟。
pub fn test_context(clock: Rc<dyn Clock>) -> AppContext {
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(FlatVectorRetrievalBackend::empty(512)),
        writer: Box::new(InMemoryWriterBackend::default()),
        rate_limiter: RateLimiter::new(
            RateLimitConfig {
                window: 60,
                max: 100,
                retry_after: 60,
            },
            clock,
        ),
    }
}
