//! SHM-RS M7 A2A :8001 兼容层。
//!
//! 纯函数、零 socket、零 async、零 IO：7 路由 handler + 认证/体限中间件。
//! A2A 自身错误体形状 `{"detail"}`；工具/网关执行走 `GatewayBackend` trait 占位（`EchoBackend`），
//! 真实 :8001 socket 留 M7/M8 接线。

pub mod agent_card;
pub mod handlers;
pub mod middleware;
pub mod request;
pub mod response;

use serde_json::Value;

pub use request::A2aRequest;
pub use response::A2aResponse;

pub use handlers::ROUTES;
pub use middleware::{AUTH_401_BODY, MAX_UPLOAD_SIZE, body_size_limit, verify_auth};
pub use response::{fmt_f64, json_escape};

// ── 网关后端 trait（占位） ────────────────────────────────────────────

pub trait GatewayBackend {
    fn write_sensory(&self, content: &str, source: &str, namespace: Option<&str>) -> WriteResult;
    fn store_episode(&self, req: &StoreEpisodeInput) -> StoreResult;
    fn retrieve(&self, req: &RetrieveInput) -> RetrieveResult;
    fn search_vector(&self, req: &SearchInput) -> SearchResult;
    fn health(&self) -> HealthResult;
    fn trigger_dream(&self, mode: &str) -> DreamResult;
}

#[derive(Debug, Clone, PartialEq)]
pub struct WriteResult {
    pub record_id: String,
    pub buffer_usage: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StoreEpisodeInput {
    pub content: String,
    pub source: String,
    pub metadata: Option<Value>,
    pub namespace: Option<String>,
    pub force_promote: bool,
    pub visibility: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StoreResult {
    pub episode_id: String,
    pub status: String,
    pub tau_initial: f64,
    pub created_at: String,
    pub source: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RetrieveInput {
    pub query: String,
    pub top_k: i64,
    pub namespace: Option<String>,
    pub include_shared: bool,
    pub session_ts: Option<f64>,
    pub strategy: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RetrieveResult {
    pub query: String,
    pub strategy_used: String,
    pub results: Vec<RetrieveItem>,
    pub total_found: usize,
    pub latency_ms: f64,
    pub degraded: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RetrieveItem {
    pub node_id: String,
    pub content: String,
    pub score: f64,
    pub retrieval_level: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchInput {
    pub query: String,
    pub top_k: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchResult {
    pub query: String,
    pub results: Vec<SearchItem>,
    pub total_found: usize,
    pub latency_ms: f64,
    pub degraded: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SearchItem {
    pub node_id: String,
    pub content: String,
    pub score: f64,
    pub faiss_id: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HealthResult {
    pub status: String,
    pub graph_connected: bool,
    pub faiss_loaded: bool,
    pub dream_scheduler_running: bool,
    pub stats: Value,
    pub timestamp: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DreamResult {
    pub accepted: bool,
    pub message: String,
}

// ── 配置 ────────────────────────────────────────────────────────────

/// A2A 配置：`api_key = None` 表示不启用认证（`A2A_API_KEY` 未设）。
#[derive(Debug, Clone, PartialEq, Default)]
pub struct A2aConfig {
    pub api_key: Option<String>,
}

// ── EchoBackend 占位 ────────────────────────────────────────────────

/// 固定值占位后端（不接 shm-http/engine/store）。
pub struct EchoBackend;

impl GatewayBackend for EchoBackend {
    fn write_sensory(
        &self,
        _content: &str,
        _source: &str,
        _namespace: Option<&str>,
    ) -> WriteResult {
        WriteResult {
            record_id: "rec-0001".to_string(),
            buffer_usage: 0.42,
        }
    }

    fn store_episode(&self, req: &StoreEpisodeInput) -> StoreResult {
        StoreResult {
            episode_id: "ep-0001".to_string(),
            status: "ok".to_string(),
            tau_initial: 0.5,
            created_at: "2026-01-01T00:00:00Z".to_string(),
            source: req.source.clone(),
        }
    }

    fn retrieve(&self, req: &RetrieveInput) -> RetrieveResult {
        RetrieveResult {
            query: req.query.clone(),
            strategy_used: "hybrid".to_string(),
            results: vec![RetrieveItem {
                node_id: "n1".to_string(),
                content: "hello world".to_string(),
                score: 0.95,
                retrieval_level: "semantic".to_string(),
            }],
            total_found: 1,
            latency_ms: 12.34,
            degraded: false,
        }
    }

    fn search_vector(&self, req: &SearchInput) -> SearchResult {
        SearchResult {
            query: req.query.clone(),
            results: vec![SearchItem {
                node_id: "n1".to_string(),
                content: "hello world".to_string(),
                score: 0.95,
                faiss_id: 42,
            }],
            total_found: 1,
            latency_ms: 12.34,
            degraded: false,
        }
    }

    fn health(&self) -> HealthResult {
        HealthResult {
            status: "ok".to_string(),
            graph_connected: true,
            faiss_loaded: true,
            dream_scheduler_running: true,
            stats: Value::Object(Default::default()),
            timestamp: 1735689600.0,
        }
    }

    fn trigger_dream(&self, _mode: &str) -> DreamResult {
        DreamResult {
            accepted: true,
            message: "dream triggered".to_string(),
        }
    }
}

// ── 核心入口 ────────────────────────────────────────────────────────

/// 处理请求：中间件顺序 `verify_auth` → `body_size_limit` → route。
pub fn handle(req: A2aRequest, cfg: &A2aConfig, gw: &dyn GatewayBackend) -> A2aResponse {
    if let Some(key) = cfg.api_key.as_deref()
        && let Some(r) = verify_auth(&req, key)
    {
        return r;
    }
    if let Some(r) = body_size_limit(&req) {
        return r;
    }
    handlers::route(&req, gw)
}
