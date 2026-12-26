//! SHM-RS M7 ACP :8770 兼容层。
//!
//! 纯函数、零 socket、零 async、零 IO：3 action 的 `/action/<name>` 分发。
//! ACP 自身错误体形状 `{"status":"error",...}`（既非 `{"error"}` 也非 `{"detail"}`）；
//! 缺参/失败 HTTP 恒 200，业务错误在 body；未知 action → 404、缺 `{"params"}` 包裹 → 400。
//! 工具/网关执行走 `GatewayBackend` trait 占位（`EchoBackend`），真实 :8770 socket 留 M7/M8 接线。

pub mod dispatch;
pub mod handlers;
pub mod request;
pub mod response;

use serde_json::Value;

pub use request::AcpRequest;
pub use response::AcpResponse;

pub use dispatch::ACTIONS;
pub use response::{fmt_f64, json_escape};

// ── 网关后端 trait（占位，可失败） ────────────────────────────────────

pub trait GatewayBackend {
    fn write_sensory(
        &self,
        content: &str,
        source: &str,
        namespace: Option<&str>,
    ) -> Result<WriteResult, String>;
    fn retrieve(&self, req: &RetrieveInput) -> Result<RetrieveResult, String>;
    fn health(&self) -> Result<HealthResult, String>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct WriteResult {
    pub record_id: String,
    pub buffer_usage: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RetrieveInput {
    pub query: String,
    pub top_k: i64,
    pub namespace: Option<String>,
    pub session_ts: Option<f64>,
    pub strategy: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RetrieveResult {
    pub query: String,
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
pub struct HealthResult {
    pub health_status: String,
    pub graph_connected: bool,
    pub faiss_loaded: bool,
    pub dream_scheduler_running: bool,
    pub stats: Value,
}

// ── EchoBackend 占位（可注入失败） ────────────────────────────────────

/// 固定值占位后端；`fail` 记录要失败（返回 Err）的 action 名。
#[derive(Debug, Default)]
pub struct EchoBackend {
    pub fail: Vec<String>,
}

impl EchoBackend {
    pub fn new() -> Self {
        Self { fail: vec![] }
    }

    /// 使指定 action 返回后端异常（WRITE_FAILED / RETRIEVE_FAILED / HEALTH_FAILED）。
    pub fn fail(mut self, action: &str) -> Self {
        self.fail.push(action.to_string());
        self
    }
}

impl GatewayBackend for EchoBackend {
    fn write_sensory(
        &self,
        _content: &str,
        _source: &str,
        _namespace: Option<&str>,
    ) -> Result<WriteResult, String> {
        if self.fail.iter().any(|a| a == "shm:write") {
            return Err("boom".to_string());
        }
        Ok(WriteResult {
            record_id: "rec-acp".to_string(),
            buffer_usage: 0.42,
        })
    }

    fn retrieve(&self, req: &RetrieveInput) -> Result<RetrieveResult, String> {
        if self.fail.iter().any(|a| a == "shm:retrieve") {
            return Err("boom".to_string());
        }
        Ok(RetrieveResult {
            query: req.query.clone(),
            results: vec![RetrieveItem {
                node_id: "n1".to_string(),
                content: "hello".to_string(),
                score: 0.9,
                retrieval_level: "semantic".to_string(),
            }],
            total_found: 1,
            latency_ms: 9.99,
            degraded: false,
        })
    }

    fn health(&self) -> Result<HealthResult, String> {
        if self.fail.iter().any(|a| a == "shm:health") {
            return Err("boom".to_string());
        }
        Ok(HealthResult {
            health_status: "ok".to_string(),
            graph_connected: true,
            faiss_loaded: true,
            dream_scheduler_running: true,
            stats: Value::Object(Default::default()),
        })
    }
}

// ── 核心入口 ────────────────────────────────────────────────────────

/// 处理请求：缺 `{"params"}` 包裹 → 400；否则按 action 分发。
pub fn handle(req: AcpRequest, gw: &dyn GatewayBackend) -> AcpResponse {
    let Some(params) = req.params.as_ref() else {
        return AcpResponse::json(400, r#"{"status":"error","message":"Missing params"}"#);
    };
    dispatch::dispatch(&req.action, params, gw)
}
