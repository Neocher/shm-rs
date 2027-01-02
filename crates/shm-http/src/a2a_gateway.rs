//! A2A 网关挂在主端口：7 条 `/memory/*` 路由 + AgentCard，后端直接复用主路由 handler。

use std::sync::OnceLock;
use std::time::Instant;

use serde_json::{Value, json};
pub use shm_a2a::A2aConfig;
use shm_a2a::{
    A2aRequest, DreamResult, GatewayBackend, GatewayError, GatewayResult, HealthResult,
    RetrieveInput, RetrieveItem, RetrieveResult, SearchInput, SearchItem, SearchResult,
    StoreEpisodeInput, StoreResult, WriteResult,
};

use crate::AppContext;
use crate::handlers;
use crate::request::HttpRequest;
use crate::response::HttpResponse;

/// `top_k` 与主路由 `/memories/retrieve`、`/search/vector` 同一上下限。
const TOP_K_RANGE: std::ops::RangeInclusive<i64> = 1..=200;

static CONFIG: OnceLock<A2aConfig> = OnceLock::new();

/// 启动时设置一次（密钥、对外地址、版本）；重复设置返回 `false`。
pub fn init(cfg: A2aConfig) -> bool {
    CONFIG.set(cfg).is_ok()
}

fn config() -> &'static A2aConfig {
    CONFIG.get_or_init(A2aConfig::default)
}

/// 7 条路由共用的入口。
pub fn serve(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    serve_with(req, ctx, config())
}

pub fn serve_with(req: &HttpRequest, ctx: &AppContext, cfg: &A2aConfig) -> HttpResponse {
    let Ok(body) = String::from_utf8(req.body.clone()) else {
        return HttpResponse::json(422, r#"{"detail":"request body must be UTF-8"}"#);
    };
    let a2a = A2aRequest {
        method: req.method.clone(),
        path: req.path.clone(),
        headers: req.headers.clone(),
        body,
    };
    let resp = shm_a2a::handle(a2a, cfg, &AppGateway { ctx });
    HttpResponse::json(resp.status, resp.body)
}

struct AppGateway<'a> {
    ctx: &'a AppContext,
}

type Handler = fn(&HttpRequest, &AppContext) -> HttpResponse;

fn detail_of(v: &Value, fallback: &str) -> String {
    if let Some(s) = v.get("detail").and_then(Value::as_str) {
        return s.to_string();
    }
    match (
        v.get("error").and_then(Value::as_str),
        v.get("reason").and_then(Value::as_str),
    ) {
        (Some(e), Some(r)) => format!("{e}: {r}"),
        (Some(e), None) => e.to_string(),
        _ => fallback.to_string(),
    }
}

impl AppGateway<'_> {
    /// 调主路由 handler；非 200 原样变成 `GatewayError`。
    fn call(
        &self,
        handler: Handler,
        method: &str,
        path: &str,
        body: Value,
    ) -> GatewayResult<Value> {
        let req = HttpRequest::new(method, path).json(&body.to_string());
        let resp = handler(&req, self.ctx);
        let v: Value = serde_json::from_str(&resp.body).unwrap_or(Value::Null);
        if resp.status == 200 {
            Ok(v)
        } else {
            Err(GatewayError::new(
                resp.status,
                detail_of(&v, "request failed"),
            ))
        }
    }

    fn write(&self, handler: Handler, path: &str, body: Value) -> GatewayResult<Value> {
        let v = self.call(handler, "POST", path, body)?;
        match v.get("status").and_then(Value::as_str) {
            Some("rejected_credential") => Err(GatewayError::new(
                400,
                "Content rejected: credential-like pattern detected",
            )),
            _ => Ok(v),
        }
    }
}

fn check_top_k(top_k: i64) -> GatewayResult<()> {
    if TOP_K_RANGE.contains(&top_k) {
        Ok(())
    } else {
        Err(GatewayError::new(
            422,
            "top_k must be an integer between 1 and 200",
        ))
    }
}

fn str_of(v: &Value, key: &str) -> String {
    v.get(key).and_then(Value::as_str).unwrap_or("").to_string()
}

fn f64_of(v: &Value, key: &str) -> f64 {
    v.get(key).and_then(Value::as_f64).unwrap_or(0.0)
}

fn ms_since(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

impl GatewayBackend for AppGateway<'_> {
    fn write_sensory(
        &self,
        content: &str,
        source: &str,
        namespace: Option<&str>,
    ) -> GatewayResult<WriteResult> {
        let mut body = json!({ "content": content, "source": source });
        if let Some(ns) = namespace {
            body["namespace"] = json!(ns);
        }
        let v = self.write(handlers::write_sensory, "/memories/sensory", body)?;
        if v.get("status").and_then(Value::as_str) != Some("created") {
            return Err(GatewayError::new(
                409,
                format!("not stored: write status {}", str_of(&v, "status")),
            ));
        }
        Ok(WriteResult {
            record_id: str_of(&v, "episode_id"),
            buffer_usage: 0,
        })
    }

    fn store_episode(&self, req: &StoreEpisodeInput) -> GatewayResult<StoreResult> {
        let mut body = json!({
            "content": req.content,
            "source": req.source,
            "force_promote": req.force_promote,
            "visibility": req.visibility,
        });
        if let Some(ns) = &req.namespace {
            body["namespace"] = json!(ns);
        }
        if let Some(m) = &req.metadata {
            body["metadata"] = m.clone();
        }
        let v = self.write(handlers::write_episodes, "/memories/episodes", body)?;
        Ok(StoreResult {
            episode_id: str_of(&v, "episode_id"),
            status: str_of(&v, "status"),
            tau_initial: f64_of(&v, "tau_initial"),
            created_at: f64_of(&v, "created_at"),
            source: str_of(&v, "source"),
        })
    }

    fn retrieve(&self, req: &RetrieveInput) -> GatewayResult<RetrieveResult> {
        check_top_k(req.top_k)?;
        let mut body = json!({
            "query": req.query,
            "top_k": req.top_k,
            "include_shared": req.include_shared,
        });
        if let Some(ns) = &req.namespace {
            body["namespace"] = json!(ns);
        }
        if let Some(ts) = req.session_ts {
            body["session_ts"] = json!(ts);
        }
        if let Some(s) = &req.strategy {
            body["strategy"] = json!(s);
        }
        let start = Instant::now();
        let v = self.call(handlers::retrieve, "POST", "/memories/retrieve", body)?;
        let results: Vec<RetrieveItem> = v["results"]
            .as_array()
            .map(|a| {
                a.iter()
                    .map(|it| RetrieveItem {
                        node_id: str_of(it, "node_id"),
                        content: str_of(it, "content"),
                        score: f64_of(it, "score"),
                        retrieval_level: str_of(it, "retrieval_level"),
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(RetrieveResult {
            query: req.query.clone(),
            strategy_used: str_of(&v, "strategy"),
            total_found: results.len(),
            results,
            latency_ms: ms_since(start),
            degraded: v["degraded"].as_bool().unwrap_or(false),
        })
    }

    fn search_vector(&self, req: &SearchInput) -> GatewayResult<SearchResult> {
        check_top_k(req.top_k)?;
        let body = json!({ "query": req.query, "limit": req.top_k });
        let start = Instant::now();
        let v = self.call(handlers::search_vector, "POST", "/search/vector", body)?;
        let results: Vec<SearchItem> = v["results"]
            .as_array()
            .map(|a| {
                a.iter()
                    .map(|it| SearchItem {
                        node_id: str_of(it, "node_id"),
                        content: str_of(it, "content"),
                        score: f64_of(it, "score"),
                        faiss_id: it.get("faiss_id").and_then(Value::as_i64).unwrap_or(0),
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(SearchResult {
            query: req.query.clone(),
            total_found: results.len(),
            results,
            latency_ms: ms_since(start),
            degraded: false,
        })
    }

    fn health(&self) -> GatewayResult<HealthResult> {
        let v = self.call(handlers::health, "GET", "/health", Value::Null)?;
        let connected = v["graph_connected"].as_bool().unwrap_or(false);
        Ok(HealthResult {
            status: if connected {
                str_of(&v, "status")
            } else {
                "degraded".to_string()
            },
            graph_connected: connected,
            faiss_loaded: v["faiss_loaded"].as_bool().unwrap_or(false),
            dream_scheduler_running: v["dream_scheduler_running"].as_bool().unwrap_or(false),
            stats: v["stats"].clone(),
            timestamp: f64_of(&v, "timestamp"),
        })
    }

    fn trigger_dream(&self, _mode: &str) -> GatewayResult<DreamResult> {
        match handlers::trigger_dream(self.ctx) {
            Ok((true, _)) => Ok(DreamResult {
                accepted: true,
                message: "Dream triggered successfully".to_string(),
            }),
            Ok((false, _)) => Ok(DreamResult {
                accepted: false,
                message: "Dream already running".to_string(),
            }),
            Err(resp) => {
                let v: Value = serde_json::from_str(&resp.body).unwrap_or(Value::Null);
                Err(GatewayError::new(
                    resp.status,
                    detail_of(&v, "dream unavailable"),
                ))
            }
        }
    }
}
