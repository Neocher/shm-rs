//! 路由表 + 路径模板匹配（literal + 单段 `{param}`），无 router 依赖。

use crate::request::HttpRequest;
use crate::response::HttpResponse;

/// 路由分发（未知路径 → 404 `{"detail":"Not Found"}`）。
pub fn dispatch(req: &HttpRequest, ctx: &crate::AppContext) -> HttpResponse {
    let method = req.method.as_str();
    let path = req.path.as_str();

    match (method, path) {
        ("POST", "/memories/episodes") => crate::handlers::write_episodes(req, ctx),
        ("POST", "/memories/retrieve") => crate::handlers::retrieve(req, ctx),
        ("POST", "/search/vector") => crate::handlers::search_vector(req, ctx),
        ("GET", "/health") => crate::handlers::health(req, ctx),
        ("POST", "/memories/sensory") => crate::handlers::write_sensory(req, ctx),
        ("POST", "/memories/episodes/batch") => crate::handlers::write_batch(req, ctx),
        ("POST", "/memories/promote") => crate::handlers::promote(req, ctx),
        ("POST", "/query") => crate::handlers::query(req, ctx),
        ("POST", "/memories/dream/trigger") => crate::handlers::dream_trigger(req, ctx),
        ("POST", "/dream/notify") => crate::handlers::dream_notify(req, ctx),
        _ => {
            // 带参路径：/episodes/{episode_id}/restore、/memories/audit/{node_id}
            if method == "POST"
                && let Some(id) = path
                    .strip_prefix("/episodes/")
                    .and_then(|r| r.strip_suffix("/restore"))
                && !id.is_empty()
            {
                return crate::handlers::restore(id, ctx);
            }
            if method == "GET"
                && let Some(node) = path.strip_prefix("/memories/audit/")
                && !node.is_empty()
                && !node.contains('/')
            {
                return crate::handlers::audit(node, ctx);
            }
            not_found()
        }
    }
}

fn not_found() -> HttpResponse {
    HttpResponse::json(404, "{\"detail\":\"Not Found\"}")
}
