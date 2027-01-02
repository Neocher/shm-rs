//! 68 路由表（表驱动）+ 路径模板匹配（literal + 单段 `{param}`），无 router 依赖。
//!
//! `ROUTES` 与 `golden/http_routes.json` 逐条一致（`tests/router_table.rs` 断言集合相等）。
//! 68 条全部 `Implemented` 接 handler（R7-23 +28 条：`/ontology/*` 16、`/communities` 2、
//! `/hyperedges` 5、`/conflicts` 5；R7-24 +6 条系统/记忆读路由；R7-25 +4 条
//! visual/episodes 读路由）；表外未知路由 → `404 {"detail":"Not Found"}`。

use crate::AppContext;
use crate::admin;
use crate::handlers;
use crate::memory_reads;
use crate::request::HttpRequest;
use crate::response::HttpResponse;

/// 路由终点：已实现 handler（R7-25 起 68 条全部实现，无占位）。
pub enum RouteTarget {
    /// `fn(&HttpRequest, &AppContext) -> HttpResponse`，与既有 `dispatch` 分发签名一致。
    Implemented(fn(&HttpRequest, &AppContext) -> HttpResponse),
}

/// 路由表项。
///
/// 注（偏离 design §4.1 的 `Vec<&'static str>`）：`ROUTES` 是 `const`，`vec![...]` 在 const
/// 上下文不可用（`Box::<T>::new_uninit` 非 const）；`params` 改用 `&'static [&'static str]`，
/// 语义不变（模板占位符名，按出现顺序）。
pub struct Route {
    pub method: &'static str,
    pub template: &'static str,
    pub params: &'static [&'static str],
    pub target: RouteTarget,
}

/// 68 条契约路由（逐条来自 `golden/http_routes.json`）。
pub const ROUTES: &[Route] = &[
    Route {
        method: "GET",
        template: "/communities",
        params: &[],
        target: RouteTarget::Implemented(handlers::communities_list),
    },
    Route {
        method: "GET",
        template: "/communities/{community_id}",
        params: &["community_id"],
        target: RouteTarget::Implemented(community_get),
    },
    Route {
        method: "GET",
        template: "/conflicts",
        params: &[],
        target: RouteTarget::Implemented(admin::conflicts_list),
    },
    Route {
        method: "POST",
        template: "/conflicts/{conflict_id}/resolve",
        params: &["conflict_id"],
        target: RouteTarget::Implemented(conflict_resolve),
    },
    Route {
        method: "POST",
        template: "/conflicts/resolve-all",
        params: &[],
        target: RouteTarget::Implemented(admin::conflicts_resolve_all),
    },
    Route {
        method: "POST",
        template: "/conflicts/reconcile",
        params: &[],
        target: RouteTarget::Implemented(admin::conflicts_reconcile),
    },
    Route {
        method: "GET",
        template: "/conflicts/reconcile/log",
        params: &[],
        target: RouteTarget::Implemented(admin::conflicts_reconcile_log),
    },
    Route {
        method: "POST",
        template: "/memories/dream/trigger",
        params: &[],
        target: RouteTarget::Implemented(handlers::dream_trigger),
    },
    Route {
        method: "POST",
        template: "/dream/reset",
        params: &[],
        target: RouteTarget::Implemented(handlers::dream_reset),
    },
    Route {
        method: "POST",
        template: "/dream/notify",
        params: &[],
        target: RouteTarget::Implemented(handlers::dream_notify),
    },
    Route {
        method: "GET",
        template: "/dream/candidates",
        params: &[],
        target: RouteTarget::Implemented(handlers::dream_candidates_list),
    },
    Route {
        method: "GET",
        template: "/dream/candidates/{dream_id}",
        params: &["dream_id"],
        target: RouteTarget::Implemented(dream_candidate_get),
    },
    Route {
        method: "POST",
        template: "/dream/candidates/{dream_id}/apply",
        params: &["dream_id"],
        target: RouteTarget::Implemented(dream_candidate_apply),
    },
    Route {
        method: "POST",
        template: "/dream/candidates/{dream_id}/discard",
        params: &["dream_id"],
        target: RouteTarget::Implemented(dream_candidate_discard),
    },
    Route {
        method: "POST",
        template: "/hyperedges",
        params: &[],
        target: RouteTarget::Implemented(admin::hyperedges_create),
    },
    Route {
        method: "GET",
        template: "/hyperedges/{hyperedge_id}",
        params: &["hyperedge_id"],
        target: RouteTarget::Implemented(hyperedge_get),
    },
    Route {
        method: "GET",
        template: "/nodes/{node_id}/hyperedges",
        params: &["node_id"],
        target: RouteTarget::Implemented(node_hyperedges),
    },
    Route {
        method: "GET",
        template: "/hyperedges",
        params: &[],
        target: RouteTarget::Implemented(handlers::hyperedges_list),
    },
    Route {
        method: "GET",
        template: "/hyperedges/by-node/{node_id}",
        params: &["node_id"],
        target: RouteTarget::Implemented(hyperedges_by_node),
    },
    Route {
        method: "POST",
        template: "/ontology/types",
        params: &[],
        target: RouteTarget::Implemented(handlers::ontology_register_entity_type),
    },
    Route {
        method: "GET",
        template: "/ontology/types",
        params: &[],
        target: RouteTarget::Implemented(handlers::ontology_list_entity_types),
    },
    Route {
        method: "GET",
        template: "/ontology/types/{name}",
        params: &["name"],
        target: RouteTarget::Implemented(ontology_get_entity_type),
    },
    Route {
        method: "DELETE",
        template: "/ontology/types/{name}",
        params: &["name"],
        target: RouteTarget::Implemented(ontology_delete_entity_type),
    },
    Route {
        method: "POST",
        template: "/ontology/edges",
        params: &[],
        target: RouteTarget::Implemented(handlers::ontology_register_edge_type),
    },
    Route {
        method: "GET",
        template: "/ontology/edges",
        params: &[],
        target: RouteTarget::Implemented(handlers::ontology_list_edge_types),
    },
    Route {
        method: "GET",
        template: "/ontology/edges/{name}",
        params: &["name"],
        target: RouteTarget::Implemented(ontology_get_edge_type),
    },
    Route {
        method: "DELETE",
        template: "/ontology/edges/{name}",
        params: &["name"],
        target: RouteTarget::Implemented(ontology_delete_edge_type),
    },
    Route {
        method: "GET",
        template: "/ontology/stats",
        params: &[],
        target: RouteTarget::Implemented(handlers::ontology_stats),
    },
    Route {
        method: "POST",
        template: "/ontology/discover",
        params: &[],
        target: RouteTarget::Implemented(handlers::ontology_discover),
    },
    Route {
        method: "POST",
        template: "/ontology/discover/apply",
        params: &[],
        target: RouteTarget::Implemented(handlers::ontology_discover_apply),
    },
    Route {
        method: "POST",
        template: "/batch/relations",
        params: &[],
        target: RouteTarget::Implemented(handlers::batch_relations),
    },
    Route {
        method: "GET",
        template: "/ontology/export",
        params: &[],
        target: RouteTarget::Implemented(handlers::ontology_export),
    },
    Route {
        method: "POST",
        template: "/ontology/match",
        params: &[],
        target: RouteTarget::Implemented(handlers::ontology_match),
    },
    Route {
        method: "POST",
        template: "/ontology/relations/extract",
        params: &[],
        target: RouteTarget::Implemented(handlers::ontology_relations_extract),
    },
    Route {
        method: "POST",
        template: "/ontology/evolve",
        params: &[],
        target: RouteTarget::Implemented(handlers::ontology_evolve),
    },
    Route {
        method: "GET",
        template: "/ontology/entity/{entity_id}/attributes",
        params: &["entity_id"],
        target: RouteTarget::Implemented(ontology_entity_attributes),
    },
    Route {
        method: "GET",
        template: "/ontology/entity/{entity_id}/relations",
        params: &["entity_id"],
        target: RouteTarget::Implemented(entity_relations),
    },
    Route {
        method: "GET",
        template: "/ontology/entity/{entity_id}/relations/neighbors",
        params: &["entity_id"],
        target: RouteTarget::Implemented(entity_relations_neighbors),
    },
    Route {
        method: "POST",
        template: "/memories/retrieve",
        params: &[],
        target: RouteTarget::Implemented(handlers::retrieve),
    },
    Route {
        method: "DELETE",
        template: "/memories/namespace/{namespace}",
        params: &["namespace"],
        target: RouteTarget::Implemented(namespace_delete),
    },
    Route {
        method: "POST",
        template: "/search/vector",
        params: &[],
        target: RouteTarget::Implemented(handlers::search_vector),
    },
    Route {
        method: "GET",
        template: "/sessions/{session_id}/memories",
        params: &["session_id"],
        target: RouteTarget::Implemented(session_memories),
    },
    Route {
        method: "POST",
        template: "/sessions/{session_id}/working-memory",
        params: &["session_id"],
        target: RouteTarget::Implemented(working_memory_create),
    },
    Route {
        method: "GET",
        template: "/sessions/{session_id}/working-memory",
        params: &["session_id"],
        target: RouteTarget::Implemented(working_memory_list),
    },
    Route {
        method: "DELETE",
        template: "/sessions/{session_id}/working-memory",
        params: &["session_id"],
        target: RouteTarget::Implemented(working_memory_delete),
    },
    Route {
        method: "GET",
        template: "/memories/audit/{node_id}",
        params: &["node_id"],
        target: RouteTarget::Implemented(audit_node),
    },
    Route {
        method: "GET",
        template: "/health",
        params: &[],
        target: RouteTarget::Implemented(handlers::health),
    },
    Route {
        method: "POST",
        template: "/query",
        params: &[],
        target: RouteTarget::Implemented(admin::query),
    },
    Route {
        method: "GET",
        template: "/metrics",
        params: &[],
        target: RouteTarget::Implemented(handlers::metrics),
    },
    Route {
        method: "GET",
        template: "/evidence/stats",
        params: &[],
        target: RouteTarget::Implemented(memory_reads::evidence_stats),
    },
    Route {
        method: "POST",
        template: "/index/rebuild",
        params: &[],
        target: RouteTarget::Implemented(admin::index_rebuild),
    },
    Route {
        method: "GET",
        template: "/procedural/patterns",
        params: &[],
        target: RouteTarget::Implemented(memory_reads::procedural_patterns),
    },
    Route {
        method: "GET",
        template: "/conceptual/concepts",
        params: &[],
        target: RouteTarget::Implemented(memory_reads::conceptual_concepts),
    },
    Route {
        method: "POST",
        template: "/conceptual/analyze",
        params: &[],
        target: RouteTarget::Implemented(admin::conceptual_analyze),
    },
    Route {
        method: "POST",
        template: "/memories/visual",
        params: &[],
        target: RouteTarget::Implemented(handlers::visual),
    },
    Route {
        method: "GET",
        template: "/memories/visual",
        params: &[],
        target: RouteTarget::Implemented(handlers::visual_list),
    },
    Route {
        method: "GET",
        template: "/memories/visual/{visual_id}",
        params: &["visual_id"],
        target: RouteTarget::Implemented(visual_get),
    },
    Route {
        method: "GET",
        template: "/memories/visual/{visual_id}/heatmap",
        params: &["visual_id"],
        target: RouteTarget::Implemented(visual_heatmap),
    },
    Route {
        method: "POST",
        template: "/memories/sensory",
        params: &[],
        target: RouteTarget::Implemented(handlers::write_sensory),
    },
    Route {
        method: "POST",
        template: "/memories/multimodal",
        params: &[],
        target: RouteTarget::Implemented(handlers::write_multimodal),
    },
    Route {
        method: "POST",
        template: "/memories/episodes",
        params: &[],
        target: RouteTarget::Implemented(handlers::write_episodes),
    },
    Route {
        method: "POST",
        template: "/memories/episodes/batch",
        params: &[],
        target: RouteTarget::Implemented(handlers::write_batch),
    },
    Route {
        method: "GET",
        template: "/memories/episodes/{episode_id}",
        params: &["episode_id"],
        target: RouteTarget::Implemented(episode_get),
    },
    Route {
        method: "POST",
        template: "/episodes/{episode_id}/archive",
        params: &["episode_id"],
        target: RouteTarget::Implemented(episode_archive),
    },
    Route {
        method: "POST",
        template: "/episodes/{episode_id}/restore",
        params: &["episode_id"],
        target: RouteTarget::Implemented(episode_restore),
    },
    Route {
        method: "POST",
        template: "/memories/promote",
        params: &[],
        target: RouteTarget::Implemented(handlers::promote),
    },
    Route {
        method: "POST",
        template: "/memories/supersede",
        params: &[],
        target: RouteTarget::Implemented(handlers::supersede),
    },
    Route {
        method: "POST",
        template: "/memories/amend",
        params: &[],
        target: RouteTarget::Implemented(handlers::amend),
    },
    Route {
        method: "GET",
        template: "/memories/history/{node_id}",
        params: &["node_id"],
        target: RouteTarget::Implemented(memory_history),
    },
    Route {
        method: "POST",
        template: "/memories/passages",
        params: &[],
        target: RouteTarget::Implemented(handlers::passages),
    },
    Route {
        method: "POST",
        template: "/memories/feedback",
        params: &[],
        target: RouteTarget::Implemented(handlers::feedback),
    },
    Route {
        method: "GET",
        template: "/api/health",
        params: &[],
        target: RouteTarget::Implemented(handlers::api_health),
    },
    Route {
        method: "GET",
        template: "/api/version",
        params: &[],
        target: RouteTarget::Implemented(handlers::api_version),
    },
    Route {
        method: "POST",
        template: "/memory/write",
        params: &[],
        target: RouteTarget::Implemented(crate::a2a_gateway::serve),
    },
    Route {
        method: "POST",
        template: "/memory/store_episode",
        params: &[],
        target: RouteTarget::Implemented(crate::a2a_gateway::serve),
    },
    Route {
        method: "POST",
        template: "/memory/retrieve",
        params: &[],
        target: RouteTarget::Implemented(crate::a2a_gateway::serve),
    },
    Route {
        method: "POST",
        template: "/memory/search",
        params: &[],
        target: RouteTarget::Implemented(crate::a2a_gateway::serve),
    },
    Route {
        method: "GET",
        template: "/memory/health",
        params: &[],
        target: RouteTarget::Implemented(crate::a2a_gateway::serve),
    },
    Route {
        method: "POST",
        template: "/memory/dream",
        params: &[],
        target: RouteTarget::Implemented(crate::a2a_gateway::serve),
    },
    Route {
        method: "GET",
        template: "/.well-known/agent-card.json",
        params: &[],
        target: RouteTarget::Implemented(crate::a2a_gateway::serve),
    },
    Route {
        method: "GET",
        template: "/dashboard",
        params: &[],
        target: RouteTarget::Implemented(crate::dashboard::serve),
    },
    Route {
        method: "GET",
        template: "/dashboard/api/overview",
        params: &[],
        target: RouteTarget::Implemented(crate::dashboard::serve),
    },
    Route {
        method: "GET",
        template: "/dashboard/api/memories",
        params: &[],
        target: RouteTarget::Implemented(crate::dashboard::serve),
    },
    Route {
        method: "GET",
        template: "/dashboard/api/dreams",
        params: &[],
        target: RouteTarget::Implemented(crate::dashboard::serve),
    },
    Route {
        method: "GET",
        template: "/dashboard/api/logs",
        params: &[],
        target: RouteTarget::Implemented(crate::dashboard::serve),
    },
];

/// 按 `method` + `path` 匹配路由；返回路由项与按模板顺序捕获的参数值。
///
/// 匹配规则（design §4.1）：`path.split('/')` 与 `template.split('/')` 逐段对齐；`{param}`
/// 匹配**单段非空**（不跨 `/`）；literal 段精确 `==`；段数不等 → 不匹配。
pub fn match_route<'a>(
    method: &str,
    path: &'a str,
) -> Option<(&'static Route, Vec<(&'static str, &'a str)>)> {
    let path_segments: Vec<&str> = path.split('/').collect();
    for route in ROUTES {
        if route.method != method {
            continue;
        }
        let template_len = route.template.split('/').count();
        if template_len != path_segments.len() {
            continue;
        }
        let mut captured: Vec<(&'static str, &'a str)> = Vec::new();
        let mut matched = true;
        for (tpl, seg) in route.template.split('/').zip(path_segments.iter()) {
            if let Some(name) = tpl.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
                if seg.is_empty() {
                    matched = false;
                    break;
                }
                captured.push((name, *seg));
            } else if tpl != *seg {
                matched = false;
                break;
            }
        }
        if matched {
            return Some((route, captured));
        }
    }
    None
}

/// 路由分发：命中 `Implemented` → 调 handler；未命中 → 404。
pub fn dispatch(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match match_route(&req.method, &req.path) {
        Some((route, _captured)) => match route.target {
            RouteTarget::Implemented(handler) => handler(req, ctx),
        },
        None => not_found(),
    }
}

fn not_found() -> HttpResponse {
    HttpResponse::json(404, "{\"detail\":\"Not Found\"}")
}

/// 路径段百分号解码（路径里 `+` 是字面量）。非法 `%` 序列原样保留；解出来不是 UTF-8 则整段不解码。
fn decode_segment(raw: &str) -> String {
    let hex = |b: u8| (b as char).to_digit(16).map(|d| d as u8);
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let (Some(hi), Some(lo)) = (
                bytes.get(i + 1).copied().and_then(hex),
                bytes.get(i + 2).copied().and_then(hex),
            )
        {
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap_or_else(|_| raw.to_string())
}

/// 重新匹配并取指定模板参数（`Implemented(fn(req, ctx))` 签名不带参数，故由 handler 侧取回）。
///
/// 匹配在原始路径上做（`%2F` 不会改变分段），取出的值再做百分号解码。
fn capture_param(req: &HttpRequest, name: &str) -> Option<String> {
    match_route(&req.method, &req.path).and_then(|(_, captured)| {
        captured
            .into_iter()
            .find(|(n, _)| *n == name)
            .map(|(_, value)| decode_segment(value))
    })
}

/// 带参 handler：`GET /sessions/{session_id}/memories`（R7-24）。
fn session_memories(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "session_id") {
        Some(id) => memory_reads::session_memories(&id, req, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`POST /episodes/{episode_id}/archive`。
fn episode_archive(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "episode_id") {
        Some(id) => handlers::archive(&id, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`POST /episodes/{episode_id}/restore`。
fn episode_restore(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "episode_id") {
        Some(id) => handlers::restore(&id, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /memories/audit/{node_id}`。
fn audit_node(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "node_id") {
        Some(id) => handlers::audit(&id, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /memories/visual/{visual_id}`（R7-25）。
fn visual_get(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "visual_id") {
        Some(id) => handlers::visual_get(&id, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /memories/visual/{visual_id}/heatmap`（R7-25）。
fn visual_heatmap(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "visual_id") {
        Some(id) => handlers::visual_heatmap(&id, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /memories/episodes/{episode_id}`（R7-25）。
fn memory_history(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "node_id") {
        Some(id) => handlers::memory_history(&id, req, ctx),
        None => not_found(),
    }
}
fn episode_get(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "episode_id") {
        Some(id) => handlers::episode_get(&id, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /dream/candidates/{dream_id}`（R6-22）。
fn dream_candidate_get(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "dream_id") {
        Some(id) => handlers::dream_candidate_get(&id, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`POST /dream/candidates/{dream_id}/apply`（R6-22）。
fn dream_candidate_apply(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "dream_id") {
        Some(id) => handlers::dream_candidate_apply(req, &id, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`POST /dream/candidates/{dream_id}/discard`（R6-22）。
fn dream_candidate_discard(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "dream_id") {
        Some(id) => handlers::dream_candidate_discard(&id, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /ontology/entity/{entity_id}/relations`（R5-03）。
fn entity_relations(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "entity_id") {
        Some(id) => handlers::entity_relations(&id, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /ontology/entity/{entity_id}/relations/neighbors`（R5-03）。
fn entity_relations_neighbors(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "entity_id") {
        Some(id) => handlers::entity_relations_neighbors(&id, req, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`DELETE /memories/namespace/{namespace}`。
fn namespace_delete(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "namespace") {
        Some(ns) => handlers::delete_namespace(&ns, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`POST /sessions/{session_id}/working-memory`。
fn working_memory_create(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "session_id") {
        Some(sid) => handlers::write_working_memory(&sid, req, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /sessions/{session_id}/working-memory`。
fn working_memory_list(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "session_id") {
        Some(sid) => handlers::read_working_memory(&sid, req, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`DELETE /sessions/{session_id}/working-memory`。
fn working_memory_delete(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "session_id") {
        Some(sid) => handlers::delete_working_memory(&sid, req, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /communities/{community_id}`（R7-23）。
fn community_get(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "community_id") {
        Some(id) => handlers::community_get(&id, req, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`POST /conflicts/{conflict_id}/resolve`（R7-23）。
fn conflict_resolve(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "conflict_id") {
        Some(id) => admin::conflict_resolve(&id, req, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /hyperedges/{hyperedge_id}`（R7-23）。
fn hyperedge_get(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "hyperedge_id") {
        Some(id) => handlers::hyperedge_get(&id, req, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /nodes/{node_id}/hyperedges`（R7-23）。
fn node_hyperedges(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "node_id") {
        Some(id) => handlers::node_hyperedges(&id, req, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /hyperedges/by-node/{node_id}`（R7-23）。
fn hyperedges_by_node(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "node_id") {
        Some(id) => handlers::hyperedges_by_node(&id, req, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /ontology/types/{name}`（R7-23）。
fn ontology_get_entity_type(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "name") {
        Some(name) => handlers::ontology_get_entity_type(&name, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`DELETE /ontology/types/{name}`（R7-23）。
fn ontology_delete_entity_type(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "name") {
        Some(name) => handlers::ontology_delete_entity_type(&name, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /ontology/edges/{name}`（R7-23）。
fn ontology_get_edge_type(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "name") {
        Some(name) => handlers::ontology_get_edge_type(&name, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`DELETE /ontology/edges/{name}`（R7-23）。
fn ontology_delete_edge_type(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "name") {
        Some(name) => handlers::ontology_delete_edge_type(&name, ctx),
        None => not_found(),
    }
}

/// 带参 handler：`GET /ontology/entity/{entity_id}/attributes`（R7-23）。
fn ontology_entity_attributes(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match capture_param(req, "entity_id") {
        Some(id) => handlers::ontology_entity_attributes(&id, req, ctx),
        None => not_found(),
    }
}
