//! R7-2 六条系统/记忆只读路由（`/sessions/{id}/memories`、`/evidence/stats`、
//! `/index/rebuild`、`/procedural/patterns`、`/conceptual/concepts`、`/conceptual/analyze`）。
//!
//! 全部只读/查询；无 store / 无 evidence 追踪器时按 Python 真值诚实返 503 或 200+空，
//! 不伪造成功（漂移 D1–D6 见 tasks/TASK-20261228-24/design.md §5）。错误体只用 `{"detail"}`。

use serde_json::{Value, json};

use crate::request::HttpRequest;
use crate::response::{HttpResponse, json_escape};
use crate::{AppContext, EvidenceItem, EvidenceStats};

/// 默认 limit（对齐 Python `Query(default=50, ge=1, le=500)`）。
const SESSION_MEMORIES_DEFAULT_LIMIT: usize = 50;
/// limit 上界（对齐 Python `le=500`）。
const SESSION_MEMORIES_MAX_LIMIT: usize = 500;
/// 默认 `min_confidence`（对齐 Python `config.min_confidence = 0.3`）。
const DEFAULT_MIN_CONFIDENCE: f64 = 0.3;
/// session memory `content` 截断长度。
const CONTENT_TRUNCATE: usize = 200;
/// evidence `top_evidence[].content` 截断长度。
const EVIDENCE_CONTENT_TRUNCATE: usize = 80;
/// evidence `top_evidence` 最多返回条数。
const EVIDENCE_TOP_N: usize = 10;

/// 422 `{"detail": <msg>}`。
fn unprocessable(msg: &str) -> HttpResponse {
    HttpResponse::json(422, format!("{{\"detail\":\"{}\"}}", json_escape(msg)))
}

/// 503 `{"detail": <msg>}`。
fn unavailable(msg: &str) -> HttpResponse {
    HttpResponse::json(503, format!("{{\"detail\":\"{}\"}}", json_escape(msg)))
}

/// 200 JSON（`serde_json::Value` 序列化）。
fn ok_json(body: Value) -> HttpResponse {
    HttpResponse::json(200, body.to_string())
}

/// 按字符截断（对齐 Python 切片按字符计）。
fn truncate_chars(s: &str, max: usize) -> String {
    s.chars().take(max).collect()
}

/// 四舍五入到 2 位小数（D6 漂移：Python `round()` 为银行家舍入，测试用非边界值）。
fn round2(x: f64) -> f64 {
    (x * 100.0).round() / 100.0
}

/// `GET /sessions/{session_id}/memories`（Python `api/routes/search.py:587-611`）。
///
/// 无 store → 503；有 store → 200 `{session_id, memories:[{id,content,created_at,source}], total}`。
pub fn session_memories(session_id: &str, req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    let limit = match req.query_param("limit") {
        None => SESSION_MEMORIES_DEFAULT_LIMIT,
        Some(raw) => match raw.parse::<usize>() {
            Ok(n) if (1..=SESSION_MEMORIES_MAX_LIMIT).contains(&n) => n,
            _ => return unprocessable("limit must be an integer in [1, 500]"),
        },
    };
    let mut rows = match ctx.store.get_session_memories(session_id, limit) {
        Some(rows) => rows,
        None => return unavailable("GraphLite store not available"),
    };
    // 后端若多返，handler 侧兜底截断到 limit；total == 实际返回条数。
    rows.truncate(limit);
    let total = rows.len();
    let memories: Vec<Value> = rows
        .into_iter()
        .map(|m| {
            json!({
                "id": m.id,
                "content": truncate_chars(&m.content, CONTENT_TRUNCATE),
                "created_at": m.created_at,
                "source": m.source,
            })
        })
        .collect();
    ok_json(json!({
        "session_id": session_id,
        "memories": memories,
        "total": total,
    }))
}

/// `GET /evidence/stats`（Python `api/routes/system.py:390-397` + `core/evidence_tracker.py:217-237`）。
///
/// `evidence: None` → 200 disabled；`Some(空)` → `{total_records:0, top_evidence:[]}`（无
/// `total_sources`）；`Some(非空)` → 带 `total_sources`，`top_evidence` 按 count 降序取 ≤10。
pub fn evidence_stats(_req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    let stats: &EvidenceStats = match &ctx.evidence {
        Some(stats) => stats,
        None => {
            return ok_json(json!({
                "status": "disabled",
                "message": "Evidence tracker not initialized",
            }));
        }
    };
    if stats.total_records == 0 {
        return ok_json(json!({
            "total_records": 0,
            "top_evidence": [],
        }));
    }
    let mut items: Vec<&EvidenceItem> = stats.top_evidence.iter().collect();
    items.sort_by_key(|a| std::cmp::Reverse(a.count));
    let top: Vec<Value> = items
        .into_iter()
        .take(EVIDENCE_TOP_N)
        .map(|it| {
            json!({
                "content": truncate_chars(&it.content, EVIDENCE_CONTENT_TRUNCATE),
                "count": it.count,
                "boost": round2(it.boost),
                "sources_agg": it.sources_agg,
            })
        })
        .collect();
    ok_json(json!({
        "total_records": stats.total_records,
        "total_sources": stats.total_sources,
        "top_evidence": top,
    }))
}

/// `POST /index/rebuild`（Python `api/routes/system.py:556-600`）。
///
/// AppContext 无真实 OverGraph store / encoder → 恒 503（对齐 Python 首检查 `graph_store None`），
/// 不伪造 `indexed_count`（D1）。
pub fn index_rebuild(_req: &HttpRequest, _ctx: &AppContext) -> HttpResponse {
    unavailable("GraphLite store not available")
}

/// `GET /procedural/patterns?min_confidence=<默认 0.3>`（Python `system.py:597-606`）。
///
/// 非 float → 422；`0.0` 按 Python `min_confidence or config.min_confidence` 视作默认 0.3（P7）；
/// 无 store → 200 空（对齐真值回退内存空表，D4）。
pub fn procedural_patterns(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    let min_confidence = match req.query_param("min_confidence") {
        None => DEFAULT_MIN_CONFIDENCE,
        Some(raw) => match raw.parse::<f64>() {
            Ok(v) if v.is_finite() => {
                if v == 0.0 {
                    DEFAULT_MIN_CONFIDENCE
                } else {
                    v
                }
            }
            _ => return unprocessable("min_confidence must be a number"),
        },
    };
    match ctx.store.get_procedural_patterns(min_confidence) {
        None => ok_json(json!({"patterns": [], "total": 0})),
        Some(patterns) => {
            let total = patterns.len();
            let items: Vec<Value> = patterns
                .into_iter()
                .map(|p| {
                    json!({
                        "signature": p.signature,
                        "confidence": p.confidence,
                        "frequency": p.frequency,
                    })
                })
                .collect();
            ok_json(json!({"patterns": items, "total": total}))
        }
    }
}

/// `GET /conceptual/concepts?abstraction_level=<可选>`（Python `system.py:610-618`）。
///
/// `abstraction_level` 原样透传 StoreBackend；无 store → 200 空（对齐真值回退 `[]`，D5）。
pub fn conceptual_concepts(req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    let level = req.query_param("abstraction_level");
    match ctx.store.get_concepts(level) {
        None => ok_json(json!({"concepts": [], "total": 0})),
        Some(concepts) => {
            let total = concepts.len();
            let items: Vec<Value> = concepts
                .into_iter()
                .map(|c| {
                    json!({
                        "concept_name": c.concept_name,
                        "abstraction_level": c.abstraction_level,
                        "confidence": c.confidence,
                    })
                })
                .collect();
            ok_json(json!({"concepts": items, "total": total}))
        }
    }
}

/// `POST /conceptual/analyze`（Python `system.py:623-654`）。
///
/// 无 store → 503（D2：Python 此处会 500 crash，Rust 返干净 503）；有 store 时无可达概念
/// 检测引擎 → 200 `{concepts_found:0, concepts:[]}`（<2 社区或 ≥2 均同，D3，不伪造概念）。
pub fn conceptual_analyze(_req: &HttpRequest, ctx: &AppContext) -> HttpResponse {
    match ctx.store.get_community_nodes() {
        None => unavailable("GraphLite store not available"),
        Some(_communities) => ok_json(json!({"concepts_found": 0, "concepts": []})),
    }
}
