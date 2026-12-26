//! 渲染：`--json` 与逐字段复刻 `gateway/cli.py` 的人读格式。
//!
//! `--json` 开 = `serde_json::to_string_pretty`（等价 `json.dumps(ensure_ascii=False, indent=2)`，
//! 非 ASCII 中文原样输出，不转 `\uXXXX`）。关 = 逐字段复刻 `cli.py:208-315` 的 print。

use serde_json::Value;

use crate::dispatch::Command;

/// 渲染一个子命令的响应。
///
/// * `json == true` → 紧凑美化 JSON（ensure_ascii=false 语义，非 ASCII 原样）。
/// * `json == false` → 人读文本（逐字段对齐 cli.py）。
pub fn render(cmd: &Command, resp: &Value, json: bool) -> String {
    if json {
        serde_json::to_string_pretty(resp).unwrap_or_else(|_| "null".to_string())
    } else {
        match cmd {
            Command::Write { .. } => render_write(resp),
            Command::Episode { .. } => render_episode(resp),
            Command::Retrieve { query, top_k, .. } => render_retrieve(resp, query, *top_k),
            Command::Search { query, top_k } => render_search(resp, query, *top_k),
            Command::Health => render_health(resp),
            Command::Dream => render_dream(resp),
            Command::Communities { .. } => render_communities(resp),
            Command::Hyperedges { .. } => render_hyperedges(resp),
            Command::Cypher { .. } => render_cypher(resp),
        }
    }
}

// ─────────────────────── 值提取辅助 ───────────────────────

/// `data.get(key)` 的标量字符串视图（string/number/bool 均渲染；缺省返回 `default`）。
fn scalar(v: &Value, key: &str, default: &str) -> String {
    match v.get(key) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        _ => default.to_string(),
    }
}

/// 截取前 8 个字符（复刻 `id[:8]`）。
fn trunc8(v: &Value) -> String {
    match v {
        Value::String(s) => s.chars().take(8).collect(),
        other => other.to_string().chars().take(8).collect(),
    }
}

/// Python `str.__repr__` 的近似（单引号包裹 + 常见转义）。
fn py_repr(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\n' => out.push_str("\\n"),
            '\t' => out.push_str("\\t"),
            '\r' => out.push_str("\\r"),
            other => out.push(other),
        }
    }
    out.push('\'');
    out
}

/// 复刻 `_format_results(results, top_k)`。
fn format_results(results: &[Value], top_k: usize) -> String {
    if results.is_empty() {
        return "  (no results)".to_string();
    }
    let mut lines = Vec::new();
    for (idx, r) in results.iter().take(top_k).enumerate() {
        let content: String = scalar(r, "content", "")
            .chars()
            .take(200)
            .map(|c| if c == '\n' { ' ' } else { c })
            .collect();
        let score = r.get("score").and_then(Value::as_f64).unwrap_or(0.0);
        lines.push(format!("  {:>2}. [{score:.3}] {content}", idx + 1));
    }
    lines.join("\n")
}

// ─────────────────────── 各子命令人读渲染 ───────────────────────

fn render_write(resp: &Value) -> String {
    format!(
        "  record_id: {}\n  buffer_usage: {}",
        scalar(resp, "record_id", ""),
        scalar(resp, "buffer_usage", ""),
    )
}

fn render_episode(resp: &Value) -> String {
    format!(
        "  episode_id: {}\n  status: {}\n  tau_initial: {}",
        scalar(resp, "episode_id", ""),
        scalar(resp, "status", ""),
        scalar(resp, "tau_initial", ""),
    )
}

fn render_retrieve(resp: &Value, query: &str, top_k: i64) -> String {
    let latency = resp
        .get("latency_ms")
        .and_then(Value::as_f64)
        .unwrap_or(0.0);
    let total = resp.get("total_found").and_then(Value::as_i64).unwrap_or(0);
    let results = resp
        .get("results")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    format!(
        "Query: {}\nStrategy: {}  Degraded: {}  Latency: {latency:.0}ms\nResults ({total}):\n{}",
        py_repr(query),
        scalar(resp, "strategy_used", "?"),
        scalar(resp, "degraded", "?"),
        format_results(results, top_k as usize),
    )
}

fn render_search(resp: &Value, query: &str, top_k: i64) -> String {
    let latency = resp
        .get("latency_ms")
        .and_then(Value::as_f64)
        .unwrap_or(0.0);
    let total = resp.get("total_found").and_then(Value::as_i64).unwrap_or(0);
    let results = resp
        .get("results")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    format!(
        "Vector search: {}\nDegraded: {}  Latency: {latency:.0}ms\nResults ({total}):\n{}",
        py_repr(query),
        scalar(resp, "degraded", "?"),
        format_results(results, top_k as usize),
    )
}

fn render_health(resp: &Value) -> String {
    let stats = resp
        .get("stats")
        .cloned()
        .unwrap_or(Value::Object(Default::default()));
    let stats = &stats;
    let uptime = stats
        .get("uptime_seconds")
        .and_then(Value::as_f64)
        .unwrap_or(0.0);
    format!(
        "Status:               {}\nGraph connected:      {}\nFAISS loaded:         {}\nDream scheduler:      {}\nNode count:           {}\nHyperedge count:      {}\nChain verified:       {}\nUptime:               {uptime:.0}s\nFAISS index size:     {}\nLast dream:           {}\nDream runs:           {}",
        scalar(resp, "status", "?"),
        scalar(resp, "graph_connected", "?"),
        scalar(resp, "faiss_loaded", "?"),
        scalar(resp, "dream_scheduler_running", "?"),
        scalar(stats, "node_count", "N/A"),
        scalar(stats, "hyperedge_count", "N/A"),
        scalar(stats, "chain_verified", "N/A"),
        scalar(stats, "faiss_index_size", "N/A"),
        scalar(stats, "last_dream_time", "N/A"),
        scalar(stats, "dream_run_count", "N/A"),
    )
}

fn render_dream(resp: &Value) -> String {
    format!(
        "Dream triggered: accepted={}, message={}",
        scalar(resp, "accepted", ""),
        scalar(resp, "message", ""),
    )
}

fn render_communities(resp: &Value) -> String {
    let communities = resp.as_array().map(Vec::as_slice).unwrap_or(&[]);
    let mut lines = vec![format!("Communities ({}):", communities.len())];
    for c in communities {
        let kw = c
            .get("keywords")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .take(5)
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(", ")
            })
            .unwrap_or_default();
        let score = c.get("leiden_score").and_then(Value::as_f64).unwrap_or(0.0);
        lines.push(format!(
            "  [{}] {}  members={}  score={score:.2}",
            trunc8(&c.get("id").cloned().unwrap_or(Value::Null)),
            scalar(c, "name", ""),
            scalar(c, "member_count", "?"),
        ));
        if !kw.is_empty() {
            lines.push(format!("        keywords: {kw}"));
        }
    }
    lines.join("\n")
}

fn render_hyperedges(resp: &Value) -> String {
    let hyperedges = resp
        .get("hyperedges")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let mut lines = vec![format!("Hyperedges ({}):", hyperedges.len())];
    for h in hyperedges {
        let members = h
            .get("member_ids")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().map(trunc8).collect::<Vec<_>>().join(", "))
            .unwrap_or_default();
        let gate = h.get("gate_value").and_then(Value::as_f64).unwrap_or(1.0);
        lines.push(format!(
            "  [{}] type={}  gate={gate:.2}  members=[{members}]",
            trunc8(&h.get("id").cloned().unwrap_or(Value::Null)),
            scalar(h, "type", "?"),
        ));
    }
    lines.join("\n")
}

fn render_cypher(resp: &Value) -> String {
    if let Some(error) = resp.get("error").and_then(Value::as_str) {
        return format!("Error: {error}");
    }
    let count = resp.get("count").and_then(Value::as_i64).unwrap_or(0);
    let rows = resp
        .get("rows")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let mut lines = vec![format!("Cypher result: {count} rows")];
    for row in rows.iter().take(20) {
        lines.push(format!("  {row}"));
    }
    lines.join("\n")
}
