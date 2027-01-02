//! `ConflictNode` 的读取与标记已解决（`GET /conflicts`、`POST /conflicts/.../resolve`）。

use std::collections::BTreeSet;

use shm_store::{NodeLabel, PropValue, Props, StoreError};
use shm_store_overgraph::OverGraphStore;

use crate::sidecar::dream_source::prop_truthy;

const PAGE: usize = 1000;

#[derive(Debug, Clone, PartialEq)]
pub struct ConflictView {
    pub id: String,
    pub episode_a: String,
    pub episode_b: String,
    pub rule_id: String,
    pub detected_at: f64,
    pub resolved: bool,
    pub episode_a_version: i64,
    pub episode_b_version: i64,
}

/// 标记已解决的结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictWrite {
    /// 实际改了几条。
    Done(usize),
    NotFound,
    Unavailable(String),
}

fn text(props: &Props, key: &str) -> String {
    match props.get(key) {
        Some(PropValue::Str(s)) => s.clone(),
        _ => String::new(),
    }
}

fn number(props: &Props, key: &str) -> f64 {
    match props.get(key) {
        Some(PropValue::Float(f)) => *f,
        Some(PropValue::Int(i)) => *i as f64,
        _ => 0.0,
    }
}

/// 节点的 `version`（缺省 1）。
pub(crate) fn version_of(props: &Props) -> i64 {
    match props.get("version") {
        Some(PropValue::Int(i)) => *i,
        Some(PropValue::Float(f)) => *f as i64,
        Some(PropValue::Str(s)) => s.parse().unwrap_or(1),
        _ => 1,
    }
}

fn all_conflicts(store: &OverGraphStore) -> Result<Vec<(String, Props)>, StoreError> {
    let mut out = Vec::new();
    let mut after = None;
    loop {
        let (rows, next) = store.get_nodes_by_label_page(NodeLabel::ConflictNode, PAGE, after)?;
        out.extend(rows);
        match next {
            Some(cursor) => after = Some(cursor),
            None => return Ok(out),
        }
    }
}

/// 按 `detected_at` 倒序取前 `limit` 条，并补上两端记忆的版本号。
pub(crate) fn list(
    store: &OverGraphStore,
    limit: usize,
    include_resolved: bool,
) -> Result<Vec<ConflictView>, StoreError> {
    let mut rows: Vec<(String, Props)> = all_conflicts(store)?
        .into_iter()
        .filter(|(_, p)| include_resolved || !prop_truthy(p, "resolved"))
        .collect();
    rows.sort_by(|(ak, a), (bk, b)| {
        number(b, "detected_at")
            .total_cmp(&number(a, "detected_at"))
            .then_with(|| ak.cmp(bk))
    });
    rows.truncate(limit);

    let ids: Vec<String> = rows
        .iter()
        .flat_map(|(_, p)| [text(p, "episode_a"), text(p, "episode_b")])
        .filter(|id| !id.is_empty())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let versions: std::collections::HashMap<String, i64> = ids
        .iter()
        .cloned()
        .zip(store.get_nodes_batch(NodeLabel::EpisodeNode, &ids)?)
        .filter_map(|(id, node)| node.map(|(_, p)| (id, version_of(&p))))
        .collect();
    let version = |id: &str| versions.get(id).copied().unwrap_or(1);

    Ok(rows
        .into_iter()
        .map(|(key, p)| {
            let (a, b) = (text(&p, "episode_a"), text(&p, "episode_b"));
            ConflictView {
                id: match text(&p, "id") {
                    id if id.is_empty() => key,
                    id => id,
                },
                episode_a_version: version(&a),
                episode_b_version: version(&b),
                episode_a: a,
                episode_b: b,
                rule_id: text(&p, "rule_id"),
                detected_at: number(&p, "detected_at"),
                resolved: prop_truthy(&p, "resolved"),
            }
        })
        .collect())
}

fn mark_resolved() -> Props {
    Props::from([("resolved".to_string(), PropValue::Bool(true))])
}

/// 调用方持写门。
pub(crate) fn resolve_one(store: &OverGraphStore, id: &str) -> ConflictWrite {
    match store.patch_node_props(NodeLabel::ConflictNode, id, &mark_resolved()) {
        Ok(true) => ConflictWrite::Done(1),
        Ok(false) => ConflictWrite::NotFound,
        Err(e) => ConflictWrite::Unavailable(e.to_string()),
    }
}

/// 调用方持写门。
pub(crate) fn resolve_all(store: &OverGraphStore) -> ConflictWrite {
    let open = match all_conflicts(store) {
        Ok(rows) => rows,
        Err(e) => return ConflictWrite::Unavailable(e.to_string()),
    };
    let mut done = 0;
    for (key, props) in open {
        if prop_truthy(&props, "resolved") {
            continue;
        }
        if let Err(e) = store.patch_node_props(NodeLabel::ConflictNode, &key, &mark_resolved()) {
            return ConflictWrite::Unavailable(format!("{e} (resolved {done} before the error)"));
        }
        done += 1;
    }
    ConflictWrite::Done(done)
}
