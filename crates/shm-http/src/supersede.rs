//! 记忆取代：由写入方指明「新记忆取代哪条旧记忆」，旧记忆保留、只作标记。
//!
//! 旧节点 `superseded_by` = 直接取代它的 id；新节点 `supersedes` = 旧 id 的 JSON 数组。
//! 检索命中旧记忆时换成链上最新的一条，旧的排到结果末尾。不按相似度自动判断取代关系。

use std::collections::{BTreeMap, HashSet};

use shm_retrieval::FusedItem;
use shm_store::{NodeLabel, PropValue, Props, StoreError};
use shm_store_overgraph::OverGraphStore;

use crate::RetrieveScope;

pub(crate) const SUPERSEDED_BY: &str = "superseded_by";
pub(crate) const SUPERSEDED_AT: &str = "superseded_at";
pub(crate) const SUPERSEDES: &str = "supersedes";

/// 直接取代本节点的 id（未被取代 → `None`）。
pub(crate) fn superseded_by(props: &Props) -> Option<&str> {
    match props.get(SUPERSEDED_BY) {
        Some(PropValue::Str(s)) if !s.is_empty() => Some(s),
        _ => None,
    }
}

/// 本节点取代了哪些旧节点。
pub(crate) fn supersedes(props: &Props) -> Vec<String> {
    match props.get(SUPERSEDES) {
        Some(PropValue::Str(s)) => serde_json::from_str(s).unwrap_or_default(),
        _ => Vec::new(),
    }
}

/// `supersedes` 列表 → 属性值（空 → `Null`）。
pub(crate) fn supersedes_prop(ids: &[String]) -> PropValue {
    if ids.is_empty() {
        PropValue::Null
    } else {
        PropValue::Str(serde_json::json!(ids).to_string())
    }
}

/// 从 `id` 出发的取代链（由近到远，不含自己），遇到不存在或不 `visible` 的节点即止。
/// 末尾就是最新的一条；空 = 它自己就是最新。
pub(crate) fn chain(
    store: &OverGraphStore,
    id: &str,
    props: &Props,
    visible: impl Fn(&Props) -> bool,
) -> Result<Vec<String>, StoreError> {
    let mut seen = HashSet::from([id.to_string()]);
    let mut out = Vec::new();
    let mut next = superseded_by(props).map(str::to_string);
    while let Some(id) = next {
        if !seen.insert(id.clone()) {
            break;
        }
        match store.get_node(NodeLabel::EpisodeNode, &id)? {
            Some((_, p)) if visible(&p) => {
                next = superseded_by(&p).map(str::to_string);
                out.push(id);
            }
            _ => break,
        }
    }
    Ok(out)
}

/// 最新的排前、过时的排后；返回新结果和「过时 id → 最新 id」。
///
/// 最新的一条占用过时条目中最靠前的名次（原本没召回也补进来）；分数按名次留在原位，保持降序。
pub(crate) fn newest_first(
    store: &OverGraphStore,
    scope: &RetrieveScope<'_>,
    top_k: usize,
    items: &[FusedItem],
) -> Result<(Vec<FusedItem>, BTreeMap<String, String>), StoreError> {
    let ids: Vec<String> = items.iter().map(|i| i.node_id.clone()).collect();
    let nodes = store.get_nodes_batch(NodeLabel::EpisodeNode, &ids)?;
    let mut outdated = BTreeMap::new();
    for (id, props) in nodes.into_iter().flatten() {
        if let Some(head) = chain(store, &id, &props, |p| scope.allows(p))?.pop() {
            outdated.insert(id, head);
        }
    }
    if outdated.is_empty() {
        return Ok((items.iter().take(top_k).cloned().collect(), outdated));
    }

    let mut placed = HashSet::new();
    let (mut ordered, mut old) = (Vec::new(), Vec::new());
    for item in items {
        let head = outdated.get(&item.node_id);
        if placed.insert(head.unwrap_or(&item.node_id)) {
            ordered.push(FusedItem {
                node_id: head.unwrap_or(&item.node_id).clone(),
                ..item.clone()
            });
        }
        if head.is_some() {
            old.push(item.clone());
        }
    }
    ordered.append(&mut old);
    ordered.truncate(top_k);
    outdated.retain(|id, _| ordered.iter().any(|i| i.node_id == *id));
    for (rank, item) in ordered.iter_mut().enumerate() {
        item.score = items[rank.min(items.len() - 1)].score;
    }
    Ok((ordered, outdated))
}
