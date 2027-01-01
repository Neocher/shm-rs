//! 记忆取代：由写入方指明「新记忆取代哪条旧记忆」，旧记忆保留、只作标记。
//!
//! 旧节点 `superseded_by` = 直接取代它的 id；新节点 `supersedes` = 旧 id 的 JSON 数组。
//! 检索命中旧记忆时换成链上最新的一条，旧的排到结果末尾。不按相似度自动判断取代关系。
//!
//! 部分更正：旧记忆只有一部分过时，仍是现行记忆。旧节点 `amended_by`、新节点 `amends`，
//! 都是 id 的 JSON 数组（一条可被多次更正）。检索排序不变，只附上更正它的 id。

use std::collections::{BTreeMap, HashSet, VecDeque};

use shm_retrieval::FusedItem;
use shm_store::{NodeLabel, PropValue, Props, StoreError};
use shm_store_overgraph::OverGraphStore;

use crate::{MemoryHistory, MemoryVersion, RetrieveScope};

pub(crate) const SUPERSEDED_BY: &str = "superseded_by";
pub(crate) const SUPERSEDED_AT: &str = "superseded_at";
pub(crate) const SUPERSEDES: &str = "supersedes";
pub(crate) const AMENDED_BY: &str = "amended_by";
pub(crate) const AMENDS: &str = "amends";

/// 直接取代本节点的 id（未被取代 → `None`）。
pub(crate) fn superseded_by(props: &Props) -> Option<&str> {
    match props.get(SUPERSEDED_BY) {
        Some(PropValue::Str(s)) if !s.is_empty() => Some(s),
        _ => None,
    }
}

/// 属性里的 id 列表（`SUPERSEDES` / `AMENDED_BY` / `AMENDS`）。
pub(crate) fn id_list(props: &Props, key: &str) -> Vec<String> {
    match props.get(key) {
        Some(PropValue::Str(s)) => serde_json::from_str(s).unwrap_or_default(),
        _ => Vec::new(),
    }
}

/// id 列表 → 属性值（空 → `Null`）。
pub(crate) fn id_list_prop(ids: &[String]) -> PropValue {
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

/// 一次最多列出的版本数。
const HISTORY_MAX: usize = 200;

/// 与 `id` 有取代关系的全部版本：先沿链找到最新一条，再往回展开它取代过的所有旧记忆
/// （一条可取代多条）。从任一版本查都得到同一份，只有 promote 副本例外：它没有反向指向，
/// 只在直接查它时列出。`id` 不存在或不可见 → `None`。
pub(crate) fn history(
    store: &OverGraphStore,
    id: &str,
    scope: &RetrieveScope<'_>,
) -> Result<Option<MemoryHistory>, StoreError> {
    let Some((_, props)) = store
        .get_node(NodeLabel::EpisodeNode, id)?
        .filter(|(_, p)| scope.allows(p))
    else {
        return Ok(None);
    };
    let up = chain(store, id, &props, |p| scope.allows(p))?;
    let current = up.last().map_or(id, String::as_str).to_string();

    // 自己和链上的先放进来：promote 副本只有向前的指向，从新的一端找不到它。
    let mut queue: VecDeque<String> = std::iter::once(id.to_string()).chain(up).collect();
    let mut seen: HashSet<String> = queue.iter().cloned().collect();
    let (mut versions, mut missing) = (Vec::new(), Vec::new());
    let mut truncated = false;
    while let Some(id) = queue.pop_front() {
        let Some((_, props)) = store.get_node(NodeLabel::EpisodeNode, &id)? else {
            missing.push(id);
            continue;
        };
        if !scope.allows(&props) {
            continue;
        }
        if versions.len() == HISTORY_MAX {
            truncated = true;
            break;
        }
        let version = version(id, &props);
        for next in version.supersedes.iter().chain(&version.superseded_by) {
            if seen.insert(next.clone()) {
                queue.push_back(next.clone());
            }
        }
        versions.push(version);
    }

    // 部分更正只展开一层：再往外就是别的事了。更正者若已被取代，把取代它的各条也列出。
    let links: Vec<String> = versions
        .iter()
        .flat_map(|v| v.amended_by.iter().chain(&v.amends).cloned())
        .collect();
    let mut amendments = Vec::new();
    for id in links {
        if !seen.insert(id.clone()) {
            continue;
        }
        let Some((_, props)) = store.get_node(NodeLabel::EpisodeNode, &id)? else {
            missing.push(id);
            continue;
        };
        if !scope.allows(&props) {
            continue;
        }
        if amendments.len() >= HISTORY_MAX {
            truncated = true;
            break;
        }
        let newer = chain(store, &id, &props, |p| scope.allows(p))?;
        amendments.push(version(id, &props));
        for id in newer {
            if seen.insert(id.clone())
                && let Some((_, props)) = store.get_node(NodeLabel::EpisodeNode, &id)?
            {
                amendments.push(version(id, &props));
            }
        }
    }
    oldest_first(&mut versions);
    oldest_first(&mut amendments);
    Ok(Some(MemoryHistory {
        current,
        versions,
        amendments,
        missing,
        truncated,
    }))
}

fn oldest_first(versions: &mut [MemoryVersion]) {
    versions.sort_by(|a, b| {
        a.created_at
            .total_cmp(&b.created_at)
            // 同一秒写入的：被取代的在前。
            .then_with(|| a.superseded_by.is_none().cmp(&b.superseded_by.is_none()))
            .then_with(|| a.node_id.cmp(&b.node_id))
    });
}

fn version(node_id: String, props: &Props) -> MemoryVersion {
    let text = |key: &str| match props.get(key) {
        Some(PropValue::Str(s)) => s.clone(),
        _ => String::new(),
    };
    let number = |key: &str| match props.get(key) {
        Some(PropValue::Float(f)) => Some(*f),
        Some(PropValue::Int(i)) => Some(*i as f64),
        _ => None,
    };
    MemoryVersion {
        node_id,
        content: text("content"),
        source: text("source"),
        created_at: number("created_at").unwrap_or(0.0),
        superseded_by: superseded_by(props).map(str::to_string),
        superseded_at: number(SUPERSEDED_AT),
        supersedes: id_list(props, SUPERSEDES),
        amended_by: id_list(props, AMENDED_BY),
        amends: id_list(props, AMENDS),
        archived: crate::sidecar::dream_source::prop_truthy(props, "archived"),
    }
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

/// `ids` 中被部分更正过的：node_id → 更正它的各条（已被取代的换成最新一条）。
/// 已删除或不可见的更正不列。
pub(crate) fn amended(
    store: &OverGraphStore,
    scope: &RetrieveScope<'_>,
    ids: &[String],
) -> Result<BTreeMap<String, Vec<String>>, StoreError> {
    let mut out = BTreeMap::new();
    let nodes = store.get_nodes_batch(NodeLabel::EpisodeNode, ids)?;
    for (id, props) in nodes.into_iter().flatten() {
        let mut by: Vec<String> = Vec::new();
        for amender in id_list(&props, AMENDED_BY) {
            let Some((_, p)) = store.get_node(NodeLabel::EpisodeNode, &amender)? else {
                continue;
            };
            if !scope.allows(&p) {
                continue;
            }
            let newest = chain(store, &amender, &p, |p| scope.allows(p))?
                .pop()
                .unwrap_or(amender);
            if newest != id && !by.contains(&newest) {
                by.push(newest);
            }
        }
        if !by.is_empty() {
            out.insert(id, by);
        }
    }
    Ok(out)
}
