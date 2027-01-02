//! Schema 演化的落库：读现行记忆与关联实体 → 计划 → 先写审计 → 再写库。

use shm_governance::audit::{AuditOperation, BlockStats, OpType};
use shm_store::{EdgeLabel, NodeLabel, NodeRef, PropValue, Props, StoreError};
use shm_store_overgraph::OverGraphStore;

use super::evolve::{EvolveOutcome, EvolvePlan, EvolveRequest, LinkedEntity, Planner};
use super::extract::EntityView;
use crate::sidecar::audit::AuditBackend;
use crate::sidecar::dream_source::prop_truthy;

/// 全量重放最多读取的记忆条数。
const REPLAY_LIMIT: usize = 500;
/// 每条记忆最多读取的关联实体数。
const LINK_LIMIT: usize = 100;

fn prop_str<'a>(props: &'a Props, key: &str) -> Option<&'a str> {
    match props.get(key) {
        Some(PropValue::Str(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// 现行 = 未归档、未被取代、未隔离。
pub(crate) fn is_current(props: &Props) -> bool {
    !prop_truthy(props, "archived")
        && !prop_truthy(props, "quarantine")
        && crate::supersede::superseded_by(props).is_none()
}

fn select_episodes(
    store: &OverGraphStore,
    ids: Option<&[String]>,
) -> Result<Vec<(String, Props)>, StoreError> {
    let rows = match ids {
        Some(ids) => {
            let mut rows = Vec::new();
            for id in ids {
                if let Some((key, props)) = store.get_node(NodeLabel::EpisodeNode, id)? {
                    rows.push((key, props));
                }
            }
            rows
        }
        None => store.get_nodes_by_label_paged(NodeLabel::EpisodeNode, REPLAY_LIMIT)?,
    };
    Ok(rows.into_iter().filter(|(_, p)| is_current(p)).collect())
}

fn linked_entities(
    store: &OverGraphStore,
    episode_id: &str,
    only: Option<&[String]>,
) -> Result<Vec<LinkedEntity>, StoreError> {
    let episode = NodeRef {
        label: NodeLabel::EpisodeNode,
        key: episode_id.to_string(),
    };
    let mut out = Vec::new();
    for edge in store
        .incoming_edges(&episode, Some(EdgeLabel::Mentions))?
        .into_iter()
        .take(LINK_LIMIT)
    {
        if edge.from.label != NodeLabel::EntityNode {
            continue;
        }
        let Some((key, props)) = store.get_node(NodeLabel::EntityNode, &edge.from.key)? else {
            continue;
        };
        let id = prop_str(&props, "id").unwrap_or(&key).to_string();
        if only.is_some_and(|o| !o.contains(&id)) || prop_truthy(&props, "archived") {
            continue;
        }
        let name = prop_str(&props, "name")
            .or_else(|| prop_str(&props, "norm_name"))
            .unwrap_or_default()
            .to_string();
        let entity_type = prop_str(&props, "entity_type")
            .unwrap_or("Person")
            .to_string();
        let sidecar = |prop| store.get_prop_json(NodeLabel::EntityNode, &key, prop);
        out.push(LinkedEntity {
            view: EntityView {
                id,
                name,
                entity_type,
            },
            attrs_json: sidecar("attrs_json")?.unwrap_or_default(),
            rels_json: sidecar("rels_json")?.unwrap_or_default(),
        });
    }
    Ok(out)
}

fn audit_ops(plan: &EvolvePlan) -> Vec<AuditOperation> {
    let create = |node_id: String, value: String, reason: &str| AuditOperation {
        op_type: OpType::Create,
        node_id,
        old_value: None,
        new_value: Some(value),
        reason: reason.to_string(),
    };
    let mut ops = Vec::new();
    for p in &plan.pvns {
        ops.push(create(
            p.key.clone(),
            format!("{}.{}={}", p.entity_id, p.attr_name, p.value),
            "ontology evolve: solidify attribute",
        ));
        if let Some(old) = &p.supersedes {
            ops.push(AuditOperation {
                op_type: OpType::Update,
                node_id: old.clone(),
                old_value: None,
                new_value: Some(format!("expired_at={}", p.valid_from)),
                reason: "ontology evolve: attribute corrected".to_string(),
            });
        }
    }
    for e in &plan.edges {
        ops.push(create(
            format!("{}-[REL_{}]->{}", e.src, e.predicate, e.dst),
            format!("confidence={}", e.confidence),
            "ontology evolve: solidify relation",
        ));
    }
    for e in &plan.entities {
        ops.push(AuditOperation {
            op_type: OpType::Update,
            node_id: e.id.clone(),
            old_value: Some(
                serde_json::json!({"attrs_json": e.before_attrs, "rels_json": e.before_rels})
                    .to_string(),
            ),
            new_value: Some(
                serde_json::json!({"attrs_json": e.attrs_json, "rels_json": e.rels_json})
                    .to_string(),
            ),
            reason: "ontology evolve: sidecar votes".to_string(),
        });
    }
    ops
}

fn str_props(pairs: &[(&str, &str)]) -> Props {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), PropValue::Str(v.to_string())))
        .collect()
}

/// 落库顺序：属性版本 → 关系边 → 实体侧车。中途失败时侧车还没记票，重跑可以补齐。
fn write_plan(store: &OverGraphStore, plan: &EvolvePlan) -> Result<(), StoreError> {
    let pvn = |key: &str| NodeRef {
        label: NodeLabel::PropertyVerNode,
        key: key.to_string(),
    };
    for p in &plan.pvns {
        let mut props = str_props(&[
            ("id", &p.key),
            ("entity_id", &p.entity_id),
            ("attr_name", &p.attr_name),
            ("value", &p.value),
        ]);
        props.insert("valid_from".into(), PropValue::Float(p.valid_from));
        store.upsert_node(NodeLabel::PropertyVerNode, &p.key, &props, None)?;
        if let Some(old) = &p.supersedes {
            let mut expire = Props::new();
            expire.insert("expired_at".into(), PropValue::Float(p.valid_from));
            store.patch_node_props(NodeLabel::PropertyVerNode, old, &expire)?;
            store.upsert_edge(
                &pvn(old),
                &pvn(&p.key),
                &EdgeLabel::Supersedes,
                &Props::new(),
            )?;
        }
    }
    let entity = |key: &str| NodeRef {
        label: NodeLabel::EntityNode,
        key: key.to_string(),
    };
    for e in &plan.edges {
        let mut props = str_props(&[("predicate", &e.predicate)]);
        props.insert("confidence".into(), PropValue::Float(e.confidence));
        props.insert(
            "evidence_episode_ids".into(),
            PropValue::Str(serde_json::json!(e.evidence).to_string()),
        );
        store.upsert_edge(
            &entity(&e.src),
            &entity(&e.dst),
            &EdgeLabel::Rel(e.predicate.clone()),
            &props,
        )?;
    }
    for e in &plan.entities {
        let changes = str_props(&[("attrs_json", &e.attrs_json), ("rels_json", &e.rels_json)]);
        store.patch_node_props(NodeLabel::EntityNode, &e.id, &changes)?;
    }
    Ok(())
}

/// 真写时调用方须已持写门。`dry_run` 只返回统计，不写审计也不改库。
pub fn run(
    store: &OverGraphStore,
    req: &EvolveRequest,
    audit: Option<&dyn AuditBackend>,
    now: f64,
) -> EvolveOutcome {
    let unavailable = |e: StoreError| EvolveOutcome::Unavailable {
        message: e.to_string(),
    };
    let episodes = match select_episodes(store, req.episode_ids.as_deref()) {
        Ok(rows) => rows,
        Err(e) => return unavailable(e),
    };
    let mut planner = Planner::default();
    for (key, props) in &episodes {
        let content = prop_str(props, "content").unwrap_or_default();
        let id = prop_str(props, "id").unwrap_or(key);
        if content.is_empty() {
            continue;
        }
        match linked_entities(store, id, req.entity_ids.as_deref()) {
            Ok(linked) => planner.observe(id, content, &linked),
            Err(e) => return unavailable(e),
        }
    }
    let plan = planner.finish(now);
    if req.dry_run || plan.is_empty() {
        return EvolveOutcome::Done(planner.stats);
    }
    let ops = audit_ops(&plan);
    let stats = BlockStats {
        created: (plan.pvns.len() + plan.edges.len()) as u64,
        updated: plan.entities.len() as u64,
        deleted: 0,
        before_size: 0,
        after_size: 0,
    };
    let Some(audit) = audit else {
        return EvolveOutcome::AuditFailed {
            message: "audit backend not configured".to_string(),
        };
    };
    if let Err(e) = audit.append(&ops, &stats) {
        return EvolveOutcome::AuditFailed {
            message: e.to_string(),
        };
    }
    match write_plan(store, &plan) {
        Ok(()) => EvolveOutcome::Done(planner.stats),
        Err(e) => EvolveOutcome::Unavailable {
            message: format!("{e} (partial changes were audited; rerun to complete)"),
        },
    }
}
