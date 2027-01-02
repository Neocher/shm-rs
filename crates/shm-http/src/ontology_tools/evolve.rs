//! Schema 演化的纯计划部分（对齐 Python `POST /ontology/evolve`）：属性/关系侧车计票 → 固化决策。
//! 不碰存储；读写由 `writer::evolve` 完成。

use std::collections::BTreeMap;

use serde_json::{Map, Value, json};
use shm_engine::schema_evolver::{
    Action, AttrBlock, AttrEvidence, AttrStat, Candidate, RelEvidence, RelSidecar, RelSlot,
    SchemaConfig, Sha256KeyHasher, Sidecar, Solidified, T_SOLIDIFY, accumulate_rel_votes,
    accumulate_votes, decide,
};

use super::extract::{EntityView, extract_attributes, extract_relations};

#[derive(Debug, Clone, Default, PartialEq)]
pub struct EvolveRequest {
    /// `None` = 全量重放（最多 500 条现行记忆）。
    pub episode_ids: Option<Vec<String>>,
    /// 只演化这些实体；`None` = 不限（Python 忽略此字段，这里按文档生效）。
    pub entity_ids: Option<Vec<String>>,
    pub dry_run: bool,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct EvolveStats {
    pub entities_scanned: usize,
    pub attrs_extracted: usize,
    pub rels_extracted: usize,
    pub solidified_attrs: usize,
    pub solidified_rels: usize,
    pub corrected: usize,
}

impl EvolveStats {
    pub fn to_json(&self) -> Value {
        json!({
            "entities_scanned": self.entities_scanned,
            "attrs_extracted": self.attrs_extracted,
            "rels_extracted": self.rels_extracted,
            "solidified_attrs": self.solidified_attrs,
            "solidified_rels": self.solidified_rels,
            "corrected": self.corrected,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum EvolveOutcome {
    Done(EvolveStats),
    AuditFailed { message: String },
    Unavailable { message: String },
}

/// 一个 episode 关联的实体及其当前侧车原文。
#[derive(Debug, Clone)]
pub struct LinkedEntity {
    pub view: EntityView,
    pub attrs_json: String,
    pub rels_json: String,
}

/// `attrs_json`：侧车 + 每个属性固化版本对应的 PropertyVerNode key。
#[derive(Debug, Clone, Default)]
struct AttrDoc {
    sidecar: Sidecar,
    pvn_keys: BTreeMap<String, String>,
}

fn votes_from(v: Option<&Value>) -> BTreeMap<String, u32> {
    v.and_then(Value::as_object)
        .map(|m| {
            m.iter()
                .map(|(k, n)| (k.clone(), n.as_u64().unwrap_or(0) as u32))
                .collect()
        })
        .unwrap_or_default()
}

fn strings_from(v: Option<&Value>) -> Vec<String> {
    v.and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn str_of(v: &Value, key: &str) -> String {
    v.get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn f64_of(v: &Value, key: &str) -> f64 {
    v.get(key).and_then(Value::as_f64).unwrap_or(0.0)
}

/// 坏 JSON / 非对象一律视为空侧车（与 Python `_decode_sidecar` 一致）。
fn parse_object(raw: &str) -> Map<String, Value> {
    match serde_json::from_str::<Value>(raw) {
        Ok(Value::Object(m)) => m,
        _ => Map::new(),
    }
}

fn attrs_from_json(raw: &str) -> AttrDoc {
    let mut doc = AttrDoc::default();
    for (attr, block) in parse_object(raw) {
        let mut candidates = BTreeMap::new();
        for (vkey, c) in block
            .get("candidates")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
        {
            candidates.insert(
                vkey.clone(),
                Candidate {
                    value: str_of(c, "value"),
                    votes: votes_from(c.get("votes")),
                    evidence: strings_from(c.get("evidence")),
                    conf: f64_of(c, "conf"),
                    seen: strings_from(c.get("_seen")),
                },
            );
        }
        let solidified = block.get("solidified").filter(|s| s.is_object()).map(|s| {
            if let Some(k) = s
                .get("pvn_key")
                .and_then(Value::as_str)
                .filter(|k| !k.is_empty())
            {
                doc.pvn_keys.insert(attr.clone(), k.to_string());
            }
            Solidified {
                value: str_of(s, "value"),
                value_blake3: str_of(s, "value_blake3"),
                version: s.get("version").and_then(Value::as_u64).unwrap_or(0) as u32,
                conf: f64_of(s, "conf"),
                active: s.get("active").and_then(Value::as_bool).unwrap_or(false),
            }
        });
        doc.sidecar.insert(
            attr,
            AttrBlock {
                candidates,
                solidified,
            },
        );
    }
    doc
}

fn attrs_to_json(doc: &AttrDoc) -> String {
    let mut root = Map::new();
    for (attr, block) in &doc.sidecar {
        let cands: Map<String, Value> = block
            .candidates
            .iter()
            .map(|(k, c)| {
                (
                    k.clone(),
                    json!({
                        "value": c.value, "votes": c.votes, "evidence": c.evidence,
                        "conf": c.conf, "_seen": c.seen,
                    }),
                )
            })
            .collect();
        let mut b = Map::new();
        b.insert("candidates".into(), Value::Object(cands));
        if let Some(s) = &block.solidified {
            b.insert(
                "solidified".into(),
                json!({
                    "value": s.value, "value_blake3": s.value_blake3, "version": s.version,
                    "conf": s.conf, "pvn_key": doc.pvn_keys.get(attr).cloned().unwrap_or_default(),
                    "active": s.active,
                }),
            );
        }
        root.insert(attr.clone(), Value::Object(b));
    }
    Value::Object(root).to_string()
}

fn rels_from_json(raw: &str) -> RelSidecar {
    let mut out = RelSidecar::new();
    for (pred, dsts) in parse_object(raw) {
        let Some(dsts) = dsts.as_object() else {
            continue;
        };
        for (dst, s) in dsts {
            out.entry(pred.clone()).or_default().insert(
                dst.clone(),
                RelSlot {
                    target_name: str_of(s, "target_name"),
                    votes: votes_from(s.get("votes")),
                    evidence: strings_from(s.get("evidence")),
                    conf: f64_of(s, "conf"),
                    solidified: s
                        .get("solidified")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                },
            );
        }
    }
    out
}

fn rels_to_json(rels: &RelSidecar) -> String {
    let root: Map<String, Value> = rels
        .iter()
        .map(|(pred, dsts)| {
            let d: Map<String, Value> = dsts
                .iter()
                .map(|(dst, s)| {
                    (
                        dst.clone(),
                        json!({
                            "target_name": s.target_name, "votes": s.votes,
                            "evidence": s.evidence, "conf": s.conf, "solidified": s.solidified,
                        }),
                    )
                })
                .collect();
            (pred.clone(), Value::Object(d))
        })
        .collect();
    Value::Object(root).to_string()
}

struct EntityDoc {
    attrs: AttrDoc,
    rels: RelSidecar,
    before_attrs: String,
    before_rels: String,
}

/// 待写的 PropertyVerNode；`supersedes` 的旧版本要补 `expired_at` 并连 SUPERSEDES 边。
#[derive(Debug, Clone, PartialEq)]
pub struct PvnWrite {
    pub key: String,
    pub entity_id: String,
    pub attr_name: String,
    pub value: String,
    pub valid_from: f64,
    pub supersedes: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RelEdgeWrite {
    pub src: String,
    pub dst: String,
    pub predicate: String,
    pub confidence: f64,
    pub evidence: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EntityWrite {
    pub id: String,
    pub attrs_json: String,
    pub rels_json: String,
    pub before_attrs: String,
    pub before_rels: String,
}

#[derive(Debug, Default)]
pub struct EvolvePlan {
    pub pvns: Vec<PvnWrite>,
    pub edges: Vec<RelEdgeWrite>,
    pub entities: Vec<EntityWrite>,
}

impl EvolvePlan {
    pub fn is_empty(&self) -> bool {
        self.pvns.is_empty() && self.edges.is_empty() && self.entities.is_empty()
    }
}

#[derive(Default)]
pub struct Planner {
    docs: BTreeMap<String, EntityDoc>,
    pub stats: EvolveStats,
}

impl Planner {
    /// 读一条现行记忆：抽属性与关系，把票累进各实体的侧车（同一 episode 的同一证据不重复计票）。
    pub fn observe(&mut self, episode_id: &str, content: &str, linked: &[LinkedEntity]) {
        if linked.is_empty() {
            return;
        }
        for l in linked {
            self.docs
                .entry(l.view.id.clone())
                .or_insert_with(|| EntityDoc {
                    attrs: attrs_from_json(&l.attrs_json),
                    rels: rels_from_json(&l.rels_json),
                    before_attrs: l.attrs_json.clone(),
                    before_rels: l.rels_json.clone(),
                });
        }
        self.stats.entities_scanned += linked.len();
        let views: Vec<EntityView> = linked.iter().map(|l| l.view.clone()).collect();

        let attrs: Vec<_> = extract_attributes(content, &views)
            .into_iter()
            .filter(|a| shm_engine::scan_credentials(&a.attr_value).is_empty())
            .collect();
        self.stats.attrs_extracted += attrs.len();
        let mut by_entity: BTreeMap<&str, Vec<AttrEvidence>> = BTreeMap::new();
        for a in &attrs {
            by_entity
                .entry(&a.entity_id)
                .or_default()
                .push(AttrEvidence {
                    attr_name: a.attr_name.to_string(),
                    attr_value: a.attr_value.clone(),
                    partition: a.partition.to_string(),
                    evidence_episode_id: episode_id.to_string(),
                });
        }
        for (id, ev) in by_entity {
            let doc = self.docs.get_mut(id).expect("实体已载入");
            doc.attrs.sidecar = accumulate_votes(
                std::mem::take(&mut doc.attrs.sidecar),
                &ev,
                &Sha256KeyHasher,
            );
        }

        let find = |name: &str| {
            views
                .iter()
                .find(|v| v.name.to_lowercase() == name.to_lowercase())
        };
        for t in extract_relations(content) {
            let (Some(src), Some(dst)) = (find(&t.subject), find(&t.object)) else {
                continue;
            };
            if src.id == dst.id
                || shm_engine::scan_credentials(&t.subject).len()
                    + shm_engine::scan_credentials(&t.object).len()
                    > 0
            {
                continue;
            }
            self.stats.rels_extracted += 1;
            let doc = self.docs.get_mut(&src.id).expect("实体已载入");
            let seen = doc
                .rels
                .get(t.relation)
                .and_then(|d| d.get(&dst.id))
                .is_some_and(|s| s.evidence.iter().any(|e| e == episode_id));
            if seen {
                continue;
            }
            let rels = std::mem::take(&mut doc.rels);
            doc.rels = accumulate_rel_votes(
                rels,
                &[RelEvidence {
                    dst_entity_id: dst.id.clone(),
                    predicate: t.relation.to_string(),
                }],
            );
            let slot = doc
                .rels
                .get_mut(t.relation)
                .and_then(|d| d.get_mut(&dst.id))
                .expect("刚累过票");
            slot.conf = slot.conf.max(t.confidence);
            slot.evidence.push(episode_id.to_string());
            slot.target_name = dst.name.clone();
        }
    }

    /// 决策固化：返回要落库的变更；统计写入 `self.stats`。
    pub fn finish(&mut self, now: f64) -> EvolvePlan {
        let cfg = SchemaConfig::default();
        let mut plan = EvolvePlan::default();
        let stats = &mut self.stats;
        for (id, doc) in &mut self.docs {
            for (attr, block) in &mut doc.attrs.sidecar {
                let mut solidified = block.solidified.clone();
                let candidates: Vec<_> = block
                    .candidates
                    .iter()
                    .map(|(k, c)| (k.clone(), c.clone()))
                    .collect();
                for (vkey, c) in candidates {
                    let stat = AttrStat {
                        attr_name: attr.clone(),
                        value: c.value.clone(),
                        value_blake3: vkey.clone(),
                        votes: c.votes.clone(),
                        evidence: c.evidence.clone(),
                        confidence: c.conf,
                    };
                    let action = decide(&stat, solidified.as_ref(), &cfg);
                    if !matches!(action, Action::Solidify | Action::Correct) {
                        continue;
                    }
                    let version = solidified.as_ref().map_or(0, |s| s.version) + 1;
                    let key = format!("pv:{id}:{attr}:{vkey}:{version}");
                    let supersedes = (action == Action::Correct)
                        .then(|| doc.attrs.pvn_keys.get(attr).cloned())
                        .flatten();
                    plan.pvns.push(PvnWrite {
                        key: key.clone(),
                        entity_id: id.clone(),
                        attr_name: attr.clone(),
                        value: c.value.clone(),
                        valid_from: now,
                        supersedes,
                    });
                    doc.attrs.pvn_keys.insert(attr.clone(), key);
                    solidified = Some(Solidified {
                        value: c.value,
                        value_blake3: vkey,
                        version,
                        conf: c.conf,
                        active: true,
                    });
                    if action == Action::Correct {
                        stats.corrected += 1;
                    } else {
                        stats.solidified_attrs += 1;
                    }
                }
                block.solidified = solidified;
            }
            for (pred, dsts) in &mut doc.rels {
                for (dst, slot) in dsts {
                    if slot.conf >= T_SOLIDIFY && !slot.solidified {
                        plan.edges.push(RelEdgeWrite {
                            src: id.clone(),
                            dst: dst.clone(),
                            predicate: pred.clone(),
                            confidence: slot.conf,
                            evidence: slot.evidence.clone(),
                        });
                        slot.solidified = true;
                        stats.solidified_rels += 1;
                    }
                }
            }
            let (attrs_json, rels_json) = (attrs_to_json(&doc.attrs), rels_to_json(&doc.rels));
            if parse_object(&attrs_json) != parse_object(&doc.before_attrs)
                || parse_object(&rels_json) != parse_object(&doc.before_rels)
            {
                plan.entities.push(EntityWrite {
                    id: id.clone(),
                    attrs_json,
                    rels_json,
                    before_attrs: doc.before_attrs.clone(),
                    before_rels: doc.before_rels.clone(),
                });
            }
        }
        plan
    }
}
