//! SchemaEvolver 纯函数（TASK-20261226-01）。
//!
//! 对齐 Python `core/schema_evolver.py` 全量 + `core/dream_pipeline.py` 的
//! `_evolve_attrs/_evolve_rels/_merge_rels_sidecar` 计票逻辑：分区计票（单分区封顶
//! CAP=5、diversity 需 >= MIN_PARTITIONS 独立分区）+ 阈值固化 + 迟滞防抖动。
//!
//! 零 IO、零时钟、无 Verus、零 TRUSTED、无 assume/admit。键哈希用 `KeyHasher` trait，
//! 默认 `Sha256KeyHasher`（`hex(sha256(data))[:8]`，逐字节对齐 Python 的 `blake3_hex`，
//! 其函数名误导、真值为 sha256 前 8 hex）。

use std::collections::BTreeMap;

use sha2::{Digest, Sha256};

/// 常量（对齐 Python `schema_evolver.py` 模块级常量）。
pub const T_EMERGE: f64 = 0.35;
pub const T_SOLIDIFY: f64 = 0.60;
pub const HYST: f64 = 0.15;
pub const CAP: u32 = 5;
pub const MIN_PARTITIONS: u32 = 2;

/// 状态机动作（5 值封闭枚举，对齐 Python `Action`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Ignore,
    Emerge,
    Solidify,
    Strengthen,
    Correct,
}

/// Schema 演化配置（`t_emerge`/`t_solidify`/`hyst`/`cap`/`min_partitions`）。
#[derive(Debug, Clone, PartialEq)]
pub struct SchemaConfig {
    pub t_emerge: f64,
    pub t_solidify: f64,
    pub hyst: f64,
    pub cap: u32,
    pub min_partitions: u32,
}

impl Default for SchemaConfig {
    fn default() -> Self {
        Self {
            t_emerge: T_EMERGE,
            t_solidify: T_SOLIDIFY,
            hyst: HYST,
            cap: CAP,
            min_partitions: MIN_PARTITIONS,
        }
    }
}

/// 属性候选统计（对齐 Python `AttrStat`）。
#[derive(Debug, Clone, PartialEq)]
pub struct AttrStat {
    pub attr_name: String,
    pub value: String,
    pub value_blake3: String,
    pub votes: BTreeMap<String, u32>,
    pub evidence: Vec<String>,
    pub confidence: f64,
}

/// 已固化属性（对齐 Python sidecar 的 `solidified` 块）。
#[derive(Debug, Clone, PartialEq)]
pub struct Solidified {
    pub value: String,
    pub value_blake3: String,
    pub version: u32,
    pub conf: f64,
    pub active: bool,
}

/// 属性侧候选（按 value 聚合；`_seen` 私有，用于证据键去重）。
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    pub value: String,
    pub votes: BTreeMap<String, u32>,
    pub evidence: Vec<String>,
    pub conf: f64,
    pub seen: Vec<String>,
}

/// 属性侧单属性块（candidates 按 vkey 索引 + solidified）。
#[derive(Debug, Clone, PartialEq)]
pub struct AttrBlock {
    pub candidates: BTreeMap<String, Candidate>,
    pub solidified: Option<Solidified>,
}

/// 属性侧 sidecar：`attr_name -> AttrBlock`。
pub type Sidecar = BTreeMap<String, AttrBlock>;

/// 关系侧 slot（对齐 Python sidecar 的 `rels_json[pred][dst_id]`）。
#[derive(Debug, Clone, PartialEq)]
pub struct RelSlot {
    pub target_name: String,
    pub votes: BTreeMap<String, u32>,
    pub evidence: Vec<String>,
    pub conf: f64,
    pub solidified: bool,
}

/// 关系侧 sidecar：`predicate -> dst_entity_id -> RelSlot`。
pub type RelSidecar = BTreeMap<String, BTreeMap<String, RelSlot>>;

/// 属性证据输入（对齐 `_evolve_attrs` 逐条 `extracted` 元素）。
#[derive(Debug, Clone, PartialEq)]
pub struct AttrEvidence {
    pub attr_name: String,
    pub attr_value: String,
    pub partition: String,
    pub evidence_episode_id: String,
}

/// 关系证据输入（对齐 `_merge_rels_sidecar` 的 `(dst_id, pred, conf)`，conf 不参与计票）。
#[derive(Debug, Clone, PartialEq)]
pub struct RelEvidence {
    pub dst_entity_id: String,
    pub predicate: String,
}

/// 键哈希契约：产出 8 hex（对齐 Python `blake3_hex`）。
pub trait KeyHasher {
    fn key(&self, data: &str) -> String;
}

/// 默认键哈希：`hex(sha256(data))[:8]`，逐字节对齐 Python。
#[derive(Debug, Clone, Copy, Default)]
pub struct Sha256KeyHasher;

impl KeyHasher for Sha256KeyHasher {
    fn key(&self, data: &str) -> String {
        let digest = Sha256::digest(data.as_bytes());
        digest[..4]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    }
}

/// 分区计票：`0.6*diversity + 0.4*strength`，round 4。
///
/// 对齐 Python `confidence`（§5.1）：单分区封顶 CAP、负权重回退等权、
/// diversity 封顶 MIN_PARTITIONS、`round(x, 4)`。
pub fn confidence(votes: &BTreeMap<String, u32>, weights: Option<&BTreeMap<String, f64>>) -> f64 {
    if votes.is_empty() {
        return 0.0;
    }
    let cap = CAP as f64;
    let min_p = MIN_PARTITIONS as f64;
    let mut effective_weights: &BTreeMap<String, f64> = weights.unwrap_or(&EMPTY_WEIGHTS);
    if effective_weights.values().any(|w| *w < 0.0) {
        effective_weights = &EMPTY_WEIGHTS;
    }
    let sat: BTreeMap<&str, f64> = votes
        .iter()
        .map(|(p, n)| (p.as_str(), f64::min(*n as f64, cap) / cap))
        .collect();
    let wsum: f64 = sat
        .keys()
        .map(|p| effective_weights.get(*p).copied().unwrap_or(1.0))
        .sum();
    let wsum = if wsum == 0.0 { 1.0 } else { wsum };
    let strength: f64 = sat
        .iter()
        .map(|(p, s)| effective_weights.get(*p).copied().unwrap_or(1.0) * s)
        .sum::<f64>()
        / wsum;
    let diversity = f64::min(1.0, sat.len() as f64 / min_p);
    round4(0.6 * diversity + 0.4 * strength)
}

/// 空权重表（`confidence` 负权重回退 / 默认等权时的引用目标）。
static EMPTY_WEIGHTS: BTreeMap<String, f64> = BTreeMap::new();

/// `round(x, 4)`：`(x*1e4).round()/1e4`，对齐 Python `round(x, 4)`。
fn round4(x: f64) -> f64 {
    (x * 1e4).round() / 1e4
}

/// 属性侧状态机（对齐 Python `decide` §5.2）。
///
/// `IGNORE(<0.35) → EMERGE/SOLIDIFY(未固化) → STRENGTHEN/IGNORE(同值) → CORRECT/IGNORE(冲突值需领先迟滞带)`。
pub fn decide(stat: &AttrStat, solidified: Option<&Solidified>, cfg: &SchemaConfig) -> Action {
    if stat.confidence < cfg.t_emerge {
        return Action::Ignore;
    }
    let Some(solid) = solidified else {
        return if stat.confidence >= cfg.t_solidify {
            Action::Solidify
        } else {
            Action::Emerge
        };
    };
    if !solid.active {
        return if stat.confidence >= cfg.t_solidify {
            Action::Solidify
        } else {
            Action::Emerge
        };
    }
    if solid.value_blake3 == stat.value_blake3 {
        return if stat.confidence > solid.conf {
            Action::Strengthen
        } else {
            Action::Ignore
        };
    }
    // 冲突值：需领先迟滞带才修正
    if stat.confidence >= solid.conf + cfg.hyst {
        Action::Correct
    } else {
        Action::Ignore
    }
}

/// 属性侧累票（对齐 Python `accumulate_votes`）。
///
/// candidate 按 value 聚合 + 证据键（`episode:attr:value:partition` 的 sha256[:8]）去重
/// → 分区累票 → 重算 confidence。深拷贝入参，不修改原 sidecar。
pub fn accumulate_votes(
    sidecar: Sidecar,
    extracted: &[AttrEvidence],
    hasher: &dyn KeyHasher,
) -> Sidecar {
    let mut out = sidecar;
    for ex in extracted {
        let attr = ex.attr_name.as_str();
        let block = out
            .entry(ex.attr_name.clone())
            .or_insert_with(|| AttrBlock {
                candidates: BTreeMap::new(),
                solidified: None,
            });
        let vkey = hasher.key(&ex.attr_value);
        let cand = block.candidates.entry(vkey).or_insert_with(|| Candidate {
            value: ex.attr_value.clone(),
            votes: BTreeMap::new(),
            evidence: Vec::new(),
            conf: 0.0,
            seen: Vec::new(),
        });
        // 证据键去重（同一证据重放不计二次票；含 partition）
        let ekey = hasher.key(&format!(
            "{}:{}:{}:{}",
            ex.evidence_episode_id, attr, ex.attr_value, ex.partition
        ));
        if cand.seen.contains(&ekey) {
            continue;
        }
        cand.seen.push(ekey);
        let n = cand.votes.entry(ex.partition.clone()).or_insert(0);
        *n += 1;
        if !cand.evidence.contains(&ex.evidence_episode_id) {
            cand.evidence.push(ex.evidence_episode_id.clone());
        }
        cand.conf = confidence(&cand.votes, None);
    }
    out
}

/// 关系侧累票（对齐 Python `_merge_rels_sidecar`）。
///
/// 硬编码分区 `"rel_extract"`、无证据键去重（与属性侧不对称，1:1 保持），
/// `slot.conf = confidence(votes)`。深拷贝入参。
pub fn accumulate_rel_votes(sidecar: RelSidecar, rels: &[RelEvidence]) -> RelSidecar {
    let mut out = sidecar;
    for rel in rels {
        let slot = out
            .entry(rel.predicate.clone())
            .or_default()
            .entry(rel.dst_entity_id.clone())
            .or_insert_with(|| RelSlot {
                target_name: String::new(),
                votes: BTreeMap::new(),
                evidence: Vec::new(),
                conf: 0.0,
                solidified: false,
            });
        let n = slot.votes.entry("rel_extract".to_string()).or_insert(0);
        *n += 1;
        slot.conf = confidence(&slot.votes, None);
    }
    out
}
