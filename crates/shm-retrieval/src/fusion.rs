//! FUSION 三路融合 + 固定尺度归一（对齐 `retrieval/query_router.py::_fuse_results` / `_normalize_scores`）。
//!
//! - 三路权重固定 `vector 0.35 / bm25 0.40 / entity 0.25`（和为 1.0）。
//! - 固定尺度归一：bm25 → `s/(s+1)`（饱和 `(0,1)`）；vector/entity → `clamp(s,0,1)`。
//! - 按 `node_id` 聚合 `Σ (normalized × weight)`；score 降序 + node_id 升序确定性 tie-break。
//! - NaN/Inf 显式 `Err(NonFinite)`，不静默、不裁剪、不跳过。

use std::cmp::Ordering;
use std::collections::BTreeMap;

/// 三路融合权重（固定值，和为 1.0）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FusionWeights {
    pub vector: f64,
    pub bm25: f64,
    pub entity: f64,
}

impl Default for FusionWeights {
    fn default() -> Self {
        Self {
            vector: 0.35,
            bm25: 0.40,
            entity: 0.25,
        }
    }
}

/// 通道标识。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Channel {
    Vector,
    Bm25,
    Entity,
}

/// 单条候选（融合输入统一载体）。
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    pub node_id: String,
    pub score: f64,
}

/// 融合后条目：node_id + 融合分 + 来源位掩码 + 多通道命中标记。
#[derive(Debug, Clone, PartialEq)]
pub struct FusedItem {
    pub node_id: String,
    /// ∈ [0,1]（权重和 1.0 + 各通道归一 ∈[0,1]）。
    pub score: f64,
    /// 位掩码 `SRC_VECTOR | SRC_BM25 | SRC_ENTITY`。
    pub sources: u8,
    /// 多通道命中（`sources.count_ones() >= 2`，对齐 Python `level=fusion_multi`）。
    pub multi: bool,
}

/// 融合错误。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FusionError {
    /// 输入分数非有限（NaN / ±Inf）。
    NonFinite,
    /// 权重非法（和 ≠ 1.0 或含非有限值）。
    InvalidWeights(String),
    /// 分数非法（bm25 负分，BM25 恒 ≥ 0）。
    InvalidScore,
}

/// 来源位掩码位。
pub const SRC_VECTOR: u8 = 0b001;
pub const SRC_BM25: u8 = 0b010;
pub const SRC_ENTITY: u8 = 0b100;
/// 扩展通道来源位（`expansion.rs` 合并回 `FusedItem` 时置位）。
pub const SRC_EXPANSION: u8 = 0b1000;

fn mask_of(channel: Channel) -> u8 {
    match channel {
        Channel::Vector => SRC_VECTOR,
        Channel::Bm25 => SRC_BM25,
        Channel::Entity => SRC_ENTITY,
    }
}

/// 固定尺度归一：bm25 → `s/(s+1)`；vector/entity → `clamp(s,0,1)`。
/// NaN/Inf → `Err(NonFinite)`；bm25 负分 → `Err(InvalidScore)`（BM25 恒 ≥ 0）。
pub fn normalize(channel: Channel, s: f64) -> Result<f64, FusionError> {
    if !s.is_finite() {
        return Err(FusionError::NonFinite);
    }
    match channel {
        Channel::Bm25 => {
            if s < 0.0 {
                return Err(FusionError::InvalidScore);
            }
            Ok(s / (s + 1.0))
        }
        Channel::Vector | Channel::Entity => Ok(s.clamp(0.0, 1.0)),
    }
}

/// 三路融合 + 确定性排序。
///
/// 每通道 `normalize` → 按 `node_id` 累加 `normalized × weight` → score 降序 + node_id 升序。
/// 空 `node_id` 候选跳过；空通道权重不重归一（缺失通道贡献 0）。
pub fn fuse(
    vector: &[Candidate],
    bm25: &[Candidate],
    entity: &[Candidate],
    weights: &FusionWeights,
) -> Result<Vec<FusedItem>, FusionError> {
    // 入口校验：权重和 == 1.0（容差 1e-9）且全有限。
    if !weights.vector.is_finite() || !weights.bm25.is_finite() || !weights.entity.is_finite() {
        return Err(FusionError::InvalidWeights(
            "weight is non-finite".to_string(),
        ));
    }
    let sum = weights.vector + weights.bm25 + weights.entity;
    if (sum - 1.0).abs() > 1e-9 {
        return Err(FusionError::InvalidWeights(format!(
            "weights sum {sum} != 1.0"
        )));
    }
    let mut acc: BTreeMap<String, (f64, u8)> = BTreeMap::new();
    for (channel, candidates, weight) in [
        (Channel::Vector, vector, weights.vector),
        (Channel::Bm25, bm25, weights.bm25),
        (Channel::Entity, entity, weights.entity),
    ] {
        for cand in candidates {
            if cand.node_id.is_empty() {
                continue;
            }
            let normalized = normalize(channel, cand.score)?;
            let entry = acc.entry(cand.node_id.clone()).or_insert((0.0, 0u8));
            entry.0 += normalized * weight;
            entry.1 |= mask_of(channel);
        }
    }
    let mut items: Vec<FusedItem> = acc
        .into_iter()
        .map(|(node_id, (score, sources))| FusedItem {
            node_id,
            score,
            sources,
            multi: sources.count_ones() >= 2,
        })
        .collect();
    // score 降序（有限值，partial_cmp 恒 Some）+ node_id 升序 tie-break。
    items.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(Ordering::Equal)
            .then_with(|| a.node_id.cmp(&b.node_id))
    });
    Ok(items)
}
