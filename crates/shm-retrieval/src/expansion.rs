//! 受控扩展通道（SDD 4 组：社区→实体→作用域→事实/属性）。
//!
//! 扩展分 = `max_seed × clamp(boost, 0, 0.9)`，恒 ≤ 0.9×最高种子，扩展项永不压过最高种子。
//! 通道抽象为 `Fn(&[FusedItem]) -> Vec<ExpansionCandidate>` 纯函数（库访问留调用方）。

use std::cmp::Ordering;
use std::collections::BTreeMap;

use crate::fusion::{FusedItem, SRC_EXPANSION};

/// 受控扩展通道（SDD 4 组，固定顺序）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpansionChannel {
    Community,
    Entity,
    Scope,
    FactAttribute,
}

/// 固定执行顺序（对齐 SDD「社区→实体→作用域→事实/属性」）。
pub const EXPANSION_ORDER: [ExpansionChannel; 4] = [
    ExpansionChannel::Community,
    ExpansionChannel::Entity,
    ExpansionChannel::Scope,
    ExpansionChannel::FactAttribute,
];

/// 单条扩展候选（score 已按通道 boost 缩放）。
#[derive(Debug, Clone, PartialEq)]
pub struct ExpansionCandidate {
    pub node_id: String,
    pub score: f64,
    pub channel: ExpansionChannel,
}

/// 通道 boost 常量（对齐 Python 注释 `query_router.py:1981-1998`）。
pub const BOOST_ENTITY: f64 = 0.9; // entity/scope
pub const BOOST_ATTRIBUTE: f64 = 0.85; // attribute
// 其余通道（mesa 0.4 / visual 0.6 / property 0.6 / schema 0.5）留 M4 后续。

/// 每通道独立 max_append 上限（默认 20，对齐 Python `_ENTITY_EXPANSION_MAX_APPEND=20`）。
pub const DEFAULT_MAX_APPEND: usize = 20;

/// 单条扩展通道：`(通道, 执行函数)`。执行函数为纯函数（种子集合 → 扩展候选）。
pub type ExpansionChannelFn<'a> = (
    ExpansionChannel,
    &'a dyn Fn(&[FusedItem]) -> Vec<ExpansionCandidate>,
);

/// 扩展分：`max_seed × clamp(boost, 0, 0.9)`，恒 ≤ 0.9×种子分。
///
/// `max_seed` 来自 `FusedItem.score`（`fuse` 已保证 ∈[0,1]、非负、有限），
/// 故本函数无需 Err，仅 `debug_assert` 防御。
pub fn expansion_score(max_seed: f64, boost: f64) -> f64 {
    debug_assert!(max_seed.is_finite() && max_seed >= 0.0);
    max_seed * boost.clamp(0.0, 0.9)
}

/// 受控扩展编排：按 `EXPANSION_ORDER` 依次调用通道，append + 去重 + 排序。
///
/// - `channels` 提供 `(通道, Fn)` 对；执行顺序恒为 `EXPANSION_ORDER`（无视切片序）。
/// - `max_append: &[usize; 4]` 每通道独立上限（默认 `[DEFAULT_MAX_APPEND; 4]`），超则截断。
/// - 同 `node_id` 去重保留最高分；扩展命中 OR 入 `SRC_EXPANSION` 位。
pub fn expand_controlled(
    seeds: &[FusedItem],
    channels: &[ExpansionChannelFn<'_>],
    max_append: &[usize; 4],
) -> Vec<FusedItem> {
    let mut expanded: Vec<ExpansionCandidate> = Vec::new();
    for (idx, ch) in EXPANSION_ORDER.iter().enumerate() {
        if let Some((_, f)) = channels.iter().find(|(c, _)| c == ch) {
            let mut got = f(seeds);
            got.truncate(max_append[idx]);
            expanded.extend(got);
        }
    }
    // 没有扩展命中就原样返回：再排一次会让同分条目按 node_id 重排，打乱 rerank 的顺序。
    if expanded.is_empty() {
        return seeds.to_vec();
    }
    // 合并：种子 + 扩展，同 node_id 保留最高分，扩展命中 OR 入 EXPANSION 位。
    let mut merged: BTreeMap<String, (f64, u8)> = BTreeMap::new();
    for s in seeds {
        merged.insert(s.node_id.clone(), (s.score, s.sources));
    }
    for c in &expanded {
        match merged.get_mut(&c.node_id) {
            Some(entry) => {
                if c.score > entry.0 {
                    entry.0 = c.score;
                }
                entry.1 |= SRC_EXPANSION;
            }
            None => {
                merged.insert(c.node_id.clone(), (c.score, SRC_EXPANSION));
            }
        }
    }
    let mut items: Vec<FusedItem> = merged
        .into_iter()
        .map(|(node_id, (score, sources))| FusedItem {
            node_id,
            score,
            sources,
            multi: sources.count_ones() >= 2,
        })
        .collect();
    // score 降序 + node_id 升序 tie-break（复用 17 口径）。
    items.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(Ordering::Equal)
            .then_with(|| a.node_id.cmp(&b.node_id))
    });
    items
}
