//! TASK-20261224-18 B/C 组：扩展分上限 + 编排/顺序/去重（12 组断言）。

use shm_retrieval::{
    BOOST_ATTRIBUTE, BOOST_ENTITY, DEFAULT_MAX_APPEND, EXPANSION_ORDER, ExpansionCandidate,
    ExpansionChannel, ExpansionChannelFn, FusedItem, SRC_EXPANSION, SRC_VECTOR, expand_controlled,
    expansion_score,
};

fn seed(id: &str, score: f64) -> FusedItem {
    FusedItem {
        node_id: id.to_string(),
        score,
        sources: SRC_VECTOR,
        multi: false,
    }
}

fn max_seed(seeds: &[FusedItem]) -> f64 {
    seeds.iter().map(|s| s.score).fold(0.0, f64::max)
}

fn cand(id: &str, score: f64, ch: ExpansionChannel) -> ExpansionCandidate {
    ExpansionCandidate {
        node_id: id.to_string(),
        score,
        channel: ch,
    }
}

// ── B 组：扩展分上限 ─────────────────────────────────────────────

#[test]
fn b8_entity_boost_0_9() {
    assert_eq!(expansion_score(1.0, 0.9), 0.9);
}

#[test]
fn b9_attribute_boost_0_85() {
    assert_eq!(expansion_score(1.0, 0.85), 0.85);
}

#[test]
fn b10_boost_clamped_at_0_9() {
    assert_eq!(expansion_score(1.0, 1.5), 0.9);
}

#[test]
fn b11_boost_clamped_at_0() {
    assert_eq!(expansion_score(1.0, -0.5), 0.0);
}

#[test]
fn b12_score_never_exceeds_0_9_max_seed() {
    // 固定 seed xorshift32，1000 组。
    let mut state: u32 = 0x1234_5678;
    for _ in 0..1000 {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        let max_seed = (state as f64) / (u32::MAX as f64);
        let boost = (state as f64) / (u32::MAX as f64) * 3.0 - 1.0; // [-1, 2]
        let s = expansion_score(max_seed, boost);
        assert!(
            s <= 0.9 * max_seed,
            "扩展分 {s} 超过 0.9×max_seed={}",
            0.9 * max_seed
        );
    }
}

#[test]
fn b13_empty_seed_zero() {
    assert_eq!(expansion_score(0.0, 0.9), 0.0);
}

// ── C 组：扩展编排/顺序/去重 ─────────────────────────────────────

#[test]
fn c14_channel_order() {
    // Recording 通道按 Community→Entity→Scope→FactAttribute 依次被调。
    use std::rc::Rc;
    let called: Rc<std::cell::RefCell<Vec<ExpansionChannel>>> =
        Rc::new(std::cell::RefCell::new(vec![]));
    let mk = |ch: ExpansionChannel| {
        let called = Rc::clone(&called);
        move |_: &[FusedItem]| -> Vec<ExpansionCandidate> {
            called.borrow_mut().push(ch);
            vec![]
        }
    };
    let fact = mk(ExpansionChannel::FactAttribute);
    let community = mk(ExpansionChannel::Community);
    let entity = mk(ExpansionChannel::Entity);
    let scope = mk(ExpansionChannel::Scope);
    let seeds = [seed("a", 1.0)];
    let channels: Vec<ExpansionChannelFn> = vec![
        (ExpansionChannel::FactAttribute, &fact),
        (ExpansionChannel::Community, &community),
        (ExpansionChannel::Entity, &entity),
        (ExpansionChannel::Scope, &scope),
    ];
    let _ = expand_controlled(&seeds, &channels, &[DEFAULT_MAX_APPEND; 4]);
    assert_eq!(
        *called.borrow(),
        EXPANSION_ORDER.to_vec(),
        "执行顺序须为 EXPANSION_ORDER（无视切片序）"
    );
}

#[test]
fn c15_dedup_seed_wins_over_expansion() {
    // 种子与扩展同 node_id：扩展分 0.9×max_seed < max_seed（种子分），种子胜出。
    let seeds = [seed("x", 1.0)];
    let entity_ch = |s: &[FusedItem]| -> Vec<ExpansionCandidate> {
        let m = max_seed(s);
        vec![cand(
            "x",
            expansion_score(m, BOOST_ENTITY),
            ExpansionChannel::Entity,
        )]
    };
    let channels: Vec<ExpansionChannelFn> = vec![(ExpansionChannel::Entity, &entity_ch)];
    let out = expand_controlled(&seeds, &channels, &[DEFAULT_MAX_APPEND; 4]);
    assert_eq!(out.len(), 1, "同 node_id 去重后仅一条");
    assert_eq!(out[0].node_id, "x");
    assert!(approx(out[0].score, 1.0), "种子分 1.0 应胜出而非 0.9");
}

#[test]
fn c16_expanded_items_bounded() {
    // 多通道混合：全部扩展项（非种子）score ≤ 0.9×max_seed。
    let seeds = [seed("s1", 1.0), seed("s2", 0.5)];
    let mk = |ch: ExpansionChannel, boost: f64| {
        move |s: &[FusedItem]| -> Vec<ExpansionCandidate> {
            let m = max_seed(s);
            (0..5)
                .map(|i| cand(&format!("{ch:?}{i}"), expansion_score(m, boost), ch))
                .collect()
        }
    };
    let community_ch = mk(ExpansionChannel::Community, 0.9);
    let entity_ch = mk(ExpansionChannel::Entity, BOOST_ENTITY);
    let scope_ch = mk(ExpansionChannel::Scope, 0.9);
    let fact_ch = mk(ExpansionChannel::FactAttribute, BOOST_ATTRIBUTE);
    let channels: Vec<ExpansionChannelFn> = vec![
        (ExpansionChannel::Community, &community_ch),
        (ExpansionChannel::Entity, &entity_ch),
        (ExpansionChannel::Scope, &scope_ch),
        (ExpansionChannel::FactAttribute, &fact_ch),
    ];
    let out = expand_controlled(&seeds, &channels, &[DEFAULT_MAX_APPEND; 4]);
    let max_seed = max_seed(&seeds);
    for item in &out {
        if item.node_id.starts_with('s') {
            continue; // 跳过种子项
        }
        assert!(
            item.score <= 0.9 * max_seed,
            "扩展项 {} score {} 超过 0.9×max_seed",
            item.node_id,
            item.score
        );
        assert_eq!(
            item.sources, SRC_EXPANSION,
            "纯扩展项 sources 仅 EXPANSION 位"
        );
    }
}

#[test]
fn c17_empty_seeds_and_channels() {
    let empty: Vec<ExpansionChannelFn> = vec![];
    assert_eq!(
        expand_controlled(&[], &empty, &[DEFAULT_MAX_APPEND; 4]),
        vec![]
    );
}

#[test]
fn c18_max_append_truncate() {
    let seeds = [seed("s", 1.0)];
    let entity_ch = |s: &[FusedItem]| -> Vec<ExpansionCandidate> {
        let m = max_seed(s);
        (0..25)
            .map(|i| {
                cand(
                    &format!("e{i}"),
                    expansion_score(m, BOOST_ENTITY),
                    ExpansionChannel::Entity,
                )
            })
            .collect()
    };
    let channels: Vec<ExpansionChannelFn> = vec![(ExpansionChannel::Entity, &entity_ch)];
    let out = expand_controlled(&seeds, &channels, &[DEFAULT_MAX_APPEND; 4]);
    // 1 种子 + 20 扩展（截断后）= 21。
    let expanded_count = out.iter().filter(|i| i.node_id.starts_with('e')).count();
    assert_eq!(expanded_count, 20, "超 20 条应被截断");
    assert_eq!(out.len(), 21);
}

#[test]
fn c19_deterministic_and_idempotent() {
    let seeds = [seed("s1", 1.0), seed("s2", 0.8)];
    let entity_ch = |s: &[FusedItem]| -> Vec<ExpansionCandidate> {
        let m = max_seed(s);
        vec![cand(
            "s1",
            expansion_score(m, BOOST_ENTITY),
            ExpansionChannel::Entity,
        )]
    };
    let channels: Vec<ExpansionChannelFn> = vec![(ExpansionChannel::Entity, &entity_ch)];
    let a = expand_controlled(&seeds, &channels, &[DEFAULT_MAX_APPEND; 4]);
    let b = expand_controlled(&seeds, &channels, &[DEFAULT_MAX_APPEND; 4]);
    assert_eq!(a, b, "同输入两次输出一致");
    // 第二次对含上轮结果的 seeds 调用（s1 已含），同 node_id 不重复。
    let c = expand_controlled(&a, &channels, &[DEFAULT_MAX_APPEND; 4]);
    assert_eq!(a, c, "对含上轮结果的 seeds 再扩展，同 node_id 去重不重复");
}

fn approx(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-12
}
