//! SHM-RS R5 检索管线编排断言 #1–#8（design §7）。
//!
//! 纯函数 + 固定候选 + ManualClock（无真实 sleep）。每条断言都对「错权重/错归一/错排序/
//! 错截断/错降级」可证伪（不恒真、不自比）。

use std::sync::Arc;

use shm_retrieval::{
    BOOST_ENTITY, Candidate, CandidateSource, ExpansionCandidate, ExpansionChannel,
    ExpansionChannelFn, FusedItem, FusionWeights, IdentityReranker, ManualClock, RERANK_INPUT_K,
    Reranker, RetrievePipeline, SRC_EXPANSION, Strategy, expansion_score, run_retrieve_pipeline,
};

fn cand(id: &str, score: f64) -> Candidate {
    Candidate {
        node_id: id.to_string(),
        score,
    }
}

/// 固定三路候选来源。
struct FixedSource {
    vector: Vec<Candidate>,
    bm25: Vec<Candidate>,
    entity: Vec<Candidate>,
}

impl CandidateSource for FixedSource {
    fn vector(&self, _q: &str) -> Vec<Candidate> {
        self.vector.clone()
    }
    fn bm25(&self, _q: &str) -> Vec<Candidate> {
        self.bm25.clone()
    }
    fn entity(&self, _q: &str) -> Vec<Candidate> {
        self.entity.clone()
    }
}

/// 取候选时推进时钟的来源（模拟慢通道耗尽预算）。
struct AdvancingSource {
    clock: Arc<ManualClock>,
    advance_to: f64,
    vector: Vec<Candidate>,
}

impl CandidateSource for AdvancingSource {
    fn vector(&self, _q: &str) -> Vec<Candidate> {
        self.clock.set(self.advance_to);
        self.vector.clone()
    }
    fn bm25(&self, _q: &str) -> Vec<Candidate> {
        Vec::new()
    }
    fn entity(&self, _q: &str) -> Vec<Candidate> {
        Vec::new()
    }
}

/// 逆序重排器：反转头部 + 把分数改写为 `100 + idx`（证明 rerank 是「变换」而非追加）。
struct ReverseReranker;

impl Reranker for ReverseReranker {
    fn rerank(&self, _q: &str, items: Vec<FusedItem>) -> Vec<FusedItem> {
        let mut out = items;
        out.reverse();
        for (i, it) in out.iter_mut().enumerate() {
            // 递减重打分：反转后的新顺序在后续扩展合并的降序排序中保持（真实 reranker 亦返回降序）。
            it.score = 100.0 - i as f64;
        }
        out
    }
}

fn pipeline<'a>(
    reranker: &'a dyn Reranker,
    channels: &'a [ExpansionChannelFn<'a>],
) -> RetrievePipeline<'a> {
    RetrievePipeline {
        weights: FusionWeights::default(),
        reranker,
        channels,
        max_append: [20; 4],
    }
}

// ── #1 三路固定候选 → 融合分 == Σ(normalize×w) 且降序 ──────────────────────
#[test]
fn fusion_weights_and_desc_order() {
    let clock = ManualClock::new(0.0);
    let src = FixedSource {
        vector: vec![cand("a", 0.8), cand("b", 0.2)],
        bm25: vec![cand("a", 3.0), cand("c", 0.5)],
        entity: vec![cand("a", 0.5), cand("b", 0.9)],
    };
    let rr = IdentityReranker;
    let pl = pipeline(&rr, &[]);
    let r = run_retrieve_pipeline("q", Strategy::Auto, 3.0, &clock, 30, &src, &pl);

    assert!(!r.degraded);
    assert_eq!(r.total_found, 3);
    let ids: Vec<&str> = r.results.iter().map(|i| i.node_id.as_str()).collect();
    assert_eq!(
        ids,
        vec!["a", "b", "c"],
        "score 降序 + node_id 升序 tie-break"
    );

    // 手算 oracle：a = 0.8*0.35 + (3/(3+1))*0.40 + 0.5*0.25
    let exp_a = 0.8 * 0.35 + 0.75 * 0.4 + 0.5 * 0.25;
    let exp_b = 0.2 * 0.35 + 0.9 * 0.25;
    let exp_c = (0.5_f64 / 1.5) * 0.4;
    assert!((r.results[0].score - exp_a).abs() < 1e-12, "a 融合分");
    assert!((r.results[1].score - exp_b).abs() < 1e-12, "b 融合分");
    assert!((r.results[2].score - exp_c).abs() < 1e-12, "c 融合分");
    assert_eq!(r.strategy_used, Strategy::Auto);
}

// ── #2 同 node_id 三路命中 → sources 位掩码 + multi=true ────────────────────
#[test]
fn sources_bitmask_and_multi_flag() {
    let clock = ManualClock::new(0.0);
    let src = FixedSource {
        vector: vec![cand("n", 1.0), cand("m", 0.5)],
        bm25: vec![cand("n", 1.0)],
        entity: vec![cand("n", 1.0)],
    };
    let rr = IdentityReranker;
    let pl = pipeline(&rr, &[]);
    let r = run_retrieve_pipeline("q", Strategy::Hybrid, 3.0, &clock, 30, &src, &pl);

    assert_eq!(r.results.len(), 2);
    let n = &r.results[0];
    assert_eq!(n.node_id, "n");
    assert_eq!(n.sources, 0b111, "三路命中位掩码");
    assert!(n.multi, "三路命中 → multi=true");
    // n = 1.0*0.35 + 0.5*0.40 + 1.0*0.25 = 0.8
    assert!((n.score - 0.8).abs() < 1e-12);

    let m = &r.results[1];
    assert_eq!(m.node_id, "m");
    assert_eq!(m.sources, 0b001, "仅 vector 命中");
    assert!(!m.multi);
}

// ── #3 rerank 用自定义 Reranker 重排头 15，尾部保序 ──────────────────────────
#[test]
fn rerank_transforms_head_15_and_preserves_tail() {
    let clock = ManualClock::new(0.0);
    let vector: Vec<Candidate> = (0..20)
        .map(|i| cand(&format!("n{i:02}"), 1.0 - i as f64 * 0.04))
        .collect();
    let src = FixedSource {
        vector,
        bm25: Vec::new(),
        entity: Vec::new(),
    };
    let rr = ReverseReranker;
    let pl = pipeline(&rr, &[]);
    let r = run_retrieve_pipeline("q", Strategy::Auto, 3.0, &clock, 30, &src, &pl);

    assert_eq!(RERANK_INPUT_K, 15);
    assert_eq!(r.results.len(), 20, "rerank 不改长度");
    // 头 15 被反转并重打分（证明是变换，不是 extend 追加）。
    for (i, item) in r.results.iter().take(15).enumerate() {
        let expect_id = format!("n{:02}", 14 - i);
        assert_eq!(item.node_id, expect_id, "头部第 {i} 位");
        assert!(
            (item.score - (100.0 - i as f64)).abs() < 1e-12,
            "头部重打分 {i}"
        );
    }
    // 尾部 5 条保序、分数未变（仍为 fusion 分 0.35×vector 分）。
    for (j, item) in r.results.iter().skip(15).enumerate() {
        let idx = 15 + j;
        assert_eq!(item.node_id, format!("n{idx:02}"));
        let orig = 0.35 * (1.0 - idx as f64 * 0.04);
        assert!((item.score - orig).abs() < 1e-12, "尾部保序 {idx}");
    }
}

// ── #4 扩展通道超 max_append 截断；扩展分 ≤ 0.9×种子 ─────────────────────────
#[test]
fn expansion_truncates_to_max_append_and_bounded_by_seed() {
    let clock = ManualClock::new(0.0);
    let src = FixedSource {
        vector: vec![cand("seed", 1.0)],
        bm25: Vec::new(),
        entity: Vec::new(),
    };
    let f = |seeds: &[FusedItem]| -> Vec<ExpansionCandidate> {
        let max_seed = seeds.iter().map(|s| s.score).fold(0.0_f64, f64::max);
        (0..5)
            .map(|i| ExpansionCandidate {
                node_id: format!("e{i}"),
                score: expansion_score(max_seed, BOOST_ENTITY),
                channel: ExpansionChannel::Community,
            })
            .collect()
    };
    let fd: &dyn Fn(&[FusedItem]) -> Vec<ExpansionCandidate> = &f;
    let channels: [ExpansionChannelFn<'_>; 1] = [(ExpansionChannel::Community, fd)];
    let rr = IdentityReranker;
    let mut pl = pipeline(&rr, &channels);
    pl.max_append = [2, 0, 0, 0];
    let r = run_retrieve_pipeline("q", Strategy::Auto, 3.0, &clock, 30, &src, &pl);

    let ids: Vec<&str> = r.results.iter().map(|i| i.node_id.as_str()).collect();
    assert_eq!(ids, vec!["seed", "e0", "e1"], "扩展截断到 max_append=2");
    let seed_score = r.results[0].score;
    assert!((seed_score - 0.35).abs() < 1e-12);
    for it in &r.results[1..] {
        assert!(
            it.score <= 0.9 * seed_score + 1e-12,
            "扩展分 {} 必须 ≤ 0.9×种子 {seed_score}",
            it.score
        );
    }
    assert_eq!(r.results[1].sources, SRC_EXPANSION, "扩展命中置位");
}

// ── #5 预算耗尽 → degraded=true + 跳过后续阶段 ──────────────────────────────
#[test]
fn budget_exhausted_skips_rerank_and_expansion() {
    let clock = Arc::new(ManualClock::new(0.0));
    let src = AdvancingSource {
        clock: Arc::clone(&clock),
        advance_to: 3.0,
        vector: vec![cand("n1", 1.0)],
    };
    let f = |seeds: &[FusedItem]| -> Vec<ExpansionCandidate> {
        vec![ExpansionCandidate {
            node_id: "exp".to_string(),
            score: expansion_score(seeds.first().map(|s| s.score).unwrap_or(0.0), BOOST_ENTITY),
            channel: ExpansionChannel::Community,
        }]
    };
    let fd: &dyn Fn(&[FusedItem]) -> Vec<ExpansionCandidate> = &f;
    let channels: [ExpansionChannelFn<'_>; 1] = [(ExpansionChannel::Community, fd)];
    let rr = ReverseReranker;
    let pl = pipeline(&rr, &channels);
    let r = run_retrieve_pipeline("q", Strategy::Auto, 3.0, clock.as_ref(), 30, &src, &pl);

    assert!(r.degraded);
    assert_eq!(r.results.len(), 1, "保留 fusion partial");
    assert_eq!(r.results[0].node_id, "n1");
    assert!(
        (r.results[0].score - 0.35).abs() < 1e-12,
        "reranker 未执行（仍为 fusion 分）"
    );
    assert!(
        !r.results.iter().any(|i| i.node_id == "exp"),
        "extension 未执行"
    );
}

// ── #6 budget_s<=0 → 守卫关闭，全阶段执行、degraded=false ────────────────────
#[test]
fn budget_guard_off_runs_all_stages() {
    let clock = Arc::new(ManualClock::new(0.0));
    let src = AdvancingSource {
        clock: Arc::clone(&clock),
        advance_to: 100.0,
        vector: vec![cand("n1", 1.0)],
    };
    let f = |seeds: &[FusedItem]| -> Vec<ExpansionCandidate> {
        vec![ExpansionCandidate {
            node_id: "exp".to_string(),
            score: expansion_score(seeds.first().map(|s| s.score).unwrap_or(0.0), BOOST_ENTITY),
            channel: ExpansionChannel::Community,
        }]
    };
    let fd: &dyn Fn(&[FusedItem]) -> Vec<ExpansionCandidate> = &f;
    let channels: [ExpansionChannelFn<'_>; 1] = [(ExpansionChannel::Community, fd)];
    let rr = ReverseReranker;
    let pl = pipeline(&rr, &channels);
    let r = run_retrieve_pipeline("q", Strategy::Auto, -1.0, clock.as_ref(), 30, &src, &pl);

    assert!(!r.degraded, "守卫关闭 → 不降级");
    let ids: Vec<&str> = r.results.iter().map(|i| i.node_id.as_str()).collect();
    assert_eq!(ids, vec!["n1", "exp"], "rerank 与 expansion 都执行");
    assert!(
        (r.results[0].score - 100.0).abs() < 1e-12,
        "reranker 变换生效"
    );
}

// ── #7 top_k=3 且融合产 5 条 → 结果恰 3 条 ──────────────────────────────────
#[test]
fn top_k_truncates_final_results() {
    let clock = ManualClock::new(0.0);
    let vector: Vec<Candidate> = (1..=5)
        .map(|i| cand(&format!("n{i}"), 1.0 - i as f64 * 0.1))
        .collect();
    let src = FixedSource {
        vector,
        bm25: Vec::new(),
        entity: Vec::new(),
    };
    let rr = IdentityReranker;
    let pl = pipeline(&rr, &[]);
    let r = run_retrieve_pipeline("q", Strategy::Auto, 3.0, &clock, 3, &src, &pl);

    assert_eq!(r.results.len(), 3);
    assert_eq!(r.total_found, 3);
    let ids: Vec<&str> = r.results.iter().map(|i| i.node_id.as_str()).collect();
    assert_eq!(ids, vec!["n1", "n2", "n3"], "截断保留最高分前 3");
}

// ── #8 含 NaN 向量分 → 软降级（不 panic、不 5xx、degraded=true）───────────────
#[test]
fn non_finite_score_soft_degrades() {
    let clock = ManualClock::new(0.0);
    let src = FixedSource {
        vector: vec![cand("n1", f64::NAN)],
        bm25: Vec::new(),
        entity: Vec::new(),
    };
    let rr = IdentityReranker;
    let pl = pipeline(&rr, &[]);
    let r = run_retrieve_pipeline("q", Strategy::Auto, 3.0, &clock, 30, &src, &pl);

    assert!(r.degraded, "非有限分 → 软降级");
    assert!(r.results.is_empty());
    assert_eq!(r.total_found, 0);

    // 非法权重同款软降级（不 panic）。
    let src2 = FixedSource {
        vector: vec![cand("n1", 0.5)],
        bm25: Vec::new(),
        entity: Vec::new(),
    };
    let pl2 = RetrievePipeline {
        weights: FusionWeights {
            vector: 0.5,
            bm25: 0.5,
            entity: 0.5,
        },
        reranker: &rr,
        channels: &[],
        max_append: [20; 4],
    };
    let r2 = run_retrieve_pipeline("q", Strategy::Auto, 3.0, &clock, 30, &src2, &pl2);
    assert!(r2.degraded);
    assert!(r2.results.is_empty());
}
