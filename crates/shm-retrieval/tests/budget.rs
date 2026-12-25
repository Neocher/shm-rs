//! TASK-20261224-19 TDD：检索预算/降级编排。用 `ManualClock` 控制时间，无 sleep、无线程、确定性。

use shm_retrieval::{
    FusedItem, ManualClock, RetrievalResponse, RetrievalStage, SRC_VECTOR, Strategy,
    retrieve_with_budget,
};

fn item(node_id: &str, score: f64) -> FusedItem {
    FusedItem {
        node_id: node_id.to_string(),
        score,
        sources: SRC_VECTOR,
        multi: false,
    }
}

#[test]
fn a1_budget_plenty_runs_all_stages() {
    let clock = ManualClock::new(0.0);
    let mut calls: Vec<RetrievalStage> = Vec::new();
    let c = &clock;
    let resp = retrieve_with_budget("q", Strategy::Auto, 3.0, &clock, |stage| {
        calls.push(stage);
        match stage {
            RetrievalStage::Fusion => {
                c.set(1.0);
                vec![item("a", 0.9)]
            }
            RetrievalStage::Rerank => {
                c.set(2.0);
                vec![item("b", 0.8)]
            }
            RetrievalStage::Expansion => {
                c.set(2.5);
                vec![item("c", 0.7)]
            }
        }
    });
    assert_eq!(
        calls,
        vec![
            RetrievalStage::Fusion,
            RetrievalStage::Rerank,
            RetrievalStage::Expansion
        ]
    );
    assert!(!resp.degraded);
    assert_eq!(resp.results.len(), 3);
    assert_eq!(resp.total_found, 3);
    assert_eq!(resp.latency_ms, 2500.0);
    assert_eq!(resp.strategy_used, Strategy::Auto);
    assert_eq!(resp.query, "q");
}

#[test]
fn a2_latency_ms_units() {
    let clock = ManualClock::new(0.0);
    let c = &clock;
    let resp = retrieve_with_budget("q", Strategy::Auto, 3.0, &clock, |stage| match stage {
        RetrievalStage::Fusion => {
            c.set(1.5);
            vec![item("a", 0.9)]
        }
        _ => vec![],
    });
    assert_eq!(resp.latency_ms, 1500.0);
}

#[test]
fn a3_total_found_equals_results_len() {
    // 0 结果
    let clock = ManualClock::new(0.0);
    let resp = retrieve_with_budget("q", Strategy::Auto, 3.0, &clock, |_| vec![]);
    assert_eq!(resp.total_found, resp.results.len());
    assert_eq!(resp.total_found, 0);

    // 1 结果
    let clock = ManualClock::new(0.0);
    let resp = retrieve_with_budget("q", Strategy::Auto, 3.0, &clock, |stage| {
        if stage == RetrievalStage::Fusion {
            vec![item("a", 0.9)]
        } else {
            vec![]
        }
    });
    assert_eq!(resp.total_found, resp.results.len());
    assert_eq!(resp.total_found, 1);

    // 多结果
    let clock = ManualClock::new(0.0);
    let resp = retrieve_with_budget("q", Strategy::Auto, 3.0, &clock, |stage| {
        if stage == RetrievalStage::Fusion {
            vec![item("a", 0.9), item("b", 0.8)]
        } else {
            vec![]
        }
    });
    assert_eq!(resp.total_found, resp.results.len());
    assert_eq!(resp.total_found, 2);
}

#[test]
fn b4_timeout_after_fusion_skips_rerank_expansion() {
    let clock = ManualClock::new(0.0);
    let mut calls: usize = 0;
    let c = &clock;
    let resp = retrieve_with_budget("q", Strategy::Auto, 1.0, &clock, |stage| {
        calls += 1;
        match stage {
            RetrievalStage::Fusion => {
                c.set(5.0); // 越过预算
                vec![item("a", 0.9)]
            }
            _ => vec![],
        }
    });
    assert_eq!(calls, 1);
    assert!(resp.degraded);
    assert_eq!(resp.results.len(), 1);
    assert_eq!(resp.total_found, 1);
}

#[test]
fn b5_timeout_before_expansion_keeps_first_two() {
    let clock = ManualClock::new(0.0);
    let mut calls: Vec<RetrievalStage> = Vec::new();
    let c = &clock;
    let resp = retrieve_with_budget("q", Strategy::Auto, 2.0, &clock, |stage| {
        calls.push(stage);
        match stage {
            RetrievalStage::Fusion => {
                c.set(1.0);
                vec![item("a", 0.9)]
            }
            RetrievalStage::Rerank => {
                c.set(3.0); // 越过预算
                vec![item("b", 0.8)]
            }
            RetrievalStage::Expansion => vec![item("c", 0.7)],
        }
    });
    assert_eq!(calls, vec![RetrievalStage::Fusion, RetrievalStage::Rerank]);
    assert!(resp.degraded);
    assert_eq!(resp.results.len(), 2);
    assert_eq!(resp.total_found, 2);
}

#[test]
fn b6_timeout_not_5xx_returns_response_with_degraded() {
    // 返回值类型为 RetrievalResponse（非 Result::Err），无状态码/错误字段。
    let clock = ManualClock::new(0.0);
    let c = &clock;
    let resp: RetrievalResponse = retrieve_with_budget("q", Strategy::Auto, 1.0, &clock, |stage| {
        if stage == RetrievalStage::Fusion {
            c.set(9.0);
        }
        vec![]
    });
    assert!(resp.degraded);
    assert_eq!(resp.query, "q");
    assert_eq!(resp.strategy_used, Strategy::Auto);
    assert_eq!(resp.total_found, 0);
}

#[test]
fn b7_timeout_total_found_self_consistent() {
    let clock = ManualClock::new(0.0);
    let c = &clock;
    let resp = retrieve_with_budget("q", Strategy::Auto, 1.0, &clock, |stage| {
        if stage == RetrievalStage::Fusion {
            c.set(2.0);
            vec![item("a", 0.9), item("b", 0.8)]
        } else {
            vec![]
        }
    });
    assert!(resp.degraded);
    assert_eq!(resp.total_found, resp.results.len());
    assert_eq!(resp.total_found, 2);
}

#[test]
fn c8_nonpositive_budget_disables_guard() {
    for budget in [0.0, -1.0] {
        let clock = ManualClock::new(0.0);
        let mut calls: Vec<RetrievalStage> = Vec::new();
        let c = &clock;
        let resp = retrieve_with_budget("q", Strategy::Auto, budget, &clock, |stage| {
            calls.push(stage);
            if stage == RetrievalStage::Fusion {
                c.set(100.0); // 远越预算，但守卫已关
            }
            vec![]
        });
        assert_eq!(
            calls,
            vec![
                RetrievalStage::Fusion,
                RetrievalStage::Rerank,
                RetrievalStage::Expansion
            ]
        );
        assert!(!resp.degraded);
    }
}

#[test]
fn c9_elapsed_exactly_budget_skips_next() {
    let clock = ManualClock::new(0.0);
    let mut calls: Vec<RetrievalStage> = Vec::new();
    let c = &clock;
    let resp = retrieve_with_budget("q", Strategy::Auto, 2.0, &clock, |stage| {
        calls.push(stage);
        if stage == RetrievalStage::Fusion {
            c.set(2.0); // elapsed == budget_s → 下一阶段跳过（严格 <）
        }
        vec![]
    });
    assert_eq!(calls, vec![RetrievalStage::Fusion]);
    assert!(resp.degraded);
}

#[test]
fn d11_strategy_from_raw_empty_none_auto() {
    assert_eq!(Strategy::from_raw(None), Strategy::Auto);
    assert_eq!(Strategy::from_raw(Some("")), Strategy::Auto);
    assert_eq!(Strategy::from_raw(Some("auto")), Strategy::Auto);
}

#[test]
fn d12_strategy_from_raw_exact_match() {
    assert_eq!(Strategy::from_raw(Some("hybrid")), Strategy::Hybrid);
    assert_eq!(Strategy::from_raw(Some("tau_first")), Strategy::TauFirst);
    assert_eq!(
        Strategy::from_raw(Some("vector_first")),
        Strategy::VectorFirst
    );
}

#[test]
fn d13_strategy_from_raw_unknown_falls_back_auto() {
    assert_eq!(Strategy::from_raw(Some("garbage")), Strategy::Auto);
    assert_eq!(Strategy::from_raw(Some("HYBRID")), Strategy::Auto);
}

#[test]
fn d14_strategy_as_str_roundtrip() {
    assert_eq!(Strategy::Hybrid.as_str(), "hybrid");
    for s in [
        Strategy::Auto,
        Strategy::TauFirst,
        Strategy::VectorFirst,
        Strategy::Hybrid,
    ] {
        assert_eq!(Strategy::from_raw(Some(s.as_str())), s);
    }
}

#[test]
fn e15_determinism() {
    fn run(clock: &ManualClock) -> RetrievalResponse {
        retrieve_with_budget("q", Strategy::Hybrid, 3.0, clock, |stage| match stage {
            RetrievalStage::Fusion => {
                clock.set(0.5);
                vec![item("a", 0.9)]
            }
            RetrievalStage::Rerank => {
                clock.set(1.0);
                vec![item("b", 0.8)]
            }
            RetrievalStage::Expansion => {
                clock.set(1.25);
                vec![item("c", 0.7)]
            }
        })
    }
    let c1 = ManualClock::new(0.0);
    let r1 = run(&c1);
    let c2 = ManualClock::new(0.0);
    let r2 = run(&c2);
    assert_eq!(r1, r2);
}
