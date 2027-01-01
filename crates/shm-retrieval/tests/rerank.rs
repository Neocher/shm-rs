//! rerank 候选池：融合头 8 + 向量高分补满 15，按 reranker 分重排，池外保序。

use std::collections::HashSet;
use std::sync::Mutex;

use shm_retrieval::{
    Candidate, CandidateSource, FusedItem, FusionWeights, IdentityReranker, ManualClock,
    RERANK_INPUT_K, Reranker, RetrievePipeline, SRC_VECTOR, Strategy, fuse, rerank_head,
    run_retrieve_pipeline,
};

fn cand(id: &str, score: f64) -> Candidate {
    Candidate {
        node_id: id.to_string(),
        score,
    }
}

/// 融合分严格降序的 `n` 条：`n01` 最高。
fn fused_list(n: usize) -> Vec<FusedItem> {
    (1..=n)
        .map(|i| FusedItem {
            node_id: format!("n{i:02}"),
            score: (n - i + 1) as f64 / 100.0,
            sources: SRC_VECTOR,
            multi: false,
        })
        .collect()
}

fn ids(items: &[FusedItem]) -> Vec<&str> {
    items.iter().map(|i| i.node_id.as_str()).collect()
}

/// 按 id 查表打分（查不到记 0），并记下收到的候选。
struct TableReranker {
    table: Vec<(&'static str, f64)>,
    received: Mutex<Vec<String>>,
}

impl TableReranker {
    fn new(table: Vec<(&'static str, f64)>) -> Self {
        Self {
            table,
            received: Mutex::new(Vec::new()),
        }
    }
    fn received(&self) -> Vec<String> {
        self.received.lock().unwrap().clone()
    }
}

impl Reranker for TableReranker {
    fn rerank(&self, _query: &str, items: &[FusedItem]) -> Option<Vec<f64>> {
        *self.received.lock().unwrap() = items.iter().map(|i| i.node_id.clone()).collect();
        Some(
            items
                .iter()
                .map(|i| {
                    self.table
                        .iter()
                        .find(|(id, _)| *id == i.node_id)
                        .map_or(0.0, |(_, s)| *s)
                })
                .collect(),
        )
    }
}

/// 返回固定结果（含 `None`、错长度、非有限分）的重排器。
struct Fixed(Option<Vec<f64>>);

impl Reranker for Fixed {
    fn rerank(&self, _query: &str, _items: &[FusedItem]) -> Option<Vec<f64>> {
        self.0.clone()
    }
}

#[test]
fn identity_keeps_fusion_result_exactly() {
    for n in [0, 1, 14, 15, 16, 40] {
        let fused = fused_list(n);
        let vector = vec![cand("n20", 0.9)];
        let out = rerank_head(fused.clone(), &vector, "q", &IdentityReranker);
        assert_eq!(out, fused, "n={n}");
    }
}

#[test]
fn deterministic() {
    let fused = fused_list(30);
    let vector = vec![cand("n28", 0.9), cand("n22", 0.8)];
    let reranker = TableReranker::new(vec![("n28", 2.0)]);
    let a = rerank_head(fused.clone(), &vector, "q", &reranker);
    let b = rerank_head(fused, &vector, "q", &reranker);
    assert_eq!(a, b);
}

#[test]
fn no_scores_wrong_length_or_non_finite_keep_fusion_result() {
    let fused = fused_list(20);
    let vector = vec![cand("n18", 0.9)];
    let bad = [
        Fixed(None),
        Fixed(Some(vec![1.0; 14])),
        Fixed(Some(vec![1.0; 16])),
        Fixed(Some({
            let mut s = vec![1.0; 15];
            s[3] = f64::NAN;
            s
        })),
        Fixed(Some({
            let mut s = vec![1.0; 15];
            s[0] = f64::INFINITY;
            s
        })),
    ];
    for reranker in &bad {
        let out = rerank_head(fused.clone(), &vector, "q", reranker);
        assert_eq!(out, fused);
    }
}

#[test]
fn pool_is_fused_head_then_best_vector_hits() {
    let fused = fused_list(30);
    // n25 > n22 > n20 按向量分排；n03 已在头 8 里不重复；x99 不在融合里被忽略。
    let vector = vec![
        cand("n20", 0.5),
        cand("n25", 0.9),
        cand("n03", 0.8),
        cand("x99", 0.85),
        cand("n22", 0.7),
    ];
    let reranker = TableReranker::new(vec![]);
    rerank_head(fused, &vector, "q", &reranker);
    let got = reranker.received();
    let want: Vec<String> = (1..=8)
        .chain([25, 22, 20])
        .map(|i| format!("n{i:02}"))
        .chain(["n09", "n10", "n11", "n12"].map(String::from))
        .collect();
    assert_eq!(got, want, "头 8、向量命中按向量分、不足按融合顺序补满 15");
}

#[test]
fn empty_vector_channel_pool_is_fused_top_15() {
    let fused = fused_list(30);
    let reranker = TableReranker::new(vec![]);
    rerank_head(fused.clone(), &[], "q", &reranker);
    let want: Vec<String> = ids(&fused[..15]).into_iter().map(String::from).collect();
    assert_eq!(reranker.received(), want);
}

#[test]
fn small_fused_list_pool_is_everything() {
    let fused = fused_list(10);
    let vector = vec![cand("n09", 0.9)];
    let reranker = TableReranker::new(vec![]);
    let out = rerank_head(fused.clone(), &vector, "q", &reranker);
    assert_eq!(reranker.received().len(), 10);
    assert_eq!(ids(&out).len(), 10);
}

#[test]
fn pool_never_exceeds_15_and_has_no_duplicates() {
    let fused = fused_list(40);
    let overlapping: Vec<Candidate> = (1..=40)
        .map(|i| cand(&format!("n{i:02}"), i as f64 / 100.0))
        .collect();
    let cases: Vec<Vec<Candidate>> = vec![
        vec![],
        overlapping.clone(),
        overlapping.iter().chain(&overlapping).cloned().collect(),
        vec![cand("n01", 0.9), cand("n01", 0.8), cand("n16", 0.7)],
    ];
    for vector in cases {
        let reranker = TableReranker::new(vec![]);
        rerank_head(fused.clone(), &vector, "q", &reranker);
        let got = reranker.received();
        assert_eq!(got.len(), RERANK_INPUT_K);
        assert_eq!(got.iter().collect::<HashSet<_>>().len(), got.len());
    }
}

#[test]
fn strong_vector_hit_beyond_15_can_come_first_and_nothing_is_lost() {
    let fused = fused_list(30);
    let vector = vec![cand("n28", 0.99)];
    let reranker = TableReranker::new(vec![("n28", 5.0), ("n02", 4.0), ("n01", 1.0)]);
    let out = rerank_head(fused.clone(), &vector, "q", &reranker);

    assert_eq!(out[0].node_id, "n28");
    assert_eq!(out[1].node_id, "n02");
    let mut got: Vec<&str> = ids(&out);
    let mut want: Vec<&str> = ids(&fused);
    got.sort_unstable();
    want.sort_unstable();
    assert_eq!(got, want, "不丢不重");
    // 池外条目保持融合顺序接在池后。
    let tail: Vec<&str> = ids(&out[15..]);
    let expected_tail: Vec<&str> = ids(&fused)
        .into_iter()
        .filter(|id| !reranker.received().iter().any(|r| r == id))
        .collect();
    assert_eq!(tail, expected_tail);
}

#[test]
fn equal_scores_keep_pool_order() {
    let fused = fused_list(20);
    let vector = vec![cand("n19", 0.9)];
    let reranker = TableReranker::new(vec![]);
    let out = rerank_head(fused, &vector, "q", &reranker);
    assert_eq!(
        ids(&out[..9]),
        [
            "n01", "n02", "n03", "n04", "n05", "n06", "n07", "n08", "n19"
        ]
    );
}

#[test]
fn scores_are_fused_scores_by_rank_and_descending() {
    let fused = fused_list(30);
    let vector = vec![cand("n28", 0.99)];
    let reranker = TableReranker::new(vec![("n28", 9.0)]);
    let out = rerank_head(fused.clone(), &vector, "q", &reranker);
    for (rank, item) in out.iter().enumerate() {
        assert_eq!(item.score, fused[rank].score, "rank {rank}");
    }
    assert!(out.windows(2).all(|w| w[0].score >= w[1].score));
}

#[test]
fn sources_and_multi_stay_with_their_item() {
    let mut fused = fused_list(20);
    fused[18].sources = 0b111;
    fused[18].multi = true;
    let vector = vec![cand("n19", 0.9)];
    let reranker = TableReranker::new(vec![("n19", 3.0)]);
    let out = rerank_head(fused, &vector, "q", &reranker);
    assert_eq!(out[0].node_id, "n19");
    assert_eq!(out[0].sources, 0b111);
    assert!(out[0].multi);
    assert_eq!(out[1].sources, SRC_VECTOR);
}

/// 固定三路候选。
struct Source {
    vector: Vec<Candidate>,
    bm25: Vec<Candidate>,
}

impl CandidateSource for Source {
    fn vector(&self, _q: &str) -> Vec<Candidate> {
        self.vector.clone()
    }
    fn bm25(&self, _q: &str) -> Vec<Candidate> {
        self.bm25.clone()
    }
    fn entity(&self, _q: &str) -> Vec<Candidate> {
        Vec::new()
    }
}

/// 向量第 1 名被 20 条 bm25 强命中压到融合第 21。
fn buried_vector_source() -> Source {
    Source {
        vector: vec![cand("v-top", 1.0), cand("v-2", 0.3)],
        bm25: (1..=20).map(|i| cand(&format!("b{i:02}"), 50.0)).collect(),
    }
}

fn run(src: &Source, reranker: &dyn Reranker, top_k: usize) -> Vec<FusedItem> {
    let pl = RetrievePipeline {
        weights: FusionWeights::default(),
        reranker,
        channels: &[],
        max_append: [20; 4],
    };
    run_retrieve_pipeline(
        "q",
        Strategy::Auto,
        3.0,
        &ManualClock::new(0.0),
        top_k,
        src,
        &pl,
    )
    .results
}

#[test]
fn pipeline_vector_rank_one_buried_by_fusion_reaches_reranker_and_wins() {
    let src = buried_vector_source();
    let fused = fuse(&src.vector, &src.bm25, &[], &FusionWeights::default()).unwrap();
    let pos = fused.iter().position(|i| i.node_id == "v-top").unwrap();
    assert!(
        pos >= RERANK_INPUT_K,
        "前提：融合把它压到 15 名之外（{pos}）"
    );

    let reranker = TableReranker::new(vec![("v-top", 7.0)]);
    let out = run(&src, &reranker, 50);
    assert!(reranker.received().iter().any(|id| id == "v-top"));
    assert_eq!(out[0].node_id, "v-top");
    assert_eq!(out.len(), fused.len());
    assert!(out.windows(2).all(|w| w[0].score >= w[1].score));
}

#[test]
fn pipeline_without_scores_returns_the_fusion_result() {
    let src = buried_vector_source();
    let fused = fuse(&src.vector, &src.bm25, &[], &FusionWeights::default()).unwrap();
    assert_eq!(run(&src, &IdentityReranker, 50), fused);
    assert_eq!(run(&src, &Fixed(None), 50), fused);
    assert_eq!(run(&src, &Fixed(Some(vec![1.0])), 50), fused);
}

#[test]
fn pipeline_empty_vector_channel_reranks_fused_top_15() {
    let src = Source {
        vector: Vec::new(),
        bm25: (1..=20)
            .map(|i| cand(&format!("b{i:02}"), i as f64))
            .collect(),
    };
    let fused = fuse(&[], &src.bm25, &[], &FusionWeights::default()).unwrap();
    let reranker = TableReranker::new(vec![]);
    run(&src, &reranker, 50);
    let want: Vec<String> = ids(&fused[..15]).into_iter().map(String::from).collect();
    assert_eq!(reranker.received(), want);
}
