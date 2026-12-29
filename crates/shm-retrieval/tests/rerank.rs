//! TASK-20261224-18 A 组：rerank 头 15（7 组断言）。

use shm_retrieval::{
    FusedItem, IdentityReranker, RERANK_INPUT_K, Reranker, SRC_VECTOR, rerank_head,
};

fn item(id: &str, score: f64) -> FusedItem {
    FusedItem {
        node_id: id.to_string(),
        score,
        sources: SRC_VECTOR,
        multi: false,
    }
}

/// 记录收到的候选数与 query 的重排器（结构测试用，非模型）。
struct RecordingReranker {
    received: std::sync::atomic::AtomicUsize,
}

impl RecordingReranker {
    fn new() -> Self {
        Self {
            received: std::sync::atomic::AtomicUsize::new(0),
        }
    }
    fn received(&self) -> usize {
        self.received.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl Reranker for RecordingReranker {
    fn rerank(&self, _query: &str, items: Vec<FusedItem>) -> Vec<FusedItem> {
        self.received
            .store(items.len(), std::sync::atomic::Ordering::SeqCst);
        items
    }
}

fn desc_sorted(n: usize) -> Vec<FusedItem> {
    // score 降序：score = n-i（i 从 1..=n），id 随 i 递增。
    (1..=n)
        .map(|i| item(&format!("n{}", i), (n - i) as f64))
        .collect()
}

#[test]
fn a1_16_items_head15_tail1() {
    let sorted = desc_sorted(16);
    let out = rerank_head(sorted, "q", &IdentityReranker, RERANK_INPUT_K);
    assert_eq!(out.len(), 16);
    // tail = 第 16 条保序 append（score 最低的 n16）。
    assert_eq!(out.last().unwrap().node_id, "n16");
}

#[test]
fn a2_15_items_all_head() {
    let sorted = desc_sorted(15);
    let out = rerank_head(sorted, "q", &IdentityReranker, RERANK_INPUT_K);
    assert_eq!(out.len(), 15);
    // 全量 head，identity 保序：首条仍最高分 n1。
    assert_eq!(out.first().unwrap().node_id, "n1");
}

#[test]
fn a3_14_items_all_head() {
    let sorted = desc_sorted(14);
    let out = rerank_head(sorted, "q", &IdentityReranker, RERANK_INPUT_K);
    assert_eq!(out.len(), 14);
    assert_eq!(out.first().unwrap().node_id, "n1");
}

#[test]
fn a4_identity_output_equals_input() {
    let sorted = desc_sorted(16);
    let out = rerank_head(sorted.clone(), "q", &IdentityReranker, RERANK_INPUT_K);
    assert_eq!(out, sorted, "IdentityReranker 下输出须逐字节等于输入");
}

#[test]
fn a5_k0_all_tail_no_rerank() {
    let sorted = desc_sorted(16);
    let reranker = RecordingReranker::new();
    let out = rerank_head(sorted, "q", &reranker, 0);
    assert_eq!(out.len(), 16);
    assert_eq!(reranker.received(), 0, "k=0 应不调用 reranker");
}

#[test]
fn a6_recording_head_tail_lengths() {
    let len = 20;
    let sorted = desc_sorted(len);
    let reranker = RecordingReranker::new();
    let out = rerank_head(sorted, "q", &reranker, RERANK_INPUT_K);
    assert_eq!(out.len(), len);
    assert_eq!(reranker.received(), 15, "head 长度应为 min(15,len)");
    // tail 长度 = len - 15 = 5。
    assert_eq!(out.len() - reranker.received(), 5);
}

#[test]
fn a7_deterministic() {
    let sorted = desc_sorted(16);
    let a = rerank_head(sorted.clone(), "q", &IdentityReranker, RERANK_INPUT_K);
    let b = rerank_head(sorted, "q", &IdentityReranker, RERANK_INPUT_K);
    assert_eq!(a, b);
}
