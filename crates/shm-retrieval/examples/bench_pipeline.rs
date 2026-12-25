//! M4 检索纯函数管线微基准（TASK-20261224-21）。
//!
//! 计时 `fuse` → `rerank_head`（IdentityReranker，头 15）→ `expand_controlled`
//! （4 扩展通道）端到端。std `Instant` 计时 + nearest-rank 中位数（p50/p95），
//! 单位微秒。合成候选（固定 seed xorshift64，3 通道各 1000 候选）。
//!
//! 输出 JSON（不含 env；env 由 `scripts/bench_retrieval.py` 注入）。
//! 真实计时不进入 `./verify.sh all` 硬门；结构门在 `crates/shm-core/tests/perf_gate.rs`。

use shm_retrieval::{
    Candidate, ExpansionCandidate, ExpansionChannel, FusedItem, FusionWeights, IdentityReranker,
    expand_controlled, fuse, rerank_head,
};
use std::time::Instant;

const RUNS: usize = 1000;
const WARMUP: usize = 3;
const CANDIDATES_PER_CHANNEL: usize = 1000;
const HEAD_K: usize = 15;
const DEFAULT_MAX_APPEND: [usize; 4] = [20; 4];

/// 单条扩展通道存储（Box 闭包，主函数持所有权）。
type ChannelBox = Box<dyn Fn(&[FusedItem]) -> Vec<ExpansionCandidate>>;

/// `expand_controlled` 需要的通道引用视图（`&dyn Fn`）。
type ChannelRef<'a> = (
    ExpansionChannel,
    &'a dyn Fn(&[FusedItem]) -> Vec<ExpansionCandidate>,
);

/// 固定 seed 确定性伪随机（xorshift64）。
fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

/// 合成 3 通道候选：node_id `n0..n999`，score ∈ (0,1] 确定性。
fn build_candidates(seed: &mut u64, count: usize) -> Vec<Candidate> {
    (0..count)
        .map(|i| {
            let r = xorshift64(seed) as f64 / u64::MAX as f64;
            Candidate {
                node_id: format!("n{i}"),
                // 正、有限、∈(0,1]，避免 bm25 负分 Err。
                score: 0.05 + 0.95 * r,
            }
        })
        .collect()
}

/// 4 扩展通道：每通道从种子派生 40 个候选（node_id `e{c}_i`，超 max_append=20 触发截断）。
fn build_channels(seed: &mut u64) -> Vec<(ExpansionChannel, ChannelBox)> {
    let order = [
        ExpansionChannel::Community,
        ExpansionChannel::Entity,
        ExpansionChannel::Scope,
        ExpansionChannel::FactAttribute,
    ];
    order
        .into_iter()
        .enumerate()
        .map(|(c, channel)| {
            // 预计算确定性分数（不动捕获变量 → Fn 而非 FnMut）。
            let mut s = (*seed).wrapping_add((c as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
            let ratios: Vec<f64> = (0..40)
                .map(|_| xorshift64(&mut s) as f64 / u64::MAX as f64)
                .collect();
            let closure = move |seeds: &[FusedItem]| -> Vec<ExpansionCandidate> {
                let max_seed = seeds.iter().map(|s| s.score).fold(0.0_f64, f64::max);
                ratios
                    .iter()
                    .enumerate()
                    .map(|(i, &r)| ExpansionCandidate {
                        node_id: format!("e{c}_{i}"),
                        score: max_seed * (0.4 + 0.5 * r), // ≤0.9×max_seed
                        channel,
                    })
                    .collect()
            };
            (channel, Box::new(closure) as ChannelBox)
        })
        .collect()
}

/// nearest-rank 百分位（p∈(0,1]）：升序后取 `ceil(p*n)-1`。
fn percentile(samples: &mut [f64], p: f64) -> f64 {
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let idx = ((p * samples.len() as f64).ceil() as usize).saturating_sub(1);
    samples[idx.min(samples.len() - 1)]
}

fn run_once(
    vector: &[Candidate],
    bm25: &[Candidate],
    entity: &[Candidate],
    weights: &FusionWeights,
    channels: &[(ExpansionChannel, ChannelBox)],
) -> (f64, f64, f64, f64) {
    // 构造 `&dyn Fn` 引用视图（`expand_controlled` 签名要求）。
    let channel_refs: Vec<ChannelRef<'_>> =
        channels.iter().map(|(c, f)| (*c, f.as_ref())).collect();

    let t_total = Instant::now();

    let t0 = Instant::now();
    let fused = fuse(vector, bm25, entity, weights).expect("fuse must not err");
    let dt_fuse = t0.elapsed().as_secs_f64() * 1_000_000.0;

    let t1 = Instant::now();
    let ranked = rerank_head(fused, "bench-query", &IdentityReranker, HEAD_K);
    let dt_rerank = t1.elapsed().as_secs_f64() * 1_000_000.0;

    let t2 = Instant::now();
    let expanded = expand_controlled(&ranked, &channel_refs, &DEFAULT_MAX_APPEND);
    let dt_expansion = t2.elapsed().as_secs_f64() * 1_000_000.0;

    let dt_total = t_total.elapsed().as_secs_f64() * 1_000_000.0;

    // 防止优化器把结果删掉（volatile 读）。
    std::hint::black_box((expanded.len(), dt_total));

    (dt_fuse, dt_rerank, dt_expansion, dt_total)
}

fn main() {
    let mut seed: u64 = 0x6a09_e667_f3bc_c909;
    let vector = build_candidates(&mut seed, CANDIDATES_PER_CHANNEL);
    let bm25 = build_candidates(&mut seed, CANDIDATES_PER_CHANNEL);
    let entity = build_candidates(&mut seed, CANDIDATES_PER_CHANNEL);
    let weights = FusionWeights::default();
    let channels = build_channels(&mut seed);

    // warmup
    for _ in 0..WARMUP {
        run_once(&vector, &bm25, &entity, &weights, &channels);
    }

    let mut fuse_s = Vec::with_capacity(RUNS);
    let mut rerank_s = Vec::with_capacity(RUNS);
    let mut expansion_s = Vec::with_capacity(RUNS);
    let mut total_s = Vec::with_capacity(RUNS);
    for _ in 0..RUNS {
        let (df, dr, de, dt) = run_once(&vector, &bm25, &entity, &weights, &channels);
        fuse_s.push(df);
        rerank_s.push(dr);
        expansion_s.push(de);
        total_s.push(dt);
    }

    let fuse_p50 = percentile(&mut fuse_s, 0.5);
    let fuse_p95 = percentile(&mut fuse_s, 0.95);
    let rerank_p50 = percentile(&mut rerank_s, 0.5);
    let rerank_p95 = percentile(&mut rerank_s, 0.95);
    let expansion_p50 = percentile(&mut expansion_s, 0.5);
    let expansion_p95 = percentile(&mut expansion_s, 0.95);
    let total_p50 = percentile(&mut total_s, 0.5);
    let total_p95 = percentile(&mut total_s, 0.95);

    // 手写 JSON（shm-retrieval 零依赖，无 serde_json）。
    println!("{{");
    println!("  \"kind\": \"retrieval-pipeline-micro\",");
    println!("  \"schema_version\": 1,");
    println!("  \"method\": {{");
    println!("    \"percentile\": \"nearest-rank\",");
    println!("    \"unit\": \"us\",");
    println!("    \"warmup\": {WARMUP},");
    println!("    \"runs\": {RUNS},");
    println!("    \"candidates_per_channel\": {CANDIDATES_PER_CHANNEL}");
    println!("  }},");
    println!("  \"pipeline\": {{");
    println!("    \"fuse\":        {{ \"p50_us\": {fuse_p50:.3}, \"p95_us\": {fuse_p95:.3} }},");
    println!(
        "    \"rerank_head\": {{ \"p50_us\": {rerank_p50:.3}, \"p95_us\": {rerank_p95:.3} }},"
    );
    println!(
        "    \"expansion\":   {{ \"p50_us\": {expansion_p50:.3}, \"p95_us\": {expansion_p95:.3} }},"
    );
    println!("    \"total\":       {{ \"p50_us\": {total_p50:.3}, \"p95_us\": {total_p95:.3} }}");
    println!("  }},");
    println!(
        "  \"note\": \"纯函数 FUSION 切片微基准；与 M0 全链 HTTP 不可比，为 M5+ 全链门的 Rust 锚点\""
    );
    println!("}}");
}
