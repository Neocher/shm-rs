//! R9-2 性能证据（P5）：`#[ignore]` 手动基准，**不进** verify.sh / CI。
//!
//! 运行：`cargo test -p shm-store-overgraph --test perf_vector_search --release -- --ignored --nocapture`
//!
//! 语料：tmp 目录 N=1000 个 512d `EpisodeNode`（`v_i = i*e0 + e_{1+(i%511)}`，分数两两不同）。
//! 同一语料/同一查询，对比「改动前」与「改动后」的单次检索（search + 映射 100 hits + 序列化
//! 取 20 条摘要）：
//! - before：vector search 后逐 hit `execute(Query::GetNode)` 100 次 + 序列化逐条
//!   `execute(Query::GetNode)` 20 次 = **120 次单读**（模拟 R9-2 之前的 N+1 路径）；
//! - after：`vector_search_dense`（内部批量 `map_hits`，1 次批量读）+ `get_nodes_batch`
//!   （1 次批量读）= **0 次单读 / 2 次批量读**（`read_counts()` 实证）。
//!
//! p50 为同一进程 10 次迭代的中位数（仅本地证据，不承诺绝对值）。

mod common;

use std::time::Instant;

use common::{db_guard, fresh_dir};
use shm_store::{NodeLabel, PropValue, Props, Query, Store};
use shm_store_overgraph::{DENSE_DIM, OverGraphStore};

const N: usize = 1000;
const K: usize = 100;
const SERIALIZE_N: usize = 20;
const ITERS: usize = 10;

fn p50(mut v: Vec<u128>) -> u128 {
    v.sort_unstable();
    v[v.len() / 2]
}

#[test]
#[ignore = "manual perf benchmark (P5); run with --release -- --ignored --nocapture"]
fn perf_before_after_same_corpus() {
    let _g = db_guard();
    let dir = fresh_dir("perf_r9_2");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");

    for i in 1..=N {
        let mut v = vec![0.0f32; DENSE_DIM];
        v[0] = i as f32;
        v[1 + (i % (DENSE_DIM - 1))] = 1.0;
        let mut p = Props::new();
        p.insert("id".to_string(), PropValue::Str(format!("n{i}")));
        p.insert("content".to_string(), PropValue::Str(format!("c{i}")));
        store
            .execute(&Query::UpsertNode {
                label: NodeLabel::EpisodeNode,
                key: format!("n{i}"),
                props: p,
                dense_vector: Some(v),
            })
            .expect("UpsertNode");
    }
    store.flush().expect("flush");

    let mut q = vec![0.0f32; DENSE_DIM];
    q[0] = 1.0;

    let mut before_ns: Vec<u128> = Vec::with_capacity(ITERS);
    let mut after_ns: Vec<u128> = Vec::with_capacity(ITERS);
    let mut before_single_total = 0usize;
    let mut before_batch_total = 0usize;
    let mut after_single_total = 0usize;
    let mut after_batch_total = 0usize;

    for _ in 0..ITERS {
        // ── before：单读逐条路径（模拟 R9-2 之前的 N+1：100 map + 20 serialize）──
        let t0 = Instant::now();
        let rc0 = store.read_counts();
        let hits: Vec<String> = match store
            .execute(&Query::VectorSearch {
                index: shm_store::IndexId("default".to_string()),
                query: q.clone(),
                k: K,
            })
            .expect("vector search")
        {
            shm_store::QueryResult::VectorHits(h) => h.into_iter().map(|(k, _)| k).collect(),
            other => panic!("unexpected: {other:?}"),
        };
        let mut before_single = 0usize;
        for key in &hits {
            let _ = store
                .execute(&Query::GetNode {
                    label: NodeLabel::EpisodeNode,
                    key: key.clone(),
                })
                .expect("get_node");
            before_single += 1;
        }
        for key in hits.iter().take(SERIALIZE_N) {
            let _ = store
                .execute(&Query::GetNode {
                    label: NodeLabel::EpisodeNode,
                    key: key.clone(),
                })
                .expect("get_node");
            before_single += 1;
        }
        before_batch_total += store.read_counts() - rc0;
        before_ns.push(t0.elapsed().as_nanos());
        before_single_total += before_single;

        // ── after：批量路径（R9-2）──────────────────────────────────────
        let t1 = Instant::now();
        let rc_before = store.read_counts();
        let hits = store.vector_search_dense(&q, K, None).expect("search");
        assert_eq!(hits.len(), K);
        let ids: Vec<String> = hits
            .iter()
            .take(SERIALIZE_N)
            .map(|(k, _)| k.clone())
            .collect();
        let got = store
            .get_nodes_batch(NodeLabel::EpisodeNode, &ids)
            .expect("get_nodes_batch");
        assert_eq!(got.len(), SERIALIZE_N);
        let rc_after = store.read_counts();
        after_ns.push(t1.elapsed().as_nanos());
        assert_eq!(rc_after - rc_before, 2, "after 应恰 2 次批量读");
        after_batch_total += rc_after - rc_before;
        after_single_total += 0usize;
    }

    println!(
        "R9-2 perf: corpus=N{N} k={K} serialize=N{SERIALIZE_N} iters={ITERS} | \
         before: single_reads={} batch_reads={} p50_us={:.1} | \
         after: single_reads={} batch_reads={} p50_us={:.1}",
        before_single_total / ITERS,
        before_batch_total / ITERS,
        p50(before_ns.clone()) as f64 / 1000.0,
        after_single_total / ITERS,
        after_batch_total / ITERS,
        p50(after_ns.clone()) as f64 / 1000.0,
    );

    let _ = store.close();
    let _ = std::fs::remove_dir_all(&dir);
}
