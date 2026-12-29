//! R9-12 `ef_search` 可配：字段复制 / 透传 / 默认零回归（T4 / T5 / T6 + 硬要求 1 断言）。
//!
//! - T4 `with_ef_search(32)` 与 `with_ef_search(64)` 的 top-k 一致（召回；`ef_search >= k`）。
//! - T5 默认（未 `with_ef_search`）`ef_search() == DENSE_EF_SEARCH == 64` 且结果与
//!   `with_ef_search(64)` 一致（零回归）。
//! - T6 `Query::VectorSearch` execute 路径与 helper 同源读 `self.ef_search`。
//! - 硬要求 1：`with_ef_search(&self, n)` 不改原实例（原 64 / 克隆 32）；`read_counts` 共享
//!   同一 `Arc`；`lock_file` 不复制（clone 为 `None`）。
//! - 透传真值（可证伪）：`with_ef_search(0)` → 引擎报 `ef_search must be > 0`（若 `vector_search`
//!   仍硬编码 `DENSE_EF_SEARCH` 则不会报错 → 抓「只存了字段、没传进去」）。

mod common;

use std::fs::File;
use std::path::{Path, PathBuf};

use common::{db_guard, fresh_dir};
use shm_store::{IndexId, NodeLabel, PropValue, Props, Query, QueryResult, Store};
use shm_store_overgraph::{DENSE_DIM, DENSE_EF_SEARCH, OverGraphStore};

/// 锁文件兄弟路径（与 `store.rs::lock_file_path` 同口径：`<db_dir>.lock`）。
fn lock_path(dir: &Path) -> PathBuf {
    let mut os = dir.as_os_str().to_owned();
    os.push(".lock");
    PathBuf::from(os)
}

/// 造一个 N 条 dense `EpisodeNode` 的小库（向量 = 确定性正交块 + 扰动，分数可区分）。
fn dense_store(name: &str, n: usize) -> (OverGraphStore, PathBuf, Vec<f32>) {
    let dir = fresh_dir(name);
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");
    for i in 0..n {
        let mut v = vec![0.0f32; DENSE_DIM];
        v[0] = 1.0;
        v[1 + (i % (DENSE_DIM - 1))] = 0.25 + 0.01 * i as f32;
        let mut p = Props::new();
        p.insert("content".to_string(), PropValue::Str(format!("doc-{i}")));
        store
            .execute(&Query::UpsertNode {
                label: NodeLabel::EpisodeNode,
                key: format!("vec_{i:03}"),
                props: p,
                dense_vector: Some(v),
            })
            .expect("UpsertNode dense");
    }
    store.flush().expect("flush");
    // 查询向量 = 与第 3 条最接近的方向（确定性）。
    let mut q = vec![0.0f32; DENSE_DIM];
    q[0] = 1.0;
    q[1 + (3 % (DENSE_DIM - 1))] = 0.28;
    (store, dir, q)
}

fn keys_of_hits(result: QueryResult) -> Vec<(String, f32)> {
    match result {
        QueryResult::VectorHits(h) => h,
        other => panic!("expected VectorHits, got {other:?}"),
    }
}

// ── 硬要求 1：with_ef_search(&self, n) 不改原实例；ef_search() 访问器 ──

#[test]
fn with_ef_search_does_not_mutate_original_and_accessor_reports_field() {
    let _g = db_guard();
    let (store, dir, _q) = dense_store("ef_with_accessor", 24);
    assert_eq!(
        store.ef_search(),
        DENSE_EF_SEARCH,
        "默认 ef_search 必须是 DENSE_EF_SEARCH(64)"
    );
    assert_eq!(DENSE_EF_SEARCH, 64);

    let s32 = store.with_ef_search(32);
    assert_eq!(s32.ef_search(), 32, "克隆的 ef_search 必须是 32");
    assert_eq!(
        store.ef_search(),
        DENSE_EF_SEARCH,
        "with_ef_search 不得改原实例（原实例必须仍 64）"
    );

    // 值类型按值复制：再 clone 一次仍是 32；set_ef_search 只影响自己。
    assert_eq!(s32.clone().ef_search(), 32);
    let mut s = store.with_ef_search(48);
    s.set_ef_search(96);
    assert_eq!(s.ef_search(), 96);
    assert_eq!(s32.ef_search(), 32, "另一个副本不受影响");

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

// ── 硬要求 1：read_counts 共享同一 Arc（克隆与原实例互相可见） ──

#[test]
fn clone_and_with_ef_search_share_read_counts_arc() {
    let _g = db_guard();
    let (store, dir, q) = dense_store("ef_read_counts_shared", 24);
    let before = store.read_counts();
    let s32 = store.with_ef_search(32);

    let hits = s32.vector_search_dense(&q, 10, None).expect("search");
    assert_eq!(hits.len(), 10);
    let after_clone = s32.read_counts();
    let after_orig = store.read_counts();
    assert!(after_clone > before, "克隆调用后其计数应增加");
    assert_eq!(
        after_orig, after_clone,
        "read_counts 必须共享同一 Arc（原实例读到的计数与克隆一致）"
    );

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

// ── 硬要求 1：lock_file 不复制（with_ef_search 的 clone 为 None） ──

#[test]
fn with_ef_search_clone_does_not_hold_flock() {
    let _g = db_guard();
    let dir = fresh_dir("ef_lock_not_copied");
    let locked = OverGraphStore::open_locked(&dir).expect("open_locked");
    let clone = locked.with_ef_search(32);
    assert_eq!(clone.ef_search(), 32);

    // 原实例持锁中 → 另一个 File 句柄 flock 必失败。
    let probe = File::create(lock_path(&dir)).expect("create lock probe");
    assert!(
        probe.try_lock().is_err(),
        "原实例持锁期间，另一句柄不得加锁成功"
    );
    drop(probe);

    // 丢掉持锁原实例（clone 仍存活）→ 若 clone 复制了 lock_file，这里仍会锁住。
    drop(locked);
    let probe2 = File::create(lock_path(&dir)).expect("create lock probe 2");
    assert!(
        probe2.try_lock().is_ok(),
        "with_ef_search 的 clone 不得持 flock（lock_file clone 必须为 None）"
    );
    drop(probe2);
    drop(clone);

    let _ = std::fs::remove_file(lock_path(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

// ── T4：with_ef_search(32) 与 with_ef_search(64) 的 top-k 一致（召回） ──

#[test]
fn t4_with_ef_search_32_and_64_same_topk() {
    let _g = db_guard();
    let (store, dir, q) = dense_store("ef_t4_recall", 40);

    let s32 = store.with_ef_search(32);
    let s64 = store.with_ef_search(64);
    assert_eq!(s32.ef_search(), 32);
    assert_eq!(s64.ef_search(), 64);

    let h32 = s32.vector_search_dense(&q, 10, None).expect("search 32");
    let h64 = s64.vector_search_dense(&q, 10, None).expect("search 64");
    assert_eq!(h32.len(), 10);
    let k32: Vec<&String> = h32.iter().map(|(k, _)| k).collect();
    let k64: Vec<&String> = h64.iter().map(|(k, _)| k).collect();
    assert_eq!(k32, k64, "ef_search >= k 时 32 与 64 的 top-k 必须一致");

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

// ── T5：默认（未 with_ef_search）等价 DENSE_EF_SEARCH=64（零回归） ──

#[test]
fn t5_default_ef_search_is_64_and_matches_explicit_64() {
    let _g = db_guard();
    let (store, dir, q) = dense_store("ef_t5_default", 40);
    assert_eq!(store.ef_search(), 64);
    assert_eq!(store.ef_search(), DENSE_EF_SEARCH);

    let h_default = store.vector_search_dense(&q, 10, None).expect("default");
    let h_64 = store
        .with_ef_search(DENSE_EF_SEARCH)
        .vector_search_dense(&q, 10, None)
        .expect("explicit 64");
    assert_eq!(h_default, h_64, "默认必须与显式 64 完全一致");

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

// ── T6：Query::VectorSearch execute 路径与 helper 同源读 self.ef_search ──

#[test]
fn t6_execute_vector_search_reads_ef_search_field() {
    let _g = db_guard();
    let (mut store, dir, q) = dense_store("ef_t6_execute", 40);
    let query = Query::VectorSearch {
        index: IndexId("default".to_string()),
        query: q.clone(),
        k: 10,
    };

    // 默认 64：execute 与 helper 结果一致（同源同 label_filter=None）。
    let exec_default = keys_of_hits(store.execute(&query).expect("execute default"));
    let helper_default = store
        .with_ef_search(64)
        .vector_search(&q, 10, None)
        .expect("helper 64");
    assert_eq!(exec_default, helper_default);

    // with_ef_search(32)：execute 结果与 helper 一致（都读 self.ef_search=32）。
    let mut s32 = store.with_ef_search(32);
    let exec_32 = keys_of_hits(s32.execute(&query).expect("execute 32"));
    let helper_32 = s32.vector_search(&q, 10, None).expect("helper 32");
    assert_eq!(exec_32, helper_32);
    assert_eq!(s32.ef_search(), 32);

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

// ── 透传真值（可证伪）：ef_search=0 → 引擎拒；若硬编码 64 则不会报错 ──

#[test]
fn ef_search_zero_is_transmitted_and_rejected_by_engine() {
    let _g = db_guard();
    let (store, dir, q) = dense_store("ef_t_transmit", 24);

    let s0 = store.with_ef_search(0);
    assert_eq!(s0.ef_search(), 0);
    let err = s0
        .vector_search_dense(&q, 10, None)
        .expect_err("ef_search=0 必须被引擎拒（证明 self.ef_search 真透传）");
    let msg = format!("{err:?}");
    assert!(
        msg.contains("ef_search"),
        "错误文本应提到 ef_search，得：{msg}"
    );

    // 同值经 execute(VectorSearch) 也被拒（execute 与 helper 同源）。
    let mut s0_exec = store.with_ef_search(0);
    assert!(
        s0_exec
            .execute(&Query::VectorSearch {
                index: IndexId("default".to_string()),
                query: q.clone(),
                k: 10,
            })
            .is_err(),
        "execute(VectorSearch) 也必须透传 ef_search=0 并被拒"
    );

    // 原实例默认 64 仍正常（with_ef_search 不改原实例）。
    assert_eq!(store.ef_search(), 64);
    assert!(store.vector_search_dense(&q, 10, None).is_ok());

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}
