//! R9-1（TASK-20261229-08）flush 可见性实测：T-V1..T-V5 + T-V4b（design §5 已按实测修订）。
//!
//! 实测结论（孔明 2026-12-29 裁定按实测改正断言）：
//! - overgraph 0.18.2 下 `UpsertNode`（不 flush）后，三条读路径（GetNode / paged list /
//!   vector_search_dense）**立即可见**（design §5 原静态分析「published.view 必须 flush 才
//!   可见」作废）。D1 读己写窗口 = 0；flush 不参与可见性，只用于持久化（限崩溃丢失窗口 +
//!   控制 memtable 大小）。
//! - T-V4 plain drop（不 flush/close）→ 重开可见：drop 走引擎 shutdown，**不算崩溃**。
//! - T-V4b 真崩溃（子进程 `abort()`，无析构）：写后立即 abort → 丢失（不可见）；
//!   写后等 >150ms（引擎 WAL 默认 GroupCommit 50ms 定时 fsync）再 abort → 重开可见。
//!   故 D2 = 强杀/断电最多丢 ~50ms 内未 fsync 的写，不是丢到上次 flush。
//!
//! 全部 hermetic tmp 目录（硬拒生产路径）。

mod common;

use std::process::Command;

use common::{db_guard, fresh_dir, get_node, node_op, props, reopen_dense_after_drop};
use shm_store::{NodeLabel, PropValue, Props, Query, QueryResult, Store};
use shm_store_overgraph::{DENSE_DIM, OverGraphStore};

/// 512 维单位向量（仅第 `i` 维为 1.0，其余 0）。
fn unit_vec(i: usize) -> Vec<f32> {
    let mut v = vec![0.0f32; DENSE_DIM];
    v[i] = 1.0;
    v
}

fn upsert_episode(store: &mut OverGraphStore, key: &str, dense: Option<Vec<f32>>) {
    let mut p = Props::new();
    p.insert("content".to_string(), PropValue::Str(format!("c-{key}")));
    store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: key.to_string(),
            props: p,
            dense_vector: dense,
        })
        .expect("UpsertNode");
}

fn has_key(keys: &[(String, Props)], key: &str) -> bool {
    keys.iter().any(|(k, _)| k == key)
}

/// T-V1（按 key 读）：flush 前**已可见**（实测；D1 读己写窗口=0），flush 后仍可见。
#[test]
fn t_v1_get_node_visible_before_and_after_flush() {
    let _g = db_guard();
    let dir = fresh_dir("flush_vis_v1");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");
    upsert_episode(&mut store, "vis-get", Some(unit_vec(0)));
    let before = get_node(&mut store, NodeLabel::EpisodeNode, "vis-get");
    assert!(
        before.is_some(),
        "T-V1: 不 flush 也应立即可见（实测 D1 窗口=0），得 {before:?}"
    );
    store.flush().expect("flush");
    let after = get_node(&mut store, NodeLabel::EpisodeNode, "vis-get");
    assert!(after.is_some(), "T-V1: flush 后仍可见");
    store.close().expect("close");
    let _ = std::fs::remove_dir_all(&dir);
}

/// T-V2（list paged）：flush 前已含新 key，flush 后仍含。
#[test]
fn t_v2_list_paged_visible_before_and_after_flush() {
    let _g = db_guard();
    let dir = fresh_dir("flush_vis_v2");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");
    upsert_episode(&mut store, "vis-list", Some(unit_vec(1)));
    let before = store
        .get_nodes_by_label_paged(NodeLabel::EpisodeNode, 100)
        .expect("paged before");
    assert!(
        has_key(&before, "vis-list"),
        "T-V2: 不 flush 的 list 也应含新节点（得 {} 项）",
        before.len()
    );
    store.flush().expect("flush");
    let after = store
        .get_nodes_by_label_paged(NodeLabel::EpisodeNode, 100)
        .expect("paged after");
    assert!(has_key(&after, "vis-list"), "T-V2: flush 后仍含新节点");
    store.close().expect("close");
    let _ = std::fs::remove_dir_all(&dir);
}

/// T-V3（向量检索）：flush 前 top-k 已含新 key，flush 后仍含。
#[test]
fn t_v3_vector_search_visible_before_and_after_flush() {
    let _g = db_guard();
    let dir = fresh_dir("flush_vis_v3");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");
    // 先落一个已 flush 的种子节点（保证索引里有可比对象）。
    upsert_episode(&mut store, "vis-seed", Some(unit_vec(0)));
    store.flush().expect("flush seed");
    // 再写一个未 flush 的新向量节点（另一维度，查询命中它）。
    upsert_episode(&mut store, "vis-vec", Some(unit_vec(2)));
    let q = unit_vec(2);
    let before = store
        .vector_search_dense(&q, 5, None)
        .expect("vector_search before");
    assert!(
        before.iter().any(|(k, _)| k == "vis-vec"),
        "T-V3: flush 前 vector_search 已应含新 key，得 {before:?}"
    );
    store.flush().expect("flush");
    let after = store
        .vector_search_dense(&q, 5, None)
        .expect("vector_search after");
    assert!(
        after.iter().any(|(k, _)| k == "vis-vec"),
        "T-V3: flush 后仍含新 key，得 {after:?}"
    );
    store.close().expect("close");
    let _ = std::fs::remove_dir_all(&dir);
}

/// T-V4（plain drop / 引擎 shutdown，**不算崩溃**）：写（不 flush/close）→ 原样 drop →
/// `open_dense` 重开 → 可见。
#[test]
fn t_v4_plain_drop_reopen_visible() {
    let _g = db_guard();
    let dir = fresh_dir("flush_vis_v4");
    let mut store = OverGraphStore::open_dense(&dir).expect("open_dense");
    upsert_episode(&mut store, "vis-drop", None);
    // 原样 drop，不 flush、不 close（drop 走引擎 shutdown，非真崩溃）。
    drop(store);
    let mut reopened = reopen_dense_after_drop(&dir);
    let node = get_node(&mut reopened, NodeLabel::EpisodeNode, "vis-drop");
    assert!(
        node.is_some(),
        "T-V4: plain drop 后重开应可见（引擎 shutdown，不是崩溃）"
    );
    reopened.close().expect("close");
    let _ = std::fs::remove_dir_all(&dir);
}

/// T-V4b 子进程：写 → 可选 sleep → `abort()`（无析构，真崩溃语义）。
/// 无环境变量时直接返回（作为普通测试时 no-op）。
#[test]
fn t_v4b_crash_child_writer() {
    let Ok(dir) = std::env::var("SHM_CRASH_CHILD_DIR") else {
        return;
    };
    let delay_ms: u64 = std::env::var("SHM_CRASH_DELAY_MS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let mut store = OverGraphStore::open_dense(&dir).expect("child open_dense");
    upsert_episode(&mut store, "vis-crash", None);
    if delay_ms > 0 {
        std::thread::sleep(std::time::Duration::from_millis(delay_ms));
    }
    std::process::abort();
}

fn spawn_crash_child(tag: &str, delay_ms: u64) -> (std::path::PathBuf, bool) {
    let dir = fresh_dir(tag);
    let exe = std::env::current_exe().expect("current_exe");
    let status = Command::new(exe)
        .args(["--exact", "t_v4b_crash_child_writer", "--nocapture"])
        .env("SHM_CRASH_CHILD_DIR", &dir)
        .env("SHM_CRASH_DELAY_MS", delay_ms.to_string())
        .output()
        .expect("spawn crash child");
    assert!(
        !status.status.success(),
        "子进程应被 abort 杀掉（非正常退出），得 {:?}",
        status.status
    );
    let mut reopened = reopen_dense_after_drop(&dir);
    let visible = get_node(&mut reopened, NodeLabel::EpisodeNode, "vis-crash").is_some();
    reopened.close().expect("close reopened");
    (dir, visible)
}

/// T-V4b(a) 真崩溃：写后**立即** abort → 重开**不可见**（未 fsync 写丢失）。
#[test]
fn t_v4b_crash_immediate_abort_loses_unfsynced_write() {
    let _g = db_guard();
    let (dir, visible) = spawn_crash_child("flush_vis_v4b_a", 0);
    assert!(
        !visible,
        "T-V4b(a): 写后立即 abort 的未 fsync 写应丢失（重开不可见）"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// T-V4b(b) 真崩溃：写后等 >150ms（引擎 WAL 默认 GroupCommit 50ms 定时 fsync）再 abort →
/// 重开**可见**（WAL 追回）。
#[test]
fn t_v4b_crash_after_group_commit_recovers_via_wal() {
    let _g = db_guard();
    let (dir, visible) = spawn_crash_child("flush_vis_v4b_b", 250);
    assert!(
        visible,
        "T-V4b(b): 等待 >150ms（WAL GroupCommit）后 abort 的写应经 WAL 追回可见"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// T-V5（现有语义回归）：写 → flush → 读可见（移除逐写 flush 后 flush 能力本身不破坏）。
#[test]
fn t_v5_write_flush_visible_regression() {
    let _g = db_guard();
    let dir = fresh_dir("flush_vis_v5");
    let mut store = OverGraphStore::open(&dir).expect("open");
    store
        .execute(&node_op(NodeLabel::EntityNode, "vis-reg", props(7)))
        .expect("upsert");
    store.flush().expect("flush");
    match store
        .execute(&Query::GetNode {
            label: NodeLabel::EntityNode,
            key: "vis-reg".to_string(),
        })
        .expect("GetNode")
    {
        QueryResult::Nodes(rows) => assert_eq!(rows.len(), 1, "T-V5: flush 后应可见"),
        QueryResult::Empty => panic!("T-V5: flush 后 GetNode 不应为 Empty"),
        other => panic!("unexpected: {other:?}"),
    }
    store.close().expect("close");
    let _ = std::fs::remove_dir_all(&dir);
}
