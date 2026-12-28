//! 测试共享工具（integration test 约定：`tests/common/mod.rs`）。
//!
//! - `fresh_store`：每个测试独立唯一 tmp 目录（pid + 原子计数），生产路径硬拒绝。
//! - `fingerprint`：内容指纹（FNV-1a 覆盖排序后文件字节）+ segment 段数（**非 mtime**，
//!   对齐硬要求 #2「pristine 口径按内容 sha + segment 段数」；本 crate 零新外部依赖，
//!   sha2 不可用，故用 stdlib 确定性 FNV-1a 内容哈希）。
//! - `db_guard`：全局串行化 DB open/close（overgraph 全局参与者池 256 + `drop` 异步释放
//!   会话，并行测试易踩 ActiveSession/participants 竞争，串行化消除该竞争）。
//! - `reopen_after_drop`：`drop` 后轮询重开（overgraph `drop` 是异步 best_effort_shutdown，
//!   立即 reopen 会 ActiveSession；轮询至释放）。
//!
//! 本文件是共享 test 支撑模块，不同 test binary 各用其一部分 → `#![allow(dead_code)]`。

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use shm_store::{
    EdgeLabel, NodeLabel, NodeRef, PropValue, Props, Query, QueryResult, Store, StoreError,
};
use shm_store_overgraph::OverGraphStore;

static COUNTER: AtomicUsize = AtomicUsize::new(0);

/// 全局串行化 DB open/close（见模块 doc）。
static DB_SERIAL: Mutex<()> = Mutex::new(());

/// 获取 DB 串行化守卫（每个打开 DB 的测试在开头持有一个）。
pub fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

/// 生产库路径硬拒绝：路径含相邻组件 `data` → `shm_overgraph_db` 即判生产。
pub fn is_production_path(p: &Path) -> bool {
    let comps: Vec<String> = p
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => s.to_str().map(str::to_string),
            _ => None,
        })
        .collect();
    comps
        .windows(2)
        .any(|w| w[0] == "data" && w[1] == "shm_overgraph_db")
}

/// 唯一 tmp 目录（不预创建，交由 overgraph create_if_missing 创建）。
pub fn fresh_dir(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("shm_og_{}_{}_{}", std::process::id(), name, n));
    assert!(
        !is_production_path(&dir),
        "fresh_dir 必须落在 tmp，不得指向生产 data/"
    );
    dir
}

/// 打开唯一 tmp 目录的空 DB。
pub fn fresh_store(name: &str) -> (OverGraphStore, PathBuf) {
    let dir = fresh_dir(name);
    let store = OverGraphStore::open(&dir).expect("open 空 DB 成功");
    (store, dir)
}

/// `drop` 后轮询重开：等待异步会话释放（ActiveSession/Busy/participants 竞争为可重试）。
pub fn reopen_after_drop(dir: &Path) -> OverGraphStore {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match OverGraphStore::open(dir) {
            Ok(s) => return s,
            Err(StoreError::Other(msg)) if is_retryable(&msg) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "drop 后 reopen 超时（会话未释放）：{msg}"
                );
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            Err(e) => panic!("reopen 非重试类失败：{e:?}"),
        }
    }
}

fn is_retryable(msg: &str) -> bool {
    msg.contains("ActiveSession") || msg.contains("Busy") || msg.contains("retryable: true")
}

/// `drop` 后轮询重开（dense 向量库，`open_dense` 配置）；语义同 `reopen_after_drop`。
pub fn reopen_dense_after_drop(dir: &Path) -> OverGraphStore {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match OverGraphStore::open_dense(dir) {
            Ok(s) => return s,
            Err(StoreError::Other(msg)) if is_retryable(&msg) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "drop 后 reopen 超时（会话未释放）：{msg}"
                );
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            Err(e) => panic!("reopen 非重试类失败：{e:?}"),
        }
    }
}

/// 内容指纹：(FNV-1a 哈希, segment 文件数)。递归覆盖 dir 下所有文件，按相对路径排序。
pub fn fingerprint(dir: &Path) -> (u64, usize) {
    let mut files: Vec<(String, Vec<u8>)> = Vec::new();
    collect_files(dir, dir, &mut files);
    files.sort_by(|a, b| a.0.cmp(&b.0));
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut segments = 0usize;
    for (name, bytes) in &files {
        h = mix(h, fnv1a(name.as_bytes()));
        h = mix(h, fnv1a(bytes));
        if name.contains("segment") {
            segments += 1;
        }
    }
    (h, segments)
}

fn collect_files(root: &Path, dir: &Path, out: &mut Vec<(String, Vec<u8>)>) {
    for entry in std::fs::read_dir(dir).expect("read_dir") {
        let entry = entry.expect("dir entry");
        let path = entry.path();
        if path.is_dir() {
            collect_files(root, &path, out);
        } else {
            let rel = path
                .strip_prefix(root)
                .expect("strip_prefix")
                .to_string_lossy()
                .to_string();
            let bytes = std::fs::read(&path).expect("read file");
            out.push((rel, bytes));
        }
    }
}

fn fnv1a(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

fn mix(h: u64, v: u64) -> u64 {
    (h ^ v).wrapping_mul(0x0000_0100_0000_01b3)
}

// ─────────────────────────── op 构造器 ───────────────────────────

pub fn props(v: i64) -> Props {
    BTreeMap::from([("v".to_string(), PropValue::Int(v))])
}

pub fn node_op(label: NodeLabel, key: &str, props: Props) -> Query {
    Query::UpsertNode {
        label,
        key: key.to_string(),
        props,
        dense_vector: None,
    }
}

pub fn edge_op(from: NodeRef, to: NodeRef, label: EdgeLabel, props: Props) -> Query {
    Query::UpsertEdge {
        from,
        to,
        label,
        props,
    }
}

pub fn node_ref(label: NodeLabel, key: &str) -> NodeRef {
    NodeRef {
        label,
        key: key.to_string(),
    }
}

/// 执行 `GetNode` 并返回 `Option<(NodeRef, Props)>`（方便断言）。
pub fn get_node(
    store: &mut OverGraphStore,
    label: NodeLabel,
    key: &str,
) -> Option<(NodeRef, Props)> {
    match store
        .execute(&Query::GetNode {
            label,
            key: key.to_string(),
        })
        .expect("GetNode 执行")
    {
        QueryResult::Nodes(mut nodes) => nodes.pop(),
        QueryResult::Empty => None,
        other => panic!("GetNode 期望 Nodes/Empty，得 {other:?}"),
    }
}
