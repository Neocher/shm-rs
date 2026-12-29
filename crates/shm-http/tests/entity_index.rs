//! TASK-20261230-01（R9-16）— EntityIndex 单测 + 启动建索引（E4/E5/E11/E12）。
//!
//! hermetic：DB 落 `temp_dir()`（硬拒绝生产 `data/`）；DB open/close 用全局 Mutex 串行化
//! （overgraph 全局参与者池 + 异步 drop）。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use shm_http::{
    EntityConfig, EntityIndex, build_entity_index, build_entity_index_for_config,
    substring_eligible,
};
use shm_store::{NodeLabel, PropValue, Props};
use shm_store_overgraph::OverGraphStore;

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);
static DB_SERIAL: Mutex<()> = Mutex::new(());

fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

/// 唯一 tmp 目录（不预创建）；硬拒绝生产 `data/shm_overgraph_db` 路径。
fn fresh_dir(name: &str) -> PathBuf {
    let n = DIR_SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "shm_r9_16_entity_index_{}_{}_{}",
        std::process::id(),
        name,
        n
    ));
    let comps: Vec<String> = dir
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => s.to_str().map(str::to_string),
            _ => None,
        })
        .collect();
    assert!(
        !comps
            .windows(2)
            .any(|w| w[0] == "data" && w[1] == "shm_overgraph_db"),
        "entity_index 测试目录必须落在 tmp，不得指向生产 data/"
    );
    dir
}

fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

fn props(pairs: &[(&str, PropValue)]) -> Props {
    let mut p = Props::new();
    for (k, v) in pairs {
        p.insert((*k).to_string(), v.clone());
    }
    p
}

fn upsert_entity(
    store: &OverGraphStore,
    key: &str,
    id: Option<&str>,
    norm: Option<&str>,
    archived: Option<bool>,
) {
    let mut pairs: Vec<(&str, PropValue)> = Vec::new();
    if let Some(id) = id {
        pairs.push(("id", PropValue::Str(id.to_string())));
    }
    if let Some(norm) = norm {
        pairs.push(("norm_name", PropValue::Str(norm.to_string())));
    }
    if let Some(a) = archived {
        pairs.push(("archived", PropValue::Bool(a)));
    }
    store
        .upsert_node(NodeLabel::EntityNode, key, &props(&pairs), None)
        .expect("upsert EntityNode");
}

fn open_store(name: &str) -> (OverGraphStore, PathBuf) {
    let dir = fresh_dir(name);
    let path = dir.join("shm_overgraph_db");
    std::fs::create_dir_all(&dir).expect("create tmp dir");
    let store = OverGraphStore::open(&path).expect("open tmp OverGraphStore");
    (store, dir)
}

// ── #1 基础：insert/get/len/幂等 upsert/remove ──
#[test]
fn insert_get_len_upsert_and_remove() {
    let mut idx = EntityIndex::new();
    assert!(idx.is_empty());
    assert_eq!(idx.len(), 0);
    assert_eq!(idx.get("王小明先生"), None);

    idx.insert("王小明先生", "ent_a");
    assert_eq!(idx.len(), 1);
    assert_eq!(idx.get("王小明先生"), Some("ent_a"));
    assert!(!idx.is_empty());

    // 幂等 upsert：同 norm 覆盖为同一 id → len 不翻倍。
    idx.insert("王小明先生", "ent_a");
    assert_eq!(idx.len(), 1);
    assert_eq!(idx.norm_names(), ["王小明先生".to_string()]);

    // 覆盖为另一 id → len 不变，值更新。
    idx.insert("王小明先生", "ent_b");
    assert_eq!(idx.len(), 1);
    assert_eq!(idx.get("王小明先生"), Some("ent_b"));

    // 空 norm / 空 id 忽略。
    idx.insert("", "ent_x");
    idx.insert("emptyid", "");
    assert_eq!(idx.len(), 1);

    // remove 幂等。
    idx.remove("王小明先生");
    assert_eq!(idx.len(), 0);
    assert_eq!(idx.get("王小明先生"), None);
    idx.remove("王小明先生");
    assert_eq!(idx.len(), 0);
    assert!(idx.norm_names().is_empty());
}

// ── #2 确定性：norm_names 字典序（与插入顺序无关） ──
#[test]
fn norm_names_sorted_lexicographic() {
    let mut idx = EntityIndex::new();
    for n in ["zeta", "alpha", "wang", "beta"] {
        idx.insert(n, &format!("ent_{n}"));
    }
    assert_eq!(
        idx.norm_names(),
        [
            "alpha".to_string(),
            "beta".to_string(),
            "wang".to_string(),
            "zeta".to_string()
        ]
    );
    // 另一插入顺序得到同一 norm_names（确定性）。
    let mut idx2 = EntityIndex::new();
    for n in ["beta", "wang", "zeta", "alpha"] {
        idx2.insert(n, &format!("ent_{n}"));
    }
    assert_eq!(idx.norm_names(), idx2.norm_names());
}

// ── #3/#4/#5 阈值（D-threshold：>=2 CJK || >=3 ASCII） ──
#[test]
fn substring_eligible_thresholds() {
    // CJK 边界。
    assert!(!substring_eligible("王"), "1 CJK < 2 → 不扫描");
    assert!(substring_eligible("王小明"), "3 CJK >= 2 → 扫描");
    assert!(substring_eligible("王明"), "2 CJK == 2 → 扫描");
    // ASCII 边界。
    assert!(!substring_eligible("AB"), "2 ASCII < 3 → 不扫描");
    assert!(!substring_eligible("Co"), "2 ASCII < 3 → 不扫描");
    assert!(substring_eligible("IBM"), "3 ASCII == 3 → 扫描");
    assert!(substring_eligible("acme"), "4 ASCII >= 3 → 扫描");
    // 混合：任一侧达标即扫描（宽松）。
    assert!(substring_eligible("王明a"), "2 CJK → 扫描");
    assert!(substring_eligible("A1B"), "3 ASCII → 扫描");
    assert!(!substring_eligible("王a"), "1 CJK + 1 ASCII → 不扫描");
    assert!(!substring_eligible(""), "空 → 不扫描");
    assert!(!substring_eligible("  "), "空白 → 不扫描");
}

// ── E11 启动构建：计数 + archived 跳过 + 非法/空跳过 ──
#[test]
fn build_counts_and_skips_archived_and_invalid() {
    let _g = db_guard();
    let (store, dir) = open_store("build_counts");
    upsert_entity(
        &store,
        "ent_a",
        Some("ent_a"),
        Some("王小明先生"),
        Some(false),
    );
    upsert_entity(&store, "ent_b", Some("ent_b"), Some("acme"), None);
    // archived=true → skipped_archived。
    upsert_entity(
        &store,
        "ent_c",
        Some("ent_c"),
        Some("archived guy"),
        Some(true),
    );
    // 缺 norm_name / norm_name 空 / 缺 id → skipped_invalid。
    upsert_entity(&store, "ent_d", Some("ent_d"), None, Some(false));
    upsert_entity(&store, "ent_e", Some("ent_e"), Some(""), Some(false));
    upsert_entity(&store, "ent_f", None, Some("no id"), Some(false));

    let idx = build_entity_index(&store).expect("build_entity_index");
    assert_eq!(idx.len(), 2, "只有 2 个正常实体入索引");
    assert_eq!(idx.get("王小明先生"), Some("ent_a"));
    assert_eq!(idx.get("acme"), Some("ent_b"));
    assert_eq!(idx.get("archived guy"), None);
    let stats = idx.stats();
    assert_eq!(stats.total_entities, 2);
    assert_eq!(stats.skipped_archived, 1);
    assert_eq!(stats.skipped_invalid, 3);
    drop(store);
    cleanup(&dir);
}

// ── E11（分页）：>1024 实体跨页全量读入（游标翻页不漏） ──
#[test]
fn build_paginates_over_1024_entities() {
    let _g = db_guard();
    let (store, dir) = open_store("build_paginate");
    const N: usize = 1025;
    for i in 0..N {
        let id = format!("ent_{i:04}");
        let norm = format!("entity {i:04}");
        upsert_entity(&store, &id, Some(&id), Some(&norm), Some(false));
    }
    let idx = build_entity_index(&store).expect("build_entity_index");
    assert_eq!(idx.len(), N, "跨页游标读取全部 {N} 个实体");
    assert_eq!(idx.get("entity 0000"), Some("ent_0000"));
    assert_eq!(idx.get("entity 1024"), Some("ent_1024"));
    drop(store);
    cleanup(&dir);
}

// ── E12（配置 disabled / build 失败 fail-open） ──
#[test]
fn build_for_config_disabled_and_fail_open() {
    let _g = db_guard();
    let (store, dir) = open_store("build_cfg");
    upsert_entity(&store, "ent_a", Some("ent_a"), Some("acme"), Some(false));

    // enabled=false → None（不建索引、不注入）。
    assert!(
        build_entity_index_for_config(
            &store,
            &EntityConfig {
                enabled: false,
                top_k: 100
            }
        )
        .is_none()
    );

    // enabled=true 正常路径 → Some，含 1 实体。
    let some =
        build_entity_index_for_config(&store, &EntityConfig::default()).expect("enabled → Some");
    assert_eq!(some.read().unwrap_or_else(|p| p.into_inner()).len(), 1);

    // 关闭 store → build 失败 fail-open：返回空索引（Some），不 panic。
    let mut closed = store.clone();
    closed.close().expect("close tmp store");
    let open_out = build_entity_index_for_config(&closed, &EntityConfig::default());
    let guard = open_out.expect("fail-open：失败仍返回空索引（Some）");
    assert_eq!(
        guard.read().unwrap_or_else(|p| p.into_inner()).len(),
        0,
        "fail-open 空索引"
    );
    drop(guard);
    drop(some);
    drop(closed);
    drop(store);
    cleanup(&dir);
}
