//! dream 真实数据源 `OverGraphDreamDataSource`（TASK-20261229-03，孔明裁定 A）。
//!
//! `load_nodes` 从共享 `OverGraphStore`（`Clone` 共享 `DatabaseEngine` 句柄）**游标分页**
//! 遍历 `EpisodeNode`（`get_nodes_with_dense_page` + `next_cursor`，不是只取一页）：
//! - 过滤 `archived`（truthy · Python `include_archived=False` 上游过滤）；
//! - **透传** `protected` / `quarantine` 标志（`quarantine` 由 shm-engine `GatherStage`
//!   滤除 —— 零重复，对齐 Python `_gather_step`）；
//! - `tau_value` 置 `0.0`（GATHER 用 `tau_value(now, created_at)` 重算）；
//! - 扫描上限 [`DREAM_SCAN_LIMIT`]（漂移：防全量扫爆内存的工程上限，Python 无此常数）；
//! - `load_connections` 默认空（Hebbian 边不接真实库，D7）。

use shm_engine::MemberNode;
use shm_store::{NodeLabel, PropValue, Props};
use shm_store_overgraph::OverGraphStore;

use crate::dream_run::DreamDataSource;

/// 单次 dream 最多扫描的 `EpisodeNode` 数上限（防全量爆内存，漂移）。
pub const DREAM_SCAN_LIMIT: usize = 200_000;

/// 游标分页每页大小。
pub const DREAM_PAGE_LIMIT: usize = 1_000;

/// 从 `OverGraphStore` 读 `EpisodeNode` 的 dream 数据源（`Send + Sync`：持共享句柄克隆）。
#[derive(Clone)]
pub struct OverGraphDreamDataSource {
    store: OverGraphStore,
}

impl OverGraphDreamDataSource {
    /// 以 `OverGraphStore`（通常是共享句柄 `store.clone()`）构造。
    pub fn new(store: OverGraphStore) -> Self {
        Self { store }
    }

    fn load_nodes_inner(&self) -> Vec<MemberNode> {
        let mut out: Vec<MemberNode> = Vec::new();
        let mut scanned = 0usize;
        let mut after: Option<u64> = None;
        // 读失败 → 停止翻页（dream 侧 fail-open：已读到的节点照用）。
        while let Ok((items, next)) =
            self.store
                .get_nodes_with_dense_page(NodeLabel::EpisodeNode, DREAM_PAGE_LIMIT, after)
        {
            if items.is_empty() {
                break;
            }
            for (key, props, embedding) in items {
                scanned += 1;
                if scanned > DREAM_SCAN_LIMIT {
                    return out;
                }
                if prop_truthy(&props, "archived") {
                    continue;
                }
                out.push(MemberNode {
                    id: prop_str(&props, "id").unwrap_or(key.as_str()).to_string(),
                    content: prop_str(&props, "content").unwrap_or("").to_string(),
                    created_at: prop_f64(&props, "created_at").unwrap_or(0.0),
                    tau_value: 0.0,
                    protected: prop_truthy(&props, "protected"),
                    quarantine: prop_truthy(&props, "quarantine"),
                    superseded: crate::supersede::superseded_by(&props).is_some(),
                    scope: scope_key(&props),
                    embedding,
                });
            }
            match next {
                Some(cursor) => after = Some(cursor),
                None => break,
            }
        }
        out
    }
}

impl DreamDataSource for OverGraphDreamDataSource {
    fn load_nodes(&self) -> Vec<MemberNode> {
        self.load_nodes_inner()
    }
}

/// 隔离域：`namespace`（空串视同缺失）+ `visibility`（缺失视同 private）。
pub fn scope_key(props: &Props) -> String {
    let vis = match prop_str(props, "visibility") {
        Some(v) if !v.is_empty() => v,
        _ => "private",
    };
    format!("{}\u{0}{vis}", prop_str(props, "namespace").unwrap_or(""))
}

fn prop_str<'a>(props: &'a Props, key: &str) -> Option<&'a str> {
    match props.get(key) {
        Some(PropValue::Str(s)) => Some(s.as_str()),
        _ => None,
    }
}

fn prop_f64(props: &Props, key: &str) -> Option<f64> {
    match props.get(key) {
        Some(PropValue::Float(f)) => Some(*f),
        Some(PropValue::Int(i)) => Some(*i as f64),
        _ => None,
    }
}

/// Python 真值口径（`x in (True, "true", 1)` / Python truthy）的窄判定。
pub fn prop_truthy(props: &Props, key: &str) -> bool {
    match props.get(key) {
        Some(PropValue::Bool(b)) => *b,
        Some(PropValue::Str(s)) => s == "true" || s == "True" || s == "1",
        Some(PropValue::Int(i)) => *i == 1,
        _ => false,
    }
}
