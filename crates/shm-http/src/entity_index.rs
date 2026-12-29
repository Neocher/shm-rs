//! R9-16：实体内存索引（`norm_name → entity_id`）与启动建索引。
//!
//! - 键 = `Entity::norm_name()`（`name.trim().to_lowercase()`，与 `Entity::new` 同式）。
//! - 启动时经 [`build_entity_index`] 分页读 `EntityNode`（props `id`/`norm_name`/`archived`）；
//!   写路径经 `OverGraphWriterBackend::entity_add` 增量 upsert（写门内、store 成功后）。
//! - 子串扫描阈值 `>=2 CJK || >=3 ASCII`（D-threshold）：防单字噪音。
//! - 索引 append-only（实体删除无路径，stale 条目无害：`MENTIONS` 边消失后不产候选）。

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use shm_store::{NodeLabel, PropValue, StoreError};
use shm_store_overgraph::OverGraphStore;

/// entity 通道候选深度默认值（复用 `retrieval.fusion_entity_topk` 的默认 100）。
pub const DEFAULT_ENTITY_TOPK: usize = 100;
/// 启动建索引分页大小（对齐 `bm25::BUILD_PAGE_LIMIT`）。
const BUILD_PAGE_LIMIT: usize = 1024;

/// entity 通道配置（`entity_enabled` + 复用 `fusion_entity_topk`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntityConfig {
    /// 开关：`false` → 不建索引、不注入（entity 通道空 = 现状零回归）。
    pub enabled: bool,
    /// entity 通道候选深度（`entity()` 截断到该值）。
    pub top_k: usize,
}

impl Default for EntityConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            top_k: DEFAULT_ENTITY_TOPK,
        }
    }
}

/// 索引统计快照（启动日志 / 实测报告用）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EntityIndexStats {
    /// 已索引实体数。
    pub total_entities: usize,
    /// 读取时因 `archived=true` 跳过数（R9-9 恒 false，防御性）。
    pub skipped_archived: usize,
    /// 缺少/非法（`id`/`norm_name` 非 `Str` 或空）跳过数。
    pub skipped_invalid: usize,
}

/// 是否达到子串扫描阈值（`>=2 CJK || >=3 ASCII 字母数字`，D-threshold）。
///
/// 防单字噪音（「王」「A」「Co」这类 1 CJK / <3 ASCII 会大量误命中）；与规则抽取门槛一致。
pub fn substring_eligible(norm_name: &str) -> bool {
    let mut cjk = 0usize;
    let mut ascii = 0usize;
    for c in norm_name.chars() {
        if matches!(c as u32, 0x4E00..=0x9FFF) {
            cjk += 1;
        } else if c.is_ascii_alphanumeric() {
            ascii += 1;
        }
    }
    cjk >= 2 || ascii >= 3
}

/// 实体内存索引：`norm_name → entity_id`（`Entity::id = ent_<sha1(norm)[:16]>`）。
pub struct EntityIndex {
    /// `norm_name`（`name.trim().to_lowercase()`）→ `entity_id`。幂等 upsert。
    by_norm: HashMap<String, String>,
    /// 子串扫描候选：全部 `norm_name`（字典序排序，确定性扫描顺序；阈值在扫描时门控）。
    norm_names: Vec<String>,
    /// 统计快照（启动日志 / 实测报告用）。
    pub(crate) stats: EntityIndexStats,
}

impl EntityIndex {
    /// 空索引。
    pub fn new() -> Self {
        Self {
            by_norm: HashMap::new(),
            norm_names: Vec::new(),
            stats: EntityIndexStats::default(),
        }
    }

    /// 幂等 upsert：同 `norm_name` 覆盖为新的 `entity_id`（同名同 id）。空 `norm_name` 忽略。
    pub fn insert(&mut self, norm_name: &str, entity_id: &str) {
        if norm_name.is_empty() || entity_id.is_empty() {
            return;
        }
        if self
            .by_norm
            .insert(norm_name.to_string(), entity_id.to_string())
            .is_none()
        {
            let pos = self
                .norm_names
                .binary_search_by(|n| n.as_str().cmp(norm_name))
                .unwrap_or_else(|p| p);
            self.norm_names.insert(pos, norm_name.to_string());
            self.stats.total_entities += 1;
        }
    }

    /// 幂等移除（append-only 实体暂无调用点；API 完整性保留）。
    pub fn remove(&mut self, norm_name: &str) {
        if self.by_norm.remove(norm_name).is_some() {
            if let Ok(pos) = self
                .norm_names
                .binary_search_by(|n| n.as_str().cmp(norm_name))
            {
                self.norm_names.remove(pos);
            }
            self.stats.total_entities = self.stats.total_entities.saturating_sub(1);
        }
    }

    /// 精确查表（入参须已是 `norm_name` 口径：`trim().to_lowercase()`）。
    pub fn get(&self, norm_name: &str) -> Option<&str> {
        self.by_norm.get(norm_name).map(String::as_str)
    }

    /// 已索引实体数。
    pub fn len(&self) -> usize {
        self.by_norm.len()
    }

    /// 是否为空。
    pub fn is_empty(&self) -> bool {
        self.by_norm.is_empty()
    }

    /// 子串扫描候选（字典序，确定性）。
    pub fn norm_names(&self) -> &[String] {
        &self.norm_names
    }

    /// 统计快照（`total_entities` 反映当前索引大小）。
    pub fn stats(&self) -> EntityIndexStats {
        EntityIndexStats {
            total_entities: self.len(),
            ..self.stats
        }
    }
}

impl Default for EntityIndex {
    fn default() -> Self {
        Self::new()
    }
}

/// 启动建索引：分页游标（1024/页）读 `EntityNode` props `id`/`norm_name`/`archived`。
///
/// - `archived=true` → 跳过（防御，R9-9 恒 false）；
/// - `id`/`norm_name` 非 `Str` 或空 → 跳过（fail-skip 单条，不 fail 整体）；
/// - 读失败（store 关闭/读错）→ 显式 `Err`，由 [`build_entity_index_for_config`] fail-open。
pub fn build_entity_index(store: &OverGraphStore) -> Result<EntityIndex, StoreError> {
    let mut index = EntityIndex::new();
    let mut after: Option<u64> = None;
    loop {
        let (nodes, next) =
            store.get_nodes_by_label_page(NodeLabel::EntityNode, BUILD_PAGE_LIMIT, after)?;
        for (_key, props) in nodes {
            if matches!(props.get("archived"), Some(PropValue::Bool(true))) {
                index.stats.skipped_archived += 1;
                continue;
            }
            let norm = match props.get("norm_name") {
                Some(PropValue::Str(s)) if !s.trim().is_empty() => s,
                _ => {
                    index.stats.skipped_invalid += 1;
                    continue;
                }
            };
            let id = match props.get("id") {
                Some(PropValue::Str(s)) if !s.trim().is_empty() => s,
                _ => {
                    index.stats.skipped_invalid += 1;
                    continue;
                }
            };
            index.insert(norm, id);
        }
        match next {
            Some(cursor) => after = Some(cursor),
            None => break,
        }
    }
    Ok(index)
}

/// R9-16：按配置构造共享索引（`main.rs` 启动路径用）。
///
/// - `cfg.enabled == false` → 不建索引、返回 `None`（entity 通道空 = 现状零回归）。
/// - build 失败（store 关闭/读错）→ **fail-open**：`eprintln!` WARNING + 返回空索引
///   （不阻断启动；entity 通道贡献 0）。
pub fn build_entity_index_for_config(
    store: &OverGraphStore,
    cfg: &EntityConfig,
) -> Option<Arc<RwLock<EntityIndex>>> {
    if !cfg.enabled {
        return None;
    }
    let built = match build_entity_index(store) {
        Ok(index) => index,
        Err(e) => {
            eprintln!(
                "shm-server entity: WARNING build failed: {e}; continuing with empty entity index"
            );
            EntityIndex::new()
        }
    };
    Some(Arc::new(RwLock::new(built)))
}
