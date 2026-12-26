//! 共享比较器（26-35 抽出，供 `shadow_consistency` 与 `shadow_report` 两个测试
//! binary 共用，防两份逻辑漂移）。只承载比较器纯函数与其依赖类型，不含任何
//! 测试辅助（backend/clock/rl 注入等仍留在各自测试文件）。
//!
//! `#![allow(dead_code)]`：两个测试 binary 各自只用一部分 `pub` fn（如
//! `parse_dim`/`compare` 只在 `shadow_consistency` 用，`Dim` 只在 `shadow_report`
//! 用），避免在「未用到该 fn 的那个 binary」里触发 rustc `dead_code`。

#![allow(dead_code)]

use std::collections::BTreeSet;

use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Dim {
    Status,
    ErrorShape,
    FieldSet,
    TopKIds,
    Score,
}

pub fn parse_dim(s: &str) -> Dim {
    match s {
        "status" => Dim::Status,
        "error_shape" => Dim::ErrorShape,
        "field_set" => Dim::FieldSet,
        "topk_ids" => Dim::TopKIds,
        "score" => Dim::Score,
        other => panic!("unknown dimension: {other}"),
    }
}

/// 比较配置：score 容差 + 排除字段（§2.2 易变字段）。
#[derive(Debug, Clone)]
pub struct CompareConfig {
    tolerance: f64,
    exclude_fields: BTreeSet<String>,
}

impl Default for CompareConfig {
    fn default() -> Self {
        Self {
            tolerance: 1e-6,
            exclude_fields: ["latency_ms", "created_at", "episode_id", "session_id"]
                .iter()
                .map(|s| s.to_string())
                .collect(),
        }
    }
}

/// 可比较响应：状态码 + JSON body（`pub` 字段：测试侧以 struct literal 构造）。
#[derive(Debug, Clone)]
pub struct ComparableResponse {
    pub status: u16,
    pub body: Value,
}

pub fn top_level_keys(body: &Value) -> BTreeSet<String> {
    body.as_object()
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default()
}

/// `body.results` → `(node_id, score)` 列表（缺字段/非数组 → 空）。
pub fn result_items(body: &Value) -> Vec<(String, f64)> {
    body.get("results")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .map(|it| {
                    let id = it
                        .get("node_id")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let score = it.get("score").and_then(|v| v.as_f64()).unwrap_or(0.0);
                    (id, score)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// 并列 score 连续分组内按 node_id 字典序重排（tie-break），返回规范化顺序。
/// 不重排不同 score 之间的顺序（顺序敏感）。
pub fn canonical_items(body: &Value) -> Vec<(String, f64)> {
    let items = result_items(body);
    let mut out: Vec<(String, f64)> = Vec::new();
    let mut i = 0;
    while i < items.len() {
        let s = items[i].1;
        let mut j = i;
        let mut group: Vec<(String, f64)> = Vec::new();
        while j < items.len() && (items[j].1 - s).abs() < 1e-12 {
            group.push(items[j].clone());
            j += 1;
        }
        group.sort_by(|a, b| a.0.cmp(&b.0));
        out.extend(group);
        i = j;
    }
    out
}

pub fn compare_dimension(
    dim: &Dim,
    expected: &ComparableResponse,
    actual: &ComparableResponse,
    cfg: &CompareConfig,
) -> bool {
    match dim {
        // 状态码：精确。
        Dim::Status => expected.status == actual.status,
        // 错误体形状：只比键名集合（不比 message 全文）。
        Dim::ErrorShape => top_level_keys(&expected.body) == top_level_keys(&actual.body),
        // 成功字段集：顶层键集合相等，扣除 exclude_fields。
        Dim::FieldSet => {
            let mut ek = top_level_keys(&expected.body);
            let mut ak = top_level_keys(&actual.body);
            for f in &cfg.exclude_fields {
                ek.remove(f);
                ak.remove(f);
            }
            ek == ak
        }
        // top-k id 序列：规范化后顺序相等。
        Dim::TopKIds => {
            let e = canonical_items(&expected.body);
            let a = canonical_items(&actual.body);
            e.len() == a.len()
                && e.iter()
                    .zip(a.iter())
                    .all(|((eid, _), (aid, _))| eid == aid)
        }
        // score：规范化顺序逐项容差比较。
        Dim::Score => {
            let e = canonical_items(&expected.body);
            let a = canonical_items(&actual.body);
            e.len() == a.len()
                && e.iter()
                    .zip(a.iter())
                    .all(|((_, es), (_, as_))| (es - as_).abs() <= cfg.tolerance)
        }
    }
}

/// 全维度比较：返回 (全匹配, 逐维度结果)。
pub fn compare(
    expected: &ComparableResponse,
    actual: &ComparableResponse,
    cfg: &CompareConfig,
) -> (bool, Vec<(Dim, bool)>) {
    let dims = [
        Dim::Status,
        Dim::ErrorShape,
        Dim::FieldSet,
        Dim::TopKIds,
        Dim::Score,
    ];
    let results: Vec<(Dim, bool)> = dims
        .iter()
        .map(|d| (d.clone(), compare_dimension(d, expected, actual, cfg)))
        .collect();
    let matched = results.iter().all(|(_, m)| *m);
    (matched, results)
}

/// 阈值判定纯函数：`rate >= threshold`。
pub fn passes(rate: f64, threshold: f64) -> bool {
    rate >= threshold
}
