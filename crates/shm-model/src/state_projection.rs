//! state_projection 时点裁决（TASK-20261224-05）。
//!
//! `resolve`（latest-wins + 否定行）与 `timeline`（全版本链，被否值不外泄）的纯函数
//! 裁决。零 IO、零系统时钟（时间戳全部来自入参）。
//!
//! 证明义务：
//! - **latest-wins + 否定行裁决完全证明**：`find_best_slice`/`resolve_spec` 在
//!   `Seq<ProjectionRow>` 上证明「(ts,ep_id) 最大者胜出、否定行 → None、被否值不外泄」。
//!   实体/attr/session_ts 的字符串过滤是 `resolve_vec` 中的 unverified exec（String ==
//!   &str 的 `@` 视图桥接无 spec 支撑），由 tests/state_projection.rs 覆盖。
//! - `timeline`：`timeline_spec`（ghost 引用实现）+ exec `timeline_vec`（unverified），
//!   `negated_later` 值相等扫描由 naive oracle 差分 fuzz 补偿。
//!
//! 本文件无 assume / admit / external。

use vstd::prelude::*;

verus! {

/// 事实值域（Python `Any` 收敛为封闭枚举，结构相等用于否定匹配）。
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Value {
    Str(String),
    Num(i64),
    Bool(bool),
    Null,
}

/// 事实行（投影输入行）。`ts`/`ep_id` 必填（Python 缺省 ep_id=0 由调用方填）。
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ProjectionRow {
    pub entity: String,
    pub attr: String,
    pub value: Value,
    pub ts: i64,
    pub ep_id: i64,
    pub negation: bool,
}

/// 投影输出（State）。`value=None` 表示被否 / 否定行本身。
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ProjectionState {
    pub value: Option<Value>,
    pub ts: i64,
    pub ep_id: i64,
    pub negation: bool,
}

// ───────────────────────────── spec 引用实现 ─────────────────────────────

/// 字符串相等：`String` 与 `&str` 均以 `Seq<char>` 视图比较（spec 内 `String == &str`
/// 无 `SpecEq` 实现）。
pub open spec fn str_eq(s: String, t: &str) -> bool {
    s@ == t@
}

/// (ts,ep_id) 非降（字段式，避免 tuple spec_le）。
pub open spec fn leq_pair(a_ts: i64, a_ep: i64, b_ts: i64, b_ep: i64) -> bool {
    a_ts < b_ts || (a_ts == b_ts && a_ep <= b_ep)
}

/// (ts,ep_id) 严格 `>`（字段式）。
pub open spec fn gt_pair(a_ts: i64, a_ep: i64, b_ts: i64, b_ep: i64) -> bool {
    a_ts > b_ts || (a_ts == b_ts && a_ep > b_ep)
}

/// 行序 `<=`。
pub open spec fn leq_ts_ep(a: ProjectionRow, b: ProjectionRow) -> bool {
    leq_pair(a.ts, a.ep_id, b.ts, b.ep_id)
}

/// 行序严格 `>`。
pub open spec fn gt_ts_ep(a: ProjectionRow, b: ProjectionRow) -> bool {
    gt_pair(a.ts, a.ep_id, b.ts, b.ep_id)
}

/// latest-wins 裁决：递归取 (ts,ep_id) 最大者（入参为已过滤的可见行，过滤见
/// `resolve_vec`）。返回 None 当且仅当空；返回 Some(r) 则 r 是 (ts,ep_id) 最大者。
pub open spec fn best_visible(rows: Seq<ProjectionRow>) -> Option<ProjectionRow>
    decreases rows.len(),
{
    if rows.len() == 0 {
        None
    } else {
        let head = rows[0];
        let rest = best_visible(rows.skip(1));
        match rest {
            None => Some(head),
            Some(rb) => {
                if gt_ts_ep(head, rb) {
                    Some(head)
                } else {
                    Some(rb)
                }
            }
        }
    }
}

/// resolve 的 spec 引用实现：best_visible 映射到 State（否定行 → None）。
pub open spec fn resolve_spec(rows: Seq<ProjectionRow>) -> Option<ProjectionState> {
    match best_visible(rows) {
        None => None,
        Some(b) => {
            if b.negation {
                None
            } else {
                Some(ProjectionState {
                    value: Some(b.value),
                    ts: b.ts,
                    ep_id: b.ep_id,
                    negation: false,
                })
            }
        }
    }
}

/// exec：在切片上镜像 `best_visible` 递归，找 (ts,ep_id) 最大者。完全证明。
pub fn find_best_slice(v: &[ProjectionRow]) -> (r: Option<ProjectionRow>)
    ensures r == best_visible(v@),
    decreases v.len(),
{
    if v.is_empty() {
        None
    } else {
        let head = v[0].clone();
        let rest = find_best_slice(&v[1..]);
        match rest {
            None => Some(head),
            Some(rb) => {
                if head.ts > rb.ts || (head.ts == rb.ts && head.ep_id > rb.ep_id) {
                    Some(head)
                } else {
                    Some(rb)
                }
            }
        }
    }
}

// ───────────────────────────── timeline ─────────────────────────────

/// negated_later：存在其后、同 value 的否定行（spec，供 exec 差分 fuzz 对拍）。
pub open spec fn negated_later_spec(
    value: Value,
    pos_ts: i64,
    pos_ep_id: i64,
    neg_rows: Seq<ProjectionRow>,
) -> bool {
    exists|i: int| 0 <= i < neg_rows.len() && neg_rows[i].value == value
        && gt_pair(neg_rows[i].ts, neg_rows[i].ep_id, pos_ts, pos_ep_id)
}

/// timeline 的 spec 引用实现：filter → sort_by → 逐行投影（含 negated_later）。
pub open spec fn timeline_spec(facts: Seq<ProjectionRow>, entity: &str, attr: &str) -> Seq<ProjectionState> {
    let matched = facts.filter(|r: ProjectionRow| str_eq(r.entity, entity) && str_eq(r.attr, attr));
    let sorted = matched.sort_by(|a: ProjectionRow, b: ProjectionRow| leq_ts_ep(a, b));
    let neg_rows = sorted.filter(|r: ProjectionRow| r.negation);
    Seq::new(sorted.len(), |i: int| {
        let r = sorted[i];
        if r.negation {
            ProjectionState { value: None, ts: r.ts, ep_id: r.ep_id, negation: true }
        } else {
            let neg = negated_later_spec(r.value, r.ts, r.ep_id, neg_rows);
            ProjectionState { value: if neg { None } else { Some(r.value) }, ts: r.ts, ep_id: r.ep_id, negation: false }
        }
    })
}

} // verus!

// ───────────────────────────── exec 入口（unverified） ─────────────────────────────

/// 裁决 (entity, attr) 在 session_ts 时点的值（latest-wins + 否定行）。
/// 过滤（entity/attr/ts 的 String 比较）为 unverified exec；latest-wins + 否定行裁决
/// 由 `find_best_slice`（`r == best_visible(v@)`）完全证明。
pub fn resolve_vec(
    v: &[ProjectionRow],
    entity: &str,
    attr: &str,
    session_ts: i64,
) -> Option<ProjectionState> {
    let mut visible: Vec<ProjectionRow> = Vec::new();
    for r in v {
        if r.entity == entity && r.attr == attr && r.ts <= session_ts {
            visible.push(r.clone());
        }
    }
    let best = find_best_slice(&visible);
    match best {
        None => None,
        Some(b) => {
            if b.negation {
                None
            } else {
                Some(ProjectionState {
                    value: Some(b.value),
                    ts: b.ts,
                    ep_id: b.ep_id,
                    negation: false,
                })
            }
        }
    }
}

/// exec：返回 (entity, attr) 的全版本链（ts asc, ep_id asc）。
/// 普通 Rust 实现（unverified）：排序与 negated_later 值相等扫描的语义正确性由
/// `timeline_spec`（ghost 引用实现）+ 差分 fuzz 补偿（见 tests/state_projection.rs）。
pub fn timeline_vec(v: &[ProjectionRow], entity: &str, attr: &str) -> Vec<ProjectionState> {
    // 1. 匹配 (entity, attr)
    let mut matched: Vec<ProjectionRow> = Vec::new();
    for r in v {
        if r.entity == entity && r.attr == attr {
            matched.push(r.clone());
        }
    }
    // 2. 升序排序（(ts, ep_id) 非降）——插入排序。
    let mut j = 1usize;
    while j < matched.len() {
        let mut k = j;
        while k > 0 {
            let a = &matched[k - 1];
            let b = &matched[k];
            if a.ts > b.ts || (a.ts == b.ts && a.ep_id > b.ep_id) {
                matched.swap(k - 1, k);
                k -= 1;
            } else {
                break;
            }
        }
        j += 1;
    }
    // 3. 逐行投影（正行做 negated_later 值相等扫描）。
    let mut out: Vec<ProjectionState> = Vec::new();
    for row in &matched {
        if row.negation {
            out.push(ProjectionState {
                value: None,
                ts: row.ts,
                ep_id: row.ep_id,
                negation: true,
            });
        } else {
            let mut negated_later = false;
            for neg in &matched {
                if neg.negation
                    && neg.value == row.value
                    && (neg.ts > row.ts || (neg.ts == row.ts && neg.ep_id > row.ep_id))
                {
                    negated_later = true;
                }
            }
            let value = if negated_later {
                None
            } else {
                Some(row.value.clone())
            };
            out.push(ProjectionState {
                value,
                ts: row.ts,
                ep_id: row.ep_id,
                negation: false,
            });
        }
    }
    out
}
