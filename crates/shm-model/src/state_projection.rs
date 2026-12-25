//! state_projection 时点裁决（TASK-20261224-05）。
//!
//! `resolve`（latest-wins + 否定行）与 `timeline`（全版本链，被否值不外泄）的纯函数
//! 裁决。零 IO、零系统时钟（时间戳全部来自入参）。
//!
//! 证明义务：
//! - **`resolve_vec` 完全证明**（`ensures r == resolve_spec_full(v@, …)`）：过滤
//!   （entity/attr 相等 + ts<=session_ts）+ latest-wins + 否定行 → None 全部刻画。
//!   字符串桥接用 `head.entity.as_str() == entity`（`String::as_str` 的
//!   `assume_specification` 保证 `res@ == s@`）。
//! - **`timeline_vec` 完全证明**（`ensures out@ == timeline_spec(v@, …)` + 长度/保序/
//!   升序/否定行形状四个子性质）：过滤 + 插入排序（`insort_spec` 递归镜像 exec，
//!   `adjacent_sorted` 递归谓词归纳证明升序）+ 逐行投影。**唯一 TRUSTED**：
//!   `negated_later_exec`（`external_body`，值相等扫描，差分 fuzz 补偿）。
//!
//! 本文件无 assume / admit；唯一 external_body 见 `negated_later_exec`。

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

/// 可见行过滤 + latest-wins 最大者的 spec（递归，镜像 exec）。过滤 = 实体/attr 相等
/// （`str_eq`）+ `ts <= session_ts`；最大者按 (ts,ep_id) 严格 `>` 裁决。
pub open spec fn best_visible_filtered_spec(
    facts: Seq<ProjectionRow>,
    entity: &str,
    attr: &str,
    session_ts: i64,
) -> Option<ProjectionRow>
    decreases facts.len(),
{
    if facts.len() == 0 {
        None
    } else {
        let head = facts[0];
        let head_vis = str_eq(head.entity, entity) && str_eq(head.attr, attr)
            && head.ts <= session_ts;
        let rest = best_visible_filtered_spec(facts.skip(1), entity, attr, session_ts);
        match rest {
            None => {
                if head_vis {
                    Some(head)
                } else {
                    None
                }
            }
            Some(rb) => {
                if head_vis && gt_ts_ep(head, rb) {
                    Some(head)
                } else {
                    Some(rb)
                }
            }
        }
    }
}

/// resolve 的 spec 引用实现：过滤 + latest-wins + 否定行 → None。
pub open spec fn resolve_spec_full(
    facts: Seq<ProjectionRow>,
    entity: &str,
    attr: &str,
    session_ts: i64,
) -> Option<ProjectionState> {
    match best_visible_filtered_spec(facts, entity, attr, session_ts) {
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

/// exec：可见行过滤 + (ts,ep_id) 最大者。完全证明（镜像 `best_visible_filtered_spec`）。
fn best_visible_filtered(
    v: &[ProjectionRow],
    entity: &str,
    attr: &str,
    session_ts: i64,
) -> (r: Option<ProjectionRow>)
    ensures r == best_visible_filtered_spec(v@, entity, attr, session_ts),
    decreases v.len(),
{
    if v.is_empty() {
        None
    } else {
        let head = v[0].clone();
        let rest = best_visible_filtered(&v[1..], entity, attr, session_ts);
        let head_vis = head.entity.as_str() == entity
            && head.attr.as_str() == attr
            && head.ts <= session_ts;
        match rest {
            None => {
                if head_vis {
                    Some(head)
                } else {
                    None
                }
            }
            Some(rb) => {
                if head_vis && (head.ts > rb.ts || (head.ts == rb.ts && head.ep_id > rb.ep_id)) {
                    Some(head)
                } else {
                    Some(rb)
                }
            }
        }
    }
}

/// 裁决 (entity, attr) 在 session_ts 时点的值：过滤 + latest-wins + 否定行 → None。
/// 完全证明（ensures 引用 `resolve_spec_full`）。
pub fn resolve_vec(
    v: &[ProjectionRow],
    entity: &str,
    attr: &str,
    session_ts: i64,
) -> (r: Option<ProjectionState>)
    ensures r == resolve_spec_full(v@, entity, attr, session_ts),
{
    let best = best_visible_filtered(v, entity, attr, session_ts);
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

// ───────────────────────────── timeline ─────────────────────────────

/// negated_later：存在其后、同 value 的否定行（spec）。跨序列全称量化扫描。
pub open spec fn negated_later_spec(
    value: Value,
    pos_ts: i64,
    pos_ep_id: i64,
    neg_rows: Seq<ProjectionRow>,
) -> bool {
    exists|i: int| 0 <= i < neg_rows.len() && neg_rows[i].value == value
        && gt_pair(neg_rows[i].ts, neg_rows[i].ep_id, pos_ts, pos_ep_id)
}

// ─────────────── timeline：过滤 + 插入排序 + 投影（spec，镜像 exec） ───────────────

/// 匹配 (entity,attr) 的 spec 过滤（递归，镜像 exec，保序）。
pub open spec fn matched_spec(facts: Seq<ProjectionRow>, entity: &str, attr: &str) -> Seq<ProjectionRow>
    decreases facts.len(),
{
    if facts.len() == 0 {
        Seq::<ProjectionRow>::empty()
    } else {
        let head = facts[0];
        let rest = matched_spec(facts.skip(1), entity, attr);
        if str_eq(head.entity, entity) && str_eq(head.attr, attr) {
            seq![head] + rest
        } else {
            rest
        }
    }
}

/// 把 x 插入已升序 sorted（spec，镜像 exec）。
pub open spec fn insert_spec(sorted: Seq<ProjectionRow>, x: ProjectionRow) -> Seq<ProjectionRow>
    decreases sorted.len(),
{
    if sorted.len() == 0 {
        seq![x]
    } else if leq_ts_ep(x, sorted[0]) {
        seq![x] + sorted
    } else {
        seq![sorted[0]] + insert_spec(sorted.skip(1), x)
    }
}

/// 插入排序（spec，镜像 exec）。
pub open spec fn insort_spec(rows: Seq<ProjectionRow>) -> Seq<ProjectionRow>
    decreases rows.len(),
{
    if rows.len() == 0 {
        Seq::<ProjectionRow>::empty()
    } else {
        insert_spec(insort_spec(rows.skip(1)), rows[0])
    }
}

/// 逐行投影（spec）：否定行 → value=None；正行 → negated_later 决定 value。
pub open spec fn project_row_spec(sorted: Seq<ProjectionRow>, idx: int) -> ProjectionState {
    let r = sorted[idx];
    let neg_rows = sorted.filter(|x: ProjectionRow| x.negation);
    if r.negation {
        ProjectionState { value: None, ts: r.ts, ep_id: r.ep_id, negation: true }
    } else {
        let neg = negated_later_spec(r.value, r.ts, r.ep_id, neg_rows);
        ProjectionState { value: if neg { None } else { Some(r.value) }, ts: r.ts, ep_id: r.ep_id, negation: false }
    }
}

/// timeline 的 spec 引用实现：过滤 → 插入排序 → 逐行投影。
pub open spec fn timeline_spec(facts: Seq<ProjectionRow>, entity: &str, attr: &str) -> Seq<ProjectionState> {
    let sorted = insort_spec(matched_spec(facts, entity, attr));
    Seq::new(sorted.len(), |i: int| project_row_spec(sorted, i))
}

// ─────────────── timeline 结构性质（spec 谓词，供 ensures 引用） ───────────────

pub open spec fn timeline_len(facts: Seq<ProjectionRow>, entity: &str, attr: &str) -> bool {
    timeline_spec(facts, entity, attr).len() == matched_spec(facts, entity, attr).len()
}

pub open spec fn timeline_preserve(facts: Seq<ProjectionRow>, entity: &str, attr: &str) -> bool {
    let sorted = insort_spec(matched_spec(facts, entity, attr));
    let out = timeline_spec(facts, entity, attr);
    forall|i: int| 0 <= i < out.len() ==> out[i].ts == sorted[i].ts && out[i].ep_id == sorted[i].ep_id
}

/// 升序：排序后的匹配行按 (ts,ep_id) 非降（递归定义，结构归纳友好）。与输出 State 的
/// 升序等价——`timeline_preserve` 保证 `out[i].ts == sorted[i].ts`（同 ep_id）。
pub open spec fn timeline_sorted(facts: Seq<ProjectionRow>, entity: &str, attr: &str) -> bool {
    adjacent_sorted(insort_spec(matched_spec(facts, entity, attr)))
}

pub open spec fn timeline_negation(facts: Seq<ProjectionRow>, entity: &str, attr: &str) -> bool {
    let sorted = insort_spec(matched_spec(facts, entity, attr));
    let out = timeline_spec(facts, entity, attr);
    forall|i: int| 0 <= i < out.len() ==> (sorted[i].negation ==> (out[i].value == None::<Value> && out[i].negation))
}

// ─────────────── 支撑引理 ───────────────

/// 相邻有序（升序的非降形式，递归定义）。结构归纳友好，避免全称量化触发推断。
pub open spec fn adjacent_sorted(seq: Seq<ProjectionRow>) -> bool
    decreases seq.len(),
{
    if seq.len() < 2 {
        true
    } else {
        leq_ts_ep(seq[0], seq[1]) && adjacent_sorted(seq.skip(1))
    }
}

proof fn lemma_leq_transitive(a: ProjectionRow, b: ProjectionRow, c: ProjectionRow)
    requires leq_ts_ep(a, b), leq_ts_ep(b, c),
    ensures leq_ts_ep(a, c),
{
}

proof fn lemma_leq_connected(a: ProjectionRow, b: ProjectionRow)
    ensures !leq_ts_ep(a, b) ==> leq_ts_ep(b, a),
{
}

/// 前插保持相邻有序：`seq![x] + s` 相邻有序 ⟸ `s` 相邻有序 ∧ `x <= s[0]`。
proof fn lemma_prepend_adjacent(x: ProjectionRow, s: Seq<ProjectionRow>)
    requires adjacent_sorted(s), s.len() == 0 || leq_ts_ep(x, s[0]),
    ensures adjacent_sorted(seq![x] + s),
{
    broadcast use vstd::seq::group_seq_lemmas;
    if s.len() == 0 {
    } else {
        assert(leq_ts_ep(x, s[0]));
        assert((seq![x] + s)[0] == x);
        assert((seq![x] + s)[1] == s[0]);
        assert((seq![x] + s).skip(1) == s);
    }
}

proof fn lemma_insert_len(sorted: Seq<ProjectionRow>, x: ProjectionRow)
    ensures insert_spec(sorted, x).len() == sorted.len() + 1,
    decreases sorted.len(),
{
    if sorted.len() == 0 {
    } else if leq_ts_ep(x, sorted[0]) {
    } else {
        lemma_insert_len(sorted.skip(1), x);
    }
}

/// 非首插（x > sorted[0]）时，插入结果首元素仍 >= sorted[0]。
proof fn lemma_insert_first_ge(sorted: Seq<ProjectionRow>, x: ProjectionRow)
    requires
        adjacent_sorted(sorted),
        sorted.len() >= 1,
        !leq_ts_ep(x, sorted[0]),
    ensures leq_ts_ep(sorted[0], insert_spec(sorted.skip(1), x)[0]),
    decreases sorted.len(),
{
    let tail = sorted.skip(1);
    if tail.len() == 0 {
        lemma_leq_connected(x, sorted[0]);
        assert(leq_ts_ep(sorted[0], x));
    } else {
        assert(leq_ts_ep(sorted[0], tail[0]));
        if leq_ts_ep(x, tail[0]) {
            lemma_leq_connected(x, sorted[0]);
            assert(leq_ts_ep(sorted[0], x));
        } else {
            assert(leq_ts_ep(sorted[0], tail[0]));
        }
    }
}

proof fn lemma_insert_adjacent_sorted(sorted: Seq<ProjectionRow>, x: ProjectionRow)
    requires adjacent_sorted(sorted),
    ensures adjacent_sorted(insert_spec(sorted, x)),
    decreases sorted.len(),
{
    if sorted.len() == 0 {
    } else if leq_ts_ep(x, sorted[0]) {
        lemma_prepend_adjacent(x, sorted);
    } else {
        let tail = sorted.skip(1);
        assert(adjacent_sorted(tail));
        lemma_insert_adjacent_sorted(tail, x);
        lemma_insert_first_ge(sorted, x);
        lemma_prepend_adjacent(sorted[0], insert_spec(tail, x));
    }
}

proof fn lemma_insort_adjacent_sorted(rows: Seq<ProjectionRow>)
    ensures adjacent_sorted(insort_spec(rows)),
    decreases rows.len(),
{
    if rows.len() == 0 {
    } else {
        lemma_insort_adjacent_sorted(rows.skip(1));
        lemma_insert_adjacent_sorted(insort_spec(rows.skip(1)), rows[0]);
    }
}

proof fn lemma_insort_len(rows: Seq<ProjectionRow>)
    ensures insort_spec(rows).len() == rows.len(),
    decreases rows.len(),
{
    if rows.len() == 0 {
    } else {
        lemma_insort_len(rows.skip(1));
        lemma_insert_len(insort_spec(rows.skip(1)), rows[0]);
    }
}

// timeline 性质引理（供 ensures 引用）。
proof fn lemma_timeline_len(facts: Seq<ProjectionRow>, entity: &str, attr: &str)
    ensures timeline_len(facts, entity, attr),
{
    let matched = matched_spec(facts, entity, attr);
    lemma_insort_len(matched);
}

proof fn lemma_timeline_preserve(facts: Seq<ProjectionRow>, entity: &str, attr: &str)
    ensures timeline_preserve(facts, entity, attr),
{
}

proof fn lemma_timeline_sorted(facts: Seq<ProjectionRow>, entity: &str, attr: &str)
    ensures timeline_sorted(facts, entity, attr),
{
    let matched = matched_spec(facts, entity, attr);
    lemma_insort_adjacent_sorted(matched);
}

proof fn lemma_timeline_negation(facts: Seq<ProjectionRow>, entity: &str, attr: &str)
    ensures timeline_negation(facts, entity, attr),
{
}

// ─────────────── exec（verus! 内全部证明） ───────────────

/// exec：匹配 (entity,attr) 过滤（镜像 matched_spec）。
fn filter_matched_exec(v: &[ProjectionRow], entity: &str, attr: &str) -> (out: Vec<ProjectionRow>)
    ensures out@ == matched_spec(v@, entity, attr),
    decreases v.len(),
{
    if v.is_empty() {
        Vec::new()
    } else {
        let head = v[0].clone();
        let rest = filter_matched_exec(&v[1..], entity, attr);
        if head.entity.as_str() == entity && head.attr.as_str() == attr {
            append_all(vec![head], &rest)
        } else {
            rest
        }
    }
}

/// exec：把 src 追加到 dst 末尾（`out@ == dst@ + src@`）。
fn append_all(dst: Vec<ProjectionRow>, src: &[ProjectionRow]) -> (out: Vec<ProjectionRow>)
    ensures out@ == dst@ + src@,
    decreases src.len(),
{
    if src.is_empty() {
        dst
    } else {
        let mut d = dst;
        d.push(src[0].clone());
        append_all(d, &src[1..])
    }
}

/// exec：把 x 插入升序 sorted（镜像 insert_spec）。
fn insert_exec(sorted: &[ProjectionRow], x: ProjectionRow) -> (out: Vec<ProjectionRow>)
    ensures out@ == insert_spec(sorted@, x),
    decreases sorted.len(),
{
    if sorted.is_empty() {
        vec![x]
    } else if x.ts < sorted[0].ts || (x.ts == sorted[0].ts && x.ep_id <= sorted[0].ep_id) {
        append_all(vec![x], sorted)
    } else {
        let head = sorted[0].clone();
        let rest = insert_exec(&sorted[1..], x);
        append_all(vec![head], &rest)
    }
}

/// exec：插入排序（镜像 insort_spec）。
fn insort_exec(v: &[ProjectionRow]) -> (out: Vec<ProjectionRow>)
    ensures out@ == insort_spec(v@),
    decreases v.len(),
{
    if v.is_empty() {
        Vec::new()
    } else {
        let head = v[0].clone();
        let rest = insort_exec(&v[1..]);
        insert_exec(&rest, head)
    }
}

// TRUSTED: negated_later 值相等扫描（对 Value 结构相等的跨序列全称量化，与 §2.1 否定
// 裁决正交，以 property test 差分 + naive oracle 补偿）。仅此一处外部体，理由：该扫描
// 语义等价于 resolve 的否定裁决但实现独立，全称量化证明代价高。
#[verifier::external_body]
fn negated_later_exec(sorted: &[ProjectionRow], pos: ProjectionRow) -> (b: bool)
    ensures b == negated_later_spec(pos.value, pos.ts, pos.ep_id, sorted@.filter(|r: ProjectionRow| r.negation)),
{
    let mut b = false;
    for neg in sorted {
        if neg.negation
            && neg.value == pos.value
            && (neg.ts > pos.ts || (neg.ts == pos.ts && neg.ep_id > pos.ep_id))
        {
            b = true;
        }
    }
    b
}

/// exec：逐行投影（镜像 project_row_spec）。
fn project_exec(sorted: &[ProjectionRow]) -> (out: Vec<ProjectionState>)
    ensures out@ == Seq::new(sorted@.len(), |i: int| project_row_spec(sorted@, i)),
{
    let mut out: Vec<ProjectionState> = Vec::new();
    let mut i = 0usize;
    while i < sorted.len()
        invariant
            0 <= i <= sorted.len(),
            out@ == Seq::new(i as nat, |j: int| project_row_spec(sorted@, j)),
        decreases sorted.len() - i,
    {
        let row = &sorted[i];
        if row.negation {
            out.push(ProjectionState { value: None, ts: row.ts, ep_id: row.ep_id, negation: true });
        } else {
            let negated = negated_later_exec(sorted, row.clone());
            let value = if negated { None } else { Some(row.value.clone()) };
            out.push(ProjectionState { value, ts: row.ts, ep_id: row.ep_id, negation: false });
        }
        i += 1;
    }
    out
}

/// 返回 (entity, attr) 的全版本链（ts asc, ep_id asc）。完全证明：长度/保序/升序/否定行
/// 形状（ensures 引用 timeline_spec 子性质）；negated_later 值相等扫描为唯一 TRUSTED。
pub fn timeline_vec(v: &[ProjectionRow], entity: &str, attr: &str) -> (out: Vec<ProjectionState>)
    ensures
        out@ == timeline_spec(v@, entity, attr),
        timeline_len(v@, entity, attr),
        timeline_preserve(v@, entity, attr),
        timeline_sorted(v@, entity, attr),
        timeline_negation(v@, entity, attr),
{
    let matched = filter_matched_exec(v, entity, attr);
    let sorted = insort_exec(&matched);
    let out = project_exec(&sorted);
    proof {
        lemma_timeline_len(v@, entity, attr);
        lemma_timeline_preserve(v@, entity, attr);
        lemma_timeline_sorted(v@, entity, attr);
        lemma_timeline_negation(v@, entity, attr);
    }
    out
}

} // verus!
