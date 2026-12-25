//! state_projection 测试（TASK-20261224-05，design §四 11 组断言 + 差分 fuzz）。
//!
//! 顶层 `use vstd::prelude::*;` 为 Verus trust gate 对 test target 的编译所需（01-05
//! 先例：crate 内 tests/*.rs 顶部加该行以通过 Verus，普通 cargo test 下未使用）。

#[allow(unused_imports)]
use vstd::prelude::*;

use shm_model::{ProjectionRow, ProjectionState, Value, resolve_vec, timeline_vec};

fn row(entity: &str, attr: &str, value: Value, ts: i64, ep_id: i64) -> ProjectionRow {
    ProjectionRow {
        entity: entity.to_string(),
        attr: attr.to_string(),
        value,
        ts,
        ep_id,
        negation: false,
    }
}

fn neg(entity: &str, attr: &str, value: Value, ts: i64, ep_id: i64) -> ProjectionRow {
    ProjectionRow {
        entity: entity.to_string(),
        attr: attr.to_string(),
        value,
        ts,
        ep_id,
        negation: true,
    }
}

fn n(v: i64) -> Value {
    Value::Num(v)
}

fn s(v: &str) -> Value {
    Value::Str(v.to_string())
}

// ── 1. latest-wins（不同 ts） ──
#[test]
fn latest_wins_different_ts() {
    let facts = vec![
        row("alice", "age", n(30), 1, 1),
        row("alice", "age", n(31), 2, 1),
    ];
    let out = resolve_vec(&facts, "alice", "age", 10).unwrap();
    assert_eq!(out.ts, 2);
    assert_eq!(out.value, Some(n(31)));
    assert!(!out.negation);
}

// ── 2. tie-break（同 ts 取 ep_id 大） ──
#[test]
fn tie_break_ep_id() {
    let facts = vec![
        row("alice", "age", n(30), 1, 5),
        row("alice", "age", n(31), 1, 9),
    ];
    let out = resolve_vec(&facts, "alice", "age", 10).unwrap();
    assert_eq!(out.ep_id, 9);
    assert_eq!(out.value, Some(n(31)));
}

// ── 3. 含边界 ts == session_ts ──
#[test]
fn boundary_ts_inclusive() {
    let facts = vec![row("alice", "age", n(30), 1, 1)];
    let out = resolve_vec(&facts, "alice", "age", 1).unwrap();
    assert_eq!(out.ts, 1);
    assert!(resolve_vec(&facts, "alice", "age", 0).is_none());
}

// ── 4. 空输入 / 无匹配 ──
#[test]
fn empty_and_unmatched() {
    assert!(resolve_vec(&[], "alice", "age", 10).is_none());
    let facts = vec![row("bob", "age", n(30), 1, 1)];
    assert!(resolve_vec(&facts, "alice", "age", 10).is_none());
}

// ── 5. 否定行裁决 ──
#[test]
fn negation_adjudication() {
    // 最新可见为否定行 → None
    let facts = vec![
        row("alice", "age", n(30), 1, 1),
        neg("alice", "age", n(30), 2, 1),
    ];
    assert!(resolve_vec(&facts, "alice", "age", 2).is_none());
    // 否定行之前：session_ts=1 时最新可见是正行 → 取正行值
    let out = resolve_vec(&facts, "alice", "age", 1).unwrap();
    assert_eq!(out.value, Some(n(30)));
}

// ── 6. timeline 全链 ──
#[test]
fn timeline_full_chain() {
    let facts = vec![
        row("alice", "age", n(30), 1, 1),
        row("alice", "age", n(30), 2, 1),
        neg("alice", "age", n(30), 3, 1),
    ];
    let out = timeline_vec(&facts, "alice", "age");
    assert_eq!(out.len(), 3);
    // 升序
    assert_eq!(out[0].ts, 1);
    assert_eq!(out[1].ts, 2);
    assert_eq!(out[2].ts, 3);
    // ts=1 正行被否 → value=None, negation=false
    assert_eq!(out[0].value, None);
    assert!(!out[0].negation);
    // ts=2 正行被否 → value=None, negation=false
    assert_eq!(out[1].value, None);
    assert!(!out[1].negation);
    // ts=3 否定行 → value=None, negation=true
    assert_eq!(out[2].value, None);
    assert!(out[2].negation);
}

// ── 7. negated_later 只否同 value ──
#[test]
fn negated_later_only_same_value() {
    let facts = vec![
        row("alice", "age", n(30), 1, 1),
        row("alice", "age", n(31), 2, 1),
        neg("alice", "age", n(30), 3, 1), // 只否 value=30
    ];
    let out = timeline_vec(&facts, "alice", "age");
    // ts=1 (value=30) 被否 → None
    assert_eq!(out[0].value, None);
    // ts=2 (value=31) 不被否 → Some(31)
    assert_eq!(out[1].value, Some(n(31)));
    // ts=3 否定行
    assert!(out[2].negation);
}

// ── 8. 确定性排序（乱序输入 → 升序输出） ──
#[test]
fn deterministic_sorting() {
    let facts = vec![
        row("alice", "age", n(2), 5, 1),
        row("alice", "age", n(1), 1, 2),
        row("alice", "age", n(3), 1, 1),
    ];
    let out = timeline_vec(&facts, "alice", "age");
    // 升序：ts=1 (ep=1) → ts=1 (ep=2) → ts=5
    assert_eq!(out[0].ts, 1);
    assert_eq!(out[0].ep_id, 1);
    assert_eq!(out[1].ts, 1);
    assert_eq!(out[1].ep_id, 2);
    assert_eq!(out[2].ts, 5);
}

// ── 9. 非法/未知输入（ts 边界不溢出） ──
#[test]
fn boundary_ts_values_no_overflow() {
    let facts = vec![
        row("alice", "age", n(1), i64::MIN, 0),
        row("alice", "age", n(2), i64::MAX, 0),
    ];
    // session_ts = i64::MIN → 含边界取 ts=MIN 的行（比较无加减，不溢出）
    let out = resolve_vec(&facts, "alice", "age", i64::MIN).unwrap();
    assert_eq!(out.ts, i64::MIN);
    assert_eq!(out.value, Some(n(1)));
    // session_ts = i64::MAX → 取 ts=i64::MAX 的行
    let out = resolve_vec(&facts, "alice", "age", i64::MAX).unwrap();
    assert_eq!(out.ts, i64::MAX);
    assert_eq!(out.value, Some(n(2)));
    // 无 panic
    let _ = timeline_vec(&facts, "alice", "age");
}

// ── 10. Python 对照用例（state_projection.py docstring 语义手推 golden） ──
#[test]
fn python_golden_cases() {
    // 用例 1：同秒 tie-break 取 ep_id 大
    let f1 = vec![row("e", "a", s("x"), 100, 1), row("e", "a", s("y"), 100, 2)];
    let r1 = resolve_vec(&f1, "e", "a", 100).unwrap();
    assert_eq!(r1.value, Some(s("y")));

    // 用例 2：被否值不外泄（否定行在最后）
    let f2 = vec![row("e", "a", s("v"), 100, 1), neg("e", "a", s("v"), 200, 1)];
    assert!(resolve_vec(&f2, "e", "a", 200).is_none());

    // 用例 3：session_ts 早于全部
    let f3 = vec![row("e", "a", s("v"), 100, 1)];
    assert!(resolve_vec(&f3, "e", "a", 50).is_none());

    // 用例 4：timeline 全链升序且被否值不外泄
    let f4 = vec![
        row("e", "a", s("v"), 300, 1),
        row("e", "a", s("v"), 100, 1),
        neg("e", "a", s("v"), 200, 1),
    ];
    let t4 = timeline_vec(&f4, "e", "a");
    assert_eq!(t4[0].ts, 100);
    assert_eq!(t4[0].value, None); // 被否定行(200)否掉
    assert_eq!(t4[1].ts, 200);
    assert!(t4[1].negation);
    assert_eq!(t4[2].ts, 300);
    // ts=300 在否定行(200)之后，无后续否定行否它 → 值保留（被否值不外泄仅针对
    // 「其后有同 value 否定行」的正行）。
    assert_eq!(t4[2].value, Some(s("v")));

    // 用例 5：跨 entity/attr 隔离
    let f5 = vec![row("e1", "a", s("only1"), 100, 1)];
    assert!(resolve_vec(&f5, "e2", "a", 100).is_none());
}

// ── 11. 确定性差分 fuzz（补偿 negated_later 值相等扫描） ──

struct XorShift(u64);

impl XorShift {
    fn new(seed: u64) -> Self {
        XorShift(seed.max(1))
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

/// naive oracle：直译 Python `resolve` 语义（latest-wins，同 ts 取 ep_id 大，
/// 否定行 → None；ties 取后到者，与 `best_visible` 递归一致）。
fn oracle_resolve(
    facts: &[ProjectionRow],
    entity: &str,
    attr: &str,
    session_ts: i64,
) -> Option<ProjectionState> {
    let visible: Vec<&ProjectionRow> = facts
        .iter()
        .filter(|f| f.entity == entity && f.attr == attr && f.ts <= session_ts)
        .collect();
    if visible.is_empty() {
        return None;
    }
    let mut best = visible[0];
    for f in &visible[1..] {
        if f.ts > best.ts || (f.ts == best.ts && f.ep_id >= best.ep_id) {
            best = f;
        }
    }
    if best.negation {
        return None;
    }
    Some(ProjectionState {
        value: Some(best.value.clone()),
        ts: best.ts,
        ep_id: best.ep_id,
        negation: false,
    })
}

/// naive oracle：直译 Python `timeline` 语义（稳定升序 + negated_later 只否同 value）。
fn oracle_timeline(facts: &[ProjectionRow], entity: &str, attr: &str) -> Vec<ProjectionState> {
    let mut rows: Vec<ProjectionRow> = facts
        .iter()
        .filter(|f| f.entity == entity && f.attr == attr)
        .cloned()
        .collect();
    rows.sort_by_key(|f| (f.ts, f.ep_id));
    let neg_rows: Vec<ProjectionRow> = rows.iter().filter(|f| f.negation).cloned().collect();
    let mut states: Vec<ProjectionState> = Vec::new();
    for f in &rows {
        if f.negation {
            states.push(ProjectionState {
                value: None,
                ts: f.ts,
                ep_id: f.ep_id,
                negation: true,
            });
            continue;
        }
        let value = f.value.clone();
        let negated_later = neg_rows
            .iter()
            .any(|ng| ng.value == value && (ng.ts > f.ts || (ng.ts == f.ts && ng.ep_id > f.ep_id)));
        states.push(ProjectionState {
            value: if negated_later { None } else { Some(value) },
            ts: f.ts,
            ep_id: f.ep_id,
            negation: false,
        });
    }
    states
}

#[test]
fn differential_fuzz_resolve_and_timeline() {
    let mut rng = XorShift::new(0x5eed_1234_abcd_9876);
    let entities = ["alice", "bob", "carol"];
    let attrs = ["age", "city", "role"];
    // 值取自小集合，保证 negated_later 同 value 碰撞可触发。
    let vals = [0i64, 1, 2, 3];

    for _round in 0..200 {
        let nrows = 1 + rng.below(10) as usize;
        let mut facts: Vec<ProjectionRow> = Vec::new();
        for _ in 0..nrows {
            let e = entities[rng.below(3) as usize];
            let a = attrs[rng.below(3) as usize];
            let v = vals[rng.below(4) as usize];
            let ts = rng.below(6) as i64; // 小范围，制造排序并列
            let ep = rng.below(4) as i64;
            let neg = rng.below(4) == 0; // 1/4 概率否定行
            facts.push(ProjectionRow {
                entity: e.to_string(),
                attr: a.to_string(),
                value: Value::Num(v),
                ts,
                ep_id: ep,
                negation: neg,
            });
        }
        for e in entities {
            for a in attrs {
                // resolve 差分：多个 session_ts 时点
                for st in [0i64, 1, 2, 3, 5, 10] {
                    let got = resolve_vec(&facts, e, a, st);
                    let want = oracle_resolve(&facts, e, a, st);
                    assert_eq!(got, want, "resolve 差分失败 e={e} a={a} st={st}");
                }
                // timeline 差分
                let got = timeline_vec(&facts, e, a);
                let want = oracle_timeline(&facts, e, a);
                assert_eq!(got, want, "timeline 差分失败 e={e} a={a}");
            }
        }
    }
}

#[test]
fn differential_fuzz_value_variants() {
    // 覆盖 Value 的其它变体（Str/Bool/Null）的 negated_later 结构相等扫描。
    let mut rng = XorShift::new(0xdead_beef_cafe_f00d);
    let str_vals = ["alpha", "beta", "gamma"];

    for _round in 0..100 {
        let nrows = 1 + rng.below(8) as usize;
        let mut facts: Vec<ProjectionRow> = Vec::new();
        for _ in 0..nrows {
            let v = match rng.below(4) {
                0 => Value::Str(str_vals[rng.below(3) as usize].to_string()),
                1 => Value::Bool(rng.below(2) == 0),
                2 => Value::Null,
                _ => Value::Num(rng.below(4) as i64),
            };
            facts.push(ProjectionRow {
                entity: "e".to_string(),
                attr: "a".to_string(),
                value: v,
                ts: rng.below(5) as i64,
                ep_id: rng.below(3) as i64,
                negation: rng.below(3) == 0,
            });
        }
        let got = timeline_vec(&facts, "e", "a");
        let want = oracle_timeline(&facts, "e", "a");
        assert_eq!(got, want, "timeline 差分失败（Value 变体）");
        for st in [0i64, 1, 2, 4] {
            assert_eq!(
                resolve_vec(&facts, "e", "a", st),
                oracle_resolve(&facts, "e", "a", st)
            );
        }
    }
}
