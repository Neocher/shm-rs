//! TASK-20261224-08 slot_facts 集成测试（design §三 11 组断言）。
//!
//! 以 Python `retrieval/slot_facts.py` 为真值。normalize_value / parse_session_datetime 的
//! golden 向量由 Developer 只读跑 Python 生成（见各测试注释中的原串）。

#[allow(unused_imports)]
use vstd::prelude::*;

use shm_model::slot_facts::{SlotFact, SlotIndex, normalize_value, parse_session_datetime};

fn fact(
    session: &str,
    ep: i64,
    ts: i64,
    entity: &str,
    slot: &str,
    value: &str,
    msg: Option<&str>,
) -> SlotFact {
    SlotFact {
        session_id: session.to_string(),
        ep_id: ep,
        ts,
        entity: entity.to_string(),
        slot: slot.to_string(),
        value: value.to_string(),
        msg_ref: msg.map(|s| s.to_string()),
    }
}

// ── 1. query 全量闭包：同 (entity,slot) 全部返回不截断，异 entity/slot 滤除 ──
#[test]
fn query_returns_all_matching_no_truncation() {
    let idx = SlotIndex::from_facts(&[
        fact("s1", 1, 1, "Alice", "age", "30", None),
        fact("s1", 2, 2, "Alice", "age", "31", None),
        fact("s1", 3, 3, "Alice", "age", "32", None),
        fact("s1", 4, 4, "Alice", "height", "170", None), // 异 slot
        fact("s1", 5, 5, "Bob", "age", "40", None),       // 异 entity
    ]);
    let rows = idx.query("Alice", "age", None, None);
    assert_eq!(rows.len(), 3);
    let values: Vec<&str> = rows.iter().map(|r| r.value.as_str()).collect();
    assert_eq!(values, vec!["30", "31", "32"]);
}

// ── 2. query 排序：(ts, ep_id) 升序，同 ts 按 ep_id 升序 ──
#[test]
fn query_sorts_by_ts_then_ep_id() {
    let idx = SlotIndex::from_facts(&[
        fact("s1", 3, 5, "A", "x", "c", None),
        fact("s1", 1, 5, "A", "x", "a", None), // 同 ts=5，ep_id 小者在前
        fact("s1", 2, 1, "A", "x", "b", None),
    ]);
    let rows = idx.query("A", "x", None, None);
    let order: Vec<(i64, i64)> = rows.iter().map(|r| (r.ts, r.ep_id)).collect();
    assert_eq!(order, vec![(1, 2), (5, 1), (5, 3)]);
}

// ── 3. query 边界：session_ts 含边界 / 早于全部 / scope / None ──
#[test]
fn query_session_ts_inclusive_and_scope() {
    let idx = SlotIndex::from_facts(&[
        fact("s1", 1, 10, "A", "x", "a", None),
        fact("s1", 2, 20, "A", "x", "b", None),
        fact("s2", 3, 30, "A", "x", "c", None), // 异 session
    ]);
    // session_ts 含边界：ts == session_ts 可见
    assert_eq!(idx.query("A", "x", Some(10), None).len(), 1);
    // session_ts 早于全部 → []
    assert!(idx.query("A", "x", Some(5), None).is_empty());
    // scope 只留 session_id==scope
    assert_eq!(idx.query("A", "x", None, Some("s2")).len(), 1);
    assert_eq!(idx.query("A", "x", None, Some("s2"))[0].value, "c");
    // session_ts=None + scope=None 不过滤
    assert_eq!(idx.query("A", "x", None, None).len(), 3);
}

// ── 4. from_facts 去重：完全相同（含 msg_ref=None）只留 1；None vs Some 不同 ──
#[test]
fn from_facts_dedups_identical_rows() {
    let idx = SlotIndex::from_facts(&[
        fact("s1", 1, 1, "A", "x", "v", None),
        fact("s1", 1, 1, "A", "x", "v", None),      // 完全重复
        fact("s1", 1, 1, "A", "x", "v", Some("m")), // msg_ref 不同 → 不同行
    ]);
    assert_eq!(idx.rows_len(), 2);
}

// ── 5. members 值归一去重：strip + lower 归一后同一 key ──
#[test]
fn members_dedups_by_normalized_value() {
    let idx = SlotIndex::from_facts(&[
        fact("s1", 1, 1, "A", "x", "Alice", None),
        fact("s1", 2, 2, "A", "x", " alice ", None),
        fact("s1", 3, 3, "A", "x", "ALICE", None),
    ]);
    let m = idx.members("A", "x", None, None);
    assert_eq!(m.len(), 1);
    // 首次出现的原形保留
    assert_eq!(m[0].value, "Alice");
}

// ── 6. members 首次出现代表 + mentions（时间序去重） ──
#[test]
fn members_first_occurrence_representative_and_mentions() {
    let idx = SlotIndex::from_facts(&[
        fact("s1", 11, 2, "A", "x", "Alice", None),
        fact("s1", 12, 1, "A", "x", "Alice", None), // ts 更小 → 代表
        fact("s1", 12, 1, "A", "x", "alice", None), // 同 ep_id 去重
        fact("s1", 13, 3, "A", "x", "ALICE", None),
    ]);
    let m = idx.members("A", "x", None, None);
    assert_eq!(m.len(), 1);
    assert_eq!(m[0].ep_id, 12); // 首次出现（ts=1）
    assert_eq!(m[0].ts, 1);
    assert_eq!(m[0].value, "Alice");
    // mentions 时间序（ts 升序）去重：ep 12, 11, 13
    assert_eq!(m[0].mentions, vec![12, 11, 13]);
}

// ── 7. members 输出顺序：按首次出现（(ts,ep_id) 升序） ──
#[test]
fn members_output_order_by_first_occurrence() {
    let idx = SlotIndex::from_facts(&[
        fact("s1", 1, 30, "A", "x", "zebra", None),
        fact("s1", 2, 10, "A", "x", "apple", None),
        fact("s1", 3, 20, "A", "x", "mango", None),
    ]);
    let m = idx.members("A", "x", None, None);
    let vals: Vec<&str> = m.iter().map(|r| r.value.as_str()).collect();
    assert_eq!(vals, vec!["apple", "mango", "zebra"]);
}

// ── 8. parse_session_datetime golden ──
#[test]
fn parse_session_datetime_golden() {
    assert_eq!(
        parse_session_datetime("5:53 pm on 24 September, 2023").unwrap(),
        "2023-09-24T17:53"
    );
    assert_eq!(
        parse_session_datetime("12:00 am on 1 January, 2024").unwrap(),
        "2024-01-01T00:00"
    );
    assert_eq!(
        parse_session_datetime("12:00 pm on 31 December, 2023").unwrap(),
        "2023-12-31T12:00"
    );
    // 无逗号 / pm 前无空格 / 首尾空白
    assert_eq!(
        parse_session_datetime("  5:53pm on 24 September 2023  ").unwrap(),
        "2023-09-24T17:53"
    );
    // 大小写不敏感 + 无范围校验（13:99 照算）
    assert_eq!(
        parse_session_datetime("13:99 PM ON 24 SEPTEMBER, 2023").unwrap(),
        "2023-09-24T13:99"
    );
    // 单数字小时 + 单数字日
    assert_eq!(
        parse_session_datetime("1:05 am on 3 March 2024").unwrap(),
        "2024-03-03T01:05"
    );
    assert_eq!(
        parse_session_datetime("11:59 pm on 31 December 2023").unwrap(),
        "2023-12-31T23:59"
    );
}

// ── 9. parse_session_datetime 显式失败 ──
#[test]
fn parse_session_datetime_explicit_failure() {
    for bad in [
        "24 September 2023",       // 缺 on
        "5:53 pm on 24 Foo, 2023", // 未知月
        "",
        "garbage",
        "5:53 pm 24 September, 2023",  // 缺 on
        "12:00 xm on 1 January, 2024", // 非 am/pm
    ] {
        assert!(parse_session_datetime(bad).is_err(), "should fail: {bad:?}");
    }
}

// ── 10. normalize_value 差分对拍（Python (v or "").strip().lower() golden 向量） ──
#[test]
fn normalize_value_matches_python() {
    let cases: &[(&str, &str)] = &[
        ("", ""),
        ("   ", ""),
        ("  MiXeD  ", "mixed"),
        ("ÅNGSTRÖM", "ångström"),
        ("İ", "i\u{307}"), // U+0130 → "i" + U+0307（Python lower() 同）
        ("Σ", "σ"),
        ("Straße", "straße"),
        ("中文", "中文"),
        ("\u{3000}Alice\u{3000}", "alice"), // 全角空格
        ("a\u{a0}b", "a\u{a0}b"),           // NBSP 不 trim
        ("COLLEAGUE", "colleague"),
        (" alice ", "alice"),
    ];
    for (input, expected) in cases {
        assert_eq!(&normalize_value(input), expected, "input: {input:?}");
    }
}

// ── 11. 确定性：同输入连调两次结果相等 ──
#[test]
fn determinism() {
    let idx = SlotIndex::from_facts(&[
        fact("s1", 1, 1, "A", "x", "a", None),
        fact("s1", 2, 2, "A", "x", "b", None),
        fact("s1", 3, 3, "A", "x", "a", None),
    ]);
    let q1 = idx.query("A", "x", None, None);
    let q2 = idx.query("A", "x", None, None);
    assert_eq!(q1, q2);
    let m1 = idx.members("A", "x", None, None);
    let m2 = idx.members("A", "x", None, None);
    assert_eq!(m1, m2);
    assert_eq!(
        parse_session_datetime("5:53 pm on 24 September, 2023").unwrap(),
        parse_session_datetime("5:53 pm on 24 September, 2023").unwrap()
    );
}
