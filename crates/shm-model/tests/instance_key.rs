//! instance_key 实例键测试（TASK-20261224-06 §三 断言清单 + §四 TDD）。
//!
//! golden 向量由 Python `core/instance_key.py` 只读对拍生成（§三第 10 条），
//! naive oracle 用 sha1 crate 直译 Python 语义（straight-line `format!`），与
//! 实现（`concat`/`digit_str`/`year_str`/`week_str` 路径）差分对拍。

use shm_model::{IsoWeek, instance_key, iso_week_of, normalize_alias};

#[allow(unused_imports)]
use vstd::prelude::*;

fn week(y: i64, w: u8) -> Option<IsoWeek> {
    Some(IsoWeek::Week {
        iso_year: y,
        iso_week_no: w,
    })
}

fn raw(s: &str) -> Option<IsoWeek> {
    Some(IsoWeek::Raw(s.to_string()))
}

fn opt(s: Option<&str>) -> Option<&str> {
    s
}

type GoldenCase = (
    &'static str,
    &'static str,
    Option<IsoWeek>,
    Option<&'static str>,
    Option<&'static str>,
    &'static str,
);

fn key_str(e: &str, t: &str, wk: Option<IsoWeek>, o: Option<&str>, d: Option<&str>) -> String {
    instance_key(e, t, wk, o, d).0
}

// ───────────────────────── naive oracle（直译 Python 语义） ─────────────────────────

fn naive_week_str(wk: &Option<IsoWeek>) -> String {
    match wk {
        None => String::new(),
        Some(IsoWeek::Week {
            iso_year,
            iso_week_no,
        }) => {
            format!("{:04}-W{:02}", iso_year, iso_week_no)
        }
        Some(IsoWeek::Raw(s)) => s.clone(),
    }
}

fn naive_instance_key(
    entity: &str,
    entity_type: &str,
    week: &Option<IsoWeek>,
    obj: Option<&str>,
    obj_desc: Option<&str>,
) -> String {
    use sha1::{Digest, Sha1};
    let canon = if entity == "colleague" { "Rob" } else { entity };
    let payload = format!(
        "{}|{}|{}|{}|{}",
        canon,
        entity_type,
        naive_week_str(week),
        obj.unwrap_or(""),
        obj_desc.unwrap_or("")
    );
    let digest = Sha1::digest(payload.as_bytes());
    let mut hex = String::new();
    for b in digest.iter() {
        hex.push_str(&format!("{:02x}", b));
    }
    hex[..12].to_string()
}

// ───────────────────────── 1. golden 向量（design 预计算 + Python 对拍） ─────────────────────────

#[test]
fn golden_vectors_design() {
    // design §三第 1 条：4 个 sha1sum 预计算向量（用 Week 变体，也覆盖格式化路径）。
    assert_eq!(
        key_str(
            "Alice",
            "Person",
            week(2023, 52),
            opt(Some("guitar")),
            opt(Some("red"))
        ),
        "793c4da0b6e8"
    );
    assert_eq!(
        key_str(
            "colleague",
            "Person",
            week(2023, 52),
            opt(Some("guitar")),
            None
        ),
        "43e739355470"
    );
    assert_eq!(key_str("Bob", "Person", None, None, None), "8cfbe98efcb2");
    assert_eq!(
        key_str(
            "Rob",
            "Person",
            week(2024, 1),
            opt(Some("guitar")),
            opt(Some("red"))
        ),
        "68611bfab08e"
    );
}

#[test]
fn golden_vectors_python_cross_check() {
    // §三第 10 条：Python 只读对拍的 12 组向量（week 用 Raw 透传，与 Python str 一致）。
    let cases: &[GoldenCase] = &[
        (
            "Alice",
            "Person",
            raw("2023-W52"),
            Some("guitar"),
            Some("red"),
            "793c4da0b6e8",
        ),
        (
            "colleague",
            "Person",
            raw("2023-W52"),
            Some("guitar"),
            None,
            "43e739355470",
        ),
        ("Bob", "Person", None, None, None, "8cfbe98efcb2"),
        (
            "Rob",
            "Person",
            raw("2024-W01"),
            Some("guitar"),
            Some("red"),
            "68611bfab08e",
        ),
        (
            "Alice",
            "Person",
            raw("2023-W52"),
            Some("guitar"),
            None,
            "4b052d25d5d1",
        ),
        (
            "Alice",
            "Person",
            None,
            Some("guitar"),
            Some("red"),
            "0cc09330fab0",
        ),
        (
            " alice",
            "Person",
            raw("2023-W52"),
            Some("guitar"),
            Some("red"),
            "2199e0610343",
        ),
        (
            "Alice",
            "person",
            raw("2023-W52"),
            Some("guitar"),
            Some("red"),
            "bf71535c6510",
        ),
        (
            "alice",
            "Person",
            raw("2023-W52"),
            Some("guitar"),
            Some("red"),
            "9f21554b86f9",
        ),
        (
            "同事",
            "Person",
            raw("2024-W01"),
            Some("吉他"),
            Some("红色"),
            "672010bf41d0",
        ),
        (
            "A|B",
            "Person",
            raw("2024-W01"),
            Some("guitar"),
            Some("red"),
            "905f41e2e1fc",
        ),
        (
            "Alice",
            "Person",
            raw(""),
            Some(""),
            Some(""),
            "ae89632489a3",
        ),
    ];
    for (e, t, wk, o, d, want) in cases {
        let got = key_str(e, t, wk.clone(), *o, *d);
        assert_eq!(got, *want, "entity={e} type={t}");
        assert_eq!(got.len(), 12, "12-char invariant for {e}");
    }
}

// ───────────────────────── 2. 别名归一 ─────────────────────────

#[test]
fn alias_normalization() {
    assert_eq!(normalize_alias("colleague"), "Rob");
    assert_eq!(normalize_alias("Rob"), "Rob");
    assert_eq!(normalize_alias("Alice"), "Alice");
    assert_eq!(normalize_alias("alice"), "alice"); // 大小写敏感，无 lower
    // instance_key 级别等价
    assert_eq!(
        key_str(
            "colleague",
            "Person",
            week(2023, 52),
            opt(Some("guitar")),
            None
        ),
        key_str("Rob", "Person", week(2023, 52), opt(Some("guitar")), None)
    );
}

// ───────────────────────── 3. None ≡ 空串 ─────────────────────────

#[test]
fn none_equals_empty() {
    // week None ≡ Raw("")
    assert_eq!(
        key_str(
            "Alice",
            "Person",
            None,
            opt(Some("guitar")),
            opt(Some("red"))
        ),
        key_str(
            "Alice",
            "Person",
            raw(""),
            opt(Some("guitar")),
            opt(Some("red"))
        )
    );
    // obj/obj_desc None ≡ ""
    assert_eq!(
        key_str("Alice", "Person", week(2023, 52), None, None),
        key_str(
            "Alice",
            "Person",
            week(2023, 52),
            opt(Some("")),
            opt(Some(""))
        )
    );
}

// ───────────────────────── 4. 大小写/空白敏感（无隐式归一） ─────────────────────────

#[test]
fn case_and_whitespace_sensitive() {
    let base = key_str(
        "Alice",
        "Person",
        week(2023, 52),
        opt(Some("guitar")),
        opt(Some("red")),
    );
    assert_ne!(
        base,
        key_str(
            "alice",
            "Person",
            week(2023, 52),
            opt(Some("guitar")),
            opt(Some("red"))
        )
    );
    assert_ne!(
        base,
        key_str(
            " Alice",
            "Person",
            week(2023, 52),
            opt(Some("guitar")),
            opt(Some("red"))
        )
    );
    assert_ne!(
        base,
        key_str(
            "Alice",
            "person",
            week(2023, 52),
            opt(Some("guitar")),
            opt(Some("red"))
        )
    );
}

// ───────────────────────── 5. 分隔符与顺序（手工构造 payload） ─────────────────────────

#[test]
fn separator_and_order() {
    // payload = "A|B|C|D|E" 的 sha1[:12]，与 naive oracle 一致（锁定 | 分隔、五段顺序）。
    use sha1::{Digest, Sha1};
    let payload = "A|B|C|D|E";
    let digest = Sha1::digest(payload.as_bytes());
    let hex: String = digest.iter().map(|b| format!("{:02x}", b)).collect();
    let want = hex[..12].to_string();
    let got = key_str("A", "B", raw("C"), opt(Some("D")), opt(Some("E")));
    assert_eq!(got, want);
}

// ───────────────────────── 6. iso_week 边界（跨年，对拍 Python isocalendar） ─────────────────────────

#[test]
fn iso_week_boundaries() {
    let cases: &[(i64, u8, u8, i64, u8)] = &[
        (2023, 12, 31, 2023, 52),
        (2024, 1, 1, 2024, 1),
        (2021, 1, 1, 2020, 53),
        (2020, 1, 1, 2020, 1),
        (2019, 12, 31, 2020, 1),
        (2020, 12, 31, 2020, 53),
        (2021, 1, 3, 2020, 53),
        (2021, 1, 4, 2021, 1),
        (2024, 12, 29, 2024, 52),
        (2024, 12, 30, 2025, 1),
        (2024, 12, 31, 2025, 1),
        (2025, 1, 1, 2025, 1),
        (2026, 1, 1, 2026, 1),
        (2000, 1, 1, 1999, 52),
        (2004, 1, 1, 2004, 1),
        (2016, 1, 1, 2015, 53),
        (2020, 12, 29, 2020, 53),
        (2020, 12, 30, 2020, 53),
    ];
    for (y, m, d, ey, ew) in cases {
        assert_eq!(
            iso_week_of(*y, *m, *d),
            (*ey, *ew),
            "iso_week_of({y},{m},{d})"
        );
    }
    // 跨年邻接周 → 异 key（Python docstring 明示 2023-W52 vs 2024-W01）
    assert_ne!(
        key_str(
            "Alice",
            "Person",
            week(2023, 52),
            opt(Some("guitar")),
            opt(Some("red"))
        ),
        key_str(
            "Alice",
            "Person",
            week(2024, 1),
            opt(Some("guitar")),
            opt(Some("red"))
        )
    );
}

// ───────────────────────── 7. 不同输入不同 key（测试覆盖，非证明） ─────────────────────────

#[test]
fn different_inputs_different_keys() {
    // sha1 抗碰撞不可证，此为测试覆盖（design §2.2）。
    let base = key_str(
        "Alice",
        "Person",
        week(2023, 52),
        opt(Some("guitar")),
        opt(Some("red")),
    );
    assert_ne!(
        base,
        key_str(
            "Bob",
            "Person",
            week(2023, 52),
            opt(Some("guitar")),
            opt(Some("red"))
        )
    ); // 改 entity
    assert_ne!(
        base,
        key_str(
            "Alice",
            "Org",
            week(2023, 52),
            opt(Some("guitar")),
            opt(Some("red"))
        )
    ); // 改 type
    assert_ne!(
        base,
        key_str(
            "Alice",
            "Person",
            week(2024, 1),
            opt(Some("guitar")),
            opt(Some("red"))
        )
    ); // 改 week
    assert_ne!(
        base,
        key_str(
            "Alice",
            "Person",
            week(2023, 52),
            opt(Some("piano")),
            opt(Some("red"))
        )
    ); // 改 obj
    assert_ne!(
        base,
        key_str(
            "Alice",
            "Person",
            week(2023, 52),
            opt(Some("guitar")),
            opt(Some("blue"))
        )
    ); // 改 obj_desc
}

// ───────────────────────── 8. 确定性/幂等 + 12 字符恒成立 ─────────────────────────

#[test]
fn determinism_and_len() {
    let a = instance_key(
        "Alice",
        "Person",
        week(2023, 52),
        Some("guitar"),
        Some("red"),
    );
    let b = instance_key(
        "Alice",
        "Person",
        week(2023, 52),
        Some("guitar"),
        Some("red"),
    );
    assert_eq!(a, b);
    assert_eq!(a.0.len(), 12);
}

// ───────────────────────── 9. 差分 fuzz（xorshift 固定 seed） ─────────────────────────

struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[test]
fn differential_fuzz_vs_naive() {
    // 覆盖 normalize_alias / _to_iso_week / _part / 截断 的边角（空串、含 |、UTF-8、空格）。
    let mut rng = XorShift(0x9E3779B97F4A7C15);
    let charset: &[char] = &[
        'a', 'b', 'c', 'A', 'B', 'C', '0', '1', '9', ' ', '|', '同', '事', '吉', '他', '红',
    ];
    for _ in 0..2000 {
        let mk_str = |rng: &mut XorShift| -> String {
            let n = rng.below(6);
            let mut s = String::new();
            for _ in 0..n {
                s.push(charset[rng.below(charset.len() as u64) as usize]);
            }
            s
        };
        let entity = mk_str(&mut rng);
        let entity_type = mk_str(&mut rng);
        let obj = if rng.below(2) == 0 {
            None
        } else {
            Some(mk_str(&mut rng))
        };
        let obj_desc = if rng.below(2) == 0 {
            None
        } else {
            Some(mk_str(&mut rng))
        };
        let week = match rng.below(4) {
            0 => None,
            1 => Some(IsoWeek::Raw(String::new())),
            2 => Some(IsoWeek::Raw(format!(
                "{:04}-W{:02}",
                1970 + rng.below(60),
                1 + rng.below(53)
            ))),
            _ => Some(IsoWeek::Week {
                iso_year: 1970 + rng.below(60) as i64,
                iso_week_no: (1 + rng.below(53)) as u8,
            }),
        };
        // 特例：偶尔用 "colleague" 触发别名归一。
        let entity = if rng.below(20) == 0 {
            "colleague".to_string()
        } else {
            entity
        };

        let got = key_str(
            &entity,
            &entity_type,
            week.clone(),
            obj.as_deref(),
            obj_desc.as_deref(),
        );
        let want = naive_instance_key(
            &entity,
            &entity_type,
            &week,
            obj.as_deref(),
            obj_desc.as_deref(),
        );
        assert_eq!(
            got, want,
            "fuzz mismatch: entity={entity:?} type={entity_type:?} week={week:?} obj={obj:?} desc={obj_desc:?}"
        );
    }
}

// ───────────────────────── Week 变体 vs Raw 变体（格式化等价） ─────────────────────────

#[test]
fn week_variant_equals_raw() {
    // Week{2023,52} 格式化 "2023-W52" 与 Raw("2023-W52") 得同一 payload/key。
    assert_eq!(
        key_str(
            "Alice",
            "Person",
            week(2023, 52),
            opt(Some("guitar")),
            opt(Some("red"))
        ),
        key_str(
            "Alice",
            "Person",
            raw("2023-W52"),
            opt(Some("guitar")),
            opt(Some("red"))
        )
    );
    assert_eq!(
        key_str("Bob", "Person", week(2024, 1), None, None),
        key_str("Bob", "Person", raw("2024-W01"), None, None)
    );
}
