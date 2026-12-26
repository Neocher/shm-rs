//! TASK-20261225-01 classify 测试：golden 向量逐条 + 顺序敏感 + 闭域 + 确定性 +
//! 小写不变量 + 属性 fuzz + 边界专项（design §3，孔明 4 条硬要求）。

use shm_model::classify;
use shm_model::modality::Modality;

/// golden 向量（Python `core/modality_rules.py::classify` 现算，逐字节真值）。
/// 全部写出「输入 → 期望」常量，≥46 条。
const GOLDEN: &[(&str, Modality)] = &[
    ("", Modality::Actual),
    ("   ", Modality::Actual),
    ("had planned to", Modality::Actual),
    ("we had planned to launch it", Modality::Actual),
    ("Had Planned", Modality::Actual),
    ("hadX planned", Modality::Actual),
    ("had plan to", Modality::Planned),
    ("going to", Modality::Planned),
    ("goIng to", Modality::Planned),
    ("plans to", Modality::Planned),
    ("planning to", Modality::Planned),
    ("going toX", Modality::Actual),
    ("plan_t", Modality::Actual),
    ("not planned", Modality::Actual),
    ("if you want to go to the store", Modality::Actual),
    ("if you want X, I plan to Y", Modality::Actual),
    ("if they want", Modality::Actual),
    ("if anyone wants", Modality::Actual),
    ("in talks", Modality::InTalks),
    ("in talks.", Modality::InTalks),
    ("we are in talks and i wish it", Modality::InTalks),
    ("I am in talks tomorrow", Modality::InTalks),
    ("i wish", Modality::Wish),
    ("hope to", Modality::Wish),
    ("i would like", Modality::Wish),
    ("wished", Modality::Wish),
    ("hopefully", Modality::Wish),
    ("aspiring to", Modality::Actual),
    ("i think", Modality::Inferred),
    ("i believe", Modality::Inferred),
    ("i guess", Modality::Inferred),
    ("i suppose", Modality::Inferred),
    ("maybe", Modality::Inferred),
    ("probably", Modality::Inferred),
    ("likely", Modality::Inferred),
    ("seem", Modality::Inferred),
    ("seems", Modality::Inferred),
    ("appears", Modality::Inferred),
    ("could be", Modality::Inferred),
    ("maybe_", Modality::Actual),
    ("maybe,", Modality::Inferred),
    ("he is going to finish", Modality::Planned),
    ("the company plans to expand", Modality::Planned),
    ("I WILL", Modality::Actual),
    ("we should", Modality::Actual),
    ("let us", Modality::Actual),
];

// ───────────────────────── 1. golden 逐条 ─────────────────────────

#[test]
fn golden_vectors() {
    for (input, expected) in GOLDEN {
        assert_eq!(
            classify(input),
            *expected,
            "classify({:?}) == {:?}",
            input,
            expected
        );
    }
}

// ───────────────────────── 2. 五值闭域命中 ─────────────────────────

#[test]
fn golden_covers_all_five_variants() {
    let mut seen = [false; 5];
    for (_, m) in GOLDEN {
        let idx = match m {
            Modality::Actual => 0,
            Modality::Planned => 1,
            Modality::Wish => 2,
            Modality::Inferred => 3,
            Modality::InTalks => 4,
        };
        seen[idx] = true;
    }
    assert!(
        seen.iter().all(|&b| b),
        "golden 必须命中全部五值，实际 {seen:?}"
    );
}

// ───────────────────────── 3. 顺序敏感专项 ─────────────────────────

#[test]
fn priority_order() {
    // ① 先于 ④：had planned → actual（而非 planned）
    assert_eq!(classify("had planned to"), Modality::Actual);
    // ② 先于 ⑤：in talks 压过 wish
    assert_eq!(classify("in talks and i wish"), Modality::InTalks);
    // ③ 剥离后 wish 消失：全剥 → actual
    assert_eq!(classify("if you want X, I plan to Y"), Modality::Actual);
    // ① 不中（无 planned）→ ④ planned
    assert_eq!(classify("had plan to"), Modality::Planned);
    // ③ 剥离后仍余 "plan to" → planned（段外 plan to）
    assert_eq!(
        classify("he is going to finish if you want more"),
        Modality::Planned
    );
}

// ───────────────────────── 4. 确定性 ─────────────────────────

#[test]
fn deterministic() {
    for (input, _) in GOLDEN {
        assert_eq!(classify(input), classify(input));
    }
}

// ───────────────────────── 5. 小写不变量 ─────────────────────────

#[test]
fn lowercase_invariant() {
    for (input, _) in GOLDEN {
        assert_eq!(classify(input), classify(&input.to_uppercase()));
    }
}

// ───────────────────────── 6. 属性 fuzz（xorshift，不 panic + 确定） ─────────────────────────

struct Xorshift(u32);
impl Xorshift {
    fn next(&mut self) -> u32 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        self.0 = x;
        x
    }
}

#[test]
fn fuzz_ascii_no_panic_deterministic() {
    let mut rng = Xorshift(0x9e37_79b9);
    for _ in 0..2000 {
        let len = (rng.next() % 40) as usize;
        let mut s = String::with_capacity(len);
        for _ in 0..len {
            let v = 32 + (rng.next() % 95); // 可打印 ASCII 32..126
            s.push(char::from_u32(v).unwrap());
        }
        let a = classify(&s);
        let b = classify(&s);
        assert_eq!(a, b, "fuzz 输入 {:?} 两遍不一致", s);
        // 返回值必为合法 Modality（类型已保证；再显式断言非 panic 即通过）
        let _ = a;
    }
}

// ───────────────────────── 7. 边界专项 + 总性/健壮性 ─────────────────────────

#[test]
fn word_boundary_edges() {
    assert_eq!(classify("hadX planned"), Modality::Actual);
    assert_eq!(classify("going toX"), Modality::Actual);
    assert_eq!(classify("plan_t"), Modality::Actual);
    assert_eq!(classify("maybe_"), Modality::Actual);
    assert_eq!(classify("maybe,"), Modality::Inferred);
}

#[test]
fn totality_and_robustness() {
    // 空 / 空白
    assert_eq!(classify(""), Modality::Actual);
    assert_eq!(classify("   \t\n  "), Modality::Actual);
    // 含 \0
    assert_eq!(classify("a\0b"), Modality::Actual);
    // 超长串（10k）不 panic
    let big = "x".repeat(10_000);
    assert_eq!(classify(&big), Modality::Actual);
    // 非 ASCII smoke：不 panic，含 ASCII 关键词仍命中
    assert_eq!(classify("你好"), Modality::Actual);
    assert_eq!(classify("wish你好"), Modality::Wish);
    assert_eq!(classify("MAYBE"), Modality::Inferred); // 大写命中
}
