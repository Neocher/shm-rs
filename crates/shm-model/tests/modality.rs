//! TASK-20261224-07 modality 五值闭域集成测试。
//!
//! 以 Python `core/modality_rules.py::MODALITIES` 为真值（五值定序元组，全小写、下划线）。
//! `#[allow(unused_imports)] use vstd::prelude::*;` 按 01-06 先例通过 Verus trust gate。

#[allow(unused_imports)]
use vstd::prelude::*;

use shm_model::{Modality, ModelError};

/// Python `modality_rules.py:26` 的 `MODALITIES` 五值（字面量抄录，只读核对）。
const MODALITIES: [&str; 5] = ["actual", "planned", "wish", "inferred", "in_talks"];

const ALL: [Modality; 5] = [
    Modality::Actual,
    Modality::Planned,
    Modality::Wish,
    Modality::Inferred,
    Modality::InTalks,
];

#[test]
fn five_valid_values_roundtrip() {
    let pairs: [(&str, Modality); 5] = [
        ("actual", Modality::Actual),
        ("planned", Modality::Planned),
        ("wish", Modality::Wish),
        ("inferred", Modality::Inferred),
        ("in_talks", Modality::InTalks),
    ];
    for (s, m) in pairs {
        assert_eq!(Modality::parse(s), Ok(m), "parse({s:?})");
        assert_eq!(m.as_str(), s, "as_str for {s:?}");
        assert_eq!(m.to_string(), s, "Display for {s:?}");
    }
}

#[test]
fn one_to_one_mapping_order_matches_python() {
    // as_str() 五值互异且与 Python MODALITIES 定序一致。
    let got: Vec<&str> = ALL.iter().map(|m| m.as_str()).collect();
    assert_eq!(got, MODALITIES.to_vec());
}

#[test]
fn invalid_values_rejected() {
    let bad: [&str; 13] = [
        "",
        "Actual",
        "ACTUAL",
        "Planned",
        "In_Talks",
        "unknown",
        " actual",
        "in_talks ",
        "\nactual",
        "in-talks",
        "in talks",
        "愿望",
        "实际",
    ];
    for s in bad {
        assert!(
            matches!(Modality::parse(s), Err(ModelError::InvalidModality(_))),
            "expected Err(InvalidModality) for {s:?}"
        );
        // FromStr / TryFrom<&str> 同语义（serde 反序列化走手动 Deserialize，不需 TryFrom<String>）。
        assert!(s.parse::<Modality>().is_err(), "FromStr for {s:?}");
        assert!(Modality::try_from(s).is_err(), "TryFrom<&str> for {s:?}");
    }
}

#[test]
fn serde_rejects_invalid_roundtrips_valid() {
    // 非法值反序列化拒绝。
    assert!(serde_json::from_str::<Modality>("\"bogus\"").is_err());
    assert!(serde_json::from_str::<Modality>("\"actual\"").is_ok());
    assert!(serde_json::from_str::<Modality>("\"\"").is_err());
    // 5 值 serialize → deserialize 全保真。
    for m in ALL {
        let v = serde_json::to_value(m).expect("serialize");
        let back: Modality = serde_json::from_value(v).expect("deserialize");
        assert_eq!(back, m);
    }
    // 序列化输出为规范串（不带引号的裸串）。
    assert_eq!(
        serde_json::to_string(&Modality::InTalks).unwrap(),
        "\"in_talks\""
    );
}

#[test]
fn error_carries_original_string() {
    let e = Modality::parse(" bogus ").unwrap_err();
    assert_eq!(e, ModelError::InvalidModality(" bogus ".to_string()));
    let rendered = e.to_string();
    assert!(
        rendered.contains(" bogus "),
        "Display must carry original: {rendered}"
    );
}

#[test]
fn deterministic() {
    for s in [
        "actual", "planned", "wish", "inferred", "in_talks", "bogus", "",
    ] {
        let a = Modality::parse(s);
        let b = Modality::parse(s);
        assert_eq!(a, b, "parse must be deterministic for {s:?}");
    }
}

#[test]
fn python_modalities_exact_match() {
    // §四.7：Rust as_str() 与 Python MODALITIES 五值精确一致（字面量常量为真值）。
    let all: Vec<&str> = ALL.iter().map(|m| m.as_str()).collect();
    assert_eq!(all, MODALITIES.to_vec());
}
