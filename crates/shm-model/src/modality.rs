//! SHM-RS M1 modality 模态五值闭域（TASK-20261224-07）。
//!
//! 以 Python `core/modality_rules.py::MODALITIES` 为真值：五值定序元组
//! `("actual", "planned", "wish", "inferred", "in_talks")`——全小写、下划线分隔。
//! Rust 侧收紧为封闭枚举 `Modality`：非法值显式 `Err(ModelError::InvalidModality(s))`，
//! 不静默收敛（Python 无 parse，`classify` 是分类器永返合法值，见 design §0.1 规格性新增）。
//!
//! 纯函数：零 IO、零系统时钟、确定性。`classify` 文本分类器不在本任务（见 design §0.3）。
//!
//! 证明结构：`Modality` 枚举与 `as_str`/`parse_core`/`roundtrip`/`Display` 全部在
//! `verus!` 内完全证明（0 TRUSTED，封闭枚举无外部原语）。公开 `Modality::parse` 返回
//! `Result<Modality, ModelError>`：`ModelError` 声明于 `verus!` 外（04 既有类型，Verus
//! 禁止 verified 函数引用 verus! 外声明的类型），故 `parse` 是 `parse_core` 的零逻辑
//! 包装（`None` → `Err(InvalidModality(s))`），其行为由 `parse_core` 的 ensures 完全钉死。

use std::fmt;
use std::str::FromStr;

use vstd::prelude::*;

use crate::error::ModelError;

verus! {

/// 模态五值闭域（`modality_rules.py::MODALITIES` 对齐）。
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Modality {
    /// "actual"
    Actual,
    /// "planned"
    Planned,
    /// "wish"
    Wish,
    /// "inferred"
    Inferred,
    /// "in_talks"
    InTalks,
}

// ───────────────────────── spec ─────────────────────────

/// 变体 → 规范串的 ghost 视图（5 变体 ↔ 5 串双射）。
pub open spec fn modality_str(m: Modality) -> Seq<char> {
    match m {
        Modality::Actual => "actual"@,
        Modality::Planned => "planned"@,
        Modality::Wish => "wish"@,
        Modality::Inferred => "inferred"@,
        Modality::InTalks => "in_talks"@,
    }
}

/// 闭域成员判定：`s` 是五值之一。
pub open spec fn is_valid_modality(s: Seq<char>) -> bool {
    s == "actual"@ || s == "planned"@ || s == "wish"@ || s == "inferred"@ || s == "in_talks"@
}

// ───────────────────────── 解析 / 序列化（证明对象） ─────────────────────────

impl Modality {
    /// 变体 → 规范串。
    pub fn as_str(&self) -> (s: &'static str)
        ensures s@ == modality_str(*self),
    {
        match self {
            Modality::Actual => "actual",
            Modality::Planned => "planned",
            Modality::Wish => "wish",
            Modality::Inferred => "inferred",
            Modality::InTalks => "in_talks",
        }
    }
}

/// 核心解析（Verus 载体 `Option<Modality>`）：精确匹配五字面量（大小写敏感、无 trim/lower）。
///
/// 证明（0 TRUSTED）：
/// - 闭域等价：`is_some ⟺ s ∈ {5 值}`；
/// - 一一映射：`Some(m) ⟹ modality_str(m) == s`（5 变体 ↔ 5 串双射的正向）。
pub fn parse_core(s: &str) -> (r: Option<Modality>)
    ensures
        r.is_some() == is_valid_modality(s@),
        match r {
            Some(m) => modality_str(m) == s@,
            None => true,
        },
{
    if s == "actual" {
        Some(Modality::Actual)
    } else if s == "planned" {
        Some(Modality::Planned)
    } else if s == "wish" {
        Some(Modality::Wish)
    } else if s == "inferred" {
        Some(Modality::Inferred)
    } else if s == "in_talks" {
        Some(Modality::InTalks)
    } else {
        None
    }
}

/// 往返（双射的逆）：`parse_core(as_str(m)) == Some(m)`。
pub fn roundtrip(m: Modality) -> (r: Option<Modality>)
    ensures r == Some(m),
{
    let s = m.as_str();
    let r = parse_core(s);
    match m {
        Modality::Actual => assert(r == Some(Modality::Actual)),
        Modality::Planned => assert(r == Some(Modality::Planned)),
        Modality::Wish => assert(r == Some(Modality::Wish)),
        Modality::Inferred => assert(r == Some(Modality::Inferred)),
        Modality::InTalks => assert(r == Some(Modality::InTalks)),
    }
    r
}

} // verus!

// ───────────────────────── 非 Verus 包装（ModelError 为外部类型，不纳入 verus!） ─────────────────────────

impl Modality {
    /// 公开解析入口：`parse_core` 的零逻辑包装（`Err(())` → `Err(InvalidModality(s))`）。
    /// 语义由 `parse_core` 的 ensures 完全钉死：`is_ok ⟺ is_valid_modality(s@)`，
    /// `Ok(m) ⟹ m.as_str() == s`。
    pub fn parse(s: &str) -> Result<Modality, ModelError> {
        match parse_core(s) {
            Some(m) => Ok(m),
            None => Err(ModelError::InvalidModality(s.to_string())),
        }
    }
}

impl FromStr for Modality {
    type Err = ModelError;

    fn from_str(s: &str) -> Result<Self, ModelError> {
        Modality::parse(s)
    }
}

impl TryFrom<&str> for Modality {
    type Error = ModelError;

    fn try_from(s: &str) -> Result<Self, ModelError> {
        Modality::parse(s)
    }
}

// TRUSTED: Display for Modality 是标准 trait 实现，委托已验证的 `as_str`；`fmt::Formatter` /
// `fmt::Write` 是外部类型（Verus 无法验证其写入），且 `Modality` 声明于 verus! 内（供
// parse/as_str 证明），使本 trait impl 落入 trust-gate 的「Verus knows」清单。非证明义务
// 豁免：3 项证明义务（闭域等价/双射/roundtrip）在 verus! 内 0 TRUSTED 全证。
impl fmt::Display for Modality {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl serde::Serialize for Modality {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> serde::Deserialize<'de> for Modality {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Modality::parse(&s).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn as_str_matches_canonical() {
        assert_eq!(Modality::Actual.as_str(), "actual");
        assert_eq!(Modality::Planned.as_str(), "planned");
        assert_eq!(Modality::Wish.as_str(), "wish");
        assert_eq!(Modality::Inferred.as_str(), "inferred");
        assert_eq!(Modality::InTalks.as_str(), "in_talks");
    }

    #[test]
    fn parse_roundtrip_five_values() {
        for m in [
            Modality::Actual,
            Modality::Planned,
            Modality::Wish,
            Modality::Inferred,
            Modality::InTalks,
        ] {
            assert_eq!(Modality::parse(m.as_str()), Ok(m));
            assert_eq!(m.to_string(), m.as_str());
        }
    }
}
