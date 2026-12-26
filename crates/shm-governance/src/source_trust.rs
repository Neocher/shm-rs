//! source 信任梯度：`SourceType` 三值闭域 + 非 user 的 direct 降级 inferred。
//!
//! 对齐 Python `api/models.py:30-54` 的 `SourceType` / `resolve_source_type` 与
//! `core/user_profile.py:61-62` 的信任梯度权重。漂移：Python 对未知 `st` 原样放行
//! （校验在 Pydantic 422），Rust 在 `FromStr` 层闭域拒绝。

use std::str::FromStr;

use crate::GovernanceError;

/// 信任来源类型（闭域 3 值）。与 07 的 `modality` 是不同闭域，各自独立。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceType {
    Direct,
    Tool,
    Inferred,
}

impl SourceType {
    /// 信任梯度权重：`direct=1.0 / tool=0.7 / inferred=0.5`。
    pub fn trust_weight(&self) -> f64 {
        match self {
            SourceType::Direct => 1.0,
            SourceType::Tool => 0.7,
            SourceType::Inferred => 0.5,
        }
    }
}

impl FromStr for SourceType {
    type Err = GovernanceError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "direct" => Ok(SourceType::Direct),
            "tool" => Ok(SourceType::Tool),
            "inferred" => Ok(SourceType::Inferred),
            other => Err(GovernanceError::UnknownSourceType(other.to_string())),
        }
    }
}

/// 防洗白：非 `"user"` 来源的 `Direct` 降级 `Inferred`；其余原样放行。
pub fn resolve_source_type(source: &str, declared: SourceType) -> SourceType {
    if declared == SourceType::Direct && source != "user" {
        SourceType::Inferred
    } else {
        declared
    }
}
