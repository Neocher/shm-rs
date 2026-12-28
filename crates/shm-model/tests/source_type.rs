//! TASK-20261228-14 — 来源类型防洗白（Python 真值 `api/models.py:30-55`）。

use shm_model::{SourceType, resolve_source_type};

/// 真值 1：`source == "user"` + 声明 `direct` → 原样 `direct`。
#[test]
fn user_direct_stays_direct() {
    assert_eq!(
        resolve_source_type(SourceType::Direct, "user"),
        SourceType::Direct
    );
    assert_eq!(SourceType::Direct.as_str(), "direct");
}

/// 真值 2：非 user 来源（agent）声明 `direct` → 强制降级 `inferred`。
#[test]
fn agent_direct_downgrades_to_inferred() {
    assert_eq!(
        resolve_source_type(SourceType::Direct, "agent"),
        SourceType::Inferred
    );
    assert_eq!(
        resolve_source_type(SourceType::Direct, "hermes"),
        SourceType::Inferred
    );
}

/// 真值 3：非 user 来源声明 `inferred` → 原样 `inferred`。
#[test]
fn agent_inferred_stays_inferred() {
    assert_eq!(
        resolve_source_type(SourceType::Inferred, "agent"),
        SourceType::Inferred
    );
}

/// 真值 4：`source == "user"` 声明 `tool` → 原样 `tool`。
#[test]
fn user_tool_stays_tool() {
    let resolved = resolve_source_type(SourceType::Tool, "user");
    assert_eq!(resolved, SourceType::Tool);
    assert_eq!(resolved.as_str(), "tool");
}

/// `as_str` 与 serde 字段名一致（落库 props 用同一串）。
#[test]
fn as_str_matches_serde_names() {
    for (ty, name) in [
        (SourceType::Direct, "direct"),
        (SourceType::Tool, "tool"),
        (SourceType::Inferred, "inferred"),
        (SourceType::User, "user"),
        (SourceType::Other, "other"),
    ] {
        assert_eq!(ty.as_str(), name);
    }
    let json = serde_json::to_string(&SourceType::Tool).unwrap();
    assert_eq!(json, "\"tool\"");
    let back: SourceType = serde_json::from_str("\"tool\"").unwrap();
    assert_eq!(back, SourceType::Tool);
}
