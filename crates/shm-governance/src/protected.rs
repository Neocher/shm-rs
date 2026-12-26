//! 保护标志判定 + 三条保护不变量谓词。
//!
//! 对齐 Python `api/routes/write.py:85-90` 的 `_is_flag_true` / dream_pipeline 的
//! `in (True, "true", 1)` 三值宽松真值：`true`/`"true"`/`1` → 保护，其余（含 `"1"` 字符串、
//! `"false"`/`"0"`/`false`/`0`/`None`）→ 不保护。漂移：Python 标志来自 GraphLite 投影
//! （bool | str | int），Rust 用最小 `ProtFlag` 三变体承载，`is_protected` 1:1 复刻。

/// 保护标志原始值（对齐 GraphLite 投影的 bool/str/int 三态）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtFlag {
    Bool(bool),
    Str(String),
    Int(i64),
}

/// `in (True, "true", 1)` 三值判定：`true`/`"true"`/`1` → true，其余 false。
///
/// 注意：字符串 `"1"` 与 `"0"` 均为 false（Python 中 `"1" != 1`），只认整数 `1`。
pub fn is_protected(flag: Option<&ProtFlag>) -> bool {
    match flag {
        None => false,
        Some(ProtFlag::Bool(b)) => *b,
        Some(ProtFlag::Str(s)) => s == "true",
        Some(ProtFlag::Int(n)) => *n == 1,
    }
}

/// 受保护节点不进入 PRUNE 候选（保护不变量 1）。
pub fn may_prune(flag: Option<&ProtFlag>) -> bool {
    !is_protected(flag)
}

/// 受保护节点不进入 RESOLVE 合并对（保护不变量 2）。
pub fn may_merge(flag: Option<&ProtFlag>) -> bool {
    !is_protected(flag)
}

/// 受保护旧值不自动归档（保护不变量 3，P1-R2）。
pub fn may_auto_archive(flag: Option<&ProtFlag>) -> bool {
    !is_protected(flag)
}
