//! 模型错误：非法输入显式 `Err`，禁止静默修正。

use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelError {
    /// 实体名为空（`create_entity` 对照：`OverGraphError("entity name required")`）。
    EmptyEntityName,
    /// AtomicFact 三元组（subject/predicate/object）某一要素为空。
    EmptyFactComponent(&'static str),
    /// 超边成员少于 2（`ensure_member_ids_valid` 对照：`ValueError`）。
    HyperedgeTooFewMembers(usize),
}

impl fmt::Display for ModelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ModelError::EmptyEntityName => write!(f, "entity name required"),
            ModelError::EmptyFactComponent(field) => {
                write!(
                    f,
                    "atomic fact requires subject/predicate/object (empty: {field})"
                )
            }
            ModelError::HyperedgeTooFewMembers(n) => {
                write!(f, "hyperedge must have at least 2 member nodes, got {n}")
            }
        }
    }
}

impl std::error::Error for ModelError {}
