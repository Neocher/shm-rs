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
    /// 反序列化时构造要素与派生 id / 归一化名不一致。
    IdMismatch(&'static str),
    /// 模态字符串不在五值闭域（`modality_rules.py::MODALITIES`）。
    InvalidModality(String),
    /// 会话时间锚无法解析/未知月名（`slot_facts.py::parse_session_datetime` 显式失败）。
    InvalidSessionDatetime(String),
}

// TRUSTED: Display for ModelError 是标准 trait 实现，用 `write!`/`format_args!` 写格式化
// 文本（`fmt::Formatter`/`fmt::Write` 是外部类型，Verus 无法验证其写入）；`ModelError` 声明于
// verus! 外（外部类型，04 既有），且本任务按其 design §二 新增 `InvalidModality(String)` 变体
// 后落入 trust-gate 的「Verus knows」清单。非证明义务豁免，不削弱任何不变量。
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
            ModelError::IdMismatch(field) => {
                write!(f, "deserialized {field} does not match derived value")
            }
            ModelError::InvalidModality(s) => {
                write!(f, "invalid modality: {s}")
            }
            ModelError::InvalidSessionDatetime(s) => {
                write!(f, "unparseable session datetime: {s}")
            }
        }
    }
}

impl std::error::Error for ModelError {}
