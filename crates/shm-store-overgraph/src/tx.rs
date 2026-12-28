//! OverGraph 事务：`WriteTxn` 包装 + `Transaction` trait 实现。
//!
//! - `stage` 缓存写 op（commit 前不可见）。
//! - `commit` 逐 op 调 `txn.upsert_node_as`/`txn.upsert_edge_as`，再 `txn.commit()`。
//! - `rollback` 丢弃全部 staged op。
//! - 边端点用 `TxnNodeRef::Key{label,key}`：overgraph 在 commit 时先查同事务 overlay
//!   （`nodes_by_key`）再查快照，故同一事务内先 upsert 的节点可被后续边引用。

use overgraph::{TxnNodeRef, UpsertEdgeOptions, UpsertNodeOptions, WriteTxn};
use shm_store::{Query, Transaction, TxError, TxState};

use crate::value::props_to_overgraph;

/// OverGraph 写事务。
pub struct OverGraphTx {
    txn: Option<WriteTxn>,
    staged: Vec<Query>,
    state: TxState,
}

impl OverGraphTx {
    pub(crate) fn new(txn: WriteTxn) -> Self {
        Self {
            txn: Some(txn),
            staged: Vec::new(),
            state: TxState::Staging,
        }
    }

    /// 当前状态。
    pub fn state(&self) -> TxState {
        self.state
    }

    /// 已 stage 的 op 数。
    pub fn staged_len(&self) -> usize {
        self.staged.len()
    }
}

impl Transaction for OverGraphTx {
    fn stage(&mut self, ops: Vec<Query>) -> Result<(), TxError> {
        if self.state != TxState::Staging {
            return Err(TxError::AlreadyFinished);
        }
        self.staged.extend(ops);
        Ok(())
    }

    fn commit(mut self) -> Result<(), TxError> {
        if self.state != TxState::Staging {
            return Err(TxError::AlreadyFinished);
        }
        let mut txn = self
            .txn
            .take()
            .ok_or_else(|| TxError::Commit("transaction already consumed".to_string()))?;
        for (idx, op) in self.staged.iter().enumerate() {
            match op {
                Query::UpsertNode {
                    label,
                    key,
                    props,
                    dense_vector,
                } => {
                    // 事务内向量写：与 store 路径同口径校验（不静默丢弃）。
                    if let Some(vec) = dense_vector
                        && (vec.len() != crate::store::DENSE_DIM
                            || !vec.iter().all(|x| x.is_finite()))
                    {
                        return Err(TxError::Commit(
                            "invalid dense_vector (dimension != 512 or non-finite)".to_string(),
                        ));
                    }
                    let alias = format!("n{idx}");
                    txn.upsert_node_as(
                        &alias,
                        label.as_str(),
                        key,
                        UpsertNodeOptions {
                            props: props_to_overgraph(props),
                            dense_vector: dense_vector.clone(),
                            ..Default::default()
                        },
                    )
                    .map_err(|e| TxError::Commit(e.to_string()))?;
                }
                Query::UpsertEdge {
                    from,
                    to,
                    label,
                    props,
                } => {
                    let alias = format!("e{idx}");
                    txn.upsert_edge_as(
                        &alias,
                        TxnNodeRef::Key {
                            label: from.label.as_str().to_string(),
                            key: from.key.clone(),
                        },
                        TxnNodeRef::Key {
                            label: to.label.as_str().to_string(),
                            key: to.key.clone(),
                        },
                        &label.as_str(),
                        UpsertEdgeOptions {
                            props: props_to_overgraph(props),
                            ..Default::default()
                        },
                    )
                    .map_err(|e| TxError::Commit(e.to_string()))?;
                }
                // TxError 无「不支持 op」变体（task 09 冻结 error.rs），
                // 非写类 op 在 commit 时以 TxError::Commit 显式报错（不静默丢）。
                other => {
                    return Err(TxError::Commit(format!(
                        "unsupported query in transaction: {other:?}"
                    )));
                }
            }
        }
        txn.commit().map_err(|e| TxError::Commit(e.to_string()))?;
        self.state = TxState::Committed;
        Ok(())
    }

    fn rollback(mut self) -> Result<(), TxError> {
        if self.state != TxState::Staging {
            return Err(TxError::AlreadyFinished);
        }
        let mut txn = self
            .txn
            .take()
            .ok_or_else(|| TxError::Rollback("transaction already consumed".to_string()))?;
        txn.rollback()
            .map_err(|e| TxError::Rollback(e.to_string()))?;
        self.staged.clear();
        self.state = TxState::RolledBack;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `AlreadyFinished` 守卫的可证伪失败路径。
    ///
    /// 注意：`Transaction` 的 `commit(self)`/`rollback(self)` 按值消费 handle（task 09 冻结），
    /// 故「commit 后再对同一 handle stage」在类型层面不可能——此守卫与全仓库 `InMemoryTx`
    /// 同构（`AlreadyFinished` 均为防御性变体）。这里直接构造一个已完成状态的事务，
    /// 验证 `stage` 拒绝（守卫移除则该测试 FAIL）。
    #[test]
    fn stage_on_finished_tx_returns_already_finished() {
        let mut tx = OverGraphTx {
            txn: None,
            staged: vec![],
            state: TxState::Committed,
        };
        assert_eq!(
            tx.stage(vec![Query::CountNodes { label: None }])
                .unwrap_err(),
            TxError::AlreadyFinished
        );
    }
}
