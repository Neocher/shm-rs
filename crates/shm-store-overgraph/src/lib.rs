//! SHM-RS R1 shm-store-overgraph：OverGraph 后端（open/close + Store trait）。
//!
//! 用 `overgraph = "0.18.2"` 实现 `shm-store` 的 `Store`/`Transaction` trait，
//! 把 typed `Query` 映射到 `DatabaseEngine` 的 upsert/读/计数 API，对齐 Python
//! `graph/overgraph_store.py`。
//!
//! 边界：
//! - 本任务只做 **open/close + upsert/读/计数 + 事务**；删除/标签管理/向量写入留 R1 后续。
//! - 权威契约 = `shm-store` 的 `Store`/`Transaction`/`Query`（task 09 冻结），本 crate 不改其语义。
//! - `EngineError` 不向外泄漏：仅在映射边界转 `StoreError::Other`/`NotFound`/`UnknownLabel`。

use std::path::Path;

pub mod dense;
pub mod error;
pub mod gql;
pub mod store;
pub mod tx;
pub mod value;
pub mod vector_index;
pub mod writer;

pub use dense::{DENSE_DIM, DENSE_EF_SEARCH};
pub use error::OverGraphError;
pub use gql::{QUERY_MAX_ROWS, QueryError, QueryRows};
pub use store::{DensePatch, OverGraphStore};
pub use tx::OverGraphTx;
pub use vector_index::OverGraphVectorIndex;
pub use writer::StoreWriter;

/// 生产库路径硬拒绝：路径含相邻组件 `data` → `shm_overgraph_db` 即判生产。
///
/// 单一真源：tests/common 薄委托、examples/rw_parity 与 tests/rw_parity 均复用本函数。
pub fn is_production_path(path: &Path) -> bool {
    let comps: Vec<String> = path
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => s.to_str().map(str::to_string),
            _ => None,
        })
        .collect();
    comps
        .windows(2)
        .any(|w| w[0] == "data" && w[1] == "shm_overgraph_db")
}
