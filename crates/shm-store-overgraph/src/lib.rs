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

pub mod dense;
pub mod error;
pub mod store;
pub mod tx;
pub mod value;
pub mod vector_index;
pub mod writer;

pub use dense::{DENSE_DIM, DENSE_EF_SEARCH};
pub use error::OverGraphError;
pub use store::OverGraphStore;
pub use tx::OverGraphTx;
pub use vector_index::OverGraphVectorIndex;
pub use writer::StoreWriter;
