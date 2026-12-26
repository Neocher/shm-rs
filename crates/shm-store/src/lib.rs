//! SHM-RS M2 shm-store 存储 trait（TASK-20261224-09）。
//!
//! 存储面词汇（`NodeLabel`/`EdgeLabel`）+ typed `Query` + 四个 trait
//! （`Transaction`/`Store`/`SingleWriter`/`VectorIndex`）。
//!
//! 本任务**只定契约**、零 Verus（IO/并发/trait 抽象属 SDD §7 TLA+(M3) + test），
//! 不实现 OverGraph backend（M2 后续「只读导入器 + 校验器」才落地 impl）。

mod json;

pub mod error;
pub mod flat_index;
pub mod importer;
pub mod index;
pub mod label;
pub mod lock;
pub mod query;
pub mod queue;
pub mod raw;
pub mod store;
pub mod tx;
pub mod validator;
pub mod writer;

pub use error::{IndexError, QueueError, StoreError, TxError};
pub use flat_index::FlatVectorIndex;
pub use importer::{ImportedGraph, Importer};
pub use index::VectorIndex;
pub use label::{EdgeLabel, NodeLabel};
pub use lock::WriterPriorityLock;
pub use query::{EdgeRef, IndexId, NodeRef, PropValue, Props, Query, QueryResult, ReturnExpr};
pub use queue::{Priority, WorkerHealth, WriterQueue};
pub use raw::{JsonlReader, RawEdge, RawLabelCount, RawNode, RawReader, SnapshotReader};
pub use store::{Store, StoreStats};
pub use tx::{InMemoryTx, Transaction, TxState};
pub use validator::{CheckOutcome, ValidationReport, Validator};
pub use writer::{SingleWriter, WriteOp};
