//! 版本常量（单一来源，对齐 Python `shm/_version.py` 的 `__version__` / `__version_name__`）。
//!
//! `/api/version` 与 `/health` 的 `stats.version` / `stats.version_name` 共用本处常量；
//! R8 发版/切主时统一在此更新。

/// 语义版本号（对齐 `shm/_version.py::__version__`）。
pub const VERSION: &str = "6.28.2";

/// 版本代号（对齐 `shm/_version.py::__version_name__`）。
pub const VERSION_NAME: &str = "StateRestore";
