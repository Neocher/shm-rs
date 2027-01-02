//! 版本常量。`/api/version`、`/health`、仪表盘和 AgentCard 共用；发版只改根 `Cargo.toml`。
//!
//! Rust 版从 7.0.0 起独立编号；6.28.2 及以前是 Python 版的版本号。

/// 语义版本号（根 `Cargo.toml` 的 `workspace.package.version`）。
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// 版本代号。
pub const VERSION_NAME: &str = "Rust";

/// 编译时的提交短号；源码有未提交改动时带 `-dirty`，不在 git 仓库里编译时为 `unknown`。
pub const COMMIT: &str = env!("SHM_COMMIT");
