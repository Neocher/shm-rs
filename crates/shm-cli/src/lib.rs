//! SHM-RS M7 CLI 兼容层：9 子命令纯函数分发 + `--json` 渲染 + backend trait 占位。
//!
//! 与 `gateway/cli.py` 逐字段对齐：9 个子命令（name/help 逐字节对齐 `golden/cli.json`）、
//! 请求形状（method/path/body）与默认值、`--json`（`ensure_ascii=false` + `indent=2`）与人读渲染。
//! 零外部依赖（仅 `serde_json`，已在 Cargo.lock），不 path 依赖其它 crate。

pub mod backend;
pub mod dispatch;
pub mod registry;
pub mod render;

pub use backend::{CliBackend, EchoBackend};
pub use dispatch::{CliConfig, CliError, CliRequest, Command, Method, build_request, parse};
pub use registry::{SUBCMD_META, SubcommandMeta, subcommand_help, subcommand_names};
pub use render::render;
