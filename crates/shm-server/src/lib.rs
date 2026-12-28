//! SHM-RS R3 `shm-server`：监听 + 配置加载的最小闭环。
//!
//! 本任务（R3-11）只交付：配置加载（手写 YAML 子集 + `SHM_<SECTION>__<KEY>` env 覆盖，
//! 对齐 Python `config/settings.py`）、`std::net::TcpListener` 监听起/退、SIGTERM/SIGINT
//! 置位退出。路由分发与 DEV_MODE 免鉴权归 12；`/health` 与 flush DB 归 13。

pub mod config;
pub mod server;
pub mod signal;

pub use config::{ApiConfig, Config, ConfigError, Value, process_env};
pub use server::Server;
