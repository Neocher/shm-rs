//! SHM-RS R3 `shm-server`：监听 + 配置加载的最小闭环。
//!
//! R3-11：配置加载（手写 YAML 子集 + `SHM_<SECTION>__<KEY>` env 覆盖）+ 监听起/退 + signal 退出。
//! R3-12：`http` 模块（最小 HTTP/1.1 parse/write + `DEV_MODE`/`SHM_AUTH_TOKENS` 注入）+ 68 路由表分发
//! （组合 `shm_http::handle`：BodySize → Auth → RateLimit → Router）。`/health` 真实内容与 flush DB 归 13。

pub mod backfill;
pub mod config;
pub mod flush;
pub mod http;
pub mod llm_fact;
pub mod llm_summary;
pub mod scheduler;
pub mod server;
pub mod signal;
pub mod warm;

pub use config::{ApiConfig, Config, ConfigError, Value, process_env};
pub use http::{ParseError, parse_request, write_response};
pub use server::Server;
