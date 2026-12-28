//! `shm-server` 二进制入口：解析配置 → bind → spawn dream 调度 → serve → 信号退出（薄壳）。

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use shm_http::{DreamShared, EmptyDreamDataSource};
use shm_server::config::{Config, process_env, process_env_with_dev_mode};
use shm_server::scheduler::{self, PipelineDreamRunner, spawn_scheduler};
use shm_server::{Server, signal};

/// 调度线程 tick 间隔（生产默认 1000ms；测试用短 tick 经 [`spawn_scheduler`] 直调）。
const SCHEDULER_TICK: Duration = Duration::from_millis(1000);

/// 默认配置路径：仓根 `config/defaults.yaml`（相对 crate 目录解析，编译期确定 repo 根）。
fn default_config_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/defaults.yaml")
}

fn config_path_from(env: &std::collections::BTreeMap<String, String>) -> PathBuf {
    match env.get("SHM_CONFIG_PATH") {
        Some(p) if !p.is_empty() => PathBuf::from(p),
        _ => default_config_path(),
    }
}

fn run() -> Result<(), String> {
    let env = process_env();
    let path = config_path_from(&env);
    let config =
        Config::load(&path, &env).map_err(|e| format!("config {}: {e}", path.display()))?;
    let api = config.api().map_err(|e| e.to_string())?;

    let dream_cfg = scheduler::dream_config_from(&config);
    let (max_duration, cpu_affinity, memory_limit) = scheduler::recorded_only(&config);

    let server = Server::bind(&api.host, api.port)
        .map_err(|e| format!("bind {}:{} failed: {e}", api.host, api.port))?;
    let addr = server
        .local_addr()
        .map_err(|e| format!("local_addr failed: {e}"))?;

    signal::install();
    println!(
        "shm-server listening on {addr} (log_level={}, cors_origins={})",
        api.log_level,
        api.cors_origins.len()
    );
    // P5：三项覆盖参数只读记录、不实现（D2）。
    eprintln!(
        "shm-server dream: idle_timeout_seconds={} accum_threshold={} min_interval_seconds={} \
         (recorded-only: max_dream_duration_seconds={max_duration:?}, \
         cpu_affinity_low_priority={cpu_affinity:?}, memory_limit_mb={memory_limit:?})",
        dream_cfg.idle_timeout_seconds, dream_cfg.accum_threshold, dream_cfg.min_interval_seconds
    );
    let _ = std::io::Write::flush(&mut std::io::stdout());

    // R6：共享 dream 快照（调度线程写 ↔ AppContext `/health` 读）。
    let shared = DreamShared::new(scheduler::system_now());
    let now_fn: scheduler::NowFn = Arc::new(scheduler::system_now);
    let scheduler_handle = spawn_scheduler(
        shared.clone(),
        dream_cfg,
        SCHEDULER_TICK,
        now_fn,
        Box::new(PipelineDreamRunner::new(Box::new(EmptyDreamDataSource))),
    );

    let env = process_env_with_dev_mode();
    let http_cfg = shm_server::http::build_http_config(&env);
    let ctx = shm_server::http::build_context_with_dream(&http_cfg, shared.clone());
    let result = server.serve_with_context(http_cfg, ctx, None);
    scheduler_handle.stop_and_join();
    result.map_err(|e| format!("serve failed: {e}"))
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("shm-server: {msg}");
            ExitCode::FAILURE
        }
    }
}
