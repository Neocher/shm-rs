//! `shm-server` 二进制入口：解析配置 → bind → serve → 信号退出（薄壳）。

use std::path::PathBuf;
use std::process::ExitCode;

use shm_server::config::{Config, process_env};
use shm_server::{Server, signal};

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
    let _ = std::io::Write::flush(&mut std::io::stdout());

    server
        .serve(None)
        .map_err(|e| format!("serve failed: {e}"))?;
    Ok(())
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
