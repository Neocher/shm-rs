//! R9-5 — dream 生命周期状态的文件侧车（`data/dream_state.json`）。
//!
//! Rust 自产自读（无 Python 真值，漂移 D1：Python 的 `_last_run_time` /
//! `_dream_run_count` 纯内存、重启归零；本任务按规格新增持久化）。零外部
//! crate 依赖：只用 `serde_json::Value` 手工校验读写（**不**用 `#[derive]`）。
//!
//! 字段（固定键序、紧凑 JSON）：
//! `{version, run_count, last_run_time, last_activity_time, has_run, new_node_count}`。
//! 不含 `is_running` / `run_epoch` / `last_error`（重启必须复位 / 仅进程内观测）。
//!
//! 加载 fail-open：文件不存在 / 坏 JSON / 类型错 / `version != 1` / 字段超界 →
//! 全默认（`run_count=0, has_run=false, last_activity_time=start, new_node_count=0`，
//! `last_run_time=start`）。缺失的单个键 → 该键取默认（`{"version":1,"run_count":5}`
//! 保留 `run_count=5`）。`has_run=false` 时忽略文件里的 `last_run_time`，用 `start`。

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use serde_json::Value;

/// 侧车文件当前版本（前向兼容门：`version != 1` → 全默认）。
pub const DREAM_STATE_VERSION: u64 = 1;

/// `data/dream_state.json` 的结构（无 serde derive；手写编码/校验）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DreamStateFile {
    pub version: u64,
    pub run_count: u64,
    /// unix 秒（数据值，非墙钟字符串）。
    pub last_run_time: f64,
    pub last_activity_time: f64,
    pub has_run: bool,
    pub new_node_count: usize,
}

impl DreamStateFile {
    /// 全默认（`start` 为进程启动时刻，与 `DreamShared::new(start)` 数值一致）。
    pub fn defaults(start: f64) -> Self {
        Self {
            version: DREAM_STATE_VERSION,
            run_count: 0,
            last_run_time: start,
            last_activity_time: start,
            has_run: false,
            new_node_count: 0,
        }
    }
}

/// 紧凑 JSON 编码（固定键序：version / run_count / last_run_time /
/// last_activity_time / has_run / new_node_count）。f64 用 `serde_json` 的
/// Ryu 最短往返表示，同一 bit pattern 恒同串。
fn encode_state(state: &DreamStateFile) -> Vec<u8> {
    let num = |v: f64| serde_json::to_string(&v).unwrap_or_else(|_| "0.0".to_string());
    format!(
        "{{\"version\":{},\"run_count\":{},\"last_run_time\":{},\"last_activity_time\":{},\"has_run\":{},\"new_node_count\":{}}}",
        state.version,
        state.run_count,
        num(state.last_run_time),
        num(state.last_activity_time),
        state.has_run,
        state.new_node_count
    )
    .into_bytes()
}

/// 原子写：`<path>.tmp` → write + flush + fsync → rename。
///
/// 父目录不存在时先 `create_dir_all`；父路径是普通文件（非法路径）→ 返回 `Err`
/// （fail-open 由调用方 `eprintln!`）。失败不 panic。
pub fn write_state_file(path: &Path, state: &DreamStateFile) -> std::io::Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let tmp = {
        let mut p = path.as_os_str().to_os_string();
        p.push(".tmp");
        std::path::PathBuf::from(p)
    };
    let bytes = encode_state(state);
    {
        let mut file = File::create(&tmp)?;
        file.write_all(&bytes)?;
        file.flush()?;
        file.sync_all()?;
    }
    fs::rename(&tmp, path)
}

/// 加载侧车（fail-open）。任何 IO/解析/校验失败 → 全默认（不 panic）。
///
/// 规则：
/// - 文件不存在 / 坏 JSON / 顶层非对象 → 全默认；
/// - `version` 必须存在且 == 1，否则全默认；
/// - 已存在字段类型错 / 时间 `f64` 为负 → 全默认；
/// - 缺失的单字段 → 该字段取默认（其余合法字段保留）；
/// - `has_run == false` → 忽略文件里的 `last_run_time`，用 `start`。
pub fn load_state(path: &Path, start: f64) -> DreamStateFile {
    let defaults = DreamStateFile::defaults(start);
    let bytes = match fs::read(path) {
        Ok(b) => b,
        Err(_) => return defaults,
    };
    let value: Value = match serde_json::from_slice(&bytes) {
        Ok(v) => v,
        Err(_) => return defaults,
    };
    let obj = match value.as_object() {
        Some(o) => o,
        None => return defaults,
    };
    // 前向兼容门：version 必须存在且 == 1。
    if obj.get("version").and_then(Value::as_u64) != Some(DREAM_STATE_VERSION) {
        return defaults;
    }

    let mut state = defaults;
    if let Some(v) = obj.get("run_count") {
        match v.as_u64() {
            Some(n) => state.run_count = n,
            None => return defaults,
        }
    }
    if let Some(v) = obj.get("last_run_time") {
        match v.as_f64() {
            Some(f) if f.is_finite() && f >= 0.0 => state.last_run_time = f,
            _ => return defaults,
        }
    }
    if let Some(v) = obj.get("last_activity_time") {
        match v.as_f64() {
            Some(f) if f.is_finite() && f >= 0.0 => state.last_activity_time = f,
            _ => return defaults,
        }
    }
    if let Some(v) = obj.get("has_run") {
        match v.as_bool() {
            Some(b) => state.has_run = b,
            None => return defaults,
        }
    }
    if let Some(v) = obj.get("new_node_count") {
        match v.as_u64() {
            Some(n) => match usize::try_from(n) {
                Ok(m) => state.new_node_count = m,
                Err(_) => return defaults,
            },
            None => return defaults,
        }
    }
    // 硬要求 4：has_run=false 时文件里残留的 last_run_time 无意义 → 用 start。
    if !state.has_run {
        state.last_run_time = start;
    }
    state
}
