//! 进程内存真值读源：`/proc/self/status` 的 `VmRSS:` / `VmSize:`（零依赖，R9-11）。
//!
//! `/health` 的 `stats.memory.{rss_mb,vms_mb,memory_status}` 接真值：
//! 读 `/proc/self/status` → kB / 1024 → round 2 位；任一缺行 / 解析失败 / 读失败 →
//! `None`，上层只输出 `{"memory_status":"unknown"}`（不输出 NaN / Inf / 负数）。

/// 内存阈值（MB；对齐 `config/defaults.yaml` 的 6144 / 8192，硬编码常量，不读 config）。
pub const MEMORY_WARNING_MB: f64 = 6144.0;
/// 内存阈值（MB；严格 `>` 判定，对齐 Python `system.py`）。
pub const MEMORY_CRITICAL_MB: f64 = 8192.0;

/// `/proc/self/status` 读出的内存信息（MB，round 到 2 位小数）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MemInfo {
    /// 常驻内存（`VmRSS`，MB）。
    pub rss_mb: f64,
    /// 虚拟内存（`VmSize`，MB）。
    pub vms_mb: f64,
}

/// round 到 2 位小数（对齐 Python `round(x, 2)`）。
fn round2(x: f64) -> f64 {
    (x * 100.0).round() / 100.0
}

/// 解析 `/proc/self/status` 文本：取 `VmRSS:` 与 `VmSize:`（kB → MB，round 2 位）。
///
/// 任一缺失 / 非无符号整数 / 解析失败 → `None`（上层回退 `unknown`）。
pub fn parse_proc_status(text: &str) -> Option<MemInfo> {
    let mut rss_kb: Option<u64> = None;
    let mut vms_kb: Option<u64> = None;
    for line in text.lines() {
        let Some((key, rest)) = line.split_once(':') else {
            continue;
        };
        let Some(num) = rest.split_whitespace().next() else {
            continue;
        };
        match key.trim() {
            "VmRSS" => rss_kb = num.parse::<u64>().ok(),
            "VmSize" => vms_kb = num.parse::<u64>().ok(),
            _ => {}
        }
    }
    let rss_mb = round2(rss_kb? as f64 / 1024.0);
    let vms_mb = round2(vms_kb? as f64 / 1024.0);
    if !rss_mb.is_finite() || !vms_mb.is_finite() || rss_mb < 0.0 || vms_mb < 0.0 {
        return None;
    }
    Some(MemInfo { rss_mb, vms_mb })
}

/// `memory_status` 判定：`None`→`"unknown"`；`> 8192`→`"critical"`；`> 6144`→`"warning"`；否则 `"ok"`。
///
/// 严格 `>`（边界 8192.0 → `"warning"`、6144.0 → `"ok"`）；非有限值视同缺失 → `"unknown"`。
pub fn memory_status_of(rss_mb: Option<f64>) -> &'static str {
    match rss_mb {
        Some(x) if x.is_finite() => {
            if x > MEMORY_CRITICAL_MB {
                "critical"
            } else if x > MEMORY_WARNING_MB {
                "warning"
            } else {
                "ok"
            }
        }
        _ => "unknown",
    }
}

/// 读 `/proc/self/status` 得 `{rss_mb, vms_mb}`；读失败 / 缺行 / 非 Linux → `None`。
pub fn read_mem_info() -> Option<MemInfo> {
    let text = std::fs::read_to_string("/proc/self/status").ok()?;
    parse_proc_status(&text)
}

/// 读 `/proc/self/status` 得 `rss_mb`（MB）；失败 → `None`。
pub fn read_rss_mb() -> Option<f64> {
    read_mem_info().map(|m| m.rss_mb)
}
