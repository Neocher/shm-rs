//! `audit_chain.json` 文件侧车（TASK-20261229-03，孔明裁定 A）。
//!
//! 读：`JsonArraySource` 流式（O(单 block) 内存）→ governance `verify_chain`（两次流式读：
//! 一次校验、一次 trace；247MB 级文件不整读）；缺文件 → `None`（handler 503）；坏 JSON →
//! `chain_verified=false` + 返回已解析块的 ops。
//!
//! 追加（修正 1，流式 O(1) 内存）：**不做全量重写**。从文件尾部按 [`AUDIT_TAIL_CHUNK`]
//! 倒读定位最后一个块（反向括号匹配，正确处理字符串/转义），只 parse 尾块取 `hash`；截掉尾部
//! `]` 后 `, ` + block_json + `]` 追加并 `sync_all()`（fsync）。缺文件 → 首块（genesis
//! `prev_hash = "0"*64`）；`[]` → 写首个块；尾部坏 JSON → `Err`（不覆盖、不截断原文件）。
//!
//! 序列化格式与 Python `json.dump(..., ensure_ascii=False, default=str)` 默认分隔符逐字节
//! 兼容：`": "` / `", "`，非 ASCII 原样；字段顺序 = `prev_hash, operations, timestamp, stats,
//! hash`；ops 字段顺序 = `op_type, node_id, old_value, new_value, reason`；stats 键顺序 =
//! `created, updated, deleted, before_size, after_size`。
//!
//! timestamp 口径 = Python `time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())`（UTC 秒精度）；
//! 零新 crate：纯函数 [`format_utc_timestamp`]（civil-from-days），时钟可注入（[`AuditChainFile::with_clock`]）。
//!
//! 漂移 D1：Python `_save_chain` 无 fsync；Rust 追加后 `sync_all()`（补强，任务单要求）。

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use shm_governance::audit::{
    AuditBlock, AuditOperation, AuditTrace, BlockStats, compute_hash, json_escape_string,
    verify_chain,
};
use shm_governance::stream::{BlockSource, JsonArraySource};

use super::SidecarError;

/// 侧车审计后端窄 trait（`OverGraphStoreBackend` 持 `Option<Arc<dyn AuditBackend>>`）。
pub trait AuditBackend: Send + Sync {
    /// 读路径：不在链上的节点 → `Some(trace)` 且 `operations: []`；不可用（缺文件/IO）→ `None`。
    fn trace(&self, node_id: &str) -> Option<AuditTrace>;
    /// 追加一个 governance BLAKE3 块；返回新块 `hash`。
    fn append(&self, ops: &[AuditOperation], stats: &BlockStats) -> Result<String, SidecarError>;
    /// 最近一次整链校验的结果；`None` = 未知（`/health.chain_verified` 如实输出 `null`）。
    fn last_verified(&self) -> Option<bool> {
        None
    }
}

/// 可注入 UTC 秒时钟（`args: () -> u64`）。
pub type AuditClock = Box<dyn Fn() -> u64 + Send + Sync>;

/// 倒读分块大小（64KB）。
pub const AUDIT_TAIL_CHUNK: usize = 64 * 1024;

/// 墙体时钟（UTC 秒，`UNIX_EPOCH` 起）。
pub fn system_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// 复刻 Python `time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(secs))`（UTC 秒精度）。
///
/// civil-from-days（Howard Hinnant）纯算法，零依赖、零 panic（任何 `u64` 秒可格式化）。
pub fn format_utc_timestamp(secs: u64) -> String {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let (hour, minute, second) = (rem / 3600, (rem % 3600) / 60, rem % 60);

    // civil_from_days: days since 1970-01-01 → (year, month, day)
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}")
}

/// 文件侧车审计链（`{data_dir}/audit_chain.json`）。
pub struct AuditChainFile {
    path: PathBuf,
    clock: AuditClock,
    /// 进程内读写互斥：追加独占（读尾块 → 写新块不可交错），trace 共享（不读到半个块）。
    /// 跨进程互斥由 DB 的 flock（`open_locked`）保证。
    lock: RwLock<()>,
    /// 最近一次整链校验的结果；`None` = 本进程尚未校验过。
    verified: Mutex<Option<bool>>,
}

impl AuditChainFile {
    /// 以系统 UTC 时钟构造。
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            clock: Box::new(system_unix_secs),
            lock: RwLock::new(()),
            verified: Mutex::new(None),
        }
    }

    /// 注入时钟（测试固定 timestamp）。
    pub fn with_clock(path: impl Into<PathBuf>, clock: AuditClock) -> Self {
        Self {
            path: path.into(),
            clock,
            lock: RwLock::new(()),
            verified: Mutex::new(None),
        }
    }

    /// 侧车文件路径。
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// 读流式 trace（`verify` + `trace` 两遍流式，O(单 block) 内存）。
    fn trace_file(&self, node_id: &str) -> Option<AuditTrace> {
        let file = File::open(&self.path).ok()?;
        let mut source = JsonArraySource::new(file);
        let blocks = source.blocks().ok()?;
        let report = verify_chain(blocks, None);
        *self.verified.lock().unwrap_or_else(|p| p.into_inner()) = Some(report.chain_verified);

        let file2 = File::open(&self.path).ok()?;
        let mut source2 = JsonArraySource::new(file2);
        let blocks2 = source2.blocks().ok()?;
        let mut operations = Vec::new();
        let mut parsed_blocks = 0usize;
        for item in blocks2 {
            match item {
                Ok(block) => {
                    parsed_blocks += 1;
                    for op in block.operations {
                        if op.node_id == node_id {
                            operations.push(op);
                        }
                    }
                }
                Err(_) => break,
            }
        }

        Some(AuditTrace {
            node_id: node_id.to_string(),
            operations,
            chain_verified: report.chain_verified,
            total_blocks: parsed_blocks,
        })
    }

    fn journal_path(&self) -> PathBuf {
        let mut name = self.path.as_os_str().to_owned();
        name.push(".journal");
        PathBuf::from(name)
    }

    /// 若上次追加中途崩溃（journal 仍在），把链恢复到完整状态。启动时与每次追加前调用。
    ///
    /// 尾块完整且哈希正确 → 保留；否则裁回追加前的位置。没有 journal 的损坏不猜测、不修改。
    pub fn recover(&self) -> Result<(), SidecarError> {
        let _guard = self.lock.write().unwrap_or_else(|p| p.into_inner());
        self.recover_locked()
    }

    fn recover_locked(&self) -> Result<(), SidecarError> {
        let raw = match fs::read(self.journal_path()) {
            Ok(raw) => raw,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(io_err(e)),
        };
        let journal: serde_json::Value =
            serde_json::from_slice(&raw).map_err(|e| SidecarError::BadJson(e.to_string()))?;
        let (Some(pos), Some(empty)) = (journal["pos"].as_u64(), journal["empty"].as_bool()) else {
            return Err(SidecarError::BadStructure(
                "audit journal is malformed".to_string(),
            ));
        };
        let file = File::open(&self.path).map_err(io_err)?;
        let len = file.metadata().map_err(io_err)?.len();
        let intact = match inspect_tail(&file, len) {
            Ok(Tail::EmptyArray { .. }) => true,
            Ok(Tail::LastBlock { block, .. }) => {
                compute_hash(
                    &block.prev_hash,
                    &block.operations,
                    &block.stats,
                    &block.timestamp,
                ) == block.hash
            }
            Err(_) => false,
        };
        drop(file);
        if intact {
            return fs::remove_file(self.journal_path()).map_err(io_err);
        }
        eprintln!("audit chain: discarding a torn block at byte {pos}");
        self.roll_back(pos, empty)
    }

    /// 裁掉 `pos` 之后的内容并补回数组结尾，然后删除 journal。
    fn roll_back(&self, pos: u64, empty: bool) -> Result<(), SidecarError> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.path)
            .map_err(io_err)?;
        if file.metadata().map_err(io_err)?.len() < pos {
            return Err(SidecarError::BadStructure(
                "audit chain is shorter than its journal position".to_string(),
            ));
        }
        file.seek(SeekFrom::Start(pos)).map_err(io_err)?;
        let tail: &[u8] = if empty { b"[]" } else { b"]" };
        file.write_all(tail).map_err(io_err)?;
        file.set_len(pos + tail.len() as u64).map_err(io_err)?;
        file.sync_all().map_err(io_err)?;
        fs::remove_file(self.journal_path()).map_err(io_err)
    }

    /// 追加一个块（流式 O(1) 内存，见模块文档「修正 1」）。
    fn append_file(
        &self,
        ops: &[AuditOperation],
        stats: &BlockStats,
    ) -> Result<String, SidecarError> {
        let timestamp = format_utc_timestamp((self.clock)());
        match fs::metadata(&self.path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let prev_hash = "0".repeat(64);
                let hash = compute_hash(&prev_hash, ops, stats, &timestamp);
                let block_json = serialize_audit_block(&prev_hash, ops, &timestamp, stats, &hash);
                if let Some(parent) = self.path.parent()
                    && !parent.as_os_str().is_empty()
                {
                    fs::create_dir_all(parent).map_err(io_err)?;
                }
                // 先写临时文件再改名：崩溃不会留下半个首块。
                write_file_atomic(&self.path, format!("[{block_json}]").as_bytes())
                    .map_err(io_err)?;
                Ok(hash)
            }
            Err(e) => Err(io_err(e)),
            Ok(meta) => {
                let file = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&self.path)
                    .map_err(io_err)?;
                // 先定位尾块（任何坏 JSON/结构错误都在修改文件之前返回 Err）。
                let tail = inspect_tail(&file, meta.len())?;
                let (prev_hash, write_pos, empty_array) = match tail {
                    Tail::EmptyArray { bracket_pos } => ("0".repeat(64), bracket_pos, true),
                    Tail::LastBlock { block, block_end } => (block.hash, block_end, false),
                };
                let hash = compute_hash(&prev_hash, ops, stats, &timestamp);
                let block_json = serialize_audit_block(&prev_hash, ops, &timestamp, stats, &hash);
                let mut file = file;
                file.seek(SeekFrom::Start(write_pos)).map_err(io_err)?;
                let payload = if empty_array {
                    format!("[{block_json}]")
                } else {
                    format!(", {block_json}]")
                };
                // 先落 journal（追加起点）：写到一半崩溃时，`recover` 据此裁掉半个块。
                let journal = format!("{{\"pos\":{write_pos},\"empty\":{empty_array}}}");
                write_file_atomic(&self.journal_path(), journal.as_bytes()).map_err(io_err)?;
                let written = file
                    .write_all(payload.as_bytes())
                    .and_then(|()| file.set_len(write_pos + payload.len() as u64))
                    .and_then(|()| file.sync_all());
                if let Err(e) = written {
                    // 报错即视为没写入：无条件撤回，否则调用方会以为这块不存在。
                    if let Err(undo) = self.roll_back(write_pos, empty_array) {
                        eprintln!("audit chain rollback failed, will retry on next append: {undo}");
                    }
                    return Err(io_err(e));
                }
                // 块已落盘；journal 删不掉也无妨，下次 `recover` 会认出完整的尾块。
                let _ = fs::remove_file(self.journal_path());
                Ok(hash)
            }
        }
    }
}

impl AuditBackend for AuditChainFile {
    fn trace(&self, node_id: &str) -> Option<AuditTrace> {
        let _guard = self.lock.read().unwrap_or_else(|p| p.into_inner());
        self.trace_file(node_id)
    }

    fn append(&self, ops: &[AuditOperation], stats: &BlockStats) -> Result<String, SidecarError> {
        let _guard = self.lock.write().unwrap_or_else(|p| p.into_inner());
        self.recover_locked()?;
        self.append_file(ops, stats)
    }

    fn last_verified(&self) -> Option<bool> {
        *self.verified.lock().unwrap_or_else(|p| p.into_inner())
    }
}

/// 写临时文件 → fsync → 改名 → fsync 目录。
fn write_file_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    let mut file = File::create(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(&tmp, path)?;
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    File::open(parent)?.sync_all()
}

fn io_err(e: std::io::Error) -> SidecarError {
    SidecarError::Io(e.to_string())
}

/// 以 Python 默认分隔符（`": "` / `", "`，`ensure_ascii=False`）序列化一个 audit block。
///
/// 字段顺序与 Python `asdict(AuditBlock)` 一致：`prev_hash, operations, timestamp, stats, hash`。
pub fn serialize_audit_block(
    prev_hash: &str,
    ops: &[AuditOperation],
    timestamp: &str,
    stats: &BlockStats,
    hash: &str,
) -> String {
    let mut out = String::new();
    out.push_str("{\"prev_hash\": ");
    out.push_str(&json_escape_string(prev_hash, false));
    out.push_str(", \"operations\": [");
    for (i, op) in ops.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        out.push_str("{\"op_type\": ");
        out.push_str(&json_escape_string(op.op_type.as_str(), false));
        out.push_str(", \"node_id\": ");
        out.push_str(&json_escape_string(&op.node_id, false));
        out.push_str(", \"old_value\": ");
        out.push_str(&opt_json(&op.old_value));
        out.push_str(", \"new_value\": ");
        out.push_str(&opt_json(&op.new_value));
        out.push_str(", \"reason\": ");
        out.push_str(&json_escape_string(&op.reason, false));
        out.push('}');
    }
    out.push_str("], \"timestamp\": ");
    out.push_str(&json_escape_string(timestamp, false));
    out.push_str(", \"stats\": {\"created\": ");
    out.push_str(&stats.created.to_string());
    out.push_str(", \"updated\": ");
    out.push_str(&stats.updated.to_string());
    out.push_str(", \"deleted\": ");
    out.push_str(&stats.deleted.to_string());
    out.push_str(", \"before_size\": ");
    out.push_str(&stats.before_size.to_string());
    out.push_str(", \"after_size\": ");
    out.push_str(&stats.after_size.to_string());
    out.push_str("}, \"hash\": ");
    out.push_str(&json_escape_string(hash, false));
    out.push('}');
    out
}

fn opt_json(v: &Option<String>) -> String {
    match v {
        Some(s) => json_escape_string(s, false),
        None => "null".to_string(),
    }
}

/// 文件尾部定位结果（[`inspect_tail`] 返回）。
enum Tail {
    /// 文件内容是空数组 `[]`；`bracket_pos` = `[` 的字节偏移。
    EmptyArray { bracket_pos: u64 },
    /// 最后一个块；`block_end` = 该块 `}` 后一字节偏移（截断/追加位置）。
    LastBlock { block: AuditBlock, block_end: u64 },
}

/// 从文件尾部倒读（每块 [`AUDIT_TAIL_CHUNK`] 字节，按需向前扩展）定位最后一个块/空数组。
///
/// 内存峰值 = 尾块大小（+ 1 分块），与整链大小无关（修正 1：流式 O(1) 内存）。
fn inspect_tail(file: &File, file_len: u64) -> Result<Tail, SidecarError> {
    if file_len == 0 {
        return Err(SidecarError::BadStructure(
            "audit chain file is empty".to_string(),
        ));
    }
    let mut buf: Vec<u8> = Vec::new();
    let mut base: u64 = file_len;
    loop {
        let take = base.min(AUDIT_TAIL_CHUNK as u64) as usize;
        let new_base = base - take as u64;
        let mut chunk = vec![0u8; take];
        let mut reader = file.try_clone().map_err(io_err)?;
        reader.seek(SeekFrom::Start(new_base)).map_err(io_err)?;
        reader.read_exact(&mut chunk).map_err(io_err)?;
        let mut next = Vec::with_capacity(chunk.len() + buf.len());
        next.extend_from_slice(&chunk);
        next.extend_from_slice(&buf);
        buf = next;
        base = new_base;

        match locate_tail(&buf, base)? {
            Some(tail) => return Ok(tail),
            None => {
                if base == 0 {
                    return Err(SidecarError::BadStructure(
                        "cannot locate last audit block".to_string(),
                    ));
                }
            }
        }
    }
}

fn is_ws(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r')
}

/// `buf[pos]` 是否为被转义的字符（前导连续反斜杠为奇数个）。
fn escaped_at(buf: &[u8], pos: usize) -> bool {
    let mut n = 0usize;
    let mut i = pos;
    while i > 0 && buf[i - 1] == b'\\' {
        n += 1;
        i -= 1;
    }
    n % 2 == 1
}

/// 在尾部缓冲 `buf`（文件偏移 `base`）中定位最后一个块。
///
/// 返回 `Ok(None)` = 缓冲不足以定位（需继续向前读）。
fn locate_tail(buf: &[u8], base: u64) -> Result<Option<Tail>, SidecarError> {
    // 1) 末尾跳空白 → 必须是 ']'。
    let mut e = buf.len();
    while e > 0 && is_ws(buf[e - 1]) {
        e -= 1;
    }
    if e == 0 {
        return if base == 0 {
            Err(SidecarError::BadStructure(
                "audit chain file has no JSON content".to_string(),
            ))
        } else {
            Ok(None)
        };
    }
    if buf[e - 1] != b']' {
        return Err(SidecarError::BadStructure(
            "audit chain file must end with ']'".to_string(),
        ));
    }
    let close_arr = e - 1;

    // 2) 跳过 ']' 前空白：'[' → 空数组；'}' → 尾块结尾；否则坏结构。
    let mut i = close_arr;
    while i > 0 && is_ws(buf[i - 1]) {
        i -= 1;
    }
    if i == 0 {
        return Ok(None);
    }
    match buf[i - 1] {
        b'[' => {
            // 只有顶层 `[` 才是空链；否则是在块内 `"operations": []` 处被截断的文件。
            if base != 0 || !buf[..i - 1].iter().all(|b| is_ws(*b)) {
                return Err(SidecarError::BadStructure(
                    "audit chain is truncated inside a block".to_string(),
                ));
            }
            return Ok(Some(Tail::EmptyArray {
                bracket_pos: base + (i - 1) as u64,
            }));
        }
        b'}' => {}
        _ => {
            return Err(SidecarError::BadStructure(
                "audit chain array tail is not a JSON object".to_string(),
            ));
        }
    }
    let close_obj = i - 1;

    // 3) 从尾块 '}' 反向括号匹配，找到最后一个块的 '{'（正确处理字符串与转义）。
    let mut depth: i64 = 0;
    let mut in_str = false;
    let mut p = close_obj as isize;
    while p >= 0 {
        let idx = p as usize;
        let b = buf[idx];
        if in_str {
            if b == b'"' && !escaped_at(buf, idx) {
                in_str = false;
            }
        } else {
            match b {
                b'"' => {
                    if !escaped_at(buf, idx) {
                        in_str = true;
                    }
                }
                b'}' => depth += 1,
                b'{' => {
                    depth -= 1;
                    if depth == 0 {
                        let start = idx;
                        // 块前非空白字符须为 '['（首块）或 ','（分隔符）。
                        let mut q = start;
                        while q > 0 && is_ws(buf[q - 1]) {
                            q -= 1;
                        }
                        if q == 0 {
                            return if base == 0 {
                                Err(SidecarError::BadStructure(
                                    "audit chain file missing '[' before first block".to_string(),
                                ))
                            } else {
                                Ok(None)
                            };
                        }
                        if !matches!(buf[q - 1], b'[' | b',') {
                            return Err(SidecarError::BadStructure(
                                "audit chain block boundary malformed".to_string(),
                            ));
                        }
                        let block: AuditBlock = serde_json::from_slice(&buf[start..=close_obj])
                            .map_err(|e| SidecarError::BadJson(e.to_string()))?;
                        return Ok(Some(Tail::LastBlock {
                            block,
                            block_end: base + close_obj as u64 + 1,
                        }));
                    }
                }
                _ => {}
            }
        }
        p -= 1;
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utc_timestamp_matches_python_gmtime() {
        // 与 Python `time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(s))` 逐字节对齐。
        assert_eq!(format_utc_timestamp(0), "1970-01-01T00:00:00");
        assert_eq!(format_utc_timestamp(1_700_000_000), "2023-11-14T22:13:20");
        assert_eq!(format_utc_timestamp(1_766_966_400), "2025-12-29T00:00:00");
        assert_eq!(format_utc_timestamp(1_798_502_400), "2026-12-29T00:00:00");
        assert_eq!(format_utc_timestamp(1_798_502_580), "2026-12-29T00:03:00");
        assert_eq!(format_utc_timestamp(1_709_251_199), "2024-02-29T23:59:59");
        assert_eq!(format_utc_timestamp(4_102_444_800), "2100-01-01T00:00:00");
        assert_eq!(format_utc_timestamp(32_503_680_000), "3000-01-01T00:00:00");
        assert_eq!(
            format_utc_timestamp(u64::MAX),
            "584554051223-11-09T07:00:15"
        );
    }

    #[test]
    fn escaped_at_parity() {
        let buf = br#"a\"b"#;
        assert!(escaped_at(buf, 2));
        let buf2 = br#"a\\"b"#;
        assert!(!escaped_at(buf2, 3));
    }
}
