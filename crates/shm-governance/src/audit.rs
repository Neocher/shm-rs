//! 审计链 BLAKE3 校验（TASK-20261224-27）。
//!
//! 纯核心（零 IO）：`compute_hash`/`verify_chain`/`trace_node` 只吃注入的迭代器，
//! 内存 O(单 block)。canonical JSON 序列化逐字节复刻 Python `json.dumps` 的
//! `sort_keys=True` + 默认分隔符 `", "`/`": "` + `ensure_ascii` 不对称
//! （ops `False` 原样、stats `True` 转义 `\uXXXX`）。

use std::fmt::Write as _;

use serde::Deserialize;

/// 操作类型（对齐 Python `AuditOperation.op_type ∈ {create,update,delete}`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OpType {
    Create,
    Update,
    Delete,
}

impl OpType {
    pub fn as_str(self) -> &'static str {
        match self {
            OpType::Create => "create",
            OpType::Update => "update",
            OpType::Delete => "delete",
        }
    }
}

/// 单操作记录。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct AuditOperation {
    pub op_type: OpType,
    pub node_id: String,
    #[serde(default)]
    pub old_value: Option<String>,
    #[serde(default)]
    pub new_value: Option<String>,
    #[serde(default)]
    pub reason: String,
}

/// 区块统计（`{created,updated,deleted,before_size,after_size}`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub struct BlockStats {
    pub created: u64,
    pub updated: u64,
    pub deleted: u64,
    pub before_size: u64,
    pub after_size: u64,
}

/// 审计区块。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct AuditBlock {
    pub prev_hash: String,
    pub operations: Vec<AuditOperation>,
    pub timestamp: String,
    pub stats: BlockStats,
    pub hash: String,
}

/// 外部锚点（来自 M0 `audit_chain_summary.json`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainAnchor {
    pub block_count: usize,
    pub last_hash: String,
    pub first_hash: Option<String>,
}

/// 解析错误（流式读取坏 JSON 时产生）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError(String);

impl ParseError {
    pub fn new(msg: impl Into<String>) -> Self {
        ParseError(msg.into())
    }

    pub fn message(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for ParseError {}

/// 篡改类别。
///
/// 设计 §2.1 固定两变体（HashMismatch/PrevLinkMismatch）；此处增 `ParseFailure`
/// 以承载 §9 要求的「坏 JSON → 报 parse 失败」，属必要增补。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TamperKind {
    HashMismatch,
    PrevLinkMismatch,
    ParseFailure,
}

/// 校验报告。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyReport {
    pub chain_verified: bool,
    pub block_count: usize,
    pub first_hash: Option<String>,
    pub last_hash: Option<String>,
    pub tamper: Option<(usize, TamperKind)>,
}

/// 节点追溯结果（对齐 `/memories/audit/{node_id}` 响应体）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditTrace {
    pub node_id: String,
    pub operations: Vec<AuditOperation>,
    pub chain_verified: bool,
    pub total_blocks: usize,
}

/// blake3 十六进制（64 位小写 hex）。
fn blake3_hex(data: &[u8]) -> String {
    blake3::hash(data).to_string()
}

/// 复刻 Python `json.dumps` 的字符串转义（含 `"`/`\`/控制符/非 ASCII）。
///
/// `ensure_ascii=true`：非 ASCII（及 0x7f）→ `\uXXXX`，>0xFFFF → 代理对；
/// `ensure_ascii=false`：仅控制符 <0x20 转义，非 ASCII 原样输出（UTF-8）。
pub fn json_escape_string(s: &str, ensure_ascii: bool) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        let cp = c as u32;
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            _ if ensure_ascii && !(0x20..0x7f).contains(&cp) => {
                if cp > 0xFFFF {
                    let v = cp - 0x10000;
                    let hi = 0xD800 + (v >> 10);
                    let lo = 0xDC00 + (v & 0x3FF);
                    let _ = write!(out, "\\u{hi:04x}\\u{lo:04x}");
                } else {
                    let _ = write!(out, "\\u{cp:04x}");
                }
            }
            _ if cp < 0x20 => {
                let _ = write!(out, "\\u{cp:04x}");
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn json_opt(s: &Option<String>, ensure_ascii: bool) -> String {
    match s {
        Some(v) => json_escape_string(v, ensure_ascii),
        None => "null".to_string(),
    }
}

/// 精确对齐 Python `json.dumps(ops, sort_keys=True, ensure_ascii=False)`。
pub fn canonical_ops_json(ops: &[AuditOperation]) -> String {
    let mut parts = Vec::with_capacity(ops.len());
    for op in ops {
        parts.push(format!(
            "{{\"new_value\": {}, \"node_id\": {}, \"old_value\": {}, \"op_type\": {}, \"reason\": {}}}",
            json_opt(&op.new_value, false),
            json_escape_string(&op.node_id, false),
            json_opt(&op.old_value, false),
            json_escape_string(op.op_type.as_str(), false),
            json_escape_string(&op.reason, false),
        ));
    }
    format!("[{}]", parts.join(", "))
}

/// 精确对齐 Python `json.dumps(stats, sort_keys=True)`（ensure_ascii 默认 True，
/// 但 stats 五字段均为整数，无字符串故不受影响）。
pub fn canonical_stats_json(stats: &BlockStats) -> String {
    format!(
        "{{\"after_size\": {}, \"before_size\": {}, \"created\": {}, \"deleted\": {}, \"updated\": {}}}",
        stats.after_size, stats.before_size, stats.created, stats.deleted, stats.updated
    )
}

/// `blake3(prev_hash + ops_hash + stats_hash + timestamp)`。
pub fn compute_hash(
    prev_hash: &str,
    ops: &[AuditOperation],
    stats: &BlockStats,
    timestamp: &str,
) -> String {
    let ops_hash = blake3_hex(canonical_ops_json(ops).as_bytes());
    let stats_hash = blake3_hex(canonical_stats_json(stats).as_bytes());
    let data = format!("{prev_hash}{ops_hash}{stats_hash}{timestamp}");
    blake3_hex(data.as_bytes())
}

/// 逐块重算 + prev 链式校验 + 外部锚点（可选）。
pub fn verify_chain(
    blocks: impl Iterator<Item = Result<AuditBlock, ParseError>>,
    anchor: Option<&ChainAnchor>,
) -> VerifyReport {
    let genesis = "0".repeat(64);
    let mut block_count = 0usize;
    let mut first_hash: Option<String> = None;
    let mut last_hash: Option<String> = None;
    let mut prev_hash: Option<String> = None;

    for (i, item) in blocks.enumerate() {
        let block = match item {
            Ok(b) => b,
            Err(_) => {
                return VerifyReport {
                    chain_verified: false,
                    block_count: block_count + 1,
                    first_hash,
                    last_hash,
                    tamper: Some((i, TamperKind::ParseFailure)),
                };
            }
        };
        block_count += 1;

        if i == 0 {
            first_hash = Some(block.hash.clone());
            // genesis 前置哈希必须为 "0"*64（孔明拍板：堵 genesis 移除）。
            if block.prev_hash != genesis {
                return VerifyReport {
                    chain_verified: false,
                    block_count,
                    first_hash,
                    last_hash: Some(block.hash.clone()),
                    tamper: Some((i, TamperKind::PrevLinkMismatch)),
                };
            }
        } else if Some(block.prev_hash.as_str()) != prev_hash.as_deref() {
            return VerifyReport {
                chain_verified: false,
                block_count,
                first_hash,
                last_hash: Some(block.hash.clone()),
                tamper: Some((i, TamperKind::PrevLinkMismatch)),
            };
        }

        let recomputed = compute_hash(
            &block.prev_hash,
            &block.operations,
            &block.stats,
            &block.timestamp,
        );
        if recomputed != block.hash {
            return VerifyReport {
                chain_verified: false,
                block_count,
                first_hash,
                last_hash: Some(block.hash.clone()),
                tamper: Some((i, TamperKind::HashMismatch)),
            };
        }

        prev_hash = Some(block.hash.clone());
        last_hash = Some(block.hash.clone());
    }

    let mut chain_verified = block_count > 0;
    if let Some(a) = anchor {
        if block_count != a.block_count {
            chain_verified = false;
        }
        if last_hash.as_deref() != Some(a.last_hash.as_str()) {
            chain_verified = false;
        }
        if let Some(fh) = &a.first_hash
            && first_hash.as_deref() != Some(fh.as_str())
        {
            chain_verified = false;
        }
    }

    VerifyReport {
        chain_verified,
        block_count,
        first_hash,
        last_hash,
        tamper: None,
    }
}

/// 回溯某节点跨块的全部变更，保序（块内序 + 块间序）。
pub fn trace_node(blocks: impl Iterator<Item = AuditBlock>, node_id: &str) -> Vec<AuditOperation> {
    let mut out = Vec::new();
    for block in blocks {
        for op in block.operations {
            if op.node_id == node_id {
                out.push(op);
            }
        }
    }
    out
}
