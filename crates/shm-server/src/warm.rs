//! R9-12：启动预热（bind 前 1 次只读 `vector_search_dense(q0, k=10)`）。
//!
//! - query 向量取 `snapshots/vector_corpus.json` 的 `queries[0].vector`（hex f32le，512 维）。
//! - **fail-open**：读快照失败 / 解码失败 / 维度不符 / search 报错 / 空结果 → `WarmOutcome::Skipped`
//!   （只打日志，不 panic、不阻断启动）。
//! - 日志恒含 `ef_search={}` 与耗时 `ms`（`log_outcome`）。
//! - 只读（`&self` helper）；调用点在 `serve` 前同步执行，不与请求并发。

use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Instant;

use shm_store_overgraph::OverGraphStore;

/// q0 预热向量维度（对齐 `snapshots/vector_corpus.json` `dim`）。
pub const WARM_DIM: usize = 512;

/// 预热查询的 top-k（与检索真路径同量级；结果不消费，只把 HNSW 图/页缓存从冷拉起）。
pub const WARM_TOP_K: usize = 10;

/// 默认快照路径：仓根 `snapshots/vector_corpus.json`（`crates/shm-server` 上溯两级）。
pub fn default_corpus_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../snapshots/vector_corpus.json")
}

/// hex（f32 little-endian）→ `Vec<f32>`。hex 长度非 8 的倍数 / 非十六进制 → `Err`。
pub fn decode_f32le_hex(hex: &str) -> Result<Vec<f32>, String> {
    let hex = hex.trim();
    if !hex.len().is_multiple_of(8) {
        return Err(format!(
            "hex length {} is not a multiple of 8 (f32 little-endian)",
            hex.len()
        ));
    }
    let bytes = hex.as_bytes();
    let mut out = Vec::with_capacity(hex.len() / 8);
    let mut i = 0;
    while i < bytes.len() {
        let mut chunk = [0u8; 4];
        for (j, slot) in chunk.iter_mut().enumerate() {
            let hi = (bytes[i + j * 2] as char)
                .to_digit(16)
                .ok_or_else(|| format!("non-hex character at byte {}", i + j * 2))?;
            let lo = (bytes[i + j * 2 + 1] as char)
                .to_digit(16)
                .ok_or_else(|| format!("non-hex character at byte {}", i + j * 2 + 1))?;
            *slot = ((hi << 4) | lo) as u8;
        }
        out.push(f32::from_le_bytes(chunk));
        i += 8;
    }
    Ok(out)
}

/// 从 `vector_corpus.json` 文本取出**第一条 query** 的 hex 向量字符串（`queries[0].vector`）。
///
/// 冻结快照纯文本扫描（零 serde 依赖，`shm-server` 的 `[dependencies]` 不变）：
/// 先定位 `"queries"`，再在其后找第一个 `"vector": "<hex>"`。
fn first_query_hex(text: &str) -> Option<&str> {
    let qidx = text.find("\"queries\"")?;
    let rest = &text[qidx..];
    let vidx = rest.find("\"vector\"")?;
    let after = &rest[vidx + "\"vector\"".len()..];
    let colon = after.find(':')?;
    let after = &after[colon + 1..];
    let q1 = after.find('"')?;
    let after = &after[q1 + 1..];
    let q2 = after.find('"')?;
    Some(&after[..q2])
}

/// 读取 `vector_corpus.json` 的 q0 向量并校验维度/有限性。
pub fn load_first_query_vector(path: &Path) -> Result<Vec<f32>, String> {
    let mut f = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut text = String::new();
    f.read_to_string(&mut text)
        .map_err(|e| format!("read {}: {e}", path.display()))?;
    let hex = first_query_hex(&text).ok_or_else(|| "queries[0].vector missing".to_string())?;
    let vec = decode_f32le_hex(hex)?;
    if vec.len() != WARM_DIM {
        return Err(format!("q0 dimension {} != expected {WARM_DIM}", vec.len()));
    }
    if !vec.iter().all(|x| x.is_finite()) {
        return Err("q0 vector contains non-finite component".to_string());
    }
    Ok(vec)
}

/// 预热结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WarmOutcome {
    /// 预热成功（`hits` = 返回条数；`ms` = search 耗时）。
    Warmed { hits: usize, ms: u128 },
    /// 跳过（原因：快照缺/解码失败/空库/引擎报错）；启动继续。
    Skipped { reason: String, ms: u128 },
}

impl WarmOutcome {
    /// 是否预热成功。
    pub fn is_warmed(&self) -> bool {
        matches!(self, WarmOutcome::Warmed { .. })
    }
}

/// 预热：解码 q0 → `store.vector_search_dense(&q, WARM_TOP_K, None)` 一次（只读）。
///
/// 任何失败 / 空结果 → [`WarmOutcome::Skipped`]（fail-open，不 panic、不阻断启动）。
pub fn warm_vector_search(store: &OverGraphStore, corpus_path: &Path) -> WarmOutcome {
    let t0 = Instant::now();
    let q = match load_first_query_vector(corpus_path) {
        Ok(q) => q,
        Err(e) => {
            return WarmOutcome::Skipped {
                reason: e,
                ms: t0.elapsed().as_millis(),
            };
        }
    };
    match store.vector_search_dense(&q, WARM_TOP_K, None) {
        Ok(hits) if !hits.is_empty() => WarmOutcome::Warmed {
            hits: hits.len(),
            ms: t0.elapsed().as_millis(),
        },
        Ok(_) => WarmOutcome::Skipped {
            reason: "no vectors (empty result)".to_string(),
            ms: t0.elapsed().as_millis(),
        },
        Err(e) => WarmOutcome::Skipped {
            reason: format!("vector search failed: {e}"),
            ms: t0.elapsed().as_millis(),
        },
    }
}

/// 预热启动日志文本（恒含 `ef_search={}` 与耗时 `ms`）。
pub fn format_outcome(outcome: &WarmOutcome, ef_search: usize) -> String {
    match outcome {
        WarmOutcome::Warmed { hits, ms } => format!(
            "shm-server warm: vector_search(ef_search={ef_search}) done in {ms}ms (hits={hits})"
        ),
        WarmOutcome::Skipped { reason, ms } => {
            format!("shm-server warm: skipped in {ms}ms (ef_search={ef_search}, {reason})")
        }
    }
}

/// 预热启动日志（打印 [`format_outcome`]；恒含 `ef_search={}` 与耗时 `ms`）。
pub fn log_outcome(outcome: &WarmOutcome, ef_search: usize) {
    eprintln!("{}", format_outcome(outcome, ef_search));
}
