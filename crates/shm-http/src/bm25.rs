//! R9-7：检索 BM25 内存倒排通道（`crates/shm-http/src/bm25.rs`）。
//!
//! - [`Bm25Index`]：纯算法（零 store 耦合）—— tokenize + 倒排 postings + IDF + Okapi BM25 打分；
//!   只存 token 统计（`docs` 只留 term 列表与 doc_len，不复制 content 全文）。
//! - [`build_bm25_index`]：分页读 `EpisodeNode`（`get_nodes_by_label_page`，1024/页）建索引。
//! - [`tokenize`]：ASCII 字母数字连续段 `to_lowercase()`；CJK 连续段字符 bigram
//!   （单字 CJK 段退化为 1-gram）；混合文本两段分别处理；空 token 丢弃（漂移 D1）。
//! - `add(id, content)` = **upsert**（先删旧再插新）；空/纯空白 content 等价 `remove(id)`；
//!   同 content 重放幂等。
//! - `query` 排序：score 降序 + node_id 升序（确定性），partial top-k（`BinaryHeap` 容量 top_k）。
//! - `RwLock` 中毒统一 `unwrap_or_else(|p| p.into_inner())`（由使用方负责）。
//! - 漂移 D-token-cap：单文档 token 上限 2000（`BM25_MAX_DOC_TOKENS`，超长截断；实测 82.6k
//!   文档规模 postings 估算 ~985MB > 400MB 触发，见交付报告的实测数字）。

use std::cmp::Ordering;
use std::collections::{BTreeSet, BinaryHeap, HashMap};
use std::sync::{Arc, RwLock};

use shm_retrieval::Candidate;
use shm_store::{NodeLabel, PropValue, StoreError};
use shm_store_overgraph::OverGraphStore;

/// BM25 通道候选深度默认值（复用 `retrieval.fusion_bm25_topk` 的默认 100）。
pub const DEFAULT_BM25_TOPK: usize = 100;
/// Okapi BM25 词频饱和参数默认值。
pub const DEFAULT_BM25_K1: f64 = 1.2;
/// Okapi BM25 文档长度归一参数默认值。
pub const DEFAULT_BM25_B: f64 = 0.75;
/// 启动建索引分页大小。
const BUILD_PAGE_LIMIT: usize = 1024;
/// D-token-cap（孔明硬要求 2）：单文档索引 token 上限（取前 2000 token）——
/// 实测 82.6k 文档规模 postings 估算内存 ~985MB（> 400MB）触发，作为长文档最坏情况兜底。
pub const BM25_MAX_DOC_TOKENS: usize = 2000;

/// BM25 通道配置（`bm25_enabled` / `bm25_k1` / `bm25_b` + 复用 `fusion_bm25_topk`）。
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bm25Config {
    /// 开关：`false` → 不建索引、不注入（bm25 通道空 = 现状零回归）。
    pub enabled: bool,
    /// BM25 k1（词频饱和）。
    pub k1: f64,
    /// BM25 b（文档长度归一，∈ [0, 1]）。
    pub b: f64,
    /// BM25 通道候选深度（`query` 截断到该值）。
    pub top_k: usize,
}

impl Default for Bm25Config {
    fn default() -> Self {
        Self {
            enabled: true,
            k1: DEFAULT_BM25_K1,
            b: DEFAULT_BM25_B,
            top_k: DEFAULT_BM25_TOPK,
        }
    }
}

/// 索引统计快照（启动日志 / 实测报告用）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Bm25Stats {
    /// 已索引文档数（`total_docs`）。
    pub total_docs: usize,
    /// 词表大小（postings 的 term 数）。
    pub terms: usize,
    /// postings 条目数（`Σ_term df(term)`）。
    pub postings_entries: usize,
    /// token 总数（`total_tokens`）。
    pub total_tokens: u64,
    /// 估算内存字节数（近似值，见 [`Bm25Index::estimated_memory_bytes`]）。
    pub estimated_bytes: usize,
}

/// 是否 CJK 字符（汉字统一表意 / 扩展 A / 兼容表意 / 扩展 B+ / 假名 / 谚文）。
fn is_cjk(c: char) -> bool {
    let u = c as u32;
    matches!(
        u,
        0x3400..=0x4DBF
            | 0x4E00..=0x9FFF
            | 0xF900..=0xFAFF
            | 0x20000..=0x2FA1F
            | 0x3040..=0x30FF
            | 0xAC00..=0xD7AF
    )
}

/// tokenizer（漂移 D1）：ASCII 字母数字连续段小写；CJK 连续段字符 bigram（单字退化为 1-gram）；
/// 混合文本两段分别处理；非 ASCII 字母数字 / 非 CJK 字符（标点、空白等）作分隔符；空 token 丢弃。
pub fn tokenize(text: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut ascii: String = String::new();
    let mut cjk: Vec<char> = Vec::new();

    fn flush_ascii(buf: &mut String, out: &mut Vec<String>) {
        if !buf.is_empty() {
            out.push(std::mem::take(buf));
        }
    }
    fn flush_cjk(buf: &mut Vec<char>, out: &mut Vec<String>) {
        match buf.len() {
            0 => {}
            1 => out.push(buf[0].to_string()),
            _ => {
                for w in buf.windows(2) {
                    let mut s = String::with_capacity(8);
                    s.push(w[0]);
                    s.push(w[1]);
                    out.push(s);
                }
            }
        }
        buf.clear();
    }

    for c in text.chars() {
        if c.is_ascii_alphanumeric() {
            flush_cjk(&mut cjk, &mut out);
            ascii.push(c.to_ascii_lowercase());
        } else if is_cjk(c) {
            flush_ascii(&mut ascii, &mut out);
            cjk.push(c);
        } else {
            flush_ascii(&mut ascii, &mut out);
            flush_cjk(&mut cjk, &mut out);
        }
    }
    flush_ascii(&mut ascii, &mut out);
    flush_cjk(&mut cjk, &mut out);
    out.retain(|t| !t.is_empty());
    out
}

/// 单文档索引条目（只存 length + 去重 term 列表，不复制原文）。
#[derive(Debug, Clone, Default)]
struct DocEntry {
    doc_len: u32,
    terms: Vec<String>,
}

/// 内存倒排索引（`Send + Sync`；`docs`/`postings`/`df` 三表 + 维护式 `total_docs`/`total_tokens`）。
#[derive(Debug, Clone)]
pub struct Bm25Index {
    docs: HashMap<String, DocEntry>,
    postings: HashMap<String, HashMap<String, u32>>,
    df: HashMap<String, u32>,
    total_docs: usize,
    total_tokens: u64,
    k1: f64,
    b: f64,
}

impl Default for Bm25Index {
    fn default() -> Self {
        Self::new(DEFAULT_BM25_K1, DEFAULT_BM25_B)
    }
}

impl Bm25Index {
    /// 新建空索引（k1/b 默认取 [`DEFAULT_BM25_K1`] / [`DEFAULT_BM25_B`]）。
    pub fn new(k1: f64, b: f64) -> Self {
        Self {
            docs: HashMap::new(),
            postings: HashMap::new(),
            df: HashMap::new(),
            total_docs: 0,
            total_tokens: 0,
            k1,
            b,
        }
    }

    /// 已索引文档数。
    pub fn total_docs(&self) -> usize {
        self.total_docs
    }

    /// 平均文档长度（`total_tokens / total_docs`；空索引 = 0）。
    pub fn avgdl(&self) -> f64 {
        if self.total_docs == 0 {
            0.0
        } else {
            self.total_tokens as f64 / self.total_docs as f64
        }
    }

    /// 词表大小（postings term 数）。
    pub fn terms_len(&self) -> usize {
        self.postings.len()
    }

    /// 某 term 的文档频率（`df`；缺省 0）。
    pub fn df(&self, term: &str) -> u32 {
        self.df.get(term).copied().unwrap_or(0)
    }

    /// 是否含该文档。
    pub fn contains(&self, id: &str) -> bool {
        self.docs.contains_key(id)
    }

    /// 索引统计快照。
    pub fn stats(&self) -> Bm25Stats {
        let postings_entries: usize = self.postings.values().map(HashMap::len).sum();
        Bm25Stats {
            total_docs: self.total_docs,
            terms: self.postings.len(),
            postings_entries,
            total_tokens: self.total_tokens,
            estimated_bytes: self.estimated_memory_bytes(),
        }
    }

    /// 估算内存字节数（近似：HashMap 条目 + 字符串字节；不追求精确 RSS）。
    ///
    /// 估算口径：`docs`（key + DocEntry 头 + terms 的 String 头 + term 字节）、
    /// `postings`（term 字节 + 每 doc 键/值 ~40B）、`df`（term 字节 + 8B），
    /// 再加 ~25% HashMap 负载余量。
    pub fn estimated_memory_bytes(&self) -> usize {
        const HASH_HEADER: usize = 24;
        const MAP_ENTRY_OVERHEAD: usize = 24;
        let mut bytes = 0usize;
        for (id, entry) in &self.docs {
            bytes += id.len() + HASH_HEADER + MAP_ENTRY_OVERHEAD + 8;
            for t in &entry.terms {
                bytes += t.len() + HASH_HEADER;
            }
        }
        for (term, plist) in &self.postings {
            bytes += term.len() + HASH_HEADER + MAP_ENTRY_OVERHEAD;
            for id in plist.keys() {
                bytes += id.len() + HASH_HEADER + 4 + MAP_ENTRY_OVERHEAD;
            }
        }
        for term in self.df.keys() {
            bytes += term.len() + 8 + MAP_ENTRY_OVERHEAD;
        }
        // HashMap 负载余量（~25%）。
        bytes + bytes / 4
    }

    /// 移除文档（不存在 → `false`，幂等）。
    pub fn remove(&mut self, id: &str) -> bool {
        let Some(entry) = self.docs.remove(id) else {
            return false;
        };
        for term in &entry.terms {
            let drop_postings = if let Some(plist) = self.postings.get_mut(term) {
                plist.remove(id);
                plist.is_empty()
            } else {
                false
            };
            if drop_postings {
                self.postings.remove(term);
            }
            let drop_df = if let Some(df) = self.df.get_mut(term) {
                if *df > 0 {
                    *df -= 1;
                }
                *df == 0
            } else {
                false
            };
            if drop_df {
                self.df.remove(term);
            }
        }
        self.total_docs = self.total_docs.saturating_sub(1);
        self.total_tokens = self.total_tokens.saturating_sub(entry.doc_len as u64);
        true
    }

    /// **upsert**：`id` 已存在 → 先移除旧 postings/df/doc_len/total_docs 再插入新文档；
    /// 空 / 纯空白（或 tokenize 后无 token）content → 等价 `remove(id)`，不索引。
    /// 同 content 重放幂等（total_docs / df / avgdl 不变）。
    pub fn add(&mut self, id: &str, content: &str) {
        if self.docs.contains_key(id) {
            self.remove(id);
        }
        let mut tokens = tokenize(content);
        // D-token-cap：单文档最多索引前 [`BM25_MAX_DOC_TOKENS`] 个 token（长文档兜底）。
        if tokens.len() > BM25_MAX_DOC_TOKENS {
            tokens.truncate(BM25_MAX_DOC_TOKENS);
        }
        if tokens.is_empty() {
            return;
        }
        let mut tf: HashMap<String, u32> = HashMap::new();
        for t in &tokens {
            *tf.entry(t.clone()).or_insert(0) += 1;
        }
        let mut terms: Vec<String> = Vec::with_capacity(tf.len());
        let doc_len = tokens.len() as u32;
        for (term, count) in tf {
            self.postings
                .entry(term.clone())
                .or_default()
                .insert(id.to_string(), count);
            *self.df.entry(term.clone()).or_insert(0) += 1;
            terms.push(term);
        }
        terms.sort();
        self.docs
            .insert(id.to_string(), DocEntry { doc_len, terms });
        self.total_docs += 1;
        self.total_tokens += doc_len as u64;
    }

    /// BM25 查询：返回至多 `top_k` 个候选（score 降序 + node_id 升序，确定性）。
    ///
    /// - 空 query / 无 token / `top_k == 0` / 空索引 → 空。
    /// - IDF = `ln((N - df + 0.5)/(df + 0.5) + 1)`，负值 clamp 到 0（本公式恒 > 0，仍显式 clamp）。
    /// - 命中任一 query term 的文档即入候选（分可因 IDF 为 0 而等于 0，不静默丢）。
    pub fn query(&self, query: &str, top_k: usize) -> Vec<Candidate> {
        if top_k == 0 || self.total_docs == 0 {
            return Vec::new();
        }
        let q_terms: BTreeSet<String> = tokenize(query).into_iter().collect();
        if q_terms.is_empty() {
            return Vec::new();
        }
        let n = self.total_docs as f64;
        let avgdl = self.avgdl();
        // 所有已索引文档都有 ≥1 token → avgdl > 0；仍防御性兜底。
        let avgdl = if avgdl > 0.0 { avgdl } else { 1.0 };
        let mut scores: HashMap<&str, f64> = HashMap::new();
        for term in &q_terms {
            let Some(plist) = self.postings.get(term) else {
                continue;
            };
            let df = self.df.get(term).copied().unwrap_or(0) as f64;
            let idf = (((n - df + 0.5) / (df + 0.5)) + 1.0).ln().max(0.0);
            for (doc_id, &tf) in plist {
                let dl = self.docs.get(doc_id).map(|d| d.doc_len).unwrap_or(0) as f64;
                let tf = tf as f64;
                let denom = tf + self.k1 * (1.0 - self.b + self.b * dl / avgdl);
                let s = idf * (tf * (self.k1 + 1.0)) / denom;
                *scores.entry(doc_id.as_str()).or_insert(0.0) += s;
            }
        }
        if scores.is_empty() {
            return Vec::new();
        }
        // partial top-k：容量 top_k 的堆，`Greater` = 更差（分更低；同分 node_id 更大），
        // 满则 `pop()` 丢最差项（避免全量排序）。弹出顺序 = 最差 → 最优，最后 reverse。
        let mut heap: BinaryHeap<HeapEntry> = BinaryHeap::with_capacity(top_k + 1);
        for (node_id, score) in scores {
            heap.push(HeapEntry {
                score,
                node_id: node_id.to_string(),
            });
            if heap.len() > top_k {
                heap.pop();
            }
        }
        let mut out: Vec<Candidate> = Vec::with_capacity(heap.len());
        while let Some(e) = heap.pop() {
            out.push(Candidate {
                node_id: e.node_id,
                score: e.score,
            });
        }
        out.reverse();
        out
    }
}

/// partial top-k 堆条目：`Greater` = 更差（score 更低；同分 node_id 更大 → 先被 `pop` 丢弃）。
/// 这样 max-heap 满员时 `pop()` 丢弃最差项，保留 `top_k` 个最优（分高 / 同分 id 小）。
#[derive(Debug, Clone, PartialEq)]
struct HeapEntry {
    score: f64,
    node_id: String,
}

impl Eq for HeapEntry {}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| self.node_id.cmp(&other.node_id))
    }
}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// 启动建索引（默认 k1/b）：分页读 `EpisodeNode`（`content` 为 `PropValue::Str`）。
///
/// `content` 缺失 / 空 / 纯空白 → 跳过（空文档永不索引）。读失败（store 关闭/读错）→ `Err`，
/// 调用方按 P4 fail-open 决定（WARNING + 空索引）。
pub fn build_bm25_index(store: &OverGraphStore) -> Result<Bm25Index, StoreError> {
    build_bm25_index_with(store, DEFAULT_BM25_K1, DEFAULT_BM25_B)
}

/// 同 [`build_bm25_index`]，显式指定 `k1`/`b`（配置覆盖用）。
pub fn build_bm25_index_with(
    store: &OverGraphStore,
    k1: f64,
    b: f64,
) -> Result<Bm25Index, StoreError> {
    let mut index = Bm25Index::new(k1, b);
    let mut after: Option<u64> = None;
    loop {
        let (nodes, next) =
            store.get_nodes_by_label_page(NodeLabel::EpisodeNode, BUILD_PAGE_LIMIT, after)?;
        for (key, props) in nodes {
            if let Some(PropValue::Str(content)) = props.get("content") {
                index.add(&key, content);
            }
        }
        match next {
            Some(cursor) => after = Some(cursor),
            None => break,
        }
    }
    Ok(index)
}

/// R9-7（P3/P4）：按配置构造共享索引（`main.rs` 启动路径用）。
///
/// - `cfg.enabled == false` → 不建索引、返回 `None`（bm25 通道空 = 现状零回归）。
/// - build 失败（store 关闭/读错）→ **fail-open**：`eprintln!` WARNING + 返回空索引
///   （不 abort 启动；bm25 通道贡献 0）。
pub fn build_bm25_index_for_config(
    store: &OverGraphStore,
    cfg: &Bm25Config,
) -> Option<Arc<RwLock<Bm25Index>>> {
    if !cfg.enabled {
        return None;
    }
    let built = match build_bm25_index_with(store, cfg.k1, cfg.b) {
        Ok(index) => index,
        Err(e) => {
            eprintln!(
                "shm-server bm25: WARNING build failed: {e}; continuing with empty bm25 index"
            );
            Bm25Index::new(cfg.k1, cfg.b)
        }
    };
    Some(Arc::new(RwLock::new(built)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn set(tokens: Vec<String>) -> BTreeSet<String> {
        tokens.into_iter().collect()
    }

    // 1. 英文分词：大小写 + 标点切分。
    #[test]
    fn tokenize_english_lowercases_and_splits_on_punctuation() {
        assert_eq!(
            set(tokenize("Hello, World!")),
            BTreeSet::from(["hello".to_string(), "world".to_string()])
        );
        assert_eq!(
            tokenize("Hello, World!"),
            vec!["hello".to_string(), "world".to_string()]
        );
    }

    // 2. 中文 bigram；单字 CJK 段退化为 1-gram。
    #[test]
    fn tokenize_cjk_bigrams_and_single_char_fallback() {
        assert_eq!(
            set(tokenize("自然语言")),
            BTreeSet::from(["自然".to_string(), "然语".to_string(), "语言".to_string()])
        );
        assert_eq!(tokenize("中"), vec!["中".to_string()]);
        // 标点会断开 CJK 段：两段各自 bigram，不跨标点。
        assert_eq!(
            tokenize("自然，语言"),
            vec!["自然".to_string(), "语言".to_string()]
        );
        // 三字段 → 两个重叠 bigram。
        assert_eq!(
            tokenize("中国人"),
            vec!["中国".to_string(), "国人".to_string()]
        );
    }

    // 3. 混合文本：ASCII 段与 CJK 段分别处理。
    #[test]
    fn tokenize_mixed_text() {
        assert_eq!(
            tokenize("Hello 世界"),
            vec!["hello".to_string(), "世界".to_string()]
        );
        assert_eq!(
            tokenize("abc 中国 xyz"),
            vec!["abc".to_string(), "中国".to_string(), "xyz".to_string()]
        );
    }

    // 4. 空 query → 空结果；空/空白 content 不索引。
    #[test]
    fn empty_query_and_blank_content() {
        let mut idx = Bm25Index::default();
        idx.add("d1", "hello world");
        assert!(idx.query("", 10).is_empty());
        assert!(idx.query("   ,.! ", 10).is_empty());
        idx.add("d2", "   \t\n  ");
        assert_eq!(idx.total_docs(), 1, "空白 content 不索引");
        assert!(!idx.contains("d2"));
        // 未知 term 不命中。
        assert!(idx.query("zzz", 10).is_empty());
    }

    // 5. tf/df/IDF 数值正确性：3 个已知 doc 手算 BM25 分数（python 对拍）。
    #[test]
    fn bm25_scores_match_hand_computed() {
        let mut idx = Bm25Index::new(1.2, 0.75);
        idx.add("d1", "alpha beta beta"); // dl=3, tf(alpha)=1, tf(beta)=2
        idx.add("d2", "alpha gamma"); // dl=2, tf(alpha)=1
        idx.add("d3", "delta"); // dl=1
        assert_eq!(idx.total_docs(), 3);
        assert!((idx.avgdl() - 2.0).abs() < 1e-12);
        assert_eq!(idx.df("alpha"), 2);
        assert_eq!(idx.df("beta"), 1);

        let q = idx.query("alpha", 10);
        assert_eq!(q.len(), 2);
        assert_eq!(q[0].node_id, "d2");
        assert!(
            (q[0].score - 0.47000362924573563).abs() < 1e-9,
            "d2={}",
            q[0].score
        );
        assert_eq!(q[1].node_id, "d1");
        assert!(
            (q[1].score - 0.39019169220400696).abs() < 1e-9,
            "d1={}",
            q[1].score
        );

        let q = idx.query("beta", 10);
        assert_eq!(q.len(), 1);
        assert_eq!(q[0].node_id, "d1");
        assert!(
            (q[0].score - 1.1823695104798893).abs() < 1e-9,
            "d1={}",
            q[0].score
        );

        let q = idx.query("alpha beta", 10);
        assert_eq!(q.len(), 2);
        assert_eq!(q[0].node_id, "d1");
        assert!(
            (q[0].score - 1.5725612026838962).abs() < 1e-9,
            "d1={}",
            q[0].score
        );
        assert_eq!(q[1].node_id, "d2");
        assert!(
            (q[1].score - 0.47000362924573563).abs() < 1e-9,
            "d2={}",
            q[1].score
        );
    }

    // 6. k1/b 生效：b=0 与 b=0.75 对长文档打分不同。
    #[test]
    fn k1_b_params_affect_score() {
        let long = format!("apple {}", "filler ".repeat(50));
        let mut idx_b0 = Bm25Index::new(1.2, 0.0);
        idx_b0.add("short", "apple");
        idx_b0.add("long", &long);
        let mut idx_b075 = Bm25Index::new(1.2, 0.75);
        idx_b075.add("short", "apple");
        idx_b075.add("long", &long);

        let s0 = |idx: &Bm25Index, id: &str| {
            idx.query("apple", 10)
                .into_iter()
                .find(|c| c.node_id == id)
                .map(|c| c.score)
                .unwrap()
        };
        // b=0 → 长度不归一：short 与 long 同 tf → 同分。
        assert!((s0(&idx_b0, "short") - s0(&idx_b0, "long")).abs() < 1e-12);
        // b=0.75 → 长文档被长度归一下压。
        assert!(s0(&idx_b075, "long") < s0(&idx_b075, "short"));
        // short 的 b 值无影响（dl == avgdl？不假定；只断言 b 改变时 long 变小）。
        assert!(s0(&idx_b075, "long") < s0(&idx_b0, "long"));
    }

    // 7. top_k 截断 + 确定性排序（score 降序 + node_id 升序 tie-break）。
    #[test]
    fn top_k_truncation_and_deterministic_tie_break() {
        let mut idx = Bm25Index::default();
        // 两个同分（同内容）文档 + 一个更高分文档。
        idx.add("b", "apple");
        idx.add("a", "apple");
        idx.add("c", "apple apple");
        let all = idx.query("apple", 10);
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].node_id, "c", "tf 更高者第一");
        assert_eq!(all[1].node_id, "a", "同分 tie-break：node_id 升序");
        assert_eq!(all[2].node_id, "b");

        let top1 = idx.query("apple", 1);
        assert_eq!(top1.len(), 1);
        assert_eq!(top1[0].node_id, "c");
        // top_k=2 且同分二选一 → 选 node_id 更小的 a。
        let top_a = idx.query("apple", 2);
        assert_eq!(top_a.len(), 2);
        assert_eq!(top_a[1].node_id, "a");
        assert!(idx.query("apple", 0).is_empty());
        // 多次查询结果确定一致。
        assert_eq!(idx.query("apple", 10), idx.query("apple", 10));
    }

    // 8. 负 IDF clamp：term 命中全部文档时 IDF ≥ 0（分数非负且有限）。
    #[test]
    fn idf_non_negative_when_term_in_all_docs() {
        let mut idx = Bm25Index::default();
        idx.add("d1", "common x");
        idx.add("d2", "common y");
        idx.add("d3", "common z");
        assert_eq!(idx.df("common"), 3);
        let res = idx.query("common", 10);
        assert_eq!(res.len(), 3);
        for c in &res {
            assert!(c.score.is_finite(), "score must be finite: {}", c.score);
            assert!(c.score >= 0.0, "IDF clamp: score must be >= 0: {}", c.score);
        }
    }

    // 21. upsert 幂等：同 id 重复 add 同 content 两次 → total_docs/docs/df/avgdl 与一次相同。
    #[test]
    fn upsert_same_id_is_idempotent() {
        let mut once = Bm25Index::default();
        once.add("d1", "alpha beta beta");
        once.add("d2", "gamma");

        let mut twice = Bm25Index::default();
        twice.add("d1", "alpha beta beta");
        twice.add("d2", "gamma");
        twice.add("d1", "alpha beta beta");

        assert_eq!(twice.total_docs(), once.total_docs());
        assert_eq!(twice.total_docs(), 2);
        assert_eq!(twice.df("alpha"), once.df("alpha"));
        assert_eq!(twice.df("beta"), once.df("beta"));
        assert_eq!(twice.terms_len(), once.terms_len());
        assert!((twice.avgdl() - once.avgdl()).abs() < 1e-12);
        assert_eq!(twice.query("alpha", 10), once.query("alpha", 10));
    }

    // 22. add(id, "") 移除：先 add 有内容再 add 空串 → 查不到该 id。
    #[test]
    fn add_empty_content_removes_doc() {
        let mut idx = Bm25Index::default();
        idx.add("d1", "alpha beta");
        idx.add("d2", "alpha");
        assert!(idx.contains("d1"));
        assert_eq!(idx.df("alpha"), 2);

        idx.add("d1", "");
        assert!(!idx.contains("d1"), "add(id, \"\") 等价 remove(id)");
        assert_eq!(idx.total_docs(), 1);
        assert_eq!(idx.df("alpha"), 1);
        assert_eq!(idx.df("beta"), 0);
        let res = idx.query("alpha", 10);
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].node_id, "d2");
        assert!(idx.query("beta", 10).is_empty());

        // 纯空白同样移除。
        idx.add("d2", "  \t ");
        assert!(!idx.contains("d2"));
        assert_eq!(idx.total_docs(), 0);
        assert_eq!(idx.terms_len(), 0);
        assert!((idx.avgdl() - 0.0).abs() < 1e-12);
    }

    // 额外：upsert 改内容 → 旧 term 被移除、新 term 可查。
    #[test]
    fn upsert_replaces_old_terms() {
        let mut idx = Bm25Index::default();
        idx.add("d1", "old words here");
        assert!(!idx.query("old", 10).is_empty());
        idx.add("d1", "new content only");
        assert!(idx.query("old", 10).is_empty(), "旧 token 必须被移除");
        assert!(!idx.query("new", 10).is_empty());
        assert_eq!(idx.total_docs(), 1);
        assert_eq!(idx.df("old"), 0);
    }

    // 23. top_k 截断：5 个匹配 doc + top_k=2 → 恰为分最高的 2 个。
    #[test]
    fn top_k_returns_highest_scoring_docs() {
        let mut idx = Bm25Index::default();
        for (i, content) in [
            "apple",
            "apple apple",
            "apple apple apple",
            "apple apple apple apple",
            "apple apple apple apple apple",
        ]
        .iter()
        .enumerate()
        {
            idx.add(&format!("d{i}"), content);
        }
        let all = idx.query("apple", 5);
        assert_eq!(all.len(), 5);
        let top2 = idx.query("apple", 2);
        assert_eq!(top2.len(), 2);
        assert_eq!(top2[0].node_id, all[0].node_id);
        assert_eq!(top2[1].node_id, all[1].node_id);
        assert!(top2[0].score >= top2[1].score);
    }

    // 24. 并发冒烟：4 读线程 × 200 query 同时 1 写线程 add/remove 50 次 → 不 panic、结果合法。
    #[test]
    fn concurrent_readers_and_writer_smoke() {
        use std::sync::{Arc, RwLock};
        let idx = Arc::new(RwLock::new(Bm25Index::default()));
        {
            let mut w = idx.write().unwrap();
            for i in 0..20 {
                w.add(&format!("seed{i}"), "shared token alpha beta");
            }
        }
        let mut handles = Vec::new();
        for _ in 0..4 {
            let idx = Arc::clone(&idx);
            handles.push(std::thread::spawn(move || {
                for _ in 0..200 {
                    let guard = idx.read().unwrap_or_else(|p| p.into_inner());
                    let res = guard.query("alpha beta", 10);
                    assert!(res.len() <= 10);
                    for c in res {
                        assert!(c.score.is_finite() && c.score >= 0.0);
                    }
                }
            }));
        }
        let writer_idx = Arc::clone(&idx);
        handles.push(std::thread::spawn(move || {
            for i in 0..50 {
                let mut w = writer_idx.write().unwrap_or_else(|p| p.into_inner());
                let id = format!("w{i}");
                w.add(&id, "alpha beta writer");
                w.remove(&id);
            }
        }));
        for h in handles {
            h.join().expect("thread must not panic");
        }
        let guard = idx.read().unwrap();
        assert_eq!(guard.total_docs(), 20);
    }

    // 额外：CJK query 命中（bigram）与单字 CJK 命中。
    #[test]
    fn cjk_query_hits_and_single_char_doc_hits() {
        let mut idx = Bm25Index::default();
        idx.add("doc1", "自然语言处理");
        idx.add("doc2", "hello world");
        let res = idx.query("语言", 10);
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].node_id, "doc1");
        assert!(idx.query("hello", 10).iter().any(|c| c.node_id == "doc2"));
        // 单字 CJK doc（"中" → 1-gram）可被单字 query 命中。
        let mut idx2 = Bm25Index::default();
        idx2.add("single", "中");
        let res = idx2.query("中", 10);
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].node_id, "single");
    }

    // D-token-cap：超过 2000 token 的文档只索引前 2000 个 token（doc_len 截断为 2000）。
    #[test]
    fn token_cap_limits_doc_to_max_tokens() {
        let mut idx = Bm25Index::default();
        let long = "x ".repeat(BM25_MAX_DOC_TOKENS + 500);
        idx.add("long", &long);
        let st = idx.stats();
        assert_eq!(st.total_docs, 1);
        assert_eq!(
            st.total_tokens, BM25_MAX_DOC_TOKENS as u64,
            "超长文档截断到 2000 token"
        );
        assert!((idx.avgdl() - BM25_MAX_DOC_TOKENS as f64).abs() < 1e-12);
        assert_eq!(idx.df("x"), 1);
        let res = idx.query("x", 10);
        assert_eq!(res.len(), 1);
        // 恰好 2000 token 的文档不受影响。
        let mut idx2 = Bm25Index::default();
        let exact = "x ".repeat(BM25_MAX_DOC_TOKENS);
        idx2.add("exact", &exact);
        assert_eq!(idx2.stats().total_tokens, BM25_MAX_DOC_TOKENS as u64);
    }

    // 额外：stats 数字自洽（postings 条目 = Σ df；估算字节 > 0）。
    #[test]
    fn stats_are_consistent() {
        let mut idx = Bm25Index::default();
        idx.add("d1", "a b a");
        idx.add("d2", "b c");
        let st = idx.stats();
        assert_eq!(st.total_docs, 2);
        assert_eq!(st.terms, 3);
        assert_eq!(st.total_tokens, 5);
        let sum_df: usize = ["a", "b", "c"].iter().map(|t| idx.df(t) as usize).sum();
        assert_eq!(st.postings_entries, sum_df);
        assert!(st.estimated_bytes > 0);
    }
}
