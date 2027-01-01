//! `FlatVectorIndex` 接入 `RetrievalBackend`（M8 前置：真实向量 top-k 复现 Python 余弦契约）。
//!
//! - `load_flat_index` / `load_fixed_embedder` 从 `snapshots/vector_corpus.json`（26-03 产物）
//!   加载语料与 8 条 query 向量，hex f32le 解码（`u32::from_str_radix` + `swap_bytes` +
//!   `f32::from_bits`，纯 std）；两加载器共享私有 `parse_corpus`。
//! - `FlatVectorRetrievalBackend::search_vector`：`embed(query)` → `index.search` →
//!   映射为 `FusedItem`（`sources=SRC_VECTOR, multi=false`）；任何失败 → `Err(SearchError)`。
//! - 空索引 + 已知 key → `Ok` 空结果（200）；未知 key → `EmbedError`（503）。

use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::path::Path;

use serde_json::Value;
use shm_retrieval::{Candidate, FusedItem, SRC_VECTOR};
use shm_store::{FlatVectorIndex, IndexError, VectorIndex};

use crate::embed::{Embed, FixedEmbedder};
use crate::{
    CandidateSource, RetrievalBackend, RetrieveRequest, RetrieveResult, SearchError, VectorResult,
};

/// FUSION 向量候选深度（对齐 Python `fusion_vector_topk=100`，非默认 top_k）。
pub const FUSION_VECTOR_TOPK: usize = 100;

/// 快照加载错误（IO / JSON 解析 / 索引插入）。
#[derive(Debug)]
pub enum LoadError {
    Io(std::io::Error),
    Parse(String),
    Index(IndexError),
}

impl fmt::Display for LoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LoadError::Io(e) => write!(f, "io: {e}"),
            LoadError::Parse(s) => write!(f, "parse: {s}"),
            LoadError::Index(e) => write!(f, "index: {e}"),
        }
    }
}

impl std::error::Error for LoadError {}

impl From<std::io::Error> for LoadError {
    fn from(e: std::io::Error) -> Self {
        LoadError::Io(e)
    }
}

/// 解析后的语料（`vector_corpus.json`）：ids + 解码向量 + queries（key=qid 字符串 → 向量）。
struct CorpusData {
    dim: usize,
    ids: Vec<String>,
    vectors: Vec<Vec<f32>>,
    queries: Vec<(String, Vec<f32>)>,
}

/// hex f32le（`struct.pack("<512f").hex()`）解码为 f32 向量。
fn decode_f32le(hex: &str) -> Result<Vec<f32>, LoadError> {
    if !hex.len().is_multiple_of(8) {
        return Err(LoadError::Parse(format!(
            "hex length {} not multiple of 8",
            hex.len()
        )));
    }
    let mut v = Vec::with_capacity(hex.len() / 8);
    for i in (0..hex.len()).step_by(8) {
        // hex 按内存字节序（小端）排列：u32::from_str_radix 是大端读取，须 swap_bytes。
        let u = u32::from_str_radix(&hex[i..i + 8], 16)
            .map_err(|e| LoadError::Parse(format!("bad hex at {i}: {e}")))?;
        v.push(f32::from_bits(u.swap_bytes()));
    }
    Ok(v)
}

/// 解析 `snapshots/vector_corpus.json`（两加载器共享，避免重复解析）。
fn parse_corpus(path: &Path) -> Result<CorpusData, LoadError> {
    let text = fs::read_to_string(path)?;
    let v: Value =
        serde_json::from_str(&text).map_err(|e| LoadError::Parse(format!("corpus json: {e}")))?;

    let dim = v["dim"]
        .as_u64()
        .ok_or_else(|| LoadError::Parse("missing dim".to_string()))? as usize;
    let ids: Vec<String> = v["ids"]
        .as_array()
        .ok_or_else(|| LoadError::Parse("missing ids".to_string()))?
        .iter()
        .map(|x| {
            x.as_str()
                .map(|s| s.to_string())
                .ok_or_else(|| LoadError::Parse("ids[] non-string".to_string()))
        })
        .collect::<Result<_, _>>()?;
    let vectors: Vec<Vec<f32>> = v["vectors"]
        .as_array()
        .ok_or_else(|| LoadError::Parse("missing vectors".to_string()))?
        .iter()
        .map(|x| {
            x.as_str()
                .ok_or_else(|| LoadError::Parse("vectors[] non-string".to_string()))
                .and_then(decode_f32le)
        })
        .collect::<Result<_, _>>()?;

    let queries: Vec<(String, Vec<f32>)> = v["queries"]
        .as_array()
        .ok_or_else(|| LoadError::Parse("missing queries".to_string()))?
        .iter()
        .map(|q| {
            let qid = q["qid"]
                .as_u64()
                .ok_or_else(|| LoadError::Parse("query missing qid".to_string()))?;
            let key = format!("q{qid}");
            let vec = q["vector"]
                .as_str()
                .ok_or_else(|| LoadError::Parse("query missing vector".to_string()))
                .and_then(decode_f32le)?;
            Ok((key, vec))
        })
        .collect::<Result<_, LoadError>>()?;

    Ok(CorpusData {
        dim,
        ids,
        vectors,
        queries,
    })
}

/// 从 `vector_corpus.json` 灌入语料，构造 `FlatVectorIndex`。
pub fn load_flat_index(path: &Path) -> Result<FlatVectorIndex, LoadError> {
    let c = parse_corpus(path)?;
    let mut idx = FlatVectorIndex::new(c.dim);
    for (id, vec) in c.ids.iter().zip(c.vectors.iter()) {
        idx.insert(id.clone(), vec).map_err(LoadError::Index)?;
    }
    Ok(idx)
}

/// 从 `vector_corpus.json` 的 `queries[]` 构造 `FixedEmbedder`（key = `"q{qid}"`）。
pub fn load_fixed_embedder(path: &Path) -> Result<FixedEmbedder, LoadError> {
    let c = parse_corpus(path)?;
    let map: BTreeMap<String, Vec<f32>> = c.queries.into_iter().collect();
    Ok(FixedEmbedder::from_pairs(map))
}

/// 真实向量检索 backend：`FlatVectorIndex` + `Embed`（索引只在 backend 内一处持有）。
pub struct FlatVectorRetrievalBackend {
    index: FlatVectorIndex,
    embed: Box<dyn Embed>,
}

impl FlatVectorRetrievalBackend {
    /// 由索引 + 查询向量来源构造（显式、可测）。
    pub fn new(index: FlatVectorIndex, embed: Box<dyn Embed>) -> Self {
        Self { index, embed }
    }

    /// 空索引 + 空 embedder（默认 / `test_context` 用）。
    pub fn empty(dim: usize) -> Self {
        Self::new(
            FlatVectorIndex::new(dim),
            Box::new(FixedEmbedder::default()),
        )
    }
}

impl RetrievalBackend for FlatVectorRetrievalBackend {
    fn retrieve(&self, req: &RetrieveRequest) -> RetrieveResult {
        RetrieveResult {
            results: Vec::new(),
            degraded: false,
            strategy: req.strategy.as_str().to_string(),
            outdated: Default::default(),
            amended: Default::default(),
        }
    }

    fn search_vector(&self, query: &str, limit: usize) -> Result<VectorResult, SearchError> {
        let v = self.embed.embed(query).map_err(SearchError::Embed)?;
        let hits = self.index.search(&v, limit).map_err(SearchError::Index)?;
        let results = hits
            .into_iter()
            .map(|(id, score)| FusedItem {
                node_id: id,
                score: score as f64,
                sources: SRC_VECTOR,
                multi: false,
            })
            .collect();
        Ok(VectorResult {
            results,
            faiss_id: 0,
        })
    }
}

/// 仅 vector 通道真实的候选源（`embed(query)` → `FlatVectorIndex::search(100)`）。
///
/// - vector 通道：真实候选（cosine ∈ [-1,1]，经 fusion clamp 进 [0,1]）。
/// - bm25 / entity 通道：Rust 无 BM25 索引、`StoreBackend` 无节点/边读 API → 空贡献（D2/D3）。
/// - embed 失败（未知 key / 维度不匹配）→ 该通道贡献空（软降级，不 5xx）。
pub struct VectorOnlyCandidateSource {
    index: FlatVectorIndex,
    embed: Box<dyn Embed>,
}

impl VectorOnlyCandidateSource {
    /// 由索引 + 查询向量来源构造。
    pub fn new(index: FlatVectorIndex, embed: Box<dyn Embed>) -> Self {
        Self { index, embed }
    }

    /// 空索引 + 空 embedder（默认空候选语义）。
    pub fn empty(dim: usize) -> Self {
        Self::new(
            FlatVectorIndex::new(dim),
            Box::new(FixedEmbedder::default()),
        )
    }
}

impl CandidateSource for VectorOnlyCandidateSource {
    fn vector(&self, query: &str) -> Vec<Candidate> {
        let v = match self.embed.embed(query) {
            Ok(v) => v,
            Err(_) => return Vec::new(),
        };
        match self.index.search(&v, FUSION_VECTOR_TOPK) {
            Ok(hits) => hits
                .into_iter()
                .map(|(id, score)| Candidate {
                    node_id: id,
                    score: score as f64,
                })
                .collect(),
            Err(_) => Vec::new(),
        }
    }

    fn bm25(&self, _query: &str) -> Vec<Candidate> {
        Vec::new()
    }

    fn entity(&self, _query: &str) -> Vec<Candidate> {
        Vec::new()
    }
}
