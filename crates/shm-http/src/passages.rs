//! 段落检索：把记忆切成约 200 字的小段，返回与问题最相关的几段，而不是整条记忆。
//!
//! 段落向量是派生数据（[`PassageIndex`]，只在内存里，由 [`PassageSync`] 从库里增量重建）。
//! 查询时文本一律取自本次从库里读到的当前内容：索引落后于库（刚写入、已删、已归档、
//! 已改写、已被取代）只会少段或换成首段，不会返回旧内容。

use std::cmp::Ordering as Cmp;
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use shm_store::{NodeLabel, PropValue, Props, StoreError};
use shm_store_overgraph::OverGraphStore;

use crate::embed::{Embed, EmbedError};
use crate::sidecar::dream_source::prop_truthy;
use crate::supersede::{amended, superseded_by};
use crate::{RetrievalBackend, RetrieveRequest, RetrieveScope, SidecarReranker, Strategy};

/// 每段字符数 / 步长（重叠 50 字）。
const SEG_CHARS: usize = 200;
const SEG_STEP: usize = 150;
/// 扫描分页大小。
const PAGE: usize = 500;
/// 每次 embed 请求的文本上限：小批量让在线查询能插队。
const EMBED_BATCH: usize = 16;
/// 每次重排的文本上限。
const RERANK_BATCH: usize = 15;
/// 先用整条记忆检索取前几条；其中前 [`MEMORY_HEAD`] 条各贡献最相关的一段。
const MEMORY_TOP_K: usize = 10;
const MEMORY_HEAD: usize = 8;
/// 按余弦取前几段（过滤后不足则继续往后取）。
pub const RECALL_TOP_K: usize = 20;
/// 逐批读库校验的条数。
const VERIFY_BATCH: usize = 200;
/// 判重只看段首/段尾这么多字。
const EDGE_CHARS: usize = 60;
/// 剩余额度不足这么多字就不再装了。
const MIN_ROOM: usize = 40;

/// 切段（字节区间）：每 [`SEG_CHARS`] 字一段、步长 [`SEG_STEP`]，跳过纯空白段。
/// 等价于 Python `[c[i:i+200] for i in range(0, max(1, len(c)-50), 150)]`。
pub fn split(content: &str) -> Vec<Range<usize>> {
    let offsets: Vec<usize> = content
        .char_indices()
        .map(|(i, _)| i)
        .chain([content.len()])
        .collect();
    let n = offsets.len() - 1;
    (0..n.saturating_sub(SEG_CHARS - SEG_STEP).max(1))
        .step_by(SEG_STEP)
        .map(|i| offsets[i]..offsets[(i + SEG_CHARS).min(n)])
        .filter(|r| !content[r.clone()].trim().is_empty())
        .collect()
}

fn unit(mut v: Vec<f32>) -> Vec<f32> {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm > 0.0 {
        v.iter_mut().for_each(|x| *x /= norm);
    }
    v
}

fn dot(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

/// 一条记忆的切段与向量（`vectors` 与 `ranges` 一一对应）。
struct Entry {
    id: String,
    content: String,
    ranges: Vec<Range<usize>>,
    vectors: Vec<Vec<f32>>,
}

impl Entry {
    /// 与 `q`（已归一化）最相近的一段：(段序号, 余弦)。
    fn best(&self, q: &[f32]) -> (usize, f32) {
        let scores = self.vectors.iter().map(|v| dot(v, q));
        scores
            .enumerate()
            .max_by(|a, b| a.1.total_cmp(&b.1))
            .unwrap_or((0, 0.0))
    }
}

/// 内存里的段落索引：node_id → 该记忆被索引时的内容、切段和向量。
#[derive(Default)]
pub struct PassageIndex {
    entries: RwLock<HashMap<String, Arc<Entry>>>,
}

impl PassageIndex {
    fn get(&self, id: &str) -> Option<Arc<Entry>> {
        self.read().get(id).cloned()
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, HashMap<String, Arc<Entry>>> {
        self.entries.read().unwrap_or_else(|p| p.into_inner())
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, HashMap<String, Arc<Entry>>> {
        self.entries.write().unwrap_or_else(|p| p.into_inner())
    }

    fn is_current(&self, id: &str, content: &str) -> bool {
        self.read().get(id).is_some_and(|e| e.content == content)
    }

    /// (记忆数, 段数)。
    pub fn stats(&self) -> (usize, usize) {
        let entries = self.read();
        (
            entries.len(),
            entries.values().map(|e| e.ranges.len()).sum(),
        )
    }

    /// 全部段按余弦降序：(余弦, 所属记忆, 段序号)。只在读锁内做内存计算。
    fn ranked(&self, q: &[f32]) -> Vec<(f32, Arc<Entry>, usize)> {
        let mut all: Vec<_> = self
            .read()
            .values()
            .flat_map(|e| {
                let scores: Vec<f32> = e.vectors.iter().map(|v| dot(v, q)).collect();
                scores
                    .into_iter()
                    .enumerate()
                    .map(|(k, s)| (s, Arc::clone(e), k))
                    .collect::<Vec<_>>()
            })
            .collect();
        all.sort_by(|a, b| b.0.total_cmp(&a.0));
        all
    }
}

/// 库里当前可索引的内容：非空白、未归档。
fn indexable(props: &Props) -> Option<&str> {
    match props.get("content") {
        Some(PropValue::Str(s)) if !s.trim().is_empty() && !prop_truthy(props, "archived") => {
            Some(s)
        }
        _ => None,
    }
}

/// 一轮同步的结果。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SyncReport {
    pub memories: usize,
    pub passages: usize,
    /// 本轮有新增 / 重算 / 移除。
    pub changed: bool,
    /// 扫完全库、没有因 embed 不可用或停止而中断。
    pub complete: bool,
}

/// 等待算向量的记忆：(node_id, 内容)。
type Job = (String, String);

/// 把库里的记忆同步进 [`PassageIndex`]：内容新增或变化的重算向量，库里没有了的移除。
pub struct PassageSync {
    pub store: OverGraphStore,
    pub embed: Arc<dyn Embed>,
    pub index: Arc<PassageIndex>,
}

impl PassageSync {
    pub fn run_once(&self, stop: &AtomicBool) -> Result<SyncReport, StoreError> {
        let mut seen = HashSet::new();
        let mut changed = false;
        let mut after = None;
        let mut complete = true;
        loop {
            let (nodes, next) =
                self.store
                    .get_nodes_by_label_page(NodeLabel::EpisodeNode, PAGE, after)?;
            let mut jobs = Vec::new();
            for (id, props) in nodes {
                let Some(content) = indexable(&props) else {
                    continue;
                };
                if !self.index.is_current(&id, content) {
                    jobs.push((id.clone(), content.to_string()));
                }
                seen.insert(id);
            }
            if !self.embed_jobs(jobs, stop, &mut changed) || stop.load(Ordering::SeqCst) {
                complete = false;
                break;
            }
            if next.is_none() {
                break;
            }
            after = next;
        }
        // 只有扫完全库才知道哪些记忆没有了。
        if complete {
            let mut entries = self.index.write();
            let before = entries.len();
            entries.retain(|id, _| seen.contains(id));
            changed |= entries.len() != before;
        }
        let (memories, passages) = self.index.stats();
        Ok(SyncReport {
            memories,
            passages,
            changed,
            complete,
        })
    }

    /// 逐条记忆算向量并提交（不持锁做网络调用）。
    /// `false` = embed 服务不可用或被要求停止，本轮到此为止。
    fn embed_jobs(&self, jobs: Vec<Job>, stop: &AtomicBool, changed: &mut bool) -> bool {
        'jobs: for (id, content) in jobs {
            let ranges = split(&content);
            let mut vectors = Vec::with_capacity(ranges.len());
            for chunk in ranges.chunks(EMBED_BATCH) {
                if stop.load(Ordering::SeqCst) {
                    return false;
                }
                let batch: Vec<String> = chunk
                    .iter()
                    .map(|r| content[r.clone()].to_string())
                    .collect();
                match self.embed.embed_batch(&batch) {
                    Ok(vs) if vs.len() == batch.len() => vectors.extend(vs.into_iter().map(unit)),
                    Err(EmbedError::Unavailable(_)) => return false,
                    // 这一条算不出来就跳过，不能让它挡住后面的记忆。
                    other => {
                        let why = other.err().map_or("wrong count".into(), |e| e.to_string());
                        eprintln!("passages: {id}: embed failed: {why}");
                        continue 'jobs;
                    }
                }
            }
            let entry = Entry {
                id: id.clone(),
                content,
                ranges,
                vectors,
            };
            self.index.write().insert(id, Arc::new(entry));
            *changed = true;
        }
        true
    }
}

/// 段落检索请求。
#[derive(Debug, Clone, PartialEq)]
pub struct PassageRequest {
    pub query: String,
    pub max_chars: usize,
    pub namespace: Option<String>,
    pub include_shared: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Passage {
    pub node_id: String,
    pub text: String,
    pub score: f64,
    pub source: String,
    pub created_at: f64,
    /// 部分更正了这条记忆的 node_id。
    pub amended_by: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PassageResult {
    pub passages: Vec<Passage>,
    pub degraded: bool,
}

/// 段落检索后端（`AppContext.passages`）；整条记忆的检索借用 `AppContext.retrieval`。
pub trait PassageBackend: Send + Sync {
    fn passages(&self, req: &PassageRequest, retrieval: &dyn RetrievalBackend) -> PassageResult;
}

/// 候选段（文本取自本次读库得到的当前内容）。
struct Cand {
    id: String,
    start: usize,
    text: String,
    source: String,
    created_at: f64,
    /// 与问题的余弦；记忆还没进索引（或已改写）时没有。
    cos: Option<f32>,
    /// 整条记忆检索给的分数（只有来自检索结果的候选才有）。
    fused: Option<f64>,
}

impl Cand {
    fn new(id: &str, props: &Props, content: &str, range: Range<usize>, cos: Option<f32>) -> Self {
        let source = match props.get("source") {
            Some(PropValue::Str(s)) => s.clone(),
            _ => "unknown".to_string(),
        };
        let created_at = match props.get("created_at") {
            Some(PropValue::Float(f)) => *f,
            Some(PropValue::Int(i)) => *i as f64,
            _ => 0.0,
        };
        Self {
            id: id.to_string(),
            start: range.start,
            text: content[range].to_string(),
            source,
            created_at,
            cos,
            fused: None,
        }
    }

    /// 没有重排分时的顺序：还没进索引的（多半刚写入）按检索名次在前，其余按余弦降序。
    fn by_cosine(&self, other: &Self) -> Cmp {
        match (self.cos, other.cos) {
            (Some(a), Some(b)) => b.total_cmp(&a),
            (Some(_), None) => Cmp::Greater,
            (None, Some(_)) => Cmp::Less,
            (None, None) => other
                .fused
                .unwrap_or(0.0)
                .total_cmp(&self.fused.unwrap_or(0.0)),
        }
    }
}

/// 当前库里这条记忆可用的内容：可见、未被取代、非空白。
fn usable<'a>(props: &'a Props, scope: &RetrieveScope<'_>) -> Option<&'a str> {
    if !scope.allows(props) || superseded_by(props).is_some() {
        return None;
    }
    match props.get("content") {
        Some(PropValue::Str(s)) if !s.trim().is_empty() => Some(s),
        _ => None,
    }
}

/// 段落检索：整条记忆检索的前几条 + 全部段按余弦的前几段 → 重排 → 按字数装入。
pub struct PassageSearch {
    store: Arc<OverGraphStore>,
    index: Arc<PassageIndex>,
    embed: Arc<dyn Embed>,
    reranker: Option<SidecarReranker>,
}

impl PassageSearch {
    pub fn new(
        store: Arc<OverGraphStore>,
        index: Arc<PassageIndex>,
        embed: Arc<dyn Embed>,
        reranker: Option<SidecarReranker>,
    ) -> Self {
        Self {
            store,
            index,
            embed,
            reranker,
        }
    }

    /// 候选段；读库失败时保留已收集的部分。
    fn candidates(
        &self,
        scope: &RetrieveScope<'_>,
        memories: &[(String, f64)],
        q: Option<&[f32]>,
        out: &mut Vec<Cand>,
    ) -> Result<(), StoreError> {
        let head = &memories[..memories.len().min(MEMORY_HEAD)];
        let ids: Vec<String> = head.iter().map(|(id, _)| id.clone()).collect();
        let nodes = self.store.get_nodes_batch(NodeLabel::EpisodeNode, &ids)?;
        for ((id, fused), node) in head.iter().zip(nodes) {
            let Some((_, props)) = node else { continue };
            let Some(content) = usable(&props, scope) else {
                continue;
            };
            let entry = self.index.get(id).filter(|e| e.content == content);
            let (range, cos) = match (&entry, q) {
                (Some(e), Some(q)) => {
                    let (k, c) = e.best(q);
                    (e.ranges[k].clone(), Some(c))
                }
                _ => match split(content).into_iter().next() {
                    Some(r) => (r, None),
                    None => continue,
                },
            };
            let mut cand = Cand::new(id, &props, content, range, cos);
            cand.fused = Some(*fused);
            out.push(cand);
        }

        let Some(q) = q else { return Ok(()) };
        let mut kept = 0;
        for batch in self.index.ranked(q).chunks(VERIFY_BATCH) {
            let ids: Vec<String> = batch.iter().map(|(_, e, _)| e.id.clone()).collect();
            let nodes = self.store.get_nodes_batch(NodeLabel::EpisodeNode, &ids)?;
            for ((cos, entry, k), node) in batch.iter().zip(nodes) {
                let Some((_, props)) = node else { continue };
                // 内容与建索引时不同 = 切段位置作废。
                let Some(content) = usable(&props, scope).filter(|c| *c == entry.content) else {
                    continue;
                };
                let range = entry.ranges[*k].clone();
                if !out
                    .iter()
                    .any(|c| c.id == entry.id && c.start == range.start)
                {
                    out.push(Cand::new(&entry.id, &props, content, range, Some(*cos)));
                }
                kept += 1;
                if kept >= RECALL_TOP_K {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// 重排分；没有重排器、只有一条或任一批失败 → `None`。
    fn rerank(&self, query: &str, cands: &[Cand]) -> Option<Vec<f64>> {
        let reranker = self.reranker.as_ref().filter(|_| cands.len() > 1)?;
        let texts: Vec<String> = cands.iter().map(|c| c.text.clone()).collect();
        let mut scores = Vec::with_capacity(texts.len());
        for batch in texts.chunks(RERANK_BATCH) {
            scores.extend(reranker.rerank_texts(query, batch)?);
        }
        Some(scores)
    }
}

impl PassageBackend for PassageSearch {
    fn passages(&self, req: &PassageRequest, retrieval: &dyn RetrievalBackend) -> PassageResult {
        let scope = RetrieveScope::new(req.namespace.as_deref(), req.include_shared, false);
        let found = retrieval.retrieve(&RetrieveRequest {
            query: req.query.clone(),
            top_k: MEMORY_TOP_K,
            strategy: Strategy::Auto,
            include_shared: req.include_shared,
            include_archived: false,
            namespace: req.namespace.clone(),
            session_ts: None,
            include_audit: false,
        });
        let mut degraded = found.degraded;
        let memories: Vec<(String, f64)> = found
            .results
            .iter()
            .filter(|i| !found.outdated.contains_key(&i.node_id))
            .map(|i| (i.node_id.clone(), i.score))
            .collect();

        let q = match self.embed.embed(&req.query) {
            Ok(v) => Some(unit(v)),
            Err(e) => {
                eprintln!("passages: query embed failed, using retrieval order: {e}");
                degraded = true;
                None
            }
        };
        let mut cands = Vec::new();
        if let Err(e) = self.candidates(&scope, &memories, q.as_deref(), &mut cands) {
            eprintln!("passages: store read failed: {e}");
            degraded = true;
        }

        let scores = self.rerank(&req.query, &cands);
        let mut order: Vec<usize> = (0..cands.len()).collect();
        match &scores {
            Some(s) => order.sort_by(|&a, &b| s[b].total_cmp(&s[a])),
            None => order.sort_by(|&a, &b| cands[a].by_cosine(&cands[b])),
        }

        let mut room = req.max_chars;
        let mut passages: Vec<Passage> = Vec::new();
        for i in order {
            if room < MIN_ROOM {
                break;
            }
            let c = &cands[i];
            let len = c.text.chars().count();
            if len > room || repeats(&c.text, &passages) {
                continue;
            }
            room -= len;
            let score = match (&scores, c.cos, c.fused) {
                (Some(s), ..) => s[i],
                (None, Some(cos), _) => cos as f64,
                (None, None, fused) => fused.unwrap_or(0.0),
            };
            passages.push(Passage {
                node_id: c.id.clone(),
                text: c.text.clone(),
                score,
                source: c.source.clone(),
                created_at: c.created_at,
                amended_by: Vec::new(),
            });
        }
        let ids: Vec<String> = passages.iter().map(|p| p.node_id.clone()).collect();
        match amended(&self.store, &scope, &ids) {
            Ok(by) => {
                for p in &mut passages {
                    p.amended_by = by.get(&p.node_id).cloned().unwrap_or_default();
                }
            }
            Err(e) => {
                eprintln!("passages: amendment lookup failed: {e}");
                degraded = true;
            }
        }
        PassageResult { passages, degraded }
    }
}

/// 段首 60 字或段尾 60 字已出现在某个已选段里。
fn repeats(text: &str, chosen: &[Passage]) -> bool {
    let head_end = text
        .char_indices()
        .nth(EDGE_CHARS)
        .map_or(text.len(), |(i, _)| i);
    let tail_start = text
        .char_indices()
        .rev()
        .nth(EDGE_CHARS - 1)
        .map_or(0, |(i, _)| i);
    let (head, tail) = (&text[..head_end], &text[tail_start..]);
    chosen
        .iter()
        .any(|p| p.text.contains(head) || p.text.contains(tail))
}
