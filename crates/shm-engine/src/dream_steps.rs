//! TASK-20261224-25 — Dream 8 步实现（确定性基线 + 可替换 trait 插槽）。
//!
//! 每步抽「确定性子步 + trait 插槽」：M5 落确定性基线（连通分量、模板摘要、
//! char-ngram 合并、InMemoryTx 落库、审计链纯结构），LLM/Leiden/embedding/BLAKE3
//! 全部 trait 插槽留后。复用 22 `tau_value`、23 `hebbian`、12/13 `InMemoryTx`。
//! 零 IO（时间由 `now` 注入）、零外部 crate、test-backed。

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use shm_store::{EdgeLabel, InMemoryTx, NodeLabel, NodeRef, PropValue, Props, Query, Transaction};

/// 为 `BTreeMap<DreamStep, _>` 提供全序（按 `DREAM_ORDER` 声明序，不改 24 的 dream.rs）。
impl PartialOrd for DreamStep {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for DreamStep {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        fn idx(s: &DreamStep) -> u8 {
            match s {
                DreamStep::Gather => 0,
                DreamStep::Cluster => 1,
                DreamStep::Synthesize => 2,
                DreamStep::OntologyEvolve => 3,
                DreamStep::Prune => 4,
                DreamStep::Resolve => 5,
                DreamStep::Persist => 6,
                DreamStep::Audit => 7,
            }
        }
        idx(self).cmp(&idx(other))
    }
}

use crate::dream::{DREAM_ORDER, DreamStep};
use crate::hebbian::{HebbianConfig, prune_connections, tau_decay_connections};
use crate::tau::{TauConfig, tau_value};

/// Dream 步骤错误。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DreamError {
    /// 缺步构造（`DreamPipeline` 缺某个 `DreamStep`）。
    MissingStage(DreamStep),
    /// 步骤执行失败（短路）。
    StepFailed(DreamStep),
}

/// 社区成员节点（GATHER 产出 / 各步消费）。
#[derive(Debug, Clone, PartialEq)]
pub struct MemberNode {
    pub id: String,
    pub content: String,
    pub created_at: f64,
    pub tau_value: f64,
    pub protected: bool,
    pub quarantine: bool,
    /// 已被更新的记忆取代。
    pub superseded: bool,
    /// 隔离域（namespace + visibility）；不同域的节点不聚到一起、不合并。
    pub scope: String,
    /// 内容向量；`None` 的节点不参与语义聚类。
    pub embedding: Option<Vec<f32>>,
}

/// 社区（CLUSTER 产出）。
#[derive(Debug, Clone, PartialEq)]
pub struct Community {
    pub id: String,
    pub members: Vec<String>,
}

/// 审计操作类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpType {
    Delete,
    Update,
}

/// 审计操作（PRUNE 删除 / RESOLVE 合并，Python `AuditOperation`）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuditOp {
    pub op_type: OpType,
    pub node_id: String,
    pub old_value: String,
    pub new_value: String,
    pub reason: String,
}

// ───────────────────────── GATHER（真实，复用 22） ─────────────────────────

/// 收集活跃节点 + 计算 τ：跳过 quarantine 节点，`tau_value(now, created_at)`。
/// 精确对齐 `_gather_step`（只过滤 quarantine；archived 过滤在取数上游）。
pub fn gather(nodes: &[MemberNode], now: f64, tau_cfg: &TauConfig) -> Vec<MemberNode> {
    nodes
        .iter()
        .filter(|n| !n.quarantine)
        .map(|n| {
            let mut c = n.clone();
            c.tau_value = tau_value(now, n.created_at, tau_cfg);
            c
        })
        .collect()
}

// ───────────────────────── CLUSTER（连通分量真实 + 插槽） ─────────────────────────

/// 社区检测算法插槽（Leiden/Louvain 留后）。
pub trait CommunityDetector: Send + Sync {
    fn detect(
        &self,
        nodes: &[String],
        edges: &[(String, String)],
    ) -> Result<BTreeMap<String, usize>, DreamError>;
}

/// 连通分量检测器：始终成功（三级回退的兜底 L3）。
pub struct ConnectedComponentsDetector;

impl CommunityDetector for ConnectedComponentsDetector {
    fn detect(
        &self,
        nodes: &[String],
        edges: &[(String, String)],
    ) -> Result<BTreeMap<String, usize>, DreamError> {
        Ok(connected_components(nodes, edges))
    }
}

/// 三级回退：L1(Leiden)→L2(Louvain)→L3(连通分量)；前两层 `Err` 时逐级穿透。
pub struct FallbackDetector<L1, L2, L3> {
    l1: L1,
    l2: L2,
    l3: L3,
}

impl<L1, L2, L3> FallbackDetector<L1, L2, L3> {
    pub fn new(l1: L1, l2: L2, l3: L3) -> Self {
        Self { l1, l2, l3 }
    }
}

impl<L1, L2, L3> CommunityDetector for FallbackDetector<L1, L2, L3>
where
    L1: CommunityDetector,
    L2: CommunityDetector,
    L3: CommunityDetector,
{
    fn detect(
        &self,
        nodes: &[String],
        edges: &[(String, String)],
    ) -> Result<BTreeMap<String, usize>, DreamError> {
        match self.l1.detect(nodes, edges) {
            Ok(m) => Ok(m),
            Err(_) => match self.l2.detect(nodes, edges) {
                Ok(m) => Ok(m),
                Err(_) => self.l3.detect(nodes, edges),
            },
        }
    }
}

/// 并查集连通分量：节点 id 升序编号（确定性）。
fn connected_components(nodes: &[String], edges: &[(String, String)]) -> BTreeMap<String, usize> {
    let mut idx: BTreeMap<String, usize> = BTreeMap::new();
    for (i, n) in nodes.iter().enumerate() {
        idx.entry(n.clone()).or_insert(i);
    }
    let mut parent: Vec<usize> = (0..nodes.len()).collect();

    fn find(parent: &mut Vec<usize>, x: usize) -> usize {
        if parent[x] != x {
            parent[x] = find(parent, parent[x]);
        }
        parent[x]
    }
    fn union(parent: &mut Vec<usize>, a: usize, b: usize) {
        let ra = find(parent, a);
        let rb = find(parent, b);
        if ra != rb {
            parent[ra] = rb;
        }
    }

    for (a, b) in edges {
        if let (Some(&ia), Some(&ib)) = (idx.get(a), idx.get(b)) {
            union(&mut parent, ia, ib);
        }
    }

    // 按根分组，组内节点升序；组间按首节点 id 升序编号（确定性 cid）。
    let mut root_to_nodes: BTreeMap<usize, Vec<String>> = BTreeMap::new();
    for (n, &i) in &idx {
        let r = find(&mut parent, i);
        root_to_nodes.entry(r).or_default().push(n.clone());
    }
    let mut groups: Vec<Vec<String>> = root_to_nodes.into_values().collect();
    for g in &mut groups {
        g.sort();
    }
    groups.sort();

    let mut result = BTreeMap::new();
    for (cid, g) in groups.iter().enumerate() {
        for n in g {
            result.insert(n.clone(), cid);
        }
    }
    result
}

/// CLUSTER 编排：`<2` 节点 → 单社区；否则 `detector.detect` 分区。
pub fn cluster(
    nodes: &[String],
    edges: &[(String, String)],
    detector: &dyn CommunityDetector,
) -> Result<Vec<Community>, DreamError> {
    if nodes.len() < 2 {
        return Ok(vec![Community {
            id: "c0".to_string(),
            members: nodes.to_vec(),
        }]);
    }
    let part = detector.detect(nodes, edges)?;
    let mut by_cid: BTreeMap<usize, Vec<String>> = BTreeMap::new();
    for (n, cid) in part {
        by_cid.entry(cid).or_default().push(n);
    }
    let mut comms: Vec<Community> = by_cid
        .into_iter()
        .map(|(cid, members)| Community {
            id: format!("c{cid}"),
            members,
        })
        .collect();
    comms.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(comms)
}

/// 语义聚类最多处理的节点数（取最新的；两两比较是 O(n²)）。
pub const SEMANTIC_CLUSTER_MAX_NODES: usize = 5_000;

/// 同组平均余弦相似度下限。生产数据实测：0.75 时组内最低相似度 0.65；
/// 同阈值的连通分量会链式串到 0.44。
pub const SEMANTIC_CLUSTER_THRESHOLD: f32 = 0.75;

/// 按向量做平均连接聚类：相似度从高到低看每一对，两组之间的平均余弦 ≥ `threshold` 才并组。
///
/// 只返回 ≥2 个成员的组。成员按 id 升序，组 id 由成员决定，与输入顺序无关。
pub fn semantic_cluster(nodes: &[MemberNode], threshold: f32) -> Vec<Community> {
    let mut items: Vec<(&MemberNode, Vec<f32>)> = nodes
        .iter()
        .filter_map(|n| Some((n, unit_vector(n.embedding.as_deref()?)?)))
        .collect();
    items.sort_by(|(a, _), (b, _)| {
        b.created_at
            .total_cmp(&a.created_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    items.truncate(SEMANTIC_CLUSTER_MAX_NODES);
    items.sort_by(|(a, _), (b, _)| a.id.cmp(&b.id));

    let mut pairs: Vec<(f32, u32, u32)> = Vec::new();
    for (i, (a, va)) in items.iter().enumerate() {
        for (j, (b, vb)) in items.iter().enumerate().skip(i + 1) {
            if a.scope != b.scope || va.len() != vb.len() {
                continue;
            }
            let s = dot(va, vb);
            if s >= threshold {
                pairs.push((s, i as u32, j as u32));
            }
        }
    }
    pairs.sort_unstable_by(|x, y| {
        y.0.total_cmp(&x.0)
            .then_with(|| (x.1, x.2).cmp(&(y.1, y.2)))
    });

    // 单位向量之和的点积 / (|A|·|B|) 就是两组之间的平均余弦。
    let mut group_of: Vec<usize> = (0..items.len()).collect();
    let mut groups: Vec<Vec<usize>> = (0..items.len()).map(|i| vec![i]).collect();
    let mut sums: Vec<Vec<f32>> = items.iter().map(|(_, v)| v.clone()).collect();
    for (_, i, j) in pairs {
        let (a, b) = (group_of[i as usize], group_of[j as usize]);
        if a == b {
            continue;
        }
        let mean = dot(&sums[a], &sums[b]) / (groups[a].len() * groups[b].len()) as f32;
        if mean < threshold {
            continue;
        }
        let moved = std::mem::take(&mut groups[b]);
        for &m in &moved {
            group_of[m] = a;
        }
        groups[a].extend(moved);
        let other = std::mem::take(&mut sums[b]);
        for (x, y) in sums[a].iter_mut().zip(other) {
            *x += y;
        }
    }

    let mut out: Vec<Community> = groups
        .into_iter()
        .filter(|g| g.len() > 1)
        .map(|g| {
            let mut members: Vec<String> = g.iter().map(|&i| items[i].0.id.clone()).collect();
            members.sort();
            Community {
                id: community_id(&members),
                members,
            }
        })
        .collect();
    out.sort_by(|a, b| a.members.cmp(&b.members));
    out
}

/// 由成员决定的组 id：不同轮次的不同组不会撞 key。
fn community_id(members: &[String]) -> String {
    format!("c_{}", Fnv1aHasher.hash(members.join("\n").as_bytes()))
}

fn dot(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

fn unit_vector(v: &[f32]) -> Option<Vec<f32>> {
    let norm = dot(v, v).sqrt();
    (norm.is_finite() && norm > 0.0).then(|| v.iter().map(|x| x / norm).collect())
}

// ───────────────────────── SYNTHESIZE（模板真实 + LLM 插槽） ─────────────────────────

/// 词频关键词提取（top-20，计数降序 + 词升序确定性 tie-break）。
pub fn extract_keywords(members: &[&str]) -> Vec<String> {
    let mut freq: BTreeMap<String, usize> = BTreeMap::new();
    for m in members {
        for w in m.split_whitespace() {
            *freq.entry(w.to_lowercase()).or_insert(0) += 1;
        }
    }
    let mut items: Vec<(String, usize)> = freq.into_iter().collect();
    items.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    items.into_iter().take(20).map(|(w, _)| w).collect()
}

/// 500-token 截断（按空白分词，折叠 COMPRESS）。
pub fn truncate_500(s: &str) -> String {
    let tokens: Vec<&str> = s.split_whitespace().collect();
    if tokens.len() <= 500 {
        s.to_string()
    } else {
        tokens[..500].join(" ")
    }
}

/// LLM 摘要插槽（留后）。
pub trait Synthesizer: Send + Sync {
    fn summarize(&self, members: &[&str], keywords: &[String]) -> String;
}

/// 确定性模板摘要（折叠 COMPRESS 的 500-token 截断 + 关键词）。
pub struct TemplateSynthesizer;

impl Synthesizer for TemplateSynthesizer {
    fn summarize(&self, members: &[&str], keywords: &[String]) -> String {
        let raw = format!(
            "community of {} members: {} | keywords: {}",
            members.len(),
            members.join(", "),
            keywords.join(", ")
        );
        truncate_500(&raw)
    }
}

// ───────────────────────── 本体演化（插槽，默认 no-op） ─────────────────────────

/// 本体演化插槽（LLM，留后）。
pub trait OntologyEvolver: Send + Sync {
    fn evolve(&self, ctx: &DreamCtx) -> Option<String>;
}

/// 默认 no-op（不阻塞管道，对齐 `llm_client is None → return`）。
pub struct NoopOntologyEvolver;

impl OntologyEvolver for NoopOntologyEvolver {
    fn evolve(&self, _ctx: &DreamCtx) -> Option<String> {
        None
    }
}

// ───────────────────────── PRUNE（真实，复用 22/23） ─────────────────────────

/// 剪枝结果。
#[derive(Debug, Clone, PartialEq)]
pub struct PruneResult {
    pub keep: Vec<MemberNode>,
    pub connections: BTreeMap<String, BTreeMap<String, f64>>,
    pub pruned_count: usize,
    pub prune_ops: Vec<AuditOp>,
}

/// 剪枝：保护规则（protected / age<7200 / tau>0.3 / degree>1）+ 50% 批量上限 +
/// Hebbian 剪枝 + τ 联动。
///
/// `tau` 已由 GATHER 算入 `MemberNode.tau_value`（不复算）；`now` 注入取 age。
pub fn prune(
    nodes: &[MemberNode],
    connections: &BTreeMap<String, BTreeMap<String, f64>>,
    now: f64,
    hebbian_cfg: &HebbianConfig,
    decay_threshold: f64,
    prune_ratio: f64,
) -> PruneResult {
    let mut keep: Vec<MemberNode> = Vec::new();
    let mut pruned_ids: BTreeSet<String> = BTreeSet::new();
    let mut prune_ops: Vec<AuditOp> = Vec::new();

    for node in nodes {
        let tau = node.tau_value;
        let degree = connections.get(&node.id).map_or(0, |c| c.len());
        let age = now - node.created_at;
        let is_protected = node.protected || age < 7200.0 || tau > 0.3 || degree > 1;
        if !is_protected && tau < decay_threshold {
            pruned_ids.insert(node.id.clone());
            prune_ops.push(AuditOp {
                op_type: OpType::Delete,
                node_id: node.id.clone(),
                old_value: node.content.clone(),
                new_value: String::new(),
                reason: "tau_decay".to_string(),
            });
        } else {
            keep.push(node.clone());
        }
    }

    // 批量上限：剪枝 > 50% → 中止，全保留。
    let total = nodes.len();
    if total > 0 && pruned_ids.len() as f64 > total as f64 * prune_ratio {
        return PruneResult {
            keep: nodes.to_vec(),
            connections: connections.clone(),
            pruned_count: 0,
            prune_ops: Vec::new(),
        };
    }

    // 清理被剪节点连接。
    let mut clean: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    for (src, targets) in connections {
        if pruned_ids.contains(src) {
            continue;
        }
        let filtered: BTreeMap<String, f64> = targets
            .iter()
            .filter(|(dst, _)| !pruned_ids.contains(*dst))
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        clean.insert(src.clone(), filtered);
    }

    // Hebbian 剪枝：每节点只保留 K 个最强连接。
    for conns in clean.values_mut() {
        if conns.len() > hebbian_cfg.k_sparsity {
            *conns = prune_connections(conns, hebbian_cfg);
        }
    }

    // τ-Hebbian 联动：低 τ（保护保留）节点连接权重衰减。
    let tau_map: BTreeMap<String, f64> = keep.iter().map(|n| (n.id.clone(), n.tau_value)).collect();
    tau_decay_connections(&mut clean, &tau_map, decay_threshold);

    PruneResult {
        keep,
        connections: clean,
        pruned_count: pruned_ids.len(),
        prune_ops,
    }
}

// ───────────────────────── RESOLVE（char-ngram Jaccard 真实 + 插槽） ─────────────────────────

/// 相似度插槽（embedding，留后）。
pub trait Similarity: Send + Sync {
    fn sim(&self, a: &str, b: &str) -> f64;
}

/// 一条完整包含另一条（含完全相同）才算重复：1.0，否则 0.0。
///
/// 只差版本号、端口或次数的记忆字面相似度很高，却是不同的事实，不能按相似度合并。
pub struct Containment;

impl Similarity for Containment {
    fn sim(&self, a: &str, b: &str) -> f64 {
        let dup = !a.trim().is_empty()
            && !b.trim().is_empty()
            && (contains_whole(a, b) || contains_whole(b, a));
        f64::from(u8::from(dup))
    }
}

/// `hay` 含 `needle`，且匹配处没有切断一个词、数字或版本号（「端口 80」不算含于「端口 8000」，
/// 「v6.22」不算含于「v6.22.9」）。
pub fn contains_whole(hay: &str, needle: &str) -> bool {
    fn word(c: Option<char>) -> bool {
        c.is_some_and(|c| c.is_ascii_alphanumeric())
    }
    /// 匹配边缘的字符是词字符时，外侧紧接词字符或「连接符 + 词字符」即为切断。
    fn cut(edge: Option<char>, mut outside: impl Iterator<Item = char>) -> bool {
        if !word(edge) {
            return false;
        }
        match outside.next() {
            Some('.' | '-' | '_' | ':' | '/') => word(outside.next()),
            next => word(next),
        }
    }
    hay.match_indices(needle).any(|(at, _)| {
        !cut(needle.chars().next(), hay[..at].chars().rev())
            && !cut(needle.chars().next_back(), hay[at + needle.len()..].chars())
    })
}

/// 确定性 char-ngram Jaccard（默认 n=3）。
pub struct CharNgramJaccard {
    pub n: usize,
}

impl CharNgramJaccard {
    pub fn new(n: usize) -> Self {
        Self { n: n.max(1) }
    }
}

impl Default for CharNgramJaccard {
    fn default() -> Self {
        Self { n: 3 }
    }
}

fn char_ngrams(s: &str, n: usize) -> BTreeSet<String> {
    let chars: Vec<char> = s.chars().collect();
    if chars.is_empty() {
        return BTreeSet::new();
    }
    if chars.len() < n {
        let mut set = BTreeSet::new();
        set.insert(s.to_string());
        return set;
    }
    (0..=chars.len() - n)
        .map(|i| chars[i..i + n].iter().collect::<String>())
        .collect()
}

impl Similarity for CharNgramJaccard {
    fn sim(&self, a: &str, b: &str) -> f64 {
        let ga = char_ngrams(a, self.n);
        let gb = char_ngrams(b, self.n);
        if ga.is_empty() || gb.is_empty() {
            return if ga.is_empty() && gb.is_empty() {
                1.0
            } else {
                0.0
            };
        }
        let inter = ga.intersection(&gb).count();
        let union = ga.union(&gb).count();
        inter as f64 / union as f64
    }
}

/// RESOLVE：两两 `sim >= 0.8` → 合并；一条完整包含另一条时长者胜，否则 τ 高者胜。
/// protected 永不参与，隔离域不同不合并。
/// 先按 id 升序（确定性，输入顺序无关）。
///
/// 链式合并安全：节点一旦被并走就不再作为目标，故 `ops` **按序执行**时每条的目标都仍存在
/// （`a→b, b→c`：b 带着 a 的内容并入 c），且每个 source 至多出现一次。
pub fn resolve(members: &[MemberNode], sim: &dyn Similarity) -> (Vec<MemberNode>, Vec<AuditOp>) {
    let mut nodes: Vec<MemberNode> = members.to_vec();
    nodes.sort_by(|a, b| a.id.cmp(&b.id));

    let mut merged: BTreeSet<String> = BTreeSet::new();
    let mut ops: Vec<AuditOp> = Vec::new();

    for i in 0..nodes.len() {
        if merged.contains(&nodes[i].id) || nodes[i].protected {
            continue;
        }
        for j in (i + 1)..nodes.len() {
            if merged.contains(&nodes[j].id) || nodes[j].protected {
                continue;
            }
            if nodes[i].scope != nodes[j].scope {
                continue;
            }
            let s = sim.sim(&nodes[i].content, &nodes[j].content);
            if s >= 0.8 {
                let (ci, cj) = (&nodes[i].content, &nodes[j].content);
                let i_wins = if ci != cj && ci.contains(cj.as_str()) {
                    true
                } else if ci != cj && cj.contains(ci.as_str()) {
                    false
                } else {
                    nodes[i].tau_value >= nodes[j].tau_value
                };
                let (winner, loser) = if i_wins { (i, j) } else { (j, i) };
                merged.insert(nodes[loser].id.clone());
                ops.push(AuditOp {
                    op_type: OpType::Update,
                    node_id: nodes[loser].id.clone(),
                    old_value: nodes[loser].content.clone(),
                    new_value: nodes[winner].id.clone(),
                    reason: "community_merge".to_string(),
                });
                if loser == i {
                    // i 已被并走：不能再吸收后续节点（否则后续 op 的目标已被删除）。
                    break;
                }
            }
        }
    }

    let remaining = nodes
        .into_iter()
        .filter(|n| !merged.contains(&n.id))
        .collect();
    (remaining, ops)
}

// ───────────────────────── PERSIST（InMemoryTx 真实） ─────────────────────────

/// 落库报告。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PersistReport {
    pub created: usize,
    pub deleted: usize,
    pub degraded: bool,
}

/// 写 `CommunityNode` / `HyperedgeNode` / `HyperedgeMember` 边到 `InMemoryTx`。
///
/// 无 DELETE Query（shm-store 无此 op，不动 shm-store）——`deleted` = prune_ops 删除数，
/// 删除以审计 op 体现。只 stage，commit/rollback 由调用方决定（12 tx 语义）。
pub fn persist(
    tx: &mut InMemoryTx,
    communities: &[Community],
    prune_ops: &[AuditOp],
    // merge_ops：合并审计 op，仅供 AUDIT 消费（shm-store 无 Merge/Delete Query，不落库）。
    _merge_ops: &[AuditOp],
) -> Result<PersistReport, DreamError> {
    let mut queries: Vec<Query> = Vec::new();
    let created = communities.len();
    for comm in communities {
        let mut props = Props::new();
        props.insert(
            "members".to_string(),
            PropValue::Str(comm.members.join(",")),
        );
        queries.push(Query::UpsertNode {
            label: NodeLabel::CommunityNode,
            key: comm.id.clone(),
            props,
            dense_vector: None,
        });
        let he_key = format!("he_{}", comm.id);
        queries.push(Query::UpsertNode {
            label: NodeLabel::HyperedgeNode,
            key: he_key.clone(),
            props: Props::new(),
            dense_vector: None,
        });
        for m in &comm.members {
            queries.push(Query::UpsertEdge {
                from: NodeRef {
                    label: NodeLabel::HyperedgeNode,
                    key: he_key.clone(),
                },
                to: NodeRef {
                    label: NodeLabel::EpisodeNode,
                    key: m.clone(),
                },
                label: EdgeLabel::HyperedgeMember,
                props: Props::new(),
            });
        }
    }
    tx.stage(queries)
        .map_err(|_| DreamError::StepFailed(DreamStep::Persist))?;
    Ok(PersistReport {
        created,
        deleted: prune_ops.len(),
        degraded: false,
    })
}

// ───────────────────────── AUDIT（审计链纯结构 + Hasher 插槽） ─────────────────────────

/// 哈希插槽（默认 FNV-1a 占位，非 BLAKE3）。
pub trait Hasher: Send + Sync {
    fn hash(&self, data: &[u8]) -> String;
}

/// FNV-1a 64-bit（确定性占位，标注非 BLAKE3，对齐留后）。
pub struct Fnv1aHasher;

impl Hasher for Fnv1aHasher {
    fn hash(&self, data: &[u8]) -> String {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in data {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x100_0000_01b3);
        }
        format!("{h:016x}")
    }
}

/// 审计统计。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AuditStats {
    pub node_count: usize,
    pub edge_count: usize,
}

/// 审计块（纯结构 + 链式 prev）。
#[derive(Debug, Clone, PartialEq)]
pub struct AuditBlock {
    pub prev_hash: String,
    pub ops_hash: String,
    pub stats: AuditStats,
    pub timestamp: f64,
    pub hash: String,
}

pub fn serialize_ops(ops: &[AuditOp]) -> Vec<u8> {
    let mut s = String::new();
    for op in ops {
        let t = match op.op_type {
            OpType::Delete => "delete",
            OpType::Update => "update",
        };
        s.push_str(&format!(
            "{}|{}|{}|{}|{}\n",
            t, op.node_id, op.old_value, op.new_value, op.reason
        ));
    }
    s.into_bytes()
}

/// 追加审计块：`hash = hasher(prev + ops_hash + stats + ts)`，链式 prev。
pub fn append_block(
    ops: &[AuditOp],
    stats: AuditStats,
    prev_hash: &str,
    timestamp: f64,
    hasher: &dyn Hasher,
) -> AuditBlock {
    let ops_hash = hasher.hash(&serialize_ops(ops));
    let mut data = String::new();
    data.push_str(prev_hash);
    data.push_str(&ops_hash);
    data.push_str(&format!("{}-{}", stats.node_count, stats.edge_count));
    data.push_str(&format!("{timestamp}"));
    let hash = hasher.hash(data.as_bytes());
    AuditBlock {
        prev_hash: prev_hash.to_string(),
        ops_hash,
        stats,
        timestamp,
        hash,
    }
}

// ───────────────────────── 编排（DreamPipeline） ─────────────────────────

/// Dream 上下文（各步读写）。
#[derive(Debug, Clone, PartialEq)]
pub struct DreamCtx {
    pub nodes: Vec<MemberNode>,
    pub connections: BTreeMap<String, BTreeMap<String, f64>>,
    pub communities: Vec<Community>,
    pub now: f64,
    pub tau_cfg: TauConfig,
    pub hebbian_cfg: HebbianConfig,
    pub prune_ops: Vec<AuditOp>,
    pub merge_ops: Vec<AuditOp>,
    pub summary: String,
    pub ontology: Option<String>,
    pub created: usize,
    pub deleted: usize,
    pub degraded: bool,
    pub audit_prev_hash: String,
    pub audit_hash: Option<String>,
}

/// 单步接口。
pub trait DreamStage: Send + Sync {
    fn run(&self, ctx: &mut DreamCtx) -> Result<(), DreamError>;
}

/// 顺序记录器。
#[derive(Debug, Default)]
pub struct DreamSink {
    pub executed: Vec<DreamStep>,
}

/// Dream 报告（确定性、可比较）。
#[derive(Debug, Clone, PartialEq)]
pub struct DreamReport {
    pub executed: Vec<DreamStep>,
    pub created: usize,
    pub deleted: usize,
    pub degraded: bool,
    pub audit_hash: Option<String>,
}

/// 编排器：按 `DREAM_ORDER` 执行 8 步，缺步构造期 `Err`，执行期短路。
pub struct DreamPipeline {
    stages: BTreeMap<DreamStep, Box<dyn DreamStage>>,
}

impl DreamPipeline {
    /// 构造：缺步 → `Err(MissingStage)`。`BTreeMap` 键唯一，重复结构性不可能。
    pub fn new(stages: BTreeMap<DreamStep, Box<dyn DreamStage>>) -> Result<Self, DreamError> {
        for s in DREAM_ORDER {
            if !stages.contains_key(&s) {
                return Err(DreamError::MissingStage(s));
            }
        }
        Ok(Self { stages })
    }

    /// 按 `DREAM_ORDER` 执行；某步 `Err` → 短路（后续步不执行）。
    pub fn run(&self, ctx: &mut DreamCtx, sink: &mut DreamSink) -> Result<DreamReport, DreamError> {
        for step in DREAM_ORDER {
            let stage = self.stages.get(&step).expect("构造期已校验全 8 步");
            stage.run(ctx)?;
            sink.executed.push(step);
        }
        Ok(DreamReport {
            executed: sink.executed.clone(),
            created: ctx.created,
            deleted: ctx.deleted,
            degraded: ctx.degraded,
            audit_hash: ctx.audit_hash.clone(),
        })
    }
}

// ───────────────────────── 8 个具体 Stage ─────────────────────────

/// GATHER 步。
pub struct GatherStage;

impl DreamStage for GatherStage {
    fn run(&self, ctx: &mut DreamCtx) -> Result<(), DreamError> {
        ctx.nodes = gather(&ctx.nodes, ctx.now, &ctx.tau_cfg);
        Ok(())
    }
}

/// CLUSTER 步。
pub struct ClusterStage {
    pub detector: Box<dyn CommunityDetector>,
}

impl DreamStage for ClusterStage {
    fn run(&self, ctx: &mut DreamCtx) -> Result<(), DreamError> {
        let ids: Vec<String> = ctx.nodes.iter().map(|n| n.id.clone()).collect();
        let edges: Vec<(String, String)> = ctx
            .connections
            .iter()
            .flat_map(|(src, targets)| targets.keys().map(move |dst| (src.clone(), dst.clone())))
            .collect();
        ctx.communities = cluster(&ids, &edges, self.detector.as_ref())
            .map_err(|_| DreamError::StepFailed(DreamStep::Cluster))?;
        Ok(())
    }
}

/// CLUSTER 步（语义版）：用节点自带的向量聚类，不看 `connections`。
pub struct SemanticClusterStage {
    pub threshold: f32,
}

impl DreamStage for SemanticClusterStage {
    fn run(&self, ctx: &mut DreamCtx) -> Result<(), DreamError> {
        ctx.communities = semantic_cluster(&ctx.nodes, self.threshold);
        Ok(())
    }
}

/// SYNTHESIZE 步。
pub struct SynthesizeStage {
    pub synth: Box<dyn Synthesizer>,
}

impl DreamStage for SynthesizeStage {
    fn run(&self, ctx: &mut DreamCtx) -> Result<(), DreamError> {
        let contents: Vec<String> = ctx.nodes.iter().map(|n| n.content.clone()).collect();
        let refs: Vec<&str> = contents.iter().map(|s| s.as_str()).collect();
        let keywords = extract_keywords(&refs);
        ctx.summary = self.synth.summarize(&refs, &keywords);
        Ok(())
    }
}

/// 本体演化步。
pub struct OntologyStage {
    pub evolver: Box<dyn OntologyEvolver>,
}

impl DreamStage for OntologyStage {
    fn run(&self, ctx: &mut DreamCtx) -> Result<(), DreamError> {
        ctx.ontology = self.evolver.evolve(ctx);
        Ok(())
    }
}

/// PRUNE 步。
pub struct PruneStage {
    pub decay_threshold: f64,
    pub prune_ratio: f64,
}

impl DreamStage for PruneStage {
    fn run(&self, ctx: &mut DreamCtx) -> Result<(), DreamError> {
        let r = prune(
            &ctx.nodes,
            &ctx.connections,
            ctx.now,
            &ctx.hebbian_cfg,
            self.decay_threshold,
            self.prune_ratio,
        );
        ctx.nodes = r.keep;
        ctx.connections = r.connections;
        ctx.deleted += r.pruned_count;
        ctx.prune_ops = r.prune_ops;
        Ok(())
    }
}

/// RESOLVE 步：只在同一社区内合并；之后社区只留仍存在的成员，剩不到 2 个的去掉。
pub struct ResolveStage {
    pub sim: Box<dyn Similarity>,
}

impl DreamStage for ResolveStage {
    fn run(&self, ctx: &mut DreamCtx) -> Result<(), DreamError> {
        let by_id: BTreeMap<&str, &MemberNode> =
            ctx.nodes.iter().map(|n| (n.id.as_str(), n)).collect();
        let mut ops: Vec<AuditOp> = Vec::new();
        for comm in &ctx.communities {
            let members: Vec<MemberNode> = comm
                .members
                .iter()
                .filter_map(|id| by_id.get(id.as_str()).map(|n| (*n).clone()))
                .collect();
            ops.extend(resolve(&members, self.sim.as_ref()).1);
        }
        let merged: BTreeSet<&str> = ops.iter().map(|op| op.node_id.as_str()).collect();
        ctx.nodes.retain(|n| !merged.contains(n.id.as_str()));
        let alive: BTreeSet<&str> = ctx.nodes.iter().map(|n| n.id.as_str()).collect();
        for comm in &mut ctx.communities {
            comm.members.retain(|m| alive.contains(m.as_str()));
        }
        ctx.communities.retain(|c| c.members.len() > 1);
        ctx.merge_ops = ops;
        Ok(())
    }
}

/// PERSIST 步（写共享 sink，每次新 `InMemoryTx` stage+commit）。
pub struct PersistStage {
    pub sink: Arc<Mutex<Vec<Query>>>,
}

impl DreamStage for PersistStage {
    fn run(&self, ctx: &mut DreamCtx) -> Result<(), DreamError> {
        let mut tx = InMemoryTx::new(self.sink.clone());
        let r = persist(&mut tx, &ctx.communities, &ctx.prune_ops, &ctx.merge_ops)
            .map_err(|_| DreamError::StepFailed(DreamStep::Persist))?;
        ctx.created += r.created;
        ctx.deleted += r.deleted;
        ctx.degraded |= r.degraded;
        tx.commit()
            .map_err(|_| DreamError::StepFailed(DreamStep::Persist))?;
        Ok(())
    }
}

/// AUDIT 步。
pub struct AuditStage {
    pub hasher: Box<dyn Hasher>,
    pub stats: AuditStats,
}

impl DreamStage for AuditStage {
    fn run(&self, ctx: &mut DreamCtx) -> Result<(), DreamError> {
        let mut ops: Vec<AuditOp> = Vec::new();
        ops.extend(ctx.prune_ops.iter().cloned());
        ops.extend(ctx.merge_ops.iter().cloned());
        let block = append_block(
            &ops,
            self.stats,
            &ctx.audit_prev_hash,
            ctx.now,
            self.hasher.as_ref(),
        );
        ctx.audit_prev_hash = block.hash.clone();
        ctx.audit_hash = Some(block.hash);
        Ok(())
    }
}
