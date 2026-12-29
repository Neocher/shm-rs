//! 步骤 id + 权威顺序常量 + 步骤 trait + 内置最小/占位步骤。

use std::sync::{Arc, Mutex};

use shm_store::{
    InMemoryTx, NodeLabel, Props, Query, QueueError, SingleWriter, Transaction, WriteOp,
    WriterQueue,
};

use crate::error::PipelineError;
use crate::pipeline::WriteContext;

/// 12 个原子步（封闭枚举，固定顺序）。
///
/// SDD §2.4 权威定序：双门控（τ 注册 + SSM）为 2 个原子步，
/// 抽取/消歧/版本链为 3 个原子步，合计 12 步。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum WriteStepId {
    TauRegister,
    SsmGate,
    RpeGate,
    DefensePrecheck,
    OntologyValidate,
    WriteQueue,
    ConflictRevoke,
    ExtractFacts,
    Disambiguate,
    VersionChain,
    AsyncEmbedding,
    HyperedgeCreate,
}

/// 权威顺序（`WritePipeline::new` 据此做构造期顺序强校验）。
pub const PIPELINE_ORDER: [WriteStepId; 12] = [
    WriteStepId::TauRegister,
    WriteStepId::SsmGate,
    WriteStepId::RpeGate,
    WriteStepId::DefensePrecheck,
    WriteStepId::OntologyValidate,
    WriteStepId::WriteQueue,
    WriteStepId::ConflictRevoke,
    WriteStepId::ExtractFacts,
    WriteStepId::Disambiguate,
    WriteStepId::VersionChain,
    WriteStepId::AsyncEmbedding,
    WriteStepId::HyperedgeCreate,
];

/// 单步产出：继续，或短路（后续步不执行）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepOutcome {
    Continue,
    ShortCircuit { reason: &'static str },
}

/// 可替换步骤（每步实现 `run`；步骤算法留 M3 后续子任务）。
pub trait PipelineStep: Send + Sync {
    /// 本步 id（须与 `PIPELINE_ORDER` 对应位置一致）。
    fn id(&self) -> WriteStepId;
    /// 是否启用（RPE 默认关；禁用步不执行、不计数）。
    fn enabled(&self) -> bool {
        true
    }
    /// 执行本步（对 `ctx` 就地更新）。
    fn run(&self, ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError>;
}

/// 占位步骤（返回 `Continue`；算法留后续任务，占位不短路）。
pub struct NoopStep {
    id: WriteStepId,
}

impl NoopStep {
    pub fn new(id: WriteStepId) -> Self {
        Self { id }
    }
}

impl PipelineStep for NoopStep {
    fn id(&self) -> WriteStepId {
        self.id
    }
    fn run(&self, _ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        Ok(StepOutcome::Continue)
    }
}

/// 门控步骤：`block=true` 时短路（`reason` 由 `WritePipeline::run` 映射到 `PipelineOutcome`），否则放行。
pub struct GateStep {
    id: WriteStepId,
    reason: &'static str,
    block: bool,
}

impl GateStep {
    /// 放行（不短路）。
    pub fn open(id: WriteStepId) -> Self {
        Self {
            id,
            reason: "",
            block: false,
        }
    }

    /// 短路（`reason` 由 `WritePipeline::run` 映射到 `PipelineOutcome`）。
    pub fn block(id: WriteStepId, reason: &'static str) -> Self {
        Self {
            id,
            reason,
            block: true,
        }
    }
}

impl PipelineStep for GateStep {
    fn id(&self) -> WriteStepId {
        self.id
    }
    fn run(&self, _ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        if self.block {
            Ok(StepOutcome::ShortCircuit {
                reason: self.reason,
            })
        } else {
            Ok(StepOutcome::Continue)
        }
    }
}

/// RPE 门控（默认关：`enabled=false` 时整步被跳过，其余步照跑）。
pub struct RpeGateStep {
    enabled: bool,
}

impl RpeGateStep {
    /// 默认关（对齐 `write.py` `write_gate.enabled=false` 零回归）。
    pub fn new() -> Self {
        Self { enabled: false }
    }

    pub fn with_enabled(enabled: bool) -> Self {
        Self { enabled }
    }
}

impl Default for RpeGateStep {
    fn default() -> Self {
        Self::new()
    }
}

impl PipelineStep for RpeGateStep {
    fn id(&self) -> WriteStepId {
        WriteStepId::RpeGate
    }
    fn enabled(&self) -> bool {
        self.enabled
    }
    fn run(&self, _ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        Ok(StepOutcome::Continue)
    }
}

/// 步骤 6 真实接：`WriterQueue`（单写）+ `InMemoryTx`（事务原子落库）。
///
/// 满 → `Err(PipelineError::WriteQueueBusy)`（503 语义），后续步不执行。
pub struct WriteQueueStep {
    queue: Arc<Mutex<WriterQueue>>,
    sink: Arc<Mutex<Vec<Query>>>,
}

impl WriteQueueStep {
    pub fn new(queue: Arc<Mutex<WriterQueue>>, sink: Arc<Mutex<Vec<Query>>>) -> Self {
        Self { queue, sink }
    }
}

impl PipelineStep for WriteQueueStep {
    fn id(&self) -> WriteStepId {
        WriteStepId::WriteQueue
    }
    fn run(&self, ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        // 对齐 `qsubmit(_write_episode_with_session)`：入 episode_data。
        let op = WriteOp {
            query: Query::UpsertNode {
                label: NodeLabel::EpisodeNode,
                key: ctx.episode_id.clone(),
                props: Props::new(),
                dense_vector: None,
            },
        };
        // 入队（满 → 503；closed/timeout → Store）。
        self.queue
            .lock()
            .unwrap()
            .enqueue(op)
            .map_err(|e| match e {
                QueueError::Full => PipelineError::WriteQueueBusy,
                QueueError::Closed => PipelineError::Store("write queue closed".to_string()),
                QueueError::Timeout => PipelineError::Store("write queue timeout".to_string()),
            })?;
        // drain + 事务原子落库（stage → commit 一次性可见）。
        let mut guard = self.queue.lock().unwrap();
        let ops: Vec<Query> = guard.drain().into_iter().map(|w| w.query).collect();
        drop(guard);
        let mut tx = InMemoryTx::new(self.sink.clone());
        tx.stage(ops)
            .map_err(|e| PipelineError::Store(e.to_string()))?;
        tx.commit()
            .map_err(|e| PipelineError::Store(e.to_string()))?;
        Ok(StepOutcome::Continue)
    }
}

/// 双门控 A：τ 注册（确定性，无 ML）。
///
/// `importance = min(1.0, content_len/1000)` → `ctx.tau_initial`。
pub struct TauRegisterStep;

impl TauRegisterStep {
    pub fn new() -> Self {
        Self
    }
}

impl Default for TauRegisterStep {
    fn default() -> Self {
        Self::new()
    }
}

impl PipelineStep for TauRegisterStep {
    fn id(&self) -> WriteStepId {
        WriteStepId::TauRegister
    }
    fn run(&self, ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        let importance = (ctx.content.len() as f64 / 1000.0).min(1.0);
        ctx.tau_initial = importance;
        Ok(StepOutcome::Continue)
    }
}

/// 可替换 SSM 分类器（默认确定性 keep；真实 ML 权重留后续）。
pub trait SsmClassifier: Send + Sync {
    /// `force_promote` 由调用方先行判定（绕过）；此处仅决定「keep 与否」。
    fn should_keep(&self, content_len: usize, force_promote: bool) -> bool;
}

/// 双门控 B：SSM 门控（`force_promote` 绕过；否则 `classifier.should_keep`；false → `ShortCircuit{"filtered"}`）。
pub struct SsmGateStep {
    classifier: Box<dyn SsmClassifier>,
}

impl SsmGateStep {
    pub fn new(classifier: Box<dyn SsmClassifier>) -> Self {
        Self { classifier }
    }
}

impl PipelineStep for SsmGateStep {
    fn id(&self) -> WriteStepId {
        WriteStepId::SsmGate
    }
    fn run(&self, ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        if ctx.force_promote
            || self
                .classifier
                .should_keep(ctx.content.len(), ctx.force_promote)
        {
            Ok(StepOutcome::Continue)
        } else {
            ctx.filtered = true;
            Ok(StepOutcome::ShortCircuit { reason: "filtered" })
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// R9-9：`ExtractFacts` 真实步骤 + 4 规则确定性实体抽取（对齐 Python
// `core/entity_resolver.py::_extract_entities`；手写匹配器，零 regex crate）
// ─────────────────────────────────────────────────────────────────────────────

/// 规则抽取的实体候选（`name` / `entity_type` / `position`）。
///
/// `position` = 原文 Unicode 字符下标（对齐 Python `m.start()`）。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EntityCandidate {
    pub name: String,
    /// `"Person"` | `"Organization"`。
    pub entity_type: String,
    pub position: usize,
}

/// 中文人称谓后缀（Python `(?:先生|女士|博士|教授|老师)`）。
const CN_PERSON_TITLES: [&str; 5] = ["先生", "女士", "博士", "教授", "老师"];
/// 中文组织后缀（Python `(?:公司|集团|大学|科技|有限)`）。
const CN_ORG_SUFFIXES: [&str; 5] = ["公司", "集团", "大学", "科技", "有限"];

fn is_cjk(c: char) -> bool {
    ('\u{4e00}'..='\u{9fff}').contains(&c)
}

/// Python `\w` 近似（Unicode 字母数字 + `_`；CJK 亦为 `\w` → `\b` 语义与 Python 一致）。
fn is_py_word_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// 扫描 `\b([A-Z][a-z]+\s+[A-Z][a-z]+)\b`（左起、非重叠；贪心 + 回溯语义对齐 CPython `re`）。
fn scan_en_person(chars: &[char]) -> Vec<(String, usize)> {
    let n = chars.len();
    let mut out = Vec::new();
    let mut i = 0;
    while i < n {
        if chars[i].is_ascii_uppercase() && (i == 0 || !is_py_word_char(chars[i - 1])) {
            let mut j = i + 1;
            while j < n && chars[j].is_ascii_lowercase() {
                j += 1;
            }
            if j > i + 1 {
                let mut k = j;
                while k < n && chars[k].is_whitespace() {
                    k += 1;
                }
                if k > j && k < n && chars[k].is_ascii_uppercase() {
                    let mut l = k + 1;
                    while l < n && chars[l].is_ascii_lowercase() {
                        l += 1;
                    }
                    if l > k + 1 && (l == n || !is_py_word_char(chars[l])) {
                        out.push((chars[i..l].iter().collect(), i));
                        i = l;
                        continue;
                    }
                }
            }
        }
        i += 1;
    }
    out
}

/// 扫描 `\b([A-Z]{2,})\b` 且 `len >= 3`（长度 2 的正则成立但 Python 侧丢弃）。
fn scan_en_acronym(chars: &[char]) -> Vec<(String, usize)> {
    let n = chars.len();
    let mut out = Vec::new();
    let mut i = 0;
    while i < n {
        if chars[i].is_ascii_uppercase() && (i == 0 || !is_py_word_char(chars[i - 1])) {
            let mut j = i + 1;
            while j < n && chars[j].is_ascii_uppercase() {
                j += 1;
            }
            if j - i >= 2 && (j == n || !is_py_word_char(chars[j])) {
                if j - i >= 3 {
                    out.push((chars[i..j].iter().collect(), i));
                }
                i = j;
                continue;
            }
        }
        i += 1;
    }
    out
}

/// 扫描 `[\u4e00-\u9fff]{min_run,max_run}(?:suffix...)`（左起、非重叠、贪心回溯对齐 `re`）。
fn scan_cn_suffix(
    chars: &[char],
    min_run: usize,
    max_run: usize,
    suffixes: &[&str],
) -> Vec<(String, usize)> {
    let n = chars.len();
    let suffix_chars: Vec<Vec<char>> = suffixes.iter().map(|s| s.chars().collect()).collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < n {
        if is_cjk(chars[i]) {
            let mut run_end = i;
            while run_end < n && is_cjk(chars[run_end]) {
                run_end += 1;
            }
            let hi = (run_end - i).min(max_run);
            let mut hit: Option<usize> = None;
            if hi >= min_run {
                for k in (min_run..=hi).rev() {
                    let after = i + k;
                    if suffix_chars
                        .iter()
                        .any(|sc| after + sc.len() <= n && chars[after..after + sc.len()] == sc[..])
                    {
                        hit = Some(k);
                        break;
                    }
                }
            }
            if let Some(k) = hit {
                let end = i + k + 2;
                out.push((chars[i..end].iter().collect(), i));
                i = end;
                continue;
            }
        }
        i += 1;
    }
    out
}

/// 4 规则实体抽取（对齐 `entity_resolver.py::_extract_entities`）。
///
/// 追加序 = 规则 1（EN 人名）→ 2（EN 缩写）→ 3（中文称谓）→ 4（中文组织），
/// 再按 `position` 稳定排序；同位置多规则命中保持追加序。
/// **D-dedup（规格性新增）**：按 `(name, entity_type)` 去重（保留排序后首次出现）——
/// Python `_extract_entities` 不去重；写层同 id upsert + MENTIONS 幂等边结果等价。
pub fn extract_entity_candidates(content: &str) -> Vec<EntityCandidate> {
    let chars: Vec<char> = content.chars().collect();
    let mut raw: Vec<EntityCandidate> = Vec::new();
    for (name, position) in scan_en_person(&chars) {
        raw.push(EntityCandidate {
            name,
            entity_type: "Person".to_string(),
            position,
        });
    }
    for (name, position) in scan_en_acronym(&chars) {
        raw.push(EntityCandidate {
            name,
            entity_type: "Organization".to_string(),
            position,
        });
    }
    for (name, position) in scan_cn_suffix(&chars, 2, 4, &CN_PERSON_TITLES) {
        raw.push(EntityCandidate {
            name,
            entity_type: "Person".to_string(),
            position,
        });
    }
    for (name, position) in scan_cn_suffix(&chars, 2, 8, &CN_ORG_SUFFIXES) {
        raw.push(EntityCandidate {
            name,
            entity_type: "Organization".to_string(),
            position,
        });
    }
    // Python `entities.sort(key=lambda e: e["position"])`（稳定排序）。
    raw.sort_by_key(|e| e.position);
    // D-dedup：按 (name, entity_type) 去重，保留首次出现。
    let mut seen = std::collections::BTreeSet::new();
    raw.into_iter()
        .filter(|e| seen.insert((e.name.clone(), e.entity_type.clone())))
        .collect()
}

/// `ExtractFacts` 步骤（第 8 步）：4 规则实体抽取 → 写入 `ctx.entities`（纯函数、无 store）。
pub struct ExtractFactsStep;

impl ExtractFactsStep {
    pub fn new() -> Self {
        Self
    }
}

impl Default for ExtractFactsStep {
    fn default() -> Self {
        Self::new()
    }
}

impl PipelineStep for ExtractFactsStep {
    fn id(&self) -> WriteStepId {
        WriteStepId::ExtractFacts
    }
    fn run(&self, ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        ctx.entities = extract_entity_candidates(&ctx.content);
        Ok(StepOutcome::Continue)
    }
}
