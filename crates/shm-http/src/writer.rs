//! OverGraph 真实写后端（R4 / TASK-20261228-14）。
//!
//! `OverGraphWriterBackend` 持有 `OverGraphStore`（调用方给 tmp 路径）+ 12 步门控管线：
//! `TauRegister` / `SsmGate` / `RpeGate` / `DefensePrecheck` 真实，其余 7 步 `NoopStep`
//! 占位（真实化留 -15/-16）。`Created` 时 `UpsertNode{EpisodeNode}`（flush 由 shm-server
//! 周期/退出/quiet 后台线程负责，R9-1）；`BlockedByDefense` / `Error` 不落库。
//!
//! 测试可经 [`OverGraphWriterBackend::store`] 取共享句柄读回（`Store::execute(GetNode)`）。

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use shm_engine::{
    DefenseChecker, DefensePrecheckStep, DefenseVerdict, EntityCandidate, ExtractFactsStep,
    NoopStep, PipelineOutcome, PipelineStep, RpeGateStep, SsmClassifier, SsmGateStep, TauConfig,
    TauRegisterStep, WritePipeline, WriteRequest, WriteStepId, extract_entity_candidates,
};
use shm_model::Entity;
use shm_store::{EdgeLabel, NodeLabel, NodeRef, PropValue, Props, StoreError};
use shm_store_overgraph::OverGraphStore;

mod ops;

use crate::CommunitySummary;
use crate::bm25::Bm25Index;
use crate::conflicts::ConflictWrite;
use crate::entity_index::EntityIndex;
use crate::fact_queue::FactQueueHandle;
use crate::hyperedge_create::{HyperedgeOutcome, HyperedgeSpec};
use crate::index_rebuild::IndexRebuild;
use crate::reconcile::{ReconcileLog, ReconcileOutcome, ReconcileRequest};
use crate::sidecar::audit::AuditBackend;
use crate::{
    ArchiveOutcome, DeleteNamespaceOutcome, DreamApplyOps, DreamApplyOutcome, Embed, MediaError,
    MediaKind, MultimodalInput, MultimodalResult, PromoteOutcome, RelationItem, RelationsOutcome,
    RestoreOutcome, SupersedeOutcome, WriteInput, WriteResult, WriterBackend, supersede,
};

/// `error_details` 上限（对齐 Python：最多 3 条）。
const ERROR_DETAILS_MAX: usize = 3;
/// 单条 `error_details` 截断字符数（对齐 Python `str(e)[:80]`）。
const ERROR_DETAIL_CHARS: usize = 80;

/// R9-9 超边窗口（秒；对齐 Python `_auto_create_hyperedges`：3600s 情节窗 / 300s 时态窗）。
const HYPEREDGE_WINDOW_SECS: f64 = 3600.0;
/// R9-9 时态窗口（秒）。
const HYPEREDGE_TEMPORAL_SECS: f64 = 300.0;
/// R9-9 每 source 窗口缓冲上限（对齐 Python `LIMIT 20`）。
const HYPEREDGE_RECENT_CAP: usize = 20;

/// R9-10：apply 审计 op 的 reason（prune 删除）。
const APPLY_REASON_PRUNE: &str = "dream_apply: prune";
/// R9-10：apply 审计 op 的 reason（merge：重复的一条归档）。
const APPLY_REASON_MERGE: &str = "dream_apply: merge";
/// 归档的重复记忆指向保留下来的那条；`POST /episodes/{id}/restore` 时清掉。
const MERGED_INTO: &str = "merged_into";
/// 归档后又被恢复的记忆：不再自动归档。
const KEEP_DUPLICATE: &str = "keep_duplicate";
/// 审计 `reason`：前一个块已记账、但因存储出错而没有执行的 op。
const APPLY_REASON_NOT_EXECUTED: &str = "dream_apply: not executed (store error)";

/// 一条已算好、待执行的 dream 变更。
enum DreamChange {
    Prune {
        id: String,
    },
    /// `source` 归档并记下 `target`；`target` 不动。
    Merge {
        source: String,
        target: String,
    },
}

/// 追加一条 error detail：最多 3 条、每条截断 80 字符（对齐 Python `error_details`）。
fn push_error_detail(details: &mut Vec<String>, message: &str) {
    if details.len() < ERROR_DETAILS_MAX {
        details.push(message.chars().take(ERROR_DETAIL_CHARS).collect());
    }
}

/// 默认 SSM 分类器：确定性全放行（真实 ML 权重留后续）。
struct KeepAll;

impl SsmClassifier for KeepAll {
    fn should_keep(&self, _content_len: usize, _force_promote: bool) -> bool {
        true
    }
}

/// 默认防御检查器：全放行。
struct AllowAll;

impl DefenseChecker for AllowAll {
    fn pre_check(&self, _content: &str, _source: &str) -> DefenseVerdict {
        DefenseVerdict::Allow
    }
}

/// 每进程唯一 id 基（R8W-5）：`{:x}-{pid}`，`LazyLock` 进程内只算一次，
/// 同进程多个 writer 实例共享同一 base（同进程内 id 序列仍确定）。
static PROCESS_ID_BASE: LazyLock<String> = LazyLock::new(|| {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{:x}-{}", nanos, std::process::id())
});

fn process_id_base() -> String {
    (*PROCESS_ID_BASE).clone()
}

/// 写管线可替换组件（默认：SSM 全放行 / 防御全放行 / RPE 关闭 / 无媒体目录，零回归）。
pub struct WriterOptions {
    pub classifier: Box<dyn SsmClassifier>,
    pub defense: Box<dyn DefenseChecker>,
    pub rpe_enabled: bool,
    /// 媒体落盘目录（`None` → 携带媒体的 multimodal 请求 fail-closed 503）。
    pub media_dir: Option<PathBuf>,
    /// 内容向量来源（R8W-2；`None` → 不写 dense_vector，既有行为零回归）。
    /// R9-6：`Arc`（多 worker 并发共享）。
    pub embed: Option<Arc<dyn Embed>>,
    /// id 基（R8W-5；`None` → 进程级 `process_id_base()`，`Some(s)` → 测试/重启模拟注入）。
    pub id_base: Option<String>,
    /// 每次成功 upsert 后回调一次（R9-1 P6；`None` → 不回调，既有测试零回归）。
    pub on_write: Option<Arc<dyn Fn() + Send + Sync>>,
    /// batch 末尾 flush 一次（R9-1 P3；默认 `true`）。
    pub flush_after_batch: bool,
    /// 写单通道门（R9-6 P4；`None` → 不加锁，既有行为零回归）。
    ///
    /// 只包「store 变更段」（upsert_node / upsert_edge / delete_node / flush）；
    /// 不包 embed 计算与纯管线步（修正 2）。
    pub write_gate: Option<Arc<Mutex<()>>>,
    /// R9-7：BM25 内存倒排索引（`None` → 不维护索引，既有行为零回归）。
    ///
    /// 在写门 `lock_write()` 内、store 变更成功后更新（add/remove）；失败路径不触碰索引。
    pub bm25: Option<Arc<RwLock<Bm25Index>>>,
    /// R9-16：实体内存索引（`None` → 不维护，既有行为零回归）。
    ///
    /// 在写门内、EntityNode/MENTIONS 落库成功后更新；失败路径不触碰。
    pub entities: Option<Arc<RwLock<EntityIndex>>>,
    /// R9-13：LLM 事实抽取异步队列句柄（`None` → 不入队，既有行为零回归）。
    ///
    /// `run_pipeline` 在 `persist_episode` 成功（`Created`）且
    /// `content.chars().count() >= MIN_CONTENT_CHARS` 后仅 `try_send`（非阻塞；满则丢弃）。
    pub fact_queue: Option<FactQueueHandle>,
    /// 是否允许 `apply_dream` 删除记忆（不可逆；默认 `false`）。只归档重复记忆的不受限。
    pub dream_apply_enabled: bool,
    /// 写出无向量节点后置位，通知 [`crate::VectorBackfill`] 补录（`None` → 不通知）。
    pub vector_pending: Option<Arc<AtomicBool>>,
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            classifier: Box::new(KeepAll),
            defense: Box::new(AllowAll),
            rpe_enabled: false,
            media_dir: None,
            embed: None,
            id_base: None,
            on_write: None,
            flush_after_batch: true,
            write_gate: None,
            bm25: None,
            entities: None,
            fact_queue: None,
            dream_apply_enabled: false,
            vector_pending: None,
        }
    }
}

/// 真实写后端：`OverGraphStore` + 12 步门控管线。
pub struct OverGraphWriterBackend {
    store: Arc<OverGraphStore>,
    pipeline: WritePipeline,
    seq: AtomicU64,
    media_dir: Option<PathBuf>,
    media_seq: AtomicU64,
    embed: Option<Arc<dyn Embed>>,
    id_base: String,
    on_write: Option<Arc<dyn Fn() + Send + Sync>>,
    flush_after_batch: bool,
    flush_count: Arc<AtomicUsize>,
    write_gate: Option<Arc<Mutex<()>>>,
    bm25: Option<Arc<RwLock<Bm25Index>>>,
    /// R9-16：实体内存索引（`None` → 不维护）。
    entities: Option<Arc<RwLock<EntityIndex>>>,
    /// R9-13：LLM 事实抽取异步队列句柄（`None` → 不入队）。
    fact_queue: Option<FactQueueHandle>,
    /// 是否允许 `apply_dream` 删除记忆。
    dream_apply_enabled: bool,
    vector_pending: Option<Arc<AtomicBool>>,
    /// R9-9：按 source 的进程内窗口缓冲（`(created_at, episode_id)`，插入序 ≈ 升序；
    /// 每次判定前剪枝 `< now-3600` 并截到最新 20 条；D-window 漂移）。
    recent: Mutex<BTreeMap<String, Vec<(f64, String)>>>,
    /// R9-9：超边序号（`hedge:{id_base}:{seq}`，单调）。
    hedge_seq: AtomicU64,
    /// `/reconcile` 的消解日志（进程内环形缓冲）。
    conflict_log: crate::reconcile::ConflictLog,
    /// `/index/rebuild` 正在跑。
    rebuilding: AtomicBool,
}

impl OverGraphWriterBackend {
    /// 用默认组件装配（SSM 全放行 / 防御全放行 / RPE 关闭）。
    pub fn new(store: OverGraphStore) -> Self {
        Self::with_options(store, WriterOptions::default())
    }

    /// 按给定组件装配（测试注入 SSM 拒 / 防御 block 等）。
    pub fn with_options(store: OverGraphStore, opts: WriterOptions) -> Self {
        // 顺序 == 权威 PIPELINE_ORDER（TauRegister → SsmGate → RpeGate → DefensePrecheck →
        // OntologyValidate → WriteQueue → ConflictRevoke → ExtractFacts → Disambiguate →
        // VersionChain → AsyncEmbedding → HyperedgeCreate）。
        let steps: Vec<Box<dyn PipelineStep>> = vec![
            Box::new(TauRegisterStep::new()),
            Box::new(SsmGateStep::new(opts.classifier)),
            Box::new(RpeGateStep::with_enabled(opts.rpe_enabled)),
            Box::new(DefensePrecheckStep::new(opts.defense)),
            Box::new(NoopStep::new(WriteStepId::OntologyValidate)),
            Box::new(NoopStep::new(WriteStepId::WriteQueue)),
            Box::new(NoopStep::new(WriteStepId::ConflictRevoke)),
            Box::new(ExtractFactsStep::new()),
            Box::new(NoopStep::new(WriteStepId::Disambiguate)),
            Box::new(NoopStep::new(WriteStepId::VersionChain)),
            Box::new(NoopStep::new(WriteStepId::AsyncEmbedding)),
            Box::new(NoopStep::new(WriteStepId::HyperedgeCreate)),
        ];
        let pipeline = WritePipeline::new(steps).expect("R4 管线步骤序列必须是权威 PIPELINE_ORDER");
        let id_base = opts.id_base.unwrap_or_else(process_id_base);
        Self {
            store: Arc::new(store),
            pipeline,
            seq: AtomicU64::new(0),
            media_dir: opts.media_dir,
            media_seq: AtomicU64::new(0),
            embed: opts.embed,
            id_base,
            on_write: opts.on_write,
            flush_after_batch: opts.flush_after_batch,
            flush_count: Arc::new(AtomicUsize::new(0)),
            write_gate: opts.write_gate,
            bm25: opts.bm25,
            entities: opts.entities,
            fact_queue: opts.fact_queue,
            dream_apply_enabled: opts.dream_apply_enabled,
            vector_pending: opts.vector_pending,
            recent: Mutex::new(BTreeMap::new()),
            hedge_seq: AtomicU64::new(0),
            conflict_log: crate::reconcile::ConflictLog::default(),
            rebuilding: AtomicBool::new(false),
        }
    }

    /// 取写门（`None` → 不锁）。单锁无嵌套（修正 2）。
    fn lock_write(&self) -> Option<MutexGuard<'_, ()>> {
        self.write_gate
            .as_ref()
            .map(|gate| gate.lock().unwrap_or_else(|poisoned| poisoned.into_inner()))
    }

    /// 后端自身 `flush()` 调用次数（T-F6/T-F8：batch 末尾 1 次 / 单条写 0 次）。
    pub fn flush_count(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.flush_count)
    }

    /// 成功 upsert 后通知写计数（P6；失败不调）。
    fn notify_write(&self) {
        if let Some(cb) = &self.on_write {
            cb();
        }
    }

    /// R9-7：同步 BM25 索引（upsert 语义：同 id 先删旧再插新；空 content → 移除）。
    /// 只在写门内、store 变更成功后调用（失败路径不触碰索引）。
    fn bm25_add(&self, id: &str, content: &str) {
        if let Some(index) = &self.bm25 {
            index
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .add(id, content);
        }
    }

    /// R9-16：实体索引 upsert（`norm_name → entity_id`）；写门内、store 成功后调用。
    /// 纯 `HashMap::insert`（不扩写门驻锁）。
    fn entity_add(&self, norm_name: &str, entity_id: &str) {
        if let Some(index) = &self.entities {
            index
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(norm_name, entity_id);
        }
    }

    /// R9-7：从 BM25 索引移除（幂等）。
    fn bm25_remove(&self, id: &str) {
        if let Some(index) = &self.bm25 {
            index
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(id);
        }
    }

    /// batch 末尾 flush（`flush_after_batch=true` 时才真正调用；失败只留痕不 panic）。
    fn flush_once(&self) {
        let result = {
            let _guard = self.lock_write();
            self.store.flush_shared().map(|_| ())
        };
        self.flush_count.fetch_add(1, Ordering::SeqCst);
        if let Err(e) = result {
            eprintln!("writer: flush after batch failed: {e}");
        }
    }

    /// 共享底层 store 句柄（测试读回 / 关闭 store 触发 503）。
    pub fn store(&self) -> Arc<OverGraphStore> {
        Arc::clone(&self.store)
    }

    /// 内容 → 向量（未注入 embed 或任一 `EmbedError` → `None`，软降级写无向量节点）。
    fn embed_content(&self, content: &str) -> Option<Vec<f32>> {
        self.embed.as_ref().and_then(|e| {
            e.embed(content)
                .map_err(|err| eprintln!("writer: embed failed: {err}"))
                .ok()
        })
    }

    /// `UpsertNode{EpisodeNode}`，带 dense 降级：`dense_vector: Some(v)` 被引擎拒（D8 非 dense 库）
    /// → retry 一次 `None` 落库；`None` 也 Err 才冒泡（P1）。
    ///
    /// 最终没带向量落库 → 置 `vector_pending`（在落库之后，补录扫描才看得到它）。
    fn upsert_episode_node(
        &self,
        key: String,
        props: Props,
        dense: Option<Vec<f32>>,
    ) -> Result<(), StoreError> {
        let upsert = |dense: Option<&[f32]>| {
            self.store
                .upsert_node(NodeLabel::EpisodeNode, &key, &props, dense)
        };
        if let Some(v) = &dense
            && upsert(Some(v)).is_ok()
        {
            return Ok(());
        }
        upsert(None)?;
        if let Some(flag) = &self.vector_pending {
            flag.store(true, Ordering::SeqCst);
        }
        Ok(())
    }

    /// `Created` 落库：`UpsertNode{EpisodeNode}`（props 含 namespace/visibility/
    /// metadata/source_type 等；响应不回显这些字段；flush 由 shm-server 周期/退出负责）。
    fn persist_episode(
        &self,
        episode_id: &str,
        input: &WriteInput,
        tau_initial: f64,
        entities: &[EntityCandidate],
    ) -> Result<(), StoreError> {
        let mut props = Props::new();
        props.insert("id".to_string(), PropValue::Str(episode_id.to_string()));
        props.insert("content".to_string(), PropValue::Str(input.content.clone()));
        props.insert("source".to_string(), PropValue::Str(input.source.clone()));
        props.insert(
            "source_type".to_string(),
            PropValue::Str(input.source_type.as_str().to_string()),
        );
        props.insert(
            "namespace".to_string(),
            match &input.namespace {
                Some(n) => PropValue::Str(n.clone()),
                None => PropValue::Null,
            },
        );
        props.insert(
            "visibility".to_string(),
            PropValue::Str(input.visibility.clone()),
        );
        props.insert(
            "metadata".to_string(),
            match &input.metadata {
                Some(m) => PropValue::Str(m.clone()),
                None => PropValue::Null,
            },
        );
        props.insert("tau_initial".to_string(), PropValue::Float(tau_initial));
        props.insert(
            "tau_decay_seconds".to_string(),
            PropValue::Float(TauConfig::default().tau_decay_seconds),
        );
        props.insert("created_at".to_string(), PropValue::Float(input.created_at));
        let dense = self.embed_content(&input.content);
        {
            let _guard = self.lock_write();
            self.upsert_episode_node(episode_id.to_string(), props, dense)?;
            self.bm25_add(episode_id, &input.content);
            // R9-9：写门内、EpisodeNode upsert 之后：实体（EntityNode+MENTIONS）→ 超边窗口
            // 判定（HyperedgeNode+HYPEREDGE_MEMBER）。fail-open（失败只 eprintln，不改 outcome）。
            self.write_entities(episode_id, input.created_at, entities);
            self.write_hyperedges(episode_id, &input.source, input.created_at);
        }
        self.notify_write();
        Ok(())
    }

    /// R9-9：实体落库（`EntityNode` + `MENTIONS` 边）；逐实体 fail-open。
    ///
    /// 生产路径经 [`Self::persist_episode`] 调用；`pub` 仅作 fail-open 单测 seam。
    #[doc(hidden)]
    pub fn write_entities(&self, episode_id: &str, now: f64, candidates: &[EntityCandidate]) {
        for candidate in candidates {
            match self.write_one_entity(episode_id, now, candidate) {
                // R9-16：仅 store 写成功（EntityNode + MENTIONS 均落库）后增量更新索引。
                Ok((norm, eid)) => self.entity_add(&norm, &eid),
                Err(e) => eprintln!("writer: entity failed: {e}"),
            }
        }
    }

    /// R9-9：单个实体落库（`Entity::new` 确定性 id + props 对齐 Python `create_entity`
    /// + `MENTIONS` 边 EntityNode → EpisodeNode 幂等）。
    fn write_one_entity(
        &self,
        episode_id: &str,
        now: f64,
        candidate: &EntityCandidate,
    ) -> Result<(String, String), StoreError> {
        let entity = Entity::new(&candidate.name, &candidate.entity_type, now)
            .map_err(|e| StoreError::Other(e.to_string()))?;
        let ent_id = entity.id().0.clone();
        let mut props = Props::new();
        props.insert("id".to_string(), PropValue::Str(ent_id.clone()));
        props.insert(
            "name".to_string(),
            PropValue::Str(entity.name().to_string()),
        );
        props.insert(
            "norm_name".to_string(),
            PropValue::Str(entity.norm_name().to_string()),
        );
        props.insert(
            "entity_type".to_string(),
            PropValue::Str(entity.entity_type().to_string()),
        );
        props.insert("archived".to_string(), PropValue::Bool(entity.archived()));
        props.insert(
            "created_at".to_string(),
            PropValue::Float(entity.created_at()),
        );
        self.store
            .upsert_node(NodeLabel::EntityNode, &ent_id, &props, None)?;
        self.store.upsert_edge(
            &NodeRef {
                label: NodeLabel::EntityNode,
                key: ent_id.clone(),
            },
            &NodeRef {
                label: NodeLabel::EpisodeNode,
                key: episode_id.to_string(),
            },
            &EdgeLabel::Mentions,
            &Props::new(),
        )?;
        Ok((entity.norm_name().to_string(), ent_id))
    }

    /// R9-9：超边自动创建（对齐 Python `_auto_create_hyperedges` 窗口语义 / 落库形状）。
    ///
    /// 窗口 = 同 source、`created_at >= now-3600`、排除自身、按 `created_at DESC` 前 20；
    /// `recent` = window 中 `created_at >= now-300`（保持 DESC 序）。判定**后**才把 self 追加。
    /// fail-open：任一超边创建失败只 eprintln，不阻塞主写。
    ///
    /// 生产路径经 [`Self::persist_episode`] 调用；`pub` 仅作单测 seam。
    #[doc(hidden)]
    pub fn write_hyperedges(&self, episode_id: &str, source: &str, now: f64) {
        let mut guard = self.recent.lock().unwrap_or_else(|p| p.into_inner());
        let entries = guard.entry(source.to_string()).or_default();

        // 每次判定前剪枝：`created_at < now-3600` 丢弃；每 source 最多保留最新 20 条。
        let cutoff = now - HYPEREDGE_WINDOW_SECS;
        entries.retain(|(ts, _)| *ts >= cutoff);
        if entries.len() > HYPEREDGE_RECENT_CAP {
            let drop_n = entries.len() - HYPEREDGE_RECENT_CAP;
            entries.drain(0..drop_n);
        }

        // 窗口（排除自身，created_at DESC；同刻按插入序倒序 = 最新在前）前 20 条。
        let mut ordered: Vec<(f64, usize, String)> = entries
            .iter()
            .enumerate()
            .filter(|(_, (_, id))| id.as_str() != episode_id)
            .map(|(idx, (ts, id))| (*ts, idx, id.clone()))
            .collect();
        ordered.sort_by(|a, b| {
            b.0.partial_cmp(&a.0)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| b.1.cmp(&a.1))
        });
        let window: Vec<(f64, String)> = ordered
            .into_iter()
            .take(HYPEREDGE_RECENT_CAP)
            .map(|(ts, _, id)| (ts, id))
            .collect();
        let window_ids: Vec<String> = window.iter().map(|(_, id)| id.clone()).collect();
        let recent_ids: Vec<String> = window
            .iter()
            .filter(|(ts, _)| *ts >= now - HYPEREDGE_TEMPORAL_SECS)
            .map(|(_, id)| id.clone())
            .collect();

        // temporal：recent>=2 → [self]+recent[:4]；recent==1 → [self, recent[0]]。
        if recent_ids.len() >= 2 {
            let mut members = vec![episode_id.to_string()];
            members.extend(recent_ids.iter().take(4).cloned());
            self.try_create_hyperedge("temporal", &members, now, source);
        } else if recent_ids.len() == 1 {
            let members = vec![episode_id.to_string(), recent_ids[0].clone()];
            self.try_create_hyperedge("temporal", &members, now, source);
        }
        // episode：window>=4 → [self]+window[:7]。
        if window_ids.len() >= 4 {
            let mut members = vec![episode_id.to_string()];
            members.extend(window_ids.iter().take(7).cloned());
            self.try_create_hyperedge("episode", &members, now, source);
        }

        // 判定后把 self 追加进缓冲（保持最新 20 条）。
        entries.push((now, episode_id.to_string()));
        if entries.len() > HYPEREDGE_RECENT_CAP {
            let drop_n = entries.len() - HYPEREDGE_RECENT_CAP;
            entries.drain(0..drop_n);
        }
    }

    /// fail-open 包装：失败只留痕（`eprintln`），不冒泡。
    fn try_create_hyperedge(&self, htype: &str, members: &[String], now: f64, source: &str) {
        if let Err(e) = self.create_hyperedge(htype, members, now, source) {
            eprintln!("writer: hyperedge failed: {e}");
        }
    }

    /// 自动超边：metadata 按类型生成，落库见 [`Self::persist_hyperedge`]。
    fn create_hyperedge(
        &self,
        htype: &str,
        members: &[String],
        now: f64,
        source: &str,
    ) -> Result<(), StoreError> {
        let metadata = if htype == "temporal" {
            serde_json::json!({
                "start_time": now - HYPEREDGE_TEMPORAL_SECS,
                "end_time": now,
            })
        } else {
            serde_json::json!({ "topic": format!("batch_{source}_{}", now as i64) })
        };
        self.persist_hyperedge(htype, members, now, &metadata.to_string())
            .map(|_| ())
    }

    /// 落一条超边：`HyperedgeNode` props 对齐 Python `_persist_hyperedge`
    /// 加每条成员 `HYPEREDGE_MEMBER` 边（HyperedgeNode → EpisodeNode，`upsert_edge` 幂等）；
    /// 写边失败时删掉半成品节点。调用方持写门。
    fn persist_hyperedge(
        &self,
        htype: &str,
        members: &[String],
        now: f64,
        metadata: &str,
    ) -> Result<String, StoreError> {
        let seq = self.hedge_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let id = format!("hedge:{}:{}", self.id_base, seq);
        let mut props = Props::new();
        props.insert("id".to_string(), PropValue::Str(id.clone()));
        props.insert("type".to_string(), PropValue::Str(htype.to_string()));
        props.insert("created_at".to_string(), PropValue::Float(now));
        props.insert("gate_value".to_string(), PropValue::Float(1.0));
        props.insert("metadata".to_string(), PropValue::Str(metadata.to_string()));
        props.insert(
            "agent_scope".to_string(),
            PropValue::Str("\"global\"".to_string()),
        );
        props.insert(
            "source_agent_id".to_string(),
            PropValue::Str("system".to_string()),
        );
        props.insert("source_timestamp".to_string(), PropValue::Float(0.0));
        props.insert("supersession_of".to_string(), PropValue::Null);
        self.store
            .upsert_node(NodeLabel::HyperedgeNode, &id, &props, None)?;
        let from = NodeRef {
            label: NodeLabel::HyperedgeNode,
            key: id.clone(),
        };
        for member in members {
            let edge = self.store.upsert_edge(
                &from,
                &NodeRef {
                    label: NodeLabel::EpisodeNode,
                    key: member.clone(),
                },
                &EdgeLabel::HyperedgeMember,
                &Props::new(),
            );
            if let Err(e) = edge {
                let _ = self.store.delete_node(NodeLabel::HyperedgeNode, &id);
                return Err(e);
            }
        }
        Ok(id)
    }

    /// 读 `EpisodeNode` props（`None` = 不存在；`Err` = store 错误/已关闭）。
    fn read_episode_props(&self, episode_id: &str) -> Result<Option<Props>, StoreError> {
        match self.store.get_node(NodeLabel::EpisodeNode, episode_id)? {
            Some((_, props)) => Ok(Some(props)),
            None => Ok(None),
        }
    }

    /// R9-10：`EpisodeNode` 的 `content` 字段（非 `Str` → 空串）。
    fn episode_content(props: &Props) -> String {
        match props.get("content") {
            Some(PropValue::Str(s)) => s.clone(),
            _ => String::new(),
        }
    }

    /// R9-10（P5/D8）：`protected` / `quarantine` 守卫——用 `prop_truthy`（`"1"` 字符串
    /// 亦 truthy，与 dream 时过滤一致）；任一 truthy 即受保护（不删不改）。
    fn is_protected_or_quarantined(props: &Props) -> bool {
        crate::sidecar::dream_source::prop_truthy(props, "protected")
            || crate::sidecar::dream_source::prop_truthy(props, "quarantine")
    }

    /// 两条记忆能否合并：`namespace`（空串视同缺失）与 `visibility`（缺失视同 private）
    /// 都相同，否则合并会把内容带出原隔离域。
    fn same_scope(a: &Props, b: &Props) -> bool {
        use crate::sidecar::dream_source::scope_key;
        scope_key(a) == scope_key(b)
    }

    /// `source` 能否作为 `target` 的重复归档：同隔离域，且 `target` 已完整包含 `source` 全文。
    /// 内容不全含的一律不动（旧候选文件里可能有按相似度配的对）。
    fn is_duplicate_of(target: &Props, source: &Props) -> bool {
        use crate::sidecar::dream_source::prop_truthy;
        if !Self::same_scope(target, source)
            || prop_truthy(target, "archived")
            || prop_truthy(source, "archived")
        {
            return false;
        }
        // 过时记忆不与现行记忆混在一起；归档取代、更正过别人或被更正过的
        // source 会让另一方失去指向。
        if supersede::superseded_by(target).is_some()
            || supersede::superseded_by(source).is_some()
            || [
                supersede::SUPERSEDES,
                supersede::AMENDS,
                supersede::AMENDED_BY,
            ]
            .iter()
            .any(|key| !supersede::id_list(source, key).is_empty())
        {
            return false;
        }
        let s = Self::episode_content(source);
        !s.trim().is_empty() && shm_engine::contains_whole(&Self::episode_content(target), &s)
    }

    /// 归档内容逐字相同的重复记忆，只留最新的一条，返回归档条数。
    ///
    /// 比 dream 候选里的合并更严：来源也须相同，只是被包含的不动；恢复过的不再归档。
    /// 可用 `restore` 恢复。没有重复时不写审计、不改库。
    pub fn archive_exact_duplicates(
        &self,
        audit: Option<&dyn AuditBackend>,
    ) -> Result<usize, String> {
        use crate::sidecar::dream_source::{prop_truthy, scope_key};
        let mut groups: HashMap<(String, String, String), Vec<(String, Props)>> = HashMap::new();
        let mut after = None;
        loop {
            let (rows, next) = self
                .store
                .get_nodes_by_label_page(NodeLabel::EpisodeNode, 1_000, after)
                .map_err(|e| e.to_string())?;
            for (id, props) in rows {
                let content = Self::episode_content(&props);
                if content.trim().is_empty()
                    || prop_truthy(&props, "archived")
                    || supersede::superseded_by(&props).is_some()
                    || Self::is_protected_or_quarantined(&props)
                {
                    continue;
                }
                let source = match props.get("source") {
                    Some(PropValue::Str(s)) => s.clone(),
                    _ => String::new(),
                };
                let key = (scope_key(&props), source, content);
                groups.entry(key).or_default().push((id, props));
            }
            match next {
                Some(cursor) => after = Some(cursor),
                None => break,
            }
        }
        let created_at = |p: &Props| match p.get("created_at") {
            Some(PropValue::Float(t)) => *t,
            Some(PropValue::Int(t)) => *t as f64,
            _ => 0.0,
        };
        let mut merge = Vec::new();
        for mut group in groups.into_values().filter(|g| g.len() > 1) {
            group.sort_by(|(a, ap), (b, bp)| {
                created_at(bp).total_cmp(&created_at(ap)).then(b.cmp(a))
            });
            let (keep, keep_props) = &group[0];
            for (id, props) in &group[1..] {
                if !prop_truthy(props, KEEP_DUPLICATE) && Self::is_duplicate_of(keep_props, props) {
                    merge.push((id.clone(), keep.clone()));
                }
            }
        }
        if merge.is_empty() {
            return Ok(0);
        }
        merge.sort();
        let count = merge.len();
        let ops = DreamApplyOps {
            merge,
            ..DreamApplyOps::default()
        };
        // 计划在写门内重新核对每一对，扫描之后变了的会被跳过。
        match self.apply_dream(&ops, false, audit) {
            DreamApplyOutcome::Applied => {
                self.notify_write();
                Ok(count)
            }
            other => Err(format!("{other:?}")),
        }
    }

    /// 只改给定属性，内容和向量不动。
    fn patch_episode(&self, id: &str, changes: &[(&str, PropValue)]) -> Result<(), StoreError> {
        let changes = changes
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect();
        self.store
            .patch_node_props(NodeLabel::EpisodeNode, id, &changes)?;
        Ok(())
    }

    /// 标记 / 撤销部分更正（调用方已持写门）。重复标记、撤销不存在的标记都算成功。
    fn amend_locked(
        &self,
        old: &str,
        new: &str,
        remove: bool,
    ) -> Result<SupersedeOutcome, StoreError> {
        let not_found = |id: &str| Ok(SupersedeOutcome::NotFound { id: id.to_string() });
        let refused = |reason: String| Ok(SupersedeOutcome::Refused { reason });
        let set = |id: &str, props: &Props, key: &str, other: &str| {
            let mut ids = supersede::id_list(props, key);
            if ids.iter().any(|i| i == other) != remove {
                return Ok(());
            }
            if remove {
                ids.retain(|i| i != other);
            } else {
                ids.push(other.to_string());
            }
            self.patch_episode(id, &[(key, supersede::id_list_prop(&ids))])
        };
        let Some(old_props) = self.read_episode_props(old)? else {
            return not_found(old);
        };
        let new_props = self.read_episode_props(new)?;
        if remove {
            // 更正者已删除时，也要能清掉旧记忆上的标记。
            if let Some(p) = &new_props {
                set(new, p, supersede::AMENDS, old)?;
            }
            set(old, &old_props, supersede::AMENDED_BY, new)?;
            return Ok(SupersedeOutcome::Done);
        }

        if old == new {
            return refused("a memory cannot amend itself".to_string());
        }
        let Some(new_props) = new_props else {
            return not_found(new);
        };
        if !Self::same_scope(&old_props, &new_props) {
            return refused("memories differ in namespace or visibility".to_string());
        }
        if let Some(by) = supersede::superseded_by(&old_props)
            && self.read_episode_props(by)?.is_some()
        {
            return refused(format!("already superseded by {by}"));
        }
        if supersede::id_list(&old_props, supersede::AMENDS)
            .iter()
            .any(|id| id == new)
        {
            return refused(format!("{new} is already amended by {old}"));
        }
        if supersede::chain(&self.store, new, &new_props, |_| true)?
            .iter()
            .any(|id| id == old)
        {
            return refused(format!("{new} is already superseded by {old}"));
        }
        set(new, &new_props, supersede::AMENDS, old)?;
        set(old, &old_props, supersede::AMENDED_BY, new)?;
        Ok(SupersedeOutcome::Done)
    }

    /// 标记 / 撤销取代关系（调用方已持写门）。只改标记属性，内容和向量不动。
    fn supersede_locked(
        &self,
        old: &str,
        new: Option<&str>,
        now: f64,
    ) -> Result<SupersedeOutcome, StoreError> {
        let not_found = |id: &str| Ok(SupersedeOutcome::NotFound { id: id.to_string() });
        let refused = |reason: String| Ok(SupersedeOutcome::Refused { reason });
        let patch = |id: &str, changes: &[(&str, PropValue)]| self.patch_episode(id, changes);
        let Some(old_props) = self.read_episode_props(old)? else {
            return not_found(old);
        };
        // 指向已删除的记忆 → 视同没有标记。
        let current = match supersede::superseded_by(&old_props) {
            Some(id) => self.read_episode_props(id)?.map(|p| (id, p)),
            None => None,
        };

        let Some(new) = new else {
            if let Some((id, props)) = current {
                let mut ids = supersede::id_list(&props, supersede::SUPERSEDES);
                ids.retain(|i| i != old);
                patch(
                    id,
                    &[(supersede::SUPERSEDES, supersede::id_list_prop(&ids))],
                )?;
            }
            patch(
                old,
                &[
                    (supersede::SUPERSEDED_BY, PropValue::Null),
                    (supersede::SUPERSEDED_AT, PropValue::Null),
                ],
            )?;
            return Ok(SupersedeOutcome::Done);
        };

        if old == new {
            return refused("a memory cannot supersede itself".to_string());
        }
        let Some(new_props) = self.read_episode_props(new)? else {
            return not_found(new);
        };
        if !Self::same_scope(&old_props, &new_props) {
            return refused("memories differ in namespace or visibility".to_string());
        }
        match current {
            Some((id, _)) if id == new => return Ok(SupersedeOutcome::Done),
            Some((id, _)) => return refused(format!("already superseded by {id}")),
            None => {}
        }
        if supersede::chain(&self.store, new, &new_props, |_| true)?
            .iter()
            .any(|id| id == old)
        {
            return refused(format!("{new} is already superseded by {old}"));
        }
        let mut ids = supersede::id_list(&new_props, supersede::SUPERSEDES);
        ids.push(old.to_string());
        patch(
            new,
            &[(supersede::SUPERSEDES, supersede::id_list_prop(&ids))],
        )?;
        patch(
            old,
            &[
                (supersede::SUPERSEDED_BY, PropValue::Str(new.to_string())),
                (supersede::SUPERSEDED_AT, PropValue::Float(now)),
            ],
        )?;
        Ok(SupersedeOutcome::Done)
    }

    /// 节点全部 props 的 JSON 快照（审计 `old_value`：删除/改写后可据此人工恢复）。
    fn props_snapshot(props: &Props) -> String {
        let map: serde_json::Map<String, serde_json::Value> = props
            .iter()
            .map(|(k, v)| {
                let v = match v {
                    PropValue::Str(s) => serde_json::Value::from(s.as_str()),
                    PropValue::Int(i) => serde_json::Value::from(*i),
                    PropValue::Float(f) => serde_json::Value::from(*f),
                    PropValue::Bool(b) => serde_json::Value::from(*b),
                    PropValue::Null => serde_json::Value::Null,
                };
                (k.clone(), v)
            })
            .collect();
        serde_json::Value::Object(map).to_string()
    }

    /// R9-10：干跑计划（只读，不写、不 embed）：`would_*` = 实际会执行的条数；
    /// `blocked` = 会被 protected/quarantine 跳过的 node_id（去重排序）。
    fn plan_dream_apply(&self, ops: &DreamApplyOps) -> DreamApplyOutcome {
        // 与真执行走同一份计划，预览的条数才对得上。
        let Ok(changes) = self.plan_dream_changes(ops, &mut Vec::new()) else {
            return DreamApplyOutcome::Unavailable;
        };
        let would_prune = changes
            .iter()
            .filter(|c| matches!(c, DreamChange::Prune { .. }))
            .count();
        let would_merge = changes.len() - would_prune;

        let mut blocked = std::collections::BTreeSet::new();
        let merges = ops.merge.iter().filter(|(s, t)| s != t);
        for id in ops.prune.iter().chain(merges.flat_map(|(s, t)| [s, t])) {
            match self.store.get_node(NodeLabel::EpisodeNode, id) {
                Ok(Some((_, p))) if Self::is_protected_or_quarantined(&p) => {
                    blocked.insert(id.clone());
                }
                Ok(_) => {}
                Err(_) => return DreamApplyOutcome::Unavailable,
            }
        }
        DreamApplyOutcome::Planned {
            would_prune,
            would_merge,
            would_create_communities: ops.communities.len(),
            blocked: blocked.into_iter().collect(),
        }
    }

    /// `apply_dream` 实执行（调用方已持写门）：先算出全部变更，再写审计，最后才改库。
    ///
    /// 审计写不进去 → `AuditFailed`，一条数据都不动。执行中途存储出错时，再补一个块列出
    /// 未执行的 op（`APPLY_REASON_NOT_EXECUTED`），使审计与库的实际状态一致。
    fn apply_dream_locked(
        &self,
        ops: &DreamApplyOps,
        total: usize,
        audit: Option<&dyn AuditBackend>,
    ) -> DreamApplyOutcome {
        let mut audit_ops = Vec::new();
        let changes = match self.plan_dream_changes(ops, &mut audit_ops) {
            Ok(changes) => changes,
            Err(e) => {
                eprintln!("dream apply planning failed: {e}");
                return DreamApplyOutcome::Unavailable;
            }
        };
        let merges = changes
            .iter()
            .filter(|c| matches!(c, DreamChange::Merge { .. }))
            .count();
        let stats = shm_governance::audit::BlockStats {
            created: ops.communities.len() as u64,
            updated: merges as u64,
            deleted: (changes.len() - merges) as u64,
            before_size: total as u64,
            after_size: total.saturating_sub(changes.len() - merges) as u64,
        };
        if let Some(audit) = audit
            && let Err(e) = audit.append(&audit_ops, &stats)
        {
            return DreamApplyOutcome::AuditFailed {
                message: e.to_string(),
            };
        }

        let mut done = 0usize;
        let Err(e) = self.execute_dream_changes(changes, &ops.communities, &mut done) else {
            return DreamApplyOutcome::Applied;
        };
        eprintln!("dream apply interrupted by store error: {e}");
        let not_executed: Vec<_> = audit_ops
            .drain(done..)
            .map(|mut op| {
                op.reason = APPLY_REASON_NOT_EXECUTED.to_string();
                op
            })
            .collect();
        if let Some(audit) = audit
            && !not_executed.is_empty()
        {
            let after = self
                .store
                .count_nodes(Some(NodeLabel::EpisodeNode))
                .unwrap_or(total);
            let stats = shm_governance::audit::BlockStats {
                created: 0,
                updated: 0,
                deleted: 0,
                before_size: total as u64,
                after_size: after as u64,
            };
            if let Err(e) = audit.append(&not_executed, &stats) {
                eprintln!("dream apply: failed to audit the interrupted ops: {e}");
            }
        }
        if done == 0 {
            DreamApplyOutcome::Unavailable
        } else {
            DreamApplyOutcome::Partial
        }
    }

    /// 只读：算出 prune/merge 的实际变更，`audit_ops` 按执行顺序记账（prune、merge 各 1 条）。
    ///
    /// `overlay` 是「前面的变更执行后」的节点状态（`None` = 已删），使后面的判定与真执行一致。
    fn plan_dream_changes(
        &self,
        ops: &DreamApplyOps,
        audit_ops: &mut Vec<shm_governance::audit::AuditOperation>,
    ) -> Result<Vec<DreamChange>, StoreError> {
        use shm_governance::audit::{AuditOperation, OpType};

        let mut overlay: HashMap<String, Option<Props>> = HashMap::new();
        let read = |overlay: &HashMap<String, Option<Props>>, id: &str| match overlay.get(id) {
            Some(state) => Ok(state.clone()),
            None => self
                .store
                .get_node(NodeLabel::EpisodeNode, id)
                .map(|n| n.map(|(_, p)| p)),
        };
        let mut changes = Vec::new();

        // ── prune：protected/quarantine 跳过；缺失 no-op ──
        for id in &ops.prune {
            let Some(props) = read(&overlay, id)? else {
                continue;
            };
            if Self::is_protected_or_quarantined(&props) {
                continue;
            }
            audit_ops.push(AuditOperation {
                op_type: OpType::Delete,
                node_id: id.clone(),
                old_value: Some(Self::props_snapshot(&props)),
                new_value: None,
                reason: APPLY_REASON_PRUNE.to_string(),
            });
            overlay.insert(id.clone(), None);
            changes.push(DreamChange::Prune { id: id.clone() });
        }

        // ── merge：任何一项不满足 → 整条跳过，source 与 target 都不动 ──
        for (source, target) in &ops.merge {
            if source == target {
                continue; // 防自杀
            }
            let Some(source_props) = read(&overlay, source)? else {
                continue;
            };
            // target 缺失 → 保留 source（归档就没有可见的副本了）。
            let Some(target_props) = read(&overlay, target)? else {
                continue;
            };
            if Self::is_protected_or_quarantined(&source_props)
                || Self::is_protected_or_quarantined(&target_props)
            {
                continue;
            }
            if !Self::is_duplicate_of(&target_props, &source_props) {
                continue;
            }
            audit_ops.push(AuditOperation {
                op_type: OpType::Update,
                node_id: source.clone(),
                old_value: Some(Self::props_snapshot(&source_props)),
                new_value: Some(format!("archived, duplicate of {target}")),
                reason: APPLY_REASON_MERGE.to_string(),
            });
            let mut archived = source_props;
            archived.insert("archived".to_string(), PropValue::Bool(true));
            overlay.insert(source.clone(), Some(archived));
            changes.push(DreamChange::Merge {
                source: source.clone(),
                target: target.clone(),
            });
        }
        Ok(changes)
    }

    /// 落库；`done` = 已执行的审计 op 数（与 `plan_dream_changes` 的记账顺序一一对应）。
    fn execute_dream_changes(
        &self,
        changes: Vec<DreamChange>,
        communities: &[CommunitySummary],
        done: &mut usize,
    ) -> Result<(), StoreError> {
        for change in changes {
            match change {
                DreamChange::Prune { id } => {
                    self.store.delete_node(NodeLabel::EpisodeNode, &id)?;
                    self.bm25_remove(&id);
                    *done += 1;
                }
                DreamChange::Merge { source, target } => {
                    let marks = Props::from([
                        ("archived".to_string(), PropValue::Bool(true)),
                        (MERGED_INTO.to_string(), PropValue::Str(target)),
                    ]);
                    self.store
                        .patch_node_props(NodeLabel::EpisodeNode, &source, &marks)?;
                    *done += 1;
                }
            }
        }

        if !communities.is_empty() {
            self.remove_stale_dream_communities(communities)?;
        }

        let created_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0.0, |d| d.as_secs_f64());
        for c in communities {
            // 成员可能已被本次 prune 删掉、merge 归档，或生成候选之后才被删。
            let mut present = Vec::new();
            for id in &c.member_ids {
                if self
                    .read_episode_props(id)?
                    .is_some_and(|p| !crate::sidecar::dream_source::prop_truthy(&p, "archived"))
                {
                    present.push(id);
                }
            }
            let mut props = Props::new();
            let members: Vec<&str> = present.iter().map(|id| id.as_str()).collect();
            props.insert("members".to_string(), PropValue::Str(members.join(",")));
            props.insert("created_at".to_string(), PropValue::Float(created_at));
            // 缺了成员就不写摘要：里面可能还留着已删记忆的内容。
            if let Some(t) = &c.text
                && present.len() == c.member_ids.len()
            {
                let list = |v: &[String]| PropValue::Str(serde_json::json!(v).to_string());
                props.insert("summary".to_string(), PropValue::Str(t.report.clone()));
                props.insert("keywords".to_string(), list(&t.keywords));
                props.insert("patterns".to_string(), list(&t.patterns));
                props.insert("contradictions".to_string(), list(&t.contradictions));
            }
            self.store
                .upsert_node(NodeLabel::CommunityNode, &c.id, &props, None)?;
            let he_key = format!("he_{}", c.id);
            self.store
                .upsert_node(NodeLabel::HyperedgeNode, &he_key, &Props::new(), None)?;
            let from = NodeRef {
                label: NodeLabel::HyperedgeNode,
                key: he_key,
            };
            for member in present {
                self.store.upsert_edge(
                    &from,
                    &NodeRef {
                        label: NodeLabel::EpisodeNode,
                        key: member.clone(),
                    },
                    &EdgeLabel::HyperedgeMember,
                    &Props::new(),
                )?;
            }
        }

        Ok(())
    }

    /// 删掉以前 dream 写入、这一轮不再出现的社区（`c_<16 位 hex>` 及其 `he_` 超边），否则每次
    /// apply 都会越积越多。社区是派生数据；其他来源的社区和超边 key 不是这个形状，不动。
    fn remove_stale_dream_communities(
        &self,
        current: &[CommunitySummary],
    ) -> Result<(), StoreError> {
        fn is_dream_id(cid: &str) -> bool {
            cid.strip_prefix("c_")
                .is_some_and(|h| h.len() == 16 && h.bytes().all(|b| b.is_ascii_hexdigit()))
        }
        let mut stale: Vec<String> = Vec::new();
        let mut after = None;
        loop {
            let (rows, next) =
                self.store
                    .get_nodes_by_label_page(NodeLabel::HyperedgeNode, 1_000, after)?;
            stale.extend(rows.iter().filter_map(|(key, _)| {
                let cid = key.strip_prefix("he_")?;
                (is_dream_id(cid) && !current.iter().any(|c| c.id == cid)).then(|| cid.to_string())
            }));
            match next {
                Some(cursor) => after = Some(cursor),
                None => break,
            }
        }
        for cid in stale {
            self.store
                .delete_node(NodeLabel::HyperedgeNode, &format!("he_{cid}"))?;
            self.store.delete_node(NodeLabel::CommunityNode, &cid)?;
        }
        Ok(())
    }
}

impl WriterBackend for OverGraphWriterBackend {
    fn run_pipeline(&self, input: &WriteInput) -> WriteResult {
        let req = WriteRequest {
            content: input.content.clone(),
            source: input.source.clone(),
            force_promote: input.force_promote,
        };
        let (mut outcome, tau_initial, entities) = match self.pipeline.run_ctx(&req) {
            Ok((o, ctx)) => (o, ctx.tau_initial, ctx.entities),
            Err(e) => (PipelineOutcome::Error(e.to_string()), 0.0, Vec::new()),
        };
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let episode_id = format!("ep:{}:{}:{}", input.source, self.id_base, seq);
        if outcome == PipelineOutcome::Created
            && let Err(e) = self.persist_episode(&episode_id, input, tau_initial, &entities)
        {
            outcome = PipelineOutcome::Error(e.to_string());
        }
        // R9-13：episode 落库成功 + 内容够长才入队（非阻塞 try_send；满则丢弃 + eprintln）。
        // 写路径零阻塞：绝不在 run_pipeline 里同步调用 LLM。
        if outcome == PipelineOutcome::Created
            && let Some(queue) = &self.fact_queue
            && input.content.chars().count() >= crate::fact_queue::MIN_CONTENT_CHARS
        {
            let job = crate::fact_queue::FactJob {
                episode_id: episode_id.clone(),
                content: input.content.clone(),
                created_at: input.created_at,
            };
            let _ = queue.enqueue(job);
        }
        // 新记忆已落库才标记旧的；单条标记失败不影响写入，结果随响应返回。
        let (mut superseded, mut amended) = (Vec::new(), Vec::new());
        if outcome == PipelineOutcome::Created {
            for old in &input.supersedes {
                let result = self.supersede(old, Some(&episode_id), input.created_at);
                superseded.push((old.clone(), result));
            }
            for old in &input.amends {
                amended.push((old.clone(), self.amend(old, &episode_id, false)));
            }
        }
        WriteResult {
            outcome,
            episode_id,
            tau_initial,
            superseded,
            amended,
        }
    }

    fn create_hyperedge_from(&self, spec: &HyperedgeSpec, now: f64) -> HyperedgeOutcome {
        OverGraphWriterBackend::create_hyperedge_from(self, spec, now)
    }

    fn reconcile(
        &self,
        req: &ReconcileRequest,
        audit: Option<&dyn AuditBackend>,
    ) -> ReconcileOutcome {
        self.reconcile_memory(req, audit)
    }

    fn archive(&self, id: &str, audit: Option<&dyn AuditBackend>) -> ArchiveOutcome {
        self.archive_memory(id, audit)
    }

    fn reconcile_log(&self, limit: usize) -> Option<ReconcileLog> {
        Some(self.reconcile_log_read(limit))
    }

    fn resolve_conflict(&self, id: &str) -> ConflictWrite {
        self.resolve_conflict_node(id)
    }

    fn resolve_all_conflicts(&self) -> ConflictWrite {
        self.resolve_all_conflict_nodes()
    }

    fn rebuild_index(&self) -> IndexRebuild {
        self.rebuild_index_now()
    }

    fn supersede(&self, old: &str, new: Option<&str>, now: f64) -> SupersedeOutcome {
        let result = {
            let _guard = self.lock_write();
            self.supersede_locked(old, new, now)
        };
        let outcome = result.unwrap_or_else(|e| SupersedeOutcome::Unavailable {
            message: e.to_string(),
        });
        if outcome == SupersedeOutcome::Done {
            self.notify_write();
        }
        outcome
    }

    fn amend(&self, old: &str, new: &str, remove: bool) -> SupersedeOutcome {
        let result = {
            let _guard = self.lock_write();
            self.amend_locked(old, new, remove)
        };
        let outcome = result.unwrap_or_else(|e| SupersedeOutcome::Unavailable {
            message: e.to_string(),
        });
        if outcome == SupersedeOutcome::Done {
            self.notify_write();
        }
        outcome
    }

    /// Layer1 → Layer2 提升（真实写）：`GetNode{EpisodeNode}` 取记录 →
    /// 新建 Layer2 `EpisodeNode`（`source="promoted"`、`source_type="inferred"`、
    /// `tau_initial=1.0`、新 id `promote:{base}:{seq}`；flush 由 shm-server 周期/退出负责）。
    ///
    /// 记录缺失 → `NotFound`（404，P2 以 golden 为准）；store 错误/已关闭 → `Unavailable`。
    fn promote(&self, episode_id: &str, created_at: f64) -> PromoteOutcome {
        let src = match self.read_episode_props(episode_id) {
            Ok(Some(props)) => props,
            Ok(None) => return PromoteOutcome::NotFound,
            Err(e) => {
                return PromoteOutcome::Unavailable {
                    message: e.to_string(),
                };
            }
        };
        let src_str = |key: &str| match src.get(key) {
            Some(PropValue::Str(s)) => s.clone(),
            _ => String::new(),
        };
        let content = src_str("content");
        let namespace = match src.get("namespace") {
            Some(PropValue::Str(s)) => PropValue::Str(s.clone()),
            _ => PropValue::Null,
        };
        let visibility = match src.get("visibility") {
            Some(PropValue::Str(s)) if !s.is_empty() => s.clone(),
            _ => "private".to_string(),
        };
        let metadata = match src.get("metadata") {
            Some(PropValue::Str(s)) => PropValue::Str(s.clone()),
            _ => PropValue::Null,
        };

        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let new_id = format!("promote:{}:{}", self.id_base, seq);
        let dense = self.embed_content(&content);
        let mut props = Props::new();
        props.insert("id".to_string(), PropValue::Str(new_id.clone()));
        props.insert("content".to_string(), PropValue::Str(content.clone()));
        props.insert("source".to_string(), PropValue::Str("promoted".to_string()));
        props.insert(
            "source_type".to_string(),
            PropValue::Str("inferred".to_string()),
        );
        props.insert("namespace".to_string(), namespace);
        props.insert("visibility".to_string(), PropValue::Str(visibility));
        props.insert("metadata".to_string(), metadata);
        props.insert("tau_initial".to_string(), PropValue::Float(1.0));
        props.insert(
            "tau_decay_seconds".to_string(),
            PropValue::Float(TauConfig::default().tau_decay_seconds),
        );
        props.insert("created_at".to_string(), PropValue::Float(created_at));
        // 过时记忆的提升副本同样过时。
        if let Some(by) = supersede::superseded_by(&src) {
            props.insert(
                supersede::SUPERSEDED_BY.to_string(),
                PropValue::Str(by.to_string()),
            );
        }
        // 被部分更正过的，副本也要带上更正。
        if let Some(by) = src.get(supersede::AMENDED_BY) {
            props.insert(supersede::AMENDED_BY.to_string(), by.clone());
        }

        {
            let _guard = self.lock_write();
            if let Err(e) = self.upsert_episode_node(new_id.clone(), props, dense) {
                return PromoteOutcome::Unavailable {
                    message: e.to_string(),
                };
            }
            self.bm25_add(&new_id, &content);
        }
        self.notify_write();
        PromoteOutcome::Created { episode_id: new_id }
    }

    fn media_store_available(&self) -> bool {
        self.media_dir.is_some()
    }

    /// 落盘一份媒体：`{media_dir}/{kind}-{base}-{seq}.{ext}`（seq 单调 → 同/多次调用文件名互异）。
    fn save_media(&self, kind: MediaKind, bytes: &[u8]) -> Result<String, MediaError> {
        let Some(dir) = &self.media_dir else {
            return Err(MediaError::NotConfigured);
        };
        std::fs::create_dir_all(dir).map_err(|e| MediaError::Io(e.to_string()))?;
        let seq = self.media_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let path = dir.join(format!(
            "{}-{}-{}.{}",
            kind.as_str(),
            self.id_base,
            seq,
            kind.extension()
        ));
        std::fs::write(&path, bytes).map_err(|e| MediaError::Io(e.to_string()))?;
        Ok(path.to_string_lossy().into_owned())
    }

    /// 本机无 CLIP 嵌入器（R7/R8 sidecar）→ 恒不可用。
    fn visual_embed_available(&self) -> bool {
        false
    }

    /// multimodal episode 持久化：`text` 非空才写 `EpisodeNode`（`tau_initial=1.0`，
    /// `content` 全文不截断）；空 text 不写但仍有 `episode_id`。
    fn write_multimodal(&self, input: &MultimodalInput) -> MultimodalResult {
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let episode_id = format!("mm:{}:{}:{}", input.source, self.id_base, seq);
        if input.text.is_empty() {
            return MultimodalResult {
                episode_id,
                persisted: false,
                error: None,
            };
        }
        let wi = WriteInput {
            content: input.text.clone(),
            source: input.source.clone(),
            force_promote: false,
            source_type: input.source_type,
            namespace: input.namespace.clone(),
            visibility: input.visibility.clone(),
            metadata: input.metadata.clone(),
            created_at: input.created_at,
            supersedes: Vec::new(),
            amends: Vec::new(),
        };
        let entities = extract_entity_candidates(&input.text);
        match self.persist_episode(&episode_id, &wi, 1.0, &entities) {
            Ok(()) => MultimodalResult {
                episode_id,
                persisted: true,
                error: None,
            },
            Err(e) => MultimodalResult {
                episode_id,
                persisted: false,
                error: Some(e.to_string()),
            },
        }
    }

    /// Episode 恢复（真实 unarchive）：读回 props 全文 → 置 `archived="false"` →
    /// `UpsertNode{EpisodeNode}` 回写（flush 由 shm-server 周期/退出负责）。
    /// 缺记录 → `NotFound`；store 错 → `Unavailable`。
    ///
    /// R8W-2 P3（fail-closed）：`UpsertNode` 是整条 NodeRecord 替换，写 `dense_vector:None`
    /// 会清空既有向量（且原向量无法读回）→ **未注入 embed 或 embed 失败必须返回
    /// `Unavailable`（HTTP 503）且不落库**，绝不写 None 抹向量。
    fn restore(&self, episode_id: &str) -> RestoreOutcome {
        let mut props = match self.read_episode_props(episode_id) {
            Ok(Some(p)) => p,
            Ok(None) => return RestoreOutcome::NotFound,
            Err(e) => {
                return RestoreOutcome::Unavailable {
                    message: e.to_string(),
                };
            }
        };
        let content = match props.get("content") {
            Some(PropValue::Str(s)) => s.clone(),
            _ => String::new(),
        };
        let Some(dense) = self.embed_content(&content) else {
            return RestoreOutcome::Unavailable {
                message: "embed unavailable: restore requires dense vector re-embed".to_string(),
            };
        };
        props.insert("archived".to_string(), PropValue::Str("false".to_string()));
        if props.remove(MERGED_INTO).is_some() {
            props.insert(KEEP_DUPLICATE.to_string(), PropValue::Bool(true));
        }
        {
            let _guard = self.lock_write();
            if let Err(e) = self.upsert_episode_node(episode_id.to_string(), props, Some(dense)) {
                return RestoreOutcome::Unavailable {
                    message: e.to_string(),
                };
            }
            self.bm25_add(episode_id, &content);
        }
        self.notify_write();
        RestoreOutcome::Restored
    }

    /// R9-10：梦境候选 apply 真落库（写门内执行；守卫 + prune/merge/community + bm25 同步）。
    ///
    /// 顺序（P4 硬要求）：① `count_nodes(EpisodeNode)` fail-closed（Err → `Unavailable`）
    /// ② `prune.len() > 0.5 * total`（严格 >；`total==0 && prune>0` → 中止）→ `Aborted`
    /// ③ `dry_run` → 只读计划 → `Planned` ④ 写审计（失败 → `AuditFailed`，不改库）
    /// ⑤ 执行 → `Applied`（不 flush，裁定 d）。
    fn apply_dream(
        &self,
        ops: &DreamApplyOps,
        dry_run: bool,
        audit: Option<&dyn AuditBackend>,
    ) -> DreamApplyOutcome {
        // 合并只归档、可恢复；删除不可逆，须显式打开。
        if !dry_run && !ops.prune.is_empty() && !self.dream_apply_enabled {
            return DreamApplyOutcome::Disabled;
        }
        let _guard = self.lock_write();
        let total = match self.store.count_nodes(Some(NodeLabel::EpisodeNode)) {
            Ok(n) => n,
            Err(_) => return DreamApplyOutcome::Unavailable,
        };
        // X2 口径：>50% 熔断先于 dry_run（干跑同样被中止，不返回 Planned）。
        if (ops.prune.len() as f64) > 0.5 * (total as f64) {
            return DreamApplyOutcome::Aborted {
                prune: ops.prune.len(),
                total,
            };
        }
        if dry_run {
            return self.plan_dream_apply(ops);
        }
        self.apply_dream_locked(ops, total, audit)
    }

    fn evolve(
        &self,
        req: &crate::ontology_tools::evolve::EvolveRequest,
        audit: Option<&dyn AuditBackend>,
        now: f64,
    ) -> crate::ontology_tools::evolve::EvolveOutcome {
        use crate::ontology_tools::evolve::EvolveOutcome;
        // 试跑不改库，不占写门。
        let _guard = (!req.dry_run).then(|| self.lock_write());
        let outcome = crate::ontology_tools::evolve_store::run(&self.store, req, audit, now);
        if !req.dry_run && matches!(outcome, EvolveOutcome::Done(_)) {
            self.notify_write();
        }
        outcome
    }

    /// batch 末尾 flush（R9-1 P3）：`flush_after_batch=true` 时恰好一次；`false` 时零次。
    fn flush_after_batch(&self) {
        if self.flush_after_batch {
            self.flush_once();
        }
    }

    /// 按命名空间 DETACH DELETE：删除 `namespace` 属性等于 `ns` 的 Episode，以及旧数据中经
    /// `SessionNode{key=ns}` 的 `SESSION_MEMBER` 关联的 Episode；都没有 → `Deleted{0}`。
    fn delete_namespace(&self, namespace: &str) -> DeleteNamespaceOutcome {
        let mut count = 0usize;
        let result = {
            // 扫描也在写门内：扫描期间不会有同命名空间的新写入漏删。
            let _guard = self.lock_write();
            crate::namespace_episode_ids(&self.store, namespace).and_then(|ids| {
                for id in &ids {
                    self.store.delete_node(NodeLabel::EpisodeNode, id)?;
                    self.bm25_remove(id);
                    count += 1;
                }
                self.store.delete_node(NodeLabel::SessionNode, namespace)
            })
        };
        if count > 0 {
            self.notify_write();
        }
        match result {
            Ok(()) => DeleteNamespaceOutcome::Deleted { count },
            Err(e) => DeleteNamespaceOutcome::Unavailable {
                message: format!("{e} ({count} episodes already deleted)"),
            },
        }
    }

    /// 批量写关系三元组（逐项 3 次 `execute`，非单事务原子；对齐 Python 逐项 error）。
    ///
    /// - 先探活（store 关闭 → `Unavailable` → 503）；
    /// - subject/relation/object 先 trim 再判空（空 → errors++ skip）；
    /// - `RELATES_TO` → `EdgeLabel::RelatesTo`，其余 → `EdgeLabel::Rel(edge_type)`（`as_str()` 拼
    ///   `REL_<p>`）；`relation` 落边 props；节点为 `OntologyEntity{name}`。
    /// - 同一对实体、同类型边下，`relation` 不同的各存一条；完全相同的计入 `existing`。
    /// - error_details 最多 3 条、每条截断 80 字符。
    fn write_relations(&self, items: &[RelationItem]) -> RelationsOutcome {
        if let Err(e) = self.store.count_nodes(Some(NodeLabel::OntologyEntity)) {
            return RelationsOutcome::Unavailable {
                message: e.to_string(),
            };
        }
        let total = items.len();
        let mut created = 0usize;
        let mut existing = 0usize;
        let mut errors = 0usize;
        let mut error_details: Vec<String> = Vec::new();
        for item in items {
            let subj = item.subject.trim();
            let rel = item.relation.trim();
            let obj = item.object.trim();
            if subj.is_empty() || rel.is_empty() || obj.is_empty() {
                errors += 1;
                continue;
            }
            let label = if item.edge_type == "RELATES_TO" {
                EdgeLabel::RelatesTo
            } else {
                EdgeLabel::Rel(item.edge_type.clone())
            };
            let mut subj_props = Props::new();
            subj_props.insert("name".to_string(), PropValue::Str(subj.to_string()));
            let mut obj_props = Props::new();
            obj_props.insert("name".to_string(), PropValue::Str(obj.to_string()));
            let mut edge_props = Props::new();
            edge_props.insert("relation".to_string(), PropValue::Str(rel.to_string()));
            let result = {
                let _guard = self.lock_write();
                self.store
                    .upsert_node(NodeLabel::OntologyEntity, subj, &subj_props, None)
                    .and_then(|_| {
                        self.store
                            .upsert_node(NodeLabel::OntologyEntity, obj, &obj_props, None)
                    })
                    .and_then(|_| {
                        self.store.upsert_edge_by_prop(
                            &NodeRef {
                                label: NodeLabel::OntologyEntity,
                                key: subj.to_string(),
                            },
                            &NodeRef {
                                label: NodeLabel::OntologyEntity,
                                key: obj.to_string(),
                            },
                            &label,
                            &edge_props,
                            "relation",
                        )
                    })
            };
            match result {
                Ok(true) => {
                    created += 1;
                    self.notify_write();
                }
                Ok(false) => existing += 1,
                Err(e) => {
                    errors += 1;
                    push_error_detail(&mut error_details, &e.to_string());
                }
            }
        }
        RelationsOutcome::Applied {
            total,
            created,
            existing,
            errors,
            error_details,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `error_details`：最多 3 条、每条截断 80 字符（对齐 Python `str(e)[:80]`）。
    #[test]
    fn error_details_cap_and_truncate() {
        let mut details: Vec<String> = Vec::new();
        let long = "x".repeat(200);
        push_error_detail(&mut details, &long);
        assert_eq!(details.len(), 1);
        assert_eq!(details[0].chars().count(), 80);
        push_error_detail(&mut details, "second");
        push_error_detail(&mut details, "third");
        push_error_detail(&mut details, "fourth");
        assert_eq!(details.len(), 3, "must cap at 3");
        assert_eq!(details[1], "second");
        assert_eq!(details[2], "third");
    }
}
