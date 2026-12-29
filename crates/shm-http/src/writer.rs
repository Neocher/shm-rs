//! OverGraph 真实写后端（R4 / TASK-20261228-14）。
//!
//! `OverGraphWriterBackend` 持有 `OverGraphStore`（调用方给 tmp 路径）+ 12 步门控管线：
//! `TauRegister` / `SsmGate` / `RpeGate` / `DefensePrecheck` 真实，其余 7 步 `NoopStep`
//! 占位（真实化留 -15/-16）。`Created` 时 `UpsertNode{EpisodeNode}`（flush 由 shm-server
//! 周期/退出/quiet 后台线程负责，R9-1）；`BlockedByDefense` / `Error` 不落库。
//!
//! 测试可经 [`OverGraphWriterBackend::store`] 取共享句柄读回（`Store::execute(GetNode)`）。

use std::cell::RefCell;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use shm_engine::{
    DefenseChecker, DefensePrecheckStep, DefenseVerdict, NoopStep, PipelineError, PipelineOutcome,
    PipelineStep, RpeGateStep, SsmClassifier, SsmGateStep, StepOutcome, TauConfig, TauRegisterStep,
    WriteContext, WritePipeline, WriteRequest, WriteStepId,
};
use shm_store::{
    EdgeLabel, NodeLabel, NodeRef, PropValue, Props, Query, QueryResult, Store, StoreError,
};
use shm_store_overgraph::OverGraphStore;

use crate::{
    DeleteNamespaceOutcome, Embed, MediaError, MediaKind, MultimodalInput, MultimodalResult,
    PromoteOutcome, RelationItem, RelationsOutcome, RestoreOutcome, WriteInput, WriteResult,
    WriterBackend,
};

/// `error_details` 上限（对齐 Python：最多 3 条）。
const ERROR_DETAILS_MAX: usize = 3;
/// 单条 `error_details` 截断字符数（对齐 Python `str(e)[:80]`）。
const ERROR_DETAIL_CHARS: usize = 80;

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

/// 包一层真实 `TauRegisterStep` 并把管线的 `tau_initial` 抄给 [`WriteResult`]。
struct TauCaptureStep {
    inner: TauRegisterStep,
    out: Arc<Mutex<f64>>,
}

impl TauCaptureStep {
    fn new(out: Arc<Mutex<f64>>) -> Self {
        Self {
            inner: TauRegisterStep::new(),
            out,
        }
    }
}

impl PipelineStep for TauCaptureStep {
    fn id(&self) -> WriteStepId {
        self.inner.id()
    }

    fn run(&self, ctx: &mut WriteContext) -> Result<StepOutcome, PipelineError> {
        let outcome = self.inner.run(ctx)?;
        *self.out.lock().unwrap() = ctx.tau_initial;
        Ok(outcome)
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
    pub embed: Option<Rc<dyn Embed>>,
    /// id 基（R8W-5；`None` → 进程级 `process_id_base()`，`Some(s)` → 测试/重启模拟注入）。
    pub id_base: Option<String>,
    /// 每次成功 upsert 后回调一次（R9-1 P6；`None` → 不回调，既有测试零回归）。
    pub on_write: Option<Arc<dyn Fn() + Send + Sync>>,
    /// batch 末尾 flush 一次（R9-1 P3；默认 `true`）。
    pub flush_after_batch: bool,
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
        }
    }
}

/// 真实写后端：`OverGraphStore` + 12 步门控管线。
pub struct OverGraphWriterBackend {
    store: Rc<RefCell<OverGraphStore>>,
    pipeline: WritePipeline,
    tau_initial: Arc<Mutex<f64>>,
    seq: AtomicU64,
    media_dir: Option<PathBuf>,
    media_seq: AtomicU64,
    embed: Option<Rc<dyn Embed>>,
    id_base: String,
    on_write: Option<Arc<dyn Fn() + Send + Sync>>,
    flush_after_batch: bool,
    flush_count: Arc<AtomicUsize>,
}

impl OverGraphWriterBackend {
    /// 用默认组件装配（SSM 全放行 / 防御全放行 / RPE 关闭）。
    pub fn new(store: OverGraphStore) -> Self {
        Self::with_options(store, WriterOptions::default())
    }

    /// 按给定组件装配（测试注入 SSM 拒 / 防御 block 等）。
    pub fn with_options(store: OverGraphStore, opts: WriterOptions) -> Self {
        let tau = Arc::new(Mutex::new(0.0));
        // 顺序 == 权威 PIPELINE_ORDER（TauRegister → SsmGate → RpeGate → DefensePrecheck →
        // OntologyValidate → WriteQueue → ConflictRevoke → ExtractFacts → Disambiguate →
        // VersionChain → AsyncEmbedding → HyperedgeCreate）。
        let steps: Vec<Box<dyn PipelineStep>> = vec![
            Box::new(TauCaptureStep::new(Arc::clone(&tau))),
            Box::new(SsmGateStep::new(opts.classifier)),
            Box::new(RpeGateStep::with_enabled(opts.rpe_enabled)),
            Box::new(DefensePrecheckStep::new(opts.defense)),
            Box::new(NoopStep::new(WriteStepId::OntologyValidate)),
            Box::new(NoopStep::new(WriteStepId::WriteQueue)),
            Box::new(NoopStep::new(WriteStepId::ConflictRevoke)),
            Box::new(NoopStep::new(WriteStepId::ExtractFacts)),
            Box::new(NoopStep::new(WriteStepId::Disambiguate)),
            Box::new(NoopStep::new(WriteStepId::VersionChain)),
            Box::new(NoopStep::new(WriteStepId::AsyncEmbedding)),
            Box::new(NoopStep::new(WriteStepId::HyperedgeCreate)),
        ];
        let pipeline = WritePipeline::new(steps).expect("R4 管线步骤序列必须是权威 PIPELINE_ORDER");
        let id_base = opts.id_base.unwrap_or_else(process_id_base);
        Self {
            store: Rc::new(RefCell::new(store)),
            pipeline,
            tau_initial: tau,
            seq: AtomicU64::new(0),
            media_dir: opts.media_dir,
            media_seq: AtomicU64::new(0),
            embed: opts.embed,
            id_base,
            on_write: opts.on_write,
            flush_after_batch: opts.flush_after_batch,
            flush_count: Arc::new(AtomicUsize::new(0)),
        }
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

    /// batch 末尾 flush（`flush_after_batch=true` 时才真正调用；失败只留痕不 panic）。
    fn flush_once(&self) {
        let result = {
            let mut store = self.store.borrow_mut();
            store.flush().map(|_| ())
        };
        self.flush_count.fetch_add(1, Ordering::SeqCst);
        if let Err(e) = result {
            eprintln!("writer: flush after batch failed: {e}");
        }
    }

    /// 共享底层 store 句柄（测试读回 / 关闭 store 触发 503）。
    pub fn store(&self) -> Rc<RefCell<OverGraphStore>> {
        Rc::clone(&self.store)
    }

    /// 内容 → 向量（未注入 embed 或任一 `EmbedError` → `None`，软降级写无向量节点）。
    fn embed_content(&self, content: &str) -> Option<Vec<f32>> {
        self.embed.as_ref().and_then(|e| e.embed(content).ok())
    }

    /// `UpsertNode{EpisodeNode}`，带 dense 降级：`dense_vector: Some(v)` 被引擎拒（D8 非 dense 库）
    /// → retry 一次 `None` 落库；`None` 也 Err 才冒泡（P1）。
    fn upsert_episode_node(
        store: &mut OverGraphStore,
        key: String,
        props: Props,
        dense: Option<Vec<f32>>,
    ) -> Result<(), StoreError> {
        let had_dense = dense.is_some();
        let first = store.execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: key.clone(),
            props: props.clone(),
            dense_vector: dense,
        });
        match first {
            Ok(_) => Ok(()),
            Err(_) if had_dense => store
                .execute(&Query::UpsertNode {
                    label: NodeLabel::EpisodeNode,
                    key,
                    props,
                    dense_vector: None,
                })
                .map(|_| ()),
            Err(e) => Err(e),
        }
    }

    /// `Created` 落库：`UpsertNode{EpisodeNode}`（props 含 namespace/visibility/
    /// metadata/source_type 等；响应不回显这些字段；flush 由 shm-server 周期/退出负责）。
    fn persist_episode(
        &self,
        episode_id: &str,
        input: &WriteInput,
        tau_initial: f64,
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
            let mut store = self.store.borrow_mut();
            Self::upsert_episode_node(&mut store, episode_id.to_string(), props, dense)?;
        }
        self.notify_write();
        Ok(())
    }

    /// 读 `EpisodeNode` props（`None` = 不存在；`Err` = store 错误/已关闭）。
    fn read_episode_props(&self, episode_id: &str) -> Result<Option<Props>, StoreError> {
        let mut store = self.store.borrow_mut();
        match store.execute(&Query::GetNode {
            label: NodeLabel::EpisodeNode,
            key: episode_id.to_string(),
        })? {
            QueryResult::Nodes(rows) => Ok(rows.into_iter().next().map(|(_, props)| props)),
            QueryResult::Empty => Ok(None),
            _ => Ok(None),
        }
    }
}

impl WriterBackend for OverGraphWriterBackend {
    fn run_pipeline(&self, input: &WriteInput) -> WriteResult {
        let req = WriteRequest {
            content: input.content.clone(),
            source: input.source.clone(),
            force_promote: input.force_promote,
        };
        let mut outcome = match self.pipeline.run(&req) {
            Ok(o) => o,
            Err(e) => PipelineOutcome::Error(e.to_string()),
        };
        let tau_initial = *self.tau_initial.lock().unwrap();
        let seq = self.seq.fetch_add(1, Ordering::SeqCst) + 1;
        let episode_id = format!("ep:{}:{}:{}", input.source, self.id_base, seq);
        if outcome == PipelineOutcome::Created
            && let Err(e) = self.persist_episode(&episode_id, input, tau_initial)
        {
            outcome = PipelineOutcome::Error(e.to_string());
        }
        WriteResult {
            outcome,
            episode_id,
            tau_initial,
        }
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
        props.insert("content".to_string(), PropValue::Str(content));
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

        {
            let mut store = self.store.borrow_mut();
            if let Err(e) = Self::upsert_episode_node(&mut store, new_id.clone(), props, dense) {
                return PromoteOutcome::Unavailable {
                    message: e.to_string(),
                };
            }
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
        };
        match self.persist_episode(&episode_id, &wi, 1.0) {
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
        {
            let mut store = self.store.borrow_mut();
            if let Err(e) =
                Self::upsert_episode_node(&mut store, episode_id.to_string(), props, Some(dense))
            {
                return RestoreOutcome::Unavailable {
                    message: e.to_string(),
                };
            }
        }
        self.notify_write();
        RestoreOutcome::Restored
    }

    /// batch 末尾 flush（R9-1 P3）：`flush_after_batch=true` 时恰好一次；`false` 时零次。
    fn flush_after_batch(&self) {
        if self.flush_after_batch {
            self.flush_once();
        }
    }

    /// 按命名空间 DETACH DELETE：`SessionNode{key=ns}` 的 `SESSION_MEMBER` 关联 Episode
    /// 逐个 `DeleteNode{EpisodeNode}`，再 `DeleteNode{SessionNode}`；无 SessionNode → `Deleted{0}`。
    fn delete_namespace(&self, namespace: &str) -> DeleteNamespaceOutcome {
        let mut store = self.store.borrow_mut();
        match store.execute(&Query::GetNode {
            label: NodeLabel::SessionNode,
            key: namespace.to_string(),
        }) {
            Ok(QueryResult::Empty) => return DeleteNamespaceOutcome::Deleted { count: 0 },
            Ok(_) => {}
            Err(e) => {
                return DeleteNamespaceOutcome::Unavailable {
                    message: e.to_string(),
                };
            }
        }
        let edges = match store.execute(&Query::GetEdges {
            node: NodeRef {
                label: NodeLabel::SessionNode,
                key: namespace.to_string(),
            },
            label: Some(EdgeLabel::SessionMember),
        }) {
            Ok(QueryResult::Edges(edges)) => edges,
            Ok(_) => Vec::new(),
            Err(e) => {
                return DeleteNamespaceOutcome::Unavailable {
                    message: e.to_string(),
                };
            }
        };
        let mut count = 0usize;
        for edge in &edges {
            if edge.to.label != NodeLabel::EpisodeNode {
                continue;
            }
            if let Err(e) = store.execute(&Query::DeleteNode {
                label: NodeLabel::EpisodeNode,
                key: edge.to.key.clone(),
            }) {
                return DeleteNamespaceOutcome::Unavailable {
                    message: e.to_string(),
                };
            }
            count += 1;
        }
        if let Err(e) = store.execute(&Query::DeleteNode {
            label: NodeLabel::SessionNode,
            key: namespace.to_string(),
        }) {
            return DeleteNamespaceOutcome::Unavailable {
                message: e.to_string(),
            };
        }
        DeleteNamespaceOutcome::Deleted { count }
    }

    /// 批量写关系三元组（逐项 3 次 `execute`，非单事务原子；对齐 Python 逐项 error）。
    ///
    /// - 先探活（store 关闭 → `Unavailable` → 503）；
    /// - subject/relation/object 先 trim 再判空（空 → errors++ skip）；
    /// - `RELATES_TO` → `EdgeLabel::RelatesTo`，其余 → `EdgeLabel::Rel(edge_type)`（`as_str()` 拼
    ///   `REL_<p>`）；`relation` 落边 props；节点为 `OntologyEntity{name}`。
    /// - error_details 最多 3 条、每条截断 80 字符。
    fn write_relations(&self, items: &[RelationItem]) -> RelationsOutcome {
        {
            let mut store = self.store.borrow_mut();
            if let Err(e) = store.execute(&Query::CountNodes {
                label: Some(NodeLabel::OntologyEntity),
            }) {
                return RelationsOutcome::Unavailable {
                    message: e.to_string(),
                };
            }
        }
        let total = items.len();
        let mut created = 0usize;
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
            let mut store = self.store.borrow_mut();
            let mut subj_props = Props::new();
            subj_props.insert("name".to_string(), PropValue::Str(subj.to_string()));
            let mut obj_props = Props::new();
            obj_props.insert("name".to_string(), PropValue::Str(obj.to_string()));
            let mut edge_props = Props::new();
            edge_props.insert("relation".to_string(), PropValue::Str(rel.to_string()));
            let result = store
                .execute(&Query::UpsertNode {
                    label: NodeLabel::OntologyEntity,
                    key: subj.to_string(),
                    props: subj_props,
                    dense_vector: None,
                })
                .and_then(|_| {
                    store.execute(&Query::UpsertNode {
                        label: NodeLabel::OntologyEntity,
                        key: obj.to_string(),
                        props: obj_props,
                        dense_vector: None,
                    })
                })
                .and_then(|_| {
                    store.execute(&Query::UpsertEdge {
                        from: NodeRef {
                            label: NodeLabel::OntologyEntity,
                            key: subj.to_string(),
                        },
                        to: NodeRef {
                            label: NodeLabel::OntologyEntity,
                            key: obj.to_string(),
                        },
                        label,
                        props: edge_props,
                    })
                });
            match result {
                Ok(_) => {
                    created += 1;
                    self.notify_write();
                }
                Err(e) => {
                    errors += 1;
                    push_error_detail(&mut error_details, &e.to_string());
                }
            }
        }
        RelationsOutcome::Applied {
            total,
            created,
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
