//! R6 — `/memories/dream/trigger` + `/dream/reset` 的 8 步同步执行助手。
//!
//! `DreamPipeline` 按 `DREAM_ORDER` 跑全 8 步（Gather/Cluster/Synthesize/Ontology/Prune/
//! Resolve/Persist/Audit）；stage 全用确定性默认（连通分量 / 模板摘要 / no-op 本体 /
//! char-ngram Jaccard / FNV-1a / `InMemoryTx`）。
//!
//! 诚实边界（见 design D8）：server 无 DB，`DreamDataSource` 默认 `EmptyDreamDataSource`
//! （空节点集）；真实 DB / embedding / LLM 接线留 R6-22 与 R7。零 IO、零时钟（`now` 注入）。

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use shm_engine::{
    AuditStage, AuditStats, CharNgramJaccard, ClusterStage, ConnectedComponentsDetector, DreamCtx,
    DreamError, DreamPipeline, DreamReport, DreamSink, DreamStage, DreamStep, Fnv1aHasher,
    GatherStage, HebbianConfig, MemberNode, NoopOntologyEvolver, OntologyStage, OpType,
    PersistStage, PruneStage, ResolveStage, SynthesizeStage, TauConfig, TemplateSynthesizer,
};
use shm_store::Query;

use crate::dream_candidate::{
    CommunitySummary, DreamCandidateRecord, DreamCandidateStore, MergeOp, PruneOp,
};
use crate::dream_status::DreamShared;
use crate::response::HttpResponse;

/// dream 8 步的数据源：提供参与本轮 dream 的节点集与连接图。
pub trait DreamDataSource: Send + Sync {
    fn load_nodes(&self) -> Vec<MemberNode>;
    /// 节点连接图（供 CLUSTER 连通分量 / PRUNE Hebbian 使用；默认空，P2）。
    fn load_connections(&self) -> BTreeMap<String, BTreeMap<String, f64>> {
        BTreeMap::new()
    }
}

/// 默认数据源：空节点集 + 空连接图（server 无 DB；D8）。
#[derive(Debug, Clone, Copy, Default)]
pub struct EmptyDreamDataSource;

impl DreamDataSource for EmptyDreamDataSource {
    fn load_nodes(&self) -> Vec<MemberNode> {
        Vec::new()
    }
}

/// 构造 8 个确定性默认 stage（全序按 `DREAM_ORDER`）。
fn default_stages(sink: &Arc<Mutex<Vec<Query>>>) -> BTreeMap<DreamStep, Box<dyn DreamStage>> {
    let mut stages: BTreeMap<DreamStep, Box<dyn DreamStage>> = BTreeMap::new();
    stages.insert(DreamStep::Gather, Box::new(GatherStage));
    stages.insert(
        DreamStep::Cluster,
        Box::new(ClusterStage {
            detector: Box::new(ConnectedComponentsDetector),
        }),
    );
    stages.insert(
        DreamStep::Synthesize,
        Box::new(SynthesizeStage {
            synth: Box::new(TemplateSynthesizer),
        }),
    );
    stages.insert(
        DreamStep::OntologyEvolve,
        Box::new(OntologyStage {
            evolver: Box::new(NoopOntologyEvolver),
        }),
    );
    stages.insert(
        DreamStep::Prune,
        Box::new(PruneStage {
            decay_threshold: 0.1,
            prune_ratio: 0.5,
        }),
    );
    stages.insert(
        DreamStep::Resolve,
        Box::new(ResolveStage {
            sim: Box::new(CharNgramJaccard::default()),
        }),
    );
    stages.insert(
        DreamStep::Persist,
        Box::new(PersistStage { sink: sink.clone() }),
    );
    stages.insert(
        DreamStep::Audit,
        Box::new(AuditStage {
            hasher: Box::new(Fnv1aHasher),
            stats: AuditStats::default(),
        }),
    );
    stages
}

/// 一次同步 8 步执行的产物（P4）：报告 + 终态上下文（供候选落库）。
#[derive(Debug, Clone, PartialEq)]
pub struct DreamRun {
    pub report: DreamReport,
    pub ctx: DreamCtx,
}

/// 同步跑 8 步：构造 `DreamPipeline` → `run` → 返回 [`DreamRun`]
/// （`executed` 必为 `DREAM_ORDER` 全序；缺步构造期 `Err`，执行期短路）。
///
/// `ctx.connections` 取 `source.load_connections()`（P2：Hebbian 才真接线）。
pub fn run_dream_pipeline(
    now: f64,
    source: &dyn DreamDataSource,
    sink_storage: &Arc<Mutex<Vec<Query>>>,
) -> Result<DreamRun, DreamError> {
    let pipeline = DreamPipeline::new(default_stages(sink_storage))?;
    let mut ctx = DreamCtx {
        nodes: source.load_nodes(),
        connections: source.load_connections(),
        communities: Vec::new(),
        now,
        tau_cfg: TauConfig::default(),
        hebbian_cfg: HebbianConfig::default(),
        prune_ops: Vec::new(),
        merge_ops: Vec::new(),
        summary: String::new(),
        ontology: None,
        created: 0,
        deleted: 0,
        degraded: false,
        audit_prev_hash: String::new(),
        audit_hash: None,
    };
    let mut sink = DreamSink::default();
    let report = pipeline.run(&mut ctx, &mut sink)?;
    Ok(DreamRun { report, ctx })
}

/// 供后台 `PipelineDreamRunner` 用：内部建弃置 sink 跑 [`run_dream_pipeline`]
/// （不向 shm-server 暴露 `Query` 类型）。
pub fn run_dream_pipeline_default(
    now: f64,
    source: &dyn DreamDataSource,
) -> Result<DreamRun, DreamError> {
    let sink: Arc<Mutex<Vec<Query>>> = Arc::new(Mutex::new(Vec::new()));
    run_dream_pipeline(now, source, &sink)
}

/// 由 8 步管线终态上下文构造候选记录（P6：显式路径恒 `trigger_mode="explicit"`）。
pub fn candidate_record(dream_id: String, now: f64, run: &DreamRun) -> DreamCandidateRecord {
    let mut stats: BTreeMap<String, i64> = BTreeMap::new();
    stats.insert("created".to_string(), run.report.created as i64);
    stats.insert("updated".to_string(), 0);
    stats.insert("deleted".to_string(), run.report.deleted as i64);
    DreamCandidateRecord {
        dream_id,
        created_at: now,
        trigger_mode: "explicit".to_string(),
        stats,
        community_count: run.ctx.communities.len(),
        prune_count: run.ctx.prune_ops.len(),
        conflict_count: run.ctx.merge_ops.len(),
        community_summaries: run
            .ctx
            .communities
            .iter()
            .map(|c| CommunitySummary {
                id: c.id.clone(),
                member_count: c.members.len(),
                member_ids: c.members.clone(),
            })
            .collect(),
        prune_ops: run
            .ctx
            .prune_ops
            .iter()
            .filter(|op| op.op_type == OpType::Delete)
            .map(|op| PruneOp {
                node_id: op.node_id.clone(),
                reason: op.reason.clone(),
            })
            .collect(),
        merge_ops: run
            .ctx
            .merge_ops
            .iter()
            .map(|op| MergeOp {
                node_id: op.node_id.clone(),
                target: op.new_value.clone(),
                reason: op.reason.clone(),
            })
            .collect(),
        applied: false,
        discarded: false,
    }
}

/// `dream_id` 唯一格式（P6/C）：`dream_{now}_{run_count_after}`（`run_count` 取
/// `complete` 之后的 1 基值；拒绝/失败分支用当前 `run_count`，不增）。
pub fn dream_id(now_u: u64, run_count: u64) -> String {
    format!("dream_{now_u}_{run_count}")
}

/// 一次后台 8 步执行的结果落到 `DreamShared` 并生成 200 响应（R9-4 异步化收口）：
/// - **stale 守卫**：`shared.complete_if_epoch(epoch, now)` / `abort_if_epoch(epoch, now)`
///   返回 `false`（`run_epoch != epoch`，即已被 reset 取代）→ 整体 no-op、零副作用，
///   返回占位 `running`（后台丢弃）。
/// - `Ok` → 计数 +1、清 `last_error` → 候选落 `candidates`（`dream_id` 用受理时 id）→
///   追加 1 个 governance BLAKE3 审计块（`audit: Some` 时；失败 fail-open）→
///   `{dream_id, status:"ok", error:null}`（后台丢弃）。
/// - `Err` → `abort_if_epoch`（释放 `is_running`、不计数）+ `record_error_if_epoch(
///   "pipeline_failed")` → 不写候选、不追加 audit → `{dream_id, status:"error",
///   error:"pipeline_failed"}`（后台丢弃）。
///
/// 单点收口 handler 的三态映射，便于 `Err`/stale 分支可证伪测试。
#[allow(clippy::too_many_arguments)]
pub fn finalize_dream_run(
    result: Result<DreamRun, DreamError>,
    shared: &DreamShared,
    _now_u: u64,
    now: f64,
    candidates: &dyn DreamCandidateStore,
    audit: Option<&dyn crate::sidecar::audit::AuditBackend>,
    epoch: u64,
    dream_id: &str,
) -> HttpResponse {
    match result {
        Ok(run) => {
            if !shared.complete_if_epoch(epoch, now) {
                // stale job（已被 reset 取代）：零副作用占位响应。
                return HttpResponse::json(
                    200,
                    format!(
                        "{{\"dream_id\":\"{dream_id}\",\"status\":\"running\",\"error\":null}}"
                    ),
                );
            }
            let rec = candidate_record(dream_id.to_string(), now, &run);
            candidates.save(rec);
            append_dream_audit(&run, audit);
            HttpResponse::json(
                200,
                format!("{{\"dream_id\":\"{dream_id}\",\"status\":\"ok\",\"error\":null}}"),
            )
        }
        Err(_) => {
            if !shared.abort_if_epoch(epoch, now) {
                return HttpResponse::json(
                    200,
                    format!(
                        "{{\"dream_id\":\"{dream_id}\",\"status\":\"running\",\"error\":null}}"
                    ),
                );
            }
            shared.record_error_if_epoch(epoch, "pipeline_failed");
            HttpResponse::json(
                200,
                format!(
                    "{{\"dream_id\":\"{dream_id}\",\"status\":\"error\",\"error\":\"pipeline_failed\"}}"
                ),
            )
        }
    }
}

/// dream 写路径追加审计块（R9-4 修正 2）：`audit: Some` → `audit.append`；失败 fail-open
/// （`eprintln` 警告，不改 dream 响应、不截断 audit 文件）；`None` → 直接跳过。
fn append_dream_audit(run: &DreamRun, audit: Option<&dyn crate::sidecar::audit::AuditBackend>) {
    let Some(audit) = audit else {
        return;
    };
    let ops = dream_audit_ops(&run.ctx);
    let stats = dream_audit_stats(&run.ctx);
    if let Err(e) = audit.append(&ops, &stats) {
        eprintln!("dream audit append failed (fail-open): {e}");
    }
}

/// `ctx.prune_ops + ctx.merge_ops` → governance `AuditOperation`（修正 2 口径）：
/// `Delete → delete` / `Update → update`；`old_value`/`new_value` 空字符串 → `None`；`reason` 原样。
pub fn dream_audit_ops(ctx: &DreamCtx) -> Vec<shm_governance::audit::AuditOperation> {
    let mut out = Vec::with_capacity(ctx.prune_ops.len() + ctx.merge_ops.len());
    for op in ctx.prune_ops.iter().chain(ctx.merge_ops.iter()) {
        let op_type = match op.op_type {
            OpType::Delete => shm_governance::audit::OpType::Delete,
            OpType::Update => shm_governance::audit::OpType::Update,
        };
        out.push(shm_governance::audit::AuditOperation {
            op_type,
            node_id: op.node_id.clone(),
            old_value: if op.old_value.is_empty() {
                None
            } else {
                Some(op.old_value.clone())
            },
            new_value: if op.new_value.is_empty() {
                None
            } else {
                Some(op.new_value.clone())
            },
            reason: op.reason.clone(),
        });
    }
    out
}

/// audit 块 stats（修正 2 口径）：`created = ctx.created`、`updated = Update op 数`、
/// `deleted = ctx.deleted`、`before_size = ctx.nodes.len()`、
/// `after_size = before_size.saturating_sub(deleted)`。
pub fn dream_audit_stats(ctx: &DreamCtx) -> shm_governance::audit::BlockStats {
    let updated = ctx
        .prune_ops
        .iter()
        .chain(ctx.merge_ops.iter())
        .filter(|op| op.op_type == OpType::Update)
        .count() as u64;
    let before_size = ctx.nodes.len() as u64;
    let deleted = ctx.deleted as u64;
    shm_governance::audit::BlockStats {
        created: ctx.created as u64,
        updated,
        deleted,
        before_size,
        after_size: before_size.saturating_sub(deleted),
    }
}
