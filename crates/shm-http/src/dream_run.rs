//! R6 — `/memories/dream/trigger` + `/dream/reset` 的 8 步同步执行助手。
//!
//! `DreamPipeline` 按 `DREAM_ORDER` 跑全 8 步（Gather/Cluster/Synthesize/Ontology/Prune/
//! Resolve/Persist/Audit）；stage 全用确定性默认（向量平均连接聚类 / 模板摘要 / no-op 本体 /
//! 包含才合并 / FNV-1a / `InMemoryTx`）。
//!
//! 诚实边界（见 design D8）：server 无 DB，`DreamDataSource` 默认 `EmptyDreamDataSource`
//! （空节点集）；真实 DB / embedding / LLM 接线留 R6-22 与 R7。零 IO、零时钟（`now` 注入）。

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use shm_engine::{
    AuditStage, AuditStats, Containment, DreamCtx, DreamError, DreamPipeline, DreamReport,
    DreamSink, DreamStage, DreamStep, Fnv1aHasher, GatherStage, HebbianConfig, MemberNode,
    NoopOntologyEvolver, OntologyStage, OpType, PersistStage, PruneStage, ResolveStage,
    SEMANTIC_CLUSTER_THRESHOLD, SemanticClusterStage, SynthesizeStage, TauConfig,
    TemplateSynthesizer,
};
use shm_store::Query;

use crate::dream_candidate::{
    CommunitySummary, CommunityText, DreamCandidateRecord, DreamCandidateStore, MergeOp, PruneOp,
};
use crate::dream_status::DreamShared;
use crate::response::HttpResponse;

/// dream 8 步的数据源：提供参与本轮 dream 的节点集与连接图。
pub trait DreamDataSource: Send + Sync {
    fn load_nodes(&self) -> Vec<MemberNode>;
    /// 是否有访问记录可以证明某条记忆没人用。没有时不生成删除候选：
    /// 只凭年龄会把仍然有效的旧事实删掉。
    fn has_access_signal(&self) -> bool {
        false
    }
    /// 节点连接图（供 PRUNE Hebbian 使用；默认空，P2）。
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

/// dream 用的 τ 时间常数：30 天。检索用的 1800s 在几小时后就归零，分不出新旧。
pub const DREAM_TAU_DECAY_SECONDS: f64 = 30.0 * 86_400.0;

/// 构造 8 个确定性默认 stage（全序按 `DREAM_ORDER`）。
fn default_stages(
    sink: &Arc<Mutex<Vec<Query>>>,
    prune: bool,
) -> BTreeMap<DreamStep, Box<dyn DreamStage>> {
    let mut stages: BTreeMap<DreamStep, Box<dyn DreamStage>> = BTreeMap::new();
    stages.insert(DreamStep::Gather, Box::new(GatherStage));
    stages.insert(
        DreamStep::Cluster,
        Box::new(SemanticClusterStage {
            threshold: SEMANTIC_CLUSTER_THRESHOLD,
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
            // 0.0 = 出现任何删除候选就整批放弃（见 `has_access_signal`）。
            prune_ratio: if prune { 0.5 } else { 0.0 },
        }),
    );
    stages.insert(
        DreamStep::Resolve,
        Box::new(ResolveStage {
            sim: Box::new(Containment),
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
    /// 分组 id → LLM 摘要（见 [`crate::dream_summary`]；没有摘要的组不在其中）。
    pub texts: BTreeMap<String, CommunityText>,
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
    let pipeline = DreamPipeline::new(default_stages(sink_storage, source.has_access_signal()))?;
    let mut ctx = DreamCtx {
        nodes: source.load_nodes(),
        connections: source.load_connections(),
        communities: Vec::new(),
        now,
        tau_cfg: TauConfig {
            tau_decay_seconds: DREAM_TAU_DECAY_SECONDS,
            ..TauConfig::default()
        },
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
    Ok(DreamRun {
        report,
        ctx,
        texts: BTreeMap::new(),
    })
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
                text: run.texts.get(&c.id).cloned(),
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
            append_dream_audit(dream_id, &run, audit);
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

/// 显式 dream 只生成候选、不改库，故只记一条「候选已生成」，不把候选里的 prune/merge
/// 记成已执行的 delete/update（真正执行时由 `apply_dream` 记账）。追加失败只告警。
fn append_dream_audit(
    dream_id: &str,
    run: &DreamRun,
    audit: Option<&dyn crate::sidecar::audit::AuditBackend>,
) {
    let Some(audit) = audit else {
        return;
    };
    let size = run.ctx.nodes.len() as u64;
    let op = shm_governance::audit::AuditOperation {
        op_type: shm_governance::audit::OpType::Create,
        node_id: dream_id.to_string(),
        old_value: None,
        new_value: Some(format!(
            "{{\"prune\":{},\"merge\":{}}}",
            run.ctx.prune_ops.len(),
            run.ctx.merge_ops.len()
        )),
        reason: DREAM_CANDIDATE_REASON.to_string(),
    };
    let stats = shm_governance::audit::BlockStats {
        created: 0,
        updated: 0,
        deleted: 0,
        before_size: size,
        after_size: size,
    };
    if let Err(e) = audit.append(&[op], &stats) {
        eprintln!("dream audit append failed (fail-open): {e}");
    }
}

/// 审计 `reason`：候选已生成，尚未 apply。
pub const DREAM_CANDIDATE_REASON: &str = "dream_candidate: generated, not applied";
