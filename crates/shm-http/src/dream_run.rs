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
    GatherStage, HebbianConfig, MemberNode, NoopOntologyEvolver, OntologyStage, PersistStage,
    PruneStage, ResolveStage, SynthesizeStage, TauConfig, TemplateSynthesizer,
};
use shm_store::Query;

use crate::dream_status::DreamShared;
use crate::response::HttpResponse;

/// dream 8 步的数据源：提供参与本轮 dream 的节点集。
pub trait DreamDataSource: Send + Sync {
    fn load_nodes(&self) -> Vec<MemberNode>;
}

/// 默认数据源：空节点集（server 无 DB；D8）。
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

/// 同步跑 8 步：构造 `DreamPipeline` → `run` → 返回 `DreamReport`
/// （`executed` 必为 `DREAM_ORDER` 全序；缺步构造期 `Err`，执行期短路）。
pub fn run_dream_pipeline(
    now: f64,
    source: &dyn DreamDataSource,
    sink_storage: &Arc<Mutex<Vec<Query>>>,
) -> Result<DreamReport, DreamError> {
    let pipeline = DreamPipeline::new(default_stages(sink_storage))?;
    let mut ctx = DreamCtx {
        nodes: source.load_nodes(),
        connections: BTreeMap::new(),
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
    pipeline.run(&mut ctx, &mut sink)
}

/// `dream_id` 唯一格式（P6/C）：`dream_{now}_{run_count_after}`（`run_count` 取
/// `complete` 之后的 1 基值；拒绝/失败分支用当前 `run_count`，不增）。
pub fn dream_id(now_u: u64, run_count: u64) -> String {
    format!("dream_{now_u}_{run_count}")
}

/// 一次同步 8 步执行的结果落到 `DreamShared` 并生成 200 响应：
/// - `Ok` → `complete(now)`（计数 +1）→ `{dream_id, status:"ok", error:null}`；
/// - `Err` → `abort(now)`（释放 `is_running`、不计数）→ `{dream_id, status:"error",
///   error:"pipeline_failed"}`。
///
/// 单点收口 handler 的三态映射，便于 `Err` 分支可证伪测试（design 硬要求 1）。
pub fn finalize_dream_run(
    result: Result<DreamReport, DreamError>,
    shared: &DreamShared,
    now_u: u64,
    now: f64,
) -> HttpResponse {
    match result {
        Ok(_report) => {
            shared.complete(now);
            let id = dream_id(now_u, shared.snapshot().run_count);
            HttpResponse::json(
                200,
                format!("{{\"dream_id\":\"{id}\",\"status\":\"ok\",\"error\":null}}"),
            )
        }
        Err(_) => {
            shared.abort(now);
            let id = dream_id(now_u, shared.snapshot().run_count);
            HttpResponse::json(
                200,
                format!(
                    "{{\"dream_id\":\"{id}\",\"status\":\"error\",\"error\":\"pipeline_failed\"}}"
                ),
            )
        }
    }
}
