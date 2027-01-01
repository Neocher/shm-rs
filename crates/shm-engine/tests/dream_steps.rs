//! TASK-20261224-25 — Dream 8 步行为测试（TDD，design §6 19 组断言）。

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use shm_engine::dream::{DREAM_ORDER, DreamStep};
use shm_engine::dream_steps::{
    AuditBlock, AuditOp, AuditStage, AuditStats, CharNgramJaccard, ClusterStage, Community,
    CommunityDetector, ConnectedComponentsDetector, Containment, DreamCtx, DreamError,
    DreamPipeline, DreamSink, DreamStage, FallbackDetector, Fnv1aHasher, GatherStage, Hasher,
    MemberNode, NoopOntologyEvolver, OntologyStage, OpType, PersistStage, PruneStage, ResolveStage,
    SemanticClusterStage, Similarity, SynthesizeStage, TemplateSynthesizer, append_block, cluster,
    persist, prune, resolve, semantic_cluster, serialize_ops,
};
use shm_engine::hebbian::HebbianConfig;
use shm_engine::tau::TauConfig;
use shm_store::{InMemoryTx, NodeLabel, Query, Transaction};

// ───────────────────────── 测试桩 ─────────────────────────

/// 计数探测器：成功返回单分区（全节点 cid 0），失败返回 Err。
struct StubDetector {
    calls: Arc<AtomicUsize>,
    ok: bool,
}

impl StubDetector {
    fn new(ok: bool) -> Self {
        Self {
            calls: Arc::new(AtomicUsize::new(0)),
            ok,
        }
    }
    fn with_counter(calls: Arc<AtomicUsize>, ok: bool) -> Self {
        Self { calls, ok }
    }
}

impl CommunityDetector for StubDetector {
    fn detect(
        &self,
        nodes: &[String],
        _edges: &[(String, String)],
    ) -> Result<BTreeMap<String, usize>, DreamError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.ok {
            Ok(nodes.iter().map(|n| (n.clone(), 0)).collect())
        } else {
            Err(DreamError::StepFailed(DreamStep::Cluster))
        }
    }
}

/// 固定相似度桩。
struct FixedSim {
    v: f64,
}

impl Similarity for FixedSim {
    fn sim(&self, _a: &str, _b: &str) -> f64 {
        self.v
    }
}

/// 永远失败的阶段桩（短路测试）。
struct FailingStage;

impl DreamStage for FailingStage {
    fn run(&self, _ctx: &mut DreamCtx) -> Result<(), DreamError> {
        Err(DreamError::StepFailed(DreamStep::Cluster))
    }
}

fn node(id: &str, content: &str, created_at: f64, tau: f64, protected: bool) -> MemberNode {
    MemberNode {
        id: id.to_string(),
        content: content.to_string(),
        created_at,
        tau_value: tau,
        protected,
        quarantine: false,
        superseded: false,
        scope: String::new(),
        embedding: None,
    }
}

fn default_ctx() -> DreamCtx {
    DreamCtx {
        nodes: Vec::new(),
        connections: BTreeMap::new(),
        communities: Vec::new(),
        now: 1000.0,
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
    }
}

fn default_pipeline() -> (DreamPipeline, Arc<Mutex<Vec<Query>>>) {
    let sink = Arc::new(Mutex::new(Vec::new()));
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
    (DreamPipeline::new(stages).unwrap(), sink)
}

// ───────────────────────── CLUSTER（1-4） ─────────────────────────

// 1. L1/L2 都 Err → 回退 L3（连通分量）成功，2 个互不相连分量 → 2 社区。
#[test]
fn cluster_fallback_to_cc() {
    let l1 = StubDetector::new(false);
    let l2 = StubDetector::new(false);
    let fd = FallbackDetector::new(l1, l2, ConnectedComponentsDetector);
    let nodes = vec!["a".to_string(), "b".to_string()];
    let comms = cluster(&nodes, &[], &fd).unwrap();
    assert_eq!(comms.len(), 2);
    // 每个节点各属一个社区。
    let mut all: Vec<String> = comms
        .iter()
        .flat_map(|c| c.members.iter().cloned())
        .collect();
    all.sort();
    assert_eq!(all, nodes);
}

// 2. L1 成功 → 不调 L2/L3。
#[test]
fn cluster_l1_success_no_fallback() {
    let c1 = Arc::new(AtomicUsize::new(0));
    let c2 = Arc::new(AtomicUsize::new(0));
    let c3 = Arc::new(AtomicUsize::new(0));
    let l1 = StubDetector::with_counter(c1.clone(), true);
    let l2 = StubDetector::with_counter(c2.clone(), false);
    let l3 = StubDetector::with_counter(c3.clone(), false);
    let fd = FallbackDetector::new(l1, l2, l3);
    let nodes = vec!["a".to_string(), "b".to_string()];
    fd.detect(&nodes, &[]).unwrap();
    // l1 只被调 1 次；l2/l3 零调用（借 calls 计数断言）。
    assert_eq!(c1.load(Ordering::SeqCst), 1);
    assert_eq!(c2.load(Ordering::SeqCst), 0);
    assert_eq!(c3.load(Ordering::SeqCst), 0);
}

// 3. 单节点图 → 1 社区；<2 节点 → 单社区。
#[test]
fn cluster_single_node() {
    let cc = ConnectedComponentsDetector;
    let single = vec!["only".to_string()];
    let comms = cluster(&single, &[], &cc).unwrap();
    assert_eq!(comms.len(), 1);
    assert_eq!(comms[0].members, single);

    let empty: Vec<String> = vec![];
    let comms0 = cluster(&empty, &[], &cc).unwrap();
    assert_eq!(comms0.len(), 1);
    assert!(comms0[0].members.is_empty());
}

// 4. 确定性：同输入两次一致；节点 id 升序编号。
#[test]
fn cluster_deterministic() {
    let cc = ConnectedComponentsDetector;
    let nodes = vec!["b".to_string(), "a".to_string(), "c".to_string()];
    let edges = vec![("b".to_string(), "a".to_string())];
    let r1 = cc.detect(&nodes, &edges).unwrap();
    let r2 = cc.detect(&nodes, &edges).unwrap();
    assert_eq!(r1, r2);
    // a、b 相连同分量（cid 0），c 孤立（cid 1）；编号按首节点升序。
    assert_eq!(r1.get("a"), Some(&0));
    assert_eq!(r1.get("b"), Some(&0));
    assert_eq!(r1.get("c"), Some(&1));
}

// ───────────────────────── RESOLVE（5-9） ─────────────────────────

// 5. char-ngram Jaccard ≥ 0.8 → 合并，τ 高者胜、低者进 merge_ops。
#[test]
fn resolve_merges_high_tau_wins() {
    let a = node("a", "hello world", 0.0, 0.9, false);
    let b = node("b", "hello world", 0.0, 0.5, false);
    let (remaining, ops) = resolve(&[a.clone(), b.clone()], &CharNgramJaccard::default());
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].id, "a");
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].node_id, "b");
    assert_eq!(ops[0].new_value, "a");
}

// 6. sim == 0.8（边界）→ 合并（>=）。
#[test]
fn resolve_boundary_eq_0_8() {
    let a = node("a", "x", 0.0, 0.9, false);
    let b = node("b", "y", 0.0, 0.5, false);
    let (remaining, ops) = resolve(&[a, b], &FixedSim { v: 0.8 });
    assert_eq!(remaining.len(), 1);
    assert_eq!(ops.len(), 1);
}

// 7. protected 节点 → 永不参与合并。
#[test]
fn resolve_protected_never_merged() {
    let a = node("a", "same", 0.0, 0.9, true);
    let b = node("b", "same", 0.0, 0.5, false);
    let (remaining, ops) = resolve(&[a, b], &FixedSim { v: 1.0 });
    assert_eq!(remaining.len(), 2);
    assert!(ops.is_empty());
}

// 8. sim < 0.8 → 不合并。
#[test]
fn resolve_below_threshold_no_merge() {
    let a = node("a", "x", 0.0, 0.9, false);
    let b = node("b", "y", 0.0, 0.5, false);
    let (remaining, ops) = resolve(&[a, b], &FixedSim { v: 0.79 });
    assert_eq!(remaining.len(), 2);
    assert!(ops.is_empty());
}

// 9. 确定性：合并结果与输入顺序无关（先按 id 升序）。
#[test]
fn resolve_order_independent() {
    let a = node("a", "hello world", 0.0, 0.9, false);
    let b = node("b", "hello world", 0.0, 0.5, false);
    let sim = CharNgramJaccard::default();
    let (r1, o1) = resolve(&[a.clone(), b.clone()], &sim);
    let (r2, o2) = resolve(&[b, a], &sim);
    assert_eq!(r1, r2);
    assert_eq!(o1, o2);
    assert_eq!(r1[0].id, "a");
}

// ───────────────────────── PRUNE（10-13） ─────────────────────────

// 10. tau<0.1 且 degree<=1 且非新非 protected → 剪。
#[test]
fn prune_removes_low_tau() {
    // 剪枝候选 + 一个保护节点（tau>0.3），避免单节点 100% 触发 50% 批量中止。
    let n1 = node("n1", "x", -8000.0, 0.05, false); // age=9000>=7200, tau<0.1, degree 0
    let n2 = node("n2", "x", -8000.0, 0.5, false); // tau>0.3 → 保护
    let conns: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    let r = prune(
        &[n1, n2],
        &conns,
        1000.0,
        &HebbianConfig::default(),
        0.1,
        0.5,
    );
    assert_eq!(r.pruned_count, 1);
    assert_eq!(r.keep.len(), 1);
    assert_eq!(r.keep[0].id, "n2");
    assert_eq!(r.prune_ops.len(), 1);
    assert_eq!(r.prune_ops[0].op_type, OpType::Delete);
}

// 11. age<7200 / tau>0.3 / degree>1 / protected → 不剪。
#[test]
fn prune_protection_rules() {
    let conns: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    // age < 7200
    let n1 = node("n1", "x", 900.0, 0.05, false); // age=100 < 7200
    let r = prune(&[n1], &conns, 1000.0, &HebbianConfig::default(), 0.1, 0.5);
    assert_eq!(r.pruned_count, 0);

    // tau > 0.3（decay_threshold 0.5 使非平凡）
    let n2 = node("n2", "x", -8000.0, 0.4, false);
    let r = prune(&[n2], &conns, 1000.0, &HebbianConfig::default(), 0.5, 0.5);
    assert_eq!(r.pruned_count, 0);

    // degree > 1
    let n3 = node("n3", "x", -8000.0, 0.05, false);
    let mut c3: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    c3.insert(
        "n3".to_string(),
        [("a".to_string(), 1.0), ("b".to_string(), 1.0)]
            .into_iter()
            .collect(),
    );
    let r = prune(&[n3], &c3, 1000.0, &HebbianConfig::default(), 0.1, 0.5);
    assert_eq!(r.pruned_count, 0);

    // protected
    let n4 = node("n4", "x", -8000.0, 0.05, true);
    let r = prune(&[n4], &conns, 1000.0, &HebbianConfig::default(), 0.1, 0.5);
    assert_eq!(r.pruned_count, 0);
}

// 12. 批量上限：剪枝数 > 50% → 中止、全保留、prune_count=0。
#[test]
fn prune_batch_abort() {
    let nodes = vec![
        node("a", "x", -8000.0, 0.05, false),
        node("b", "x", -8000.0, 0.05, false),
        node("c", "x", 900.0, 0.05, false), // protected (new)
    ];
    let conns: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    let r = prune(&nodes, &conns, 1000.0, &HebbianConfig::default(), 0.1, 0.5);
    // 2 候选 > 3*0.5=1.5 → 中止。
    assert_eq!(r.pruned_count, 0);
    assert_eq!(r.keep.len(), 3);
    assert!(r.prune_ops.is_empty());
}

// 13. Hebbian 剪枝 + τ 联动（连接被裁 / 衰减）。
#[test]
fn prune_hebbian_and_tau_decay() {
    // n_hi：tau 0.5（>0.3 保护），10 条连接 → Hebbian 剪到 8。
    // n_lo：tau 0.05 但 age<7200 保护保留，1 条连接权重 1.0 → τ 联动衰减到 0.5。
    let n_hi = node("n_hi", "x", 900.0, 0.5, false);
    let n_lo = node("n_lo", "x", 900.0, 0.05, false);
    let mut conns: BTreeMap<String, BTreeMap<String, f64>> = BTreeMap::new();
    let mut hi_conns: BTreeMap<String, f64> = BTreeMap::new();
    for i in 0..10 {
        hi_conns.insert(format!("d{i}"), (i as f64) + 1.0);
    }
    conns.insert("n_hi".to_string(), hi_conns);
    conns.insert(
        "n_lo".to_string(),
        [("dst".to_string(), 1.0)].into_iter().collect(),
    );

    let r = prune(
        &[n_hi, n_lo],
        &conns,
        1000.0,
        &HebbianConfig::default(),
        0.1,
        0.5,
    );
    assert_eq!(r.keep.len(), 2);
    assert_eq!(r.connections["n_hi"].len(), 8);
    let w = r.connections["n_lo"]["dst"];
    assert!((w - 0.5).abs() < 1e-12);
}

// ───────────────────────── PERSIST / AUDIT（14-16） ─────────────────────────

fn sample_community() -> Vec<Community> {
    vec![Community {
        id: "c0".to_string(),
        members: vec!["m1".to_string(), "m2".to_string()],
    }]
}

fn sample_prune_ops() -> Vec<AuditOp> {
    vec![AuditOp {
        op_type: OpType::Delete,
        node_id: "n".to_string(),
        old_value: "x".to_string(),
        new_value: String::new(),
        reason: "tau_decay".to_string(),
    }]
}

// 14. persist 写 InMemoryTx：CommunityNode 数、DELETE op（deleted 计数）、HyperedgeNode 边、degraded。
#[test]
fn persist_writes_tx() {
    let sink = Arc::new(Mutex::new(Vec::new()));
    let mut tx = InMemoryTx::new(sink.clone());
    let r = persist(&mut tx, &sample_community(), &sample_prune_ops(), &[]).unwrap();
    assert_eq!(r.created, 1);
    assert_eq!(r.deleted, 1);
    assert!(!r.degraded);
    tx.commit().unwrap();
    let committed = sink.lock().unwrap();
    let community_nodes = committed
        .iter()
        .filter(|q| {
            matches!(
                q,
                Query::UpsertNode {
                    label: NodeLabel::CommunityNode,
                    ..
                }
            )
        })
        .count();
    let hyperedge_nodes = committed
        .iter()
        .filter(|q| {
            matches!(
                q,
                Query::UpsertNode {
                    label: NodeLabel::HyperedgeNode,
                    ..
                }
            )
        })
        .count();
    let member_edges = committed
        .iter()
        .filter(|q| {
            matches!(q, Query::UpsertEdge { from, .. } if from.label == NodeLabel::HyperedgeNode)
        })
        .count();
    assert_eq!(community_nodes, 1);
    assert_eq!(hyperedge_nodes, 1);
    assert_eq!(member_edges, 2);
}

// 15. commit 后可见、rollback 后不可见。
#[test]
fn persist_commit_vs_rollback() {
    let sink1 = Arc::new(Mutex::new(Vec::new()));
    let mut tx1 = InMemoryTx::new(sink1.clone());
    persist(&mut tx1, &sample_community(), &[], &[]).unwrap();
    tx1.commit().unwrap();
    assert_eq!(sink1.lock().unwrap().len(), 4);

    let sink2 = Arc::new(Mutex::new(Vec::new()));
    let mut tx2 = InMemoryTx::new(sink2.clone());
    persist(&mut tx2, &sample_community(), &[], &[]).unwrap();
    tx2.rollback().unwrap();
    assert!(sink2.lock().unwrap().is_empty());
}

// 16. audit 产出 AuditBlock：prev 链式、ops 有序、hash = hasher(prev + ops_hash + stats + ts)。
#[test]
fn audit_chain_hash_formula() {
    let hasher = Fnv1aHasher;
    let ops = vec![
        AuditOp {
            op_type: OpType::Delete,
            node_id: "a".to_string(),
            old_value: "x".to_string(),
            new_value: String::new(),
            reason: "tau_decay".to_string(),
        },
        AuditOp {
            op_type: OpType::Update,
            node_id: "b".to_string(),
            old_value: "y".to_string(),
            new_value: "a".to_string(),
            reason: "community_merge".to_string(),
        },
    ];
    let stats = AuditStats {
        node_count: 1,
        edge_count: 2,
    };
    let block: AuditBlock = append_block(&ops, stats, "abc", 123.0, &hasher);

    // 公式复算。
    let ops_hash = hasher.hash(&serialize_ops(&ops));
    let mut data = String::new();
    data.push_str("abc");
    data.push_str(&ops_hash);
    data.push_str("1-2");
    data.push_str("123");
    let expected = hasher.hash(data.as_bytes());
    assert_eq!(block.hash, expected);
    assert_eq!(block.prev_hash, "abc");
    assert_eq!(block.ops_hash, ops_hash);

    // 链式：第二块 prev = 第一块 hash；ops 顺序敏感（不同序 → 不同 hash）。
    let block2 = append_block(&ops, stats, &block.hash, 124.0, &hasher);
    assert_eq!(block2.prev_hash, block.hash);

    let mut reordered = ops.clone();
    reordered.swap(0, 1);
    let block_r = append_block(&reordered, stats, "abc", 123.0, &hasher);
    assert_ne!(block_r.hash, block.hash);
}

// ───────────────────────── 编排（17-19） ─────────────────────────

// 17. run 按 DREAM_ORDER 执行 8 步，sink 序列 == 常量序；缺步构造 → Err。
#[test]
fn pipeline_order_and_missing_stage() {
    let (pipeline, _sink) = default_pipeline();
    let mut ctx = default_ctx();
    ctx.nodes = vec![node("a", "hello", 900.0, 0.9, false)];
    let mut sink = DreamSink::default();
    let report = pipeline.run(&mut ctx, &mut sink).unwrap();
    assert_eq!(sink.executed, DREAM_ORDER.to_vec());
    assert_eq!(report.executed, DREAM_ORDER.to_vec());

    // 缺步 → Err。
    let mut stages: BTreeMap<DreamStep, Box<dyn DreamStage>> = BTreeMap::new();
    stages.insert(DreamStep::Gather, Box::new(GatherStage));
    let err = DreamPipeline::new(stages).err().unwrap();
    assert_eq!(err, DreamError::MissingStage(DreamStep::Cluster));
}

// 18. 某步 Err → 短路，后续步不执行。
#[test]
fn pipeline_short_circuit() {
    let mut stages: BTreeMap<DreamStep, Box<dyn DreamStage>> = BTreeMap::new();
    stages.insert(DreamStep::Gather, Box::new(GatherStage));
    stages.insert(DreamStep::Cluster, Box::new(FailingStage));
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
        Box::new(PersistStage {
            sink: Arc::new(Mutex::new(Vec::new())),
        }),
    );
    stages.insert(
        DreamStep::Audit,
        Box::new(AuditStage {
            hasher: Box::new(Fnv1aHasher),
            stats: AuditStats::default(),
        }),
    );
    let pipeline = DreamPipeline::new(stages).unwrap();
    let mut ctx = default_ctx();
    ctx.nodes = vec![node("a", "hello", 900.0, 0.9, false)];
    let mut sink = DreamSink::default();
    let err = pipeline.run(&mut ctx, &mut sink).unwrap_err();
    assert_eq!(err, DreamError::StepFailed(DreamStep::Cluster));
    // Gather 已执行，Cluster 失败未记录。
    assert_eq!(sink.executed, vec![DreamStep::Gather]);
}

// 19. 全链确定性：同输入 + 同 now/hasher → 两次 run 报告全等。
#[test]
fn pipeline_deterministic() {
    let (pipeline, _sink) = default_pipeline();
    let mut ctx1 = default_ctx();
    ctx1.nodes = vec![node("a", "hello world", 900.0, 0.9, false)];
    let mut ctx2 = default_ctx();
    ctx2.nodes = vec![node("a", "hello world", 900.0, 0.9, false)];

    let mut sink1 = DreamSink::default();
    let mut sink2 = DreamSink::default();
    let r1 = pipeline.run(&mut ctx1, &mut sink1).unwrap();
    let r2 = pipeline.run(&mut ctx2, &mut sink2).unwrap();
    assert_eq!(r1, r2);
}

/// 合并链按序执行安全：每个 source 至多一次，且任一 op 的目标在此前未被并走。
#[test]
fn resolve_never_targets_an_already_merged_node() {
    let text = "the quick brown fox jumps over the lazy dog";
    // tau 递增 → 首个节点先输给后者，触发「被并走后仍作目标」的旧缺陷。
    let nodes: Vec<MemberNode> = (0..6)
        .map(|i| node(&format!("n{i}"), text, 0.0, 0.1 * f64::from(i), false))
        .collect();
    let (_, ops) = resolve(&nodes, &CharNgramJaccard::default());
    assert_eq!(ops.len(), 5, "6 条相同内容应并成 1 条: {ops:?}");
    let mut gone = std::collections::BTreeSet::new();
    for op in &ops {
        assert!(!gone.contains(&op.new_value), "目标已被并走: {ops:?}");
        assert!(gone.insert(op.node_id.clone()), "source 重复: {ops:?}");
    }
}

// ───────────────────────── 语义聚类 / 包含才合并 ─────────────────────────

fn vnode(id: &str, content: &str, scope: &str, deg: f32) -> MemberNode {
    let r = deg.to_radians();
    MemberNode {
        scope: scope.to_string(),
        embedding: Some(vec![r.cos(), r.sin()]),
        ..node(id, content, 0.0, 0.5, false)
    }
}

/// 相邻各差 30°（cos≈0.87）但两端差 90°（cos=0）：连通分量会串成一组，平均连接不会。
#[test]
fn semantic_cluster_does_not_chain() {
    let mut nodes: Vec<MemberNode> = [("a", 0.0), ("b", 30.0), ("c", 60.0), ("d", 90.0)]
        .iter()
        .map(|(id, deg)| vnode(id, "x", "", *deg))
        .collect();
    let comms = semantic_cluster(&nodes, 0.75);
    assert!(comms.iter().all(|c| c.members.len() == 2), "{comms:?}");
    nodes.reverse();
    assert_eq!(semantic_cluster(&nodes, 0.75), comms, "与输入顺序无关");
}

#[test]
fn semantic_cluster_skips_other_scopes_and_missing_vectors() {
    let mut no_vec = vnode("c", "x", "", 0.0);
    no_vec.embedding = None;
    let nodes = [
        vnode("a", "x", "", 0.0),
        vnode("b", "x", "team", 0.0),
        no_vec,
        vnode("zero", "x", "", 0.0),
    ];
    let comms = semantic_cluster(&nodes, 0.75);
    assert_eq!(comms.len(), 1);
    assert_eq!(comms[0].members, vec!["a", "zero"]);
}

#[test]
fn containment_keeps_facts_that_differ_only_in_numbers() {
    let c = Containment;
    assert_eq!(c.sim("端口 80", "端口 8000"), 0.0);
    assert_eq!(c.sim("版本 v6.22", "版本 v6.22.9 已上线"), 0.0);
    assert_eq!(
        c.sim("会话结束，共 6 条消息", "会话结束，共 22 条消息"),
        0.0
    );
    assert_eq!(c.sim("", "任何内容"), 0.0);
    assert_eq!(c.sim("端口 80", "服务端口 80，已启动"), 1.0);
    assert_eq!(c.sim("same", "same"), 1.0);
}

/// 长者胜（即使 τ 更低）；不同隔离域不合并；社区只留仍存在的成员。
#[test]
fn resolve_stage_merges_within_community_and_drops_merged_members() {
    let mut long = vnode("long", "端口 80，已启动", "", 0.0);
    long.tau_value = 0.1;
    let mut ctx = default_ctx();
    ctx.nodes = vec![
        long,
        vnode("short", "端口 80", "", 0.0),
        vnode("other", "端口 80", "team", 0.0),
        vnode("near", "端口 81", "", 0.0),
    ];
    SemanticClusterStage { threshold: 0.75 }
        .run(&mut ctx)
        .unwrap();
    ResolveStage {
        sim: Box::new(Containment),
    }
    .run(&mut ctx)
    .unwrap();
    assert_eq!(ctx.merge_ops.len(), 1, "{:?}", ctx.merge_ops);
    assert_eq!(ctx.merge_ops[0].node_id, "short");
    assert_eq!(ctx.merge_ops[0].new_value, "long");
    assert_eq!(ctx.communities.len(), 1);
    assert_eq!(ctx.communities[0].members, vec!["long", "near"]);
}
