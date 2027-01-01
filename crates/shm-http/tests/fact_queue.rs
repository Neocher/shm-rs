//! TASK-20261229-20（R9-13）— LLM 事实抽取异步队列 + 事实落库（T1–T17）。
//!
//! hermetic：DB 全落 `temp_dir()`（硬拒绝生产 `data/shm_overgraph_db`）；extractor 全 mock；
//! 不联网、不起 socket、不碰生产 data/。overgraph 全局参与者池 + 异步 drop → DB 打开测试用
//! 全局 Mutex 串行化。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use shm_governance::audit::{AuditOperation, AuditTrace, BlockStats};
use shm_http::{
    AuditBackend, DEFAULT_QUEUE_CAPACITY, FACT_AUDIT_REASON, FactExtractor, FactJob, FactQueue,
    FactQueueConfig, FactRecord, FactSink, MIN_CONTENT_CHARS, OverGraphWriterBackend, SidecarError,
    WriteInput, WriterBackend, WriterOptions, write_atomic_facts,
};
use shm_model::SourceType;
use shm_model::fact::AtomicFact;
use shm_store::{EdgeLabel, NodeLabel, PropValue, Props};
use shm_store_overgraph::OverGraphStore;

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);
static DB_SERIAL: Mutex<()> = Mutex::new(());

fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

/// 唯一 tmp 目录（不预创建）；硬拒绝生产 `data/shm_overgraph_db` 路径。
fn fresh_dir(name: &str) -> PathBuf {
    let n = DIR_SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "shm_r9_13_fq_{}_{}_{}",
        std::process::id(),
        name,
        n
    ));
    let comps: Vec<String> = dir
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => s.to_str().map(str::to_string),
            _ => None,
        })
        .collect();
    assert!(
        !comps
            .windows(2)
            .any(|w| w[0] == "data" && w[1] == "shm_overgraph_db"),
        "fact_queue 测试目录必须落在 tmp，不得指向生产 data/"
    );
    dir
}

fn cleanup(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
}

fn open_store(name: &str) -> (Arc<OverGraphStore>, PathBuf) {
    let dir = fresh_dir(name);
    std::fs::create_dir_all(&dir).expect("create tmp dir");
    let store =
        OverGraphStore::open(dir.join("shm_overgraph_db")).expect("open tmp OverGraphStore");
    (Arc::new(store), dir)
}

fn rec(subject: &str, predicate: &str, object: &str, valid_time: &str) -> FactRecord {
    FactRecord {
        subject: subject.to_string(),
        predicate: predicate.to_string(),
        object: object.to_string(),
        valid_time: valid_time.to_string(),
    }
}

fn fact_id(subject: &str, predicate: &str, object: &str, valid_time: &str) -> String {
    AtomicFact::new(subject, predicate, object, valid_time, "ep", 1.0, 0.0)
        .expect("valid fact")
        .id()
        .0
        .clone()
}

fn wait_until<F: Fn() -> bool>(timeout: Duration, cond: F) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    cond()
}

fn long_content() -> String {
    // ≥ MIN_CONTENT_CHARS 的稳定内容（100 字符）。
    "x".repeat(100)
}

// ── mock extractors ──────────────────────────────────────────────────────────

struct StaticExtractor {
    facts: Vec<FactRecord>,
    calls: Arc<AtomicUsize>,
}

impl FactExtractor for StaticExtractor {
    fn extract(&self, _content: &str) -> Vec<FactRecord> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.facts.clone()
    }
}

/// 每次调用产出一条对象名递增的事实（`o{n}`），用于排空/计数断言。
struct SequenceExtractor {
    calls: Arc<AtomicUsize>,
}

impl FactExtractor for SequenceExtractor {
    fn extract(&self, _content: &str) -> Vec<FactRecord> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        vec![rec("s", "p", &format!("o{n}"), "")]
    }
}

/// 阻塞型：`extract` 递增 calls 并通知 `started`，然后等 `release` 放行（T5/T13）。
struct BlockingExtractor {
    calls: Arc<AtomicUsize>,
    started: (Mutex<usize>, Condvar),
    release: (Mutex<bool>, Condvar),
}

impl BlockingExtractor {
    fn new() -> Self {
        Self {
            calls: Arc::new(AtomicUsize::new(0)),
            started: (Mutex::new(0), Condvar::new()),
            release: (Mutex::new(false), Condvar::new()),
        }
    }

    fn release(&self) {
        let mut released = self.release.0.lock().unwrap();
        *released = true;
        self.release.1.notify_all();
    }
}

impl FactExtractor for BlockingExtractor {
    fn extract(&self, _content: &str) -> Vec<FactRecord> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        {
            let mut started = self.started.0.lock().unwrap();
            *started += 1;
            self.started.1.notify_all();
        }
        let mut released = self.release.0.lock().unwrap();
        while !*released {
            released = self.release.1.wait(released).unwrap();
        }
        Vec::new()
    }
}

/// 慢抽取器：每次 `sleep(delay)` 后返回一条事实（T14）。
struct SlowExtractor {
    delay: Duration,
    calls: Arc<AtomicUsize>,
}

impl FactExtractor for SlowExtractor {
    fn extract(&self, _content: &str) -> Vec<FactRecord> {
        std::thread::sleep(self.delay);
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        vec![rec("s", "p", &format!("slow{n}"), "")]
    }
}

/// 首次调用 panic，之后正常返回一条事实（T16 worker 健壮）。
struct PanicOnceExtractor {
    calls: Arc<AtomicUsize>,
}

impl FactExtractor for PanicOnceExtractor {
    fn extract(&self, _content: &str) -> Vec<FactRecord> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            panic!("mock extractor boom");
        }
        vec![rec("s", "p", "after-panic", "")]
    }
}

// ── mock audit ───────────────────────────────────────────────────────────────

struct SpyAudit {
    calls: AtomicUsize,
    fail: AtomicBool,
    last_ops: Mutex<Vec<AuditOperation>>,
    last_stats: Mutex<Option<BlockStats>>,
}

impl SpyAudit {
    fn new(fail: bool) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            fail: AtomicBool::new(fail),
            last_ops: Mutex::new(Vec::new()),
            last_stats: Mutex::new(None),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl AuditBackend for SpyAudit {
    fn trace(&self, _node_id: &str) -> Option<AuditTrace> {
        None
    }

    fn append(&self, ops: &[AuditOperation], stats: &BlockStats) -> Result<String, SidecarError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.last_ops.lock().unwrap_or_else(|p| p.into_inner()) = ops.to_vec();
        *self.last_stats.lock().unwrap_or_else(|p| p.into_inner()) = Some(*stats);
        if self.fail.load(Ordering::SeqCst) {
            return Err(SidecarError::Io("mock audit failure".to_string()));
        }
        Ok("spy-hash".to_string())
    }
}

// ── store 读回 helpers ───────────────────────────────────────────────────────

fn fact_node_count(store: &Arc<OverGraphStore>) -> usize {
    store
        .get_nodes_by_label_paged(NodeLabel::AtomicFactNode, 1000)
        .expect("list AtomicFactNode")
        .len()
}

fn props_str<'a>(props: &'a Props, key: &str) -> Option<&'a str> {
    match props.get(key) {
        Some(PropValue::Str(s)) => Some(s.as_str()),
        _ => None,
    }
}

fn props_f64(props: &Props, key: &str) -> Option<f64> {
    match props.get(key) {
        Some(PropValue::Float(f)) => Some(*f),
        _ => None,
    }
}

fn props_bool(props: &Props, key: &str) -> Option<bool> {
    match props.get(key) {
        Some(PropValue::Bool(b)) => Some(*b),
        _ => None,
    }
}

fn enqueue_job(handle: &shm_http::FactQueueHandle, ep: &str, content: &str, ts: f64) -> bool {
    handle.enqueue(FactJob {
        episode_id: ep.to_string(),
        content: content.to_string(),
        created_at: ts,
    })
}

fn write_input(content: &str, ts: f64) -> WriteInput {
    WriteInput {
        content: content.to_string(),
        source: "test".to_string(),
        force_promote: false,
        source_type: SourceType::Direct,
        namespace: None,
        visibility: "private".to_string(),
        metadata: None,
        created_at: ts,
        supersedes: Vec::new(),
        amends: Vec::new(),
    }
}

// ── T1：抽取出事实 → 落库（props 逐字段） ────────────────────────────────────

#[test]
fn t1_facts_persisted_and_read_back() {
    let _g = db_guard();
    let (store, dir) = open_store("t1");
    // episode 先存在（FACT_MENTIONS 边需要 to 节点存在）。
    store
        .upsert_node(NodeLabel::EpisodeNode, "ep1", &Props::new(), None)
        .expect("episode node");
    let calls = Arc::new(AtomicUsize::new(0));
    let extractor = Arc::new(StaticExtractor {
        facts: vec![
            rec("Alice", "works_at", "Acme", "2024"),
            rec("Bob", "lives_in", "Paris", ""),
        ],
        calls: Arc::clone(&calls),
    });
    let handle = FactQueue::start(
        FactQueueConfig::default(),
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: None,
        },
        extractor,
    );
    assert!(enqueue_job(&handle, "ep1", &long_content(), 123.5));
    assert!(wait_until(Duration::from_secs(5), || {
        handle.counters().processed() == 1
    }));
    assert_eq!(handle.counters().facts_written(), 2);
    assert_eq!(fact_node_count(&store), 2);

    let id1 = fact_id("Alice", "works_at", "Acme", "2024");
    let (_, props) = store
        .get_node(NodeLabel::AtomicFactNode, &id1)
        .expect("get fact node")
        .expect("fact node exists");
    assert_eq!(props_str(&props, "id"), Some(id1.as_str()));
    assert_eq!(props_str(&props, "subject"), Some("Alice"));
    assert_eq!(props_str(&props, "predicate"), Some("works_at"));
    assert_eq!(props_str(&props, "object"), Some("Acme"));
    assert_eq!(props_str(&props, "valid_time"), Some("2024"));
    assert_eq!(props_str(&props, "source_episode"), Some("ep1"));
    assert_eq!(props_f64(&props, "confidence"), Some(1.0));
    assert_eq!(props_bool(&props, "archived"), Some(false));
    assert_eq!(props_f64(&props, "created_at"), Some(123.5));
    // 修正 2：不写 supersede 三键。
    assert!(!props.contains_key("supersedes"));
    assert!(!props.contains_key("superseded_at"));
    assert!(!props.contains_key("superseded_by"));

    handle.shutdown();
    cleanup(&dir);
}

// ── T2：单次抽取内去重 ───────────────────────────────────────────────────────

#[test]
fn t2_duplicate_facts_deduped() {
    let _g = db_guard();
    let (store, dir) = open_store("t2");
    store
        .upsert_node(NodeLabel::EpisodeNode, "ep1", &Props::new(), None)
        .expect("episode node");
    let extractor = Arc::new(StaticExtractor {
        facts: vec![
            rec("Alice", "works_at", "Acme", "2024"),
            rec("Alice", "works_at", "Acme", "2024"),
            rec("Bob", "lives_in", "Paris", ""),
        ],
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let handle = FactQueue::start(
        FactQueueConfig::default(),
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: None,
        },
        extractor,
    );
    assert!(enqueue_job(&handle, "ep1", &long_content(), 1.0));
    assert!(wait_until(Duration::from_secs(5), || {
        handle.counters().processed() == 1
    }));
    assert_eq!(handle.counters().facts_written(), 2);
    assert_eq!(fact_node_count(&store), 2);
    handle.shutdown();
    cleanup(&dir);
}

// ── T3：非法事实（空 subject）跳过 ───────────────────────────────────────────

#[test]
fn t3_invalid_fact_skipped_no_dirty_write() {
    let _g = db_guard();
    let (store, dir) = open_store("t3");
    store
        .upsert_node(NodeLabel::EpisodeNode, "ep1", &Props::new(), None)
        .expect("episode node");
    let extractor = Arc::new(StaticExtractor {
        facts: vec![
            rec("", "works_at", "Acme", ""),
            rec("Alice", "works_at", "Acme", ""),
        ],
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let handle = FactQueue::start(
        FactQueueConfig::default(),
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: None,
        },
        extractor,
    );
    assert!(enqueue_job(&handle, "ep1", &long_content(), 1.0));
    assert!(wait_until(Duration::from_secs(5), || {
        handle.counters().processed() == 1
    }));
    assert_eq!(handle.counters().facts_written(), 1);
    assert_eq!(fact_node_count(&store), 1);
    handle.shutdown();
    cleanup(&dir);
}

// ── T4：超时降级（extract 返 []）→ worker 存活可继续 ─────────────────────────

#[test]
fn t4_empty_extraction_does_not_kill_worker() {
    let _g = db_guard();
    let (store, dir) = open_store("t4");
    let calls = Arc::new(AtomicUsize::new(0));
    let extractor = Arc::new(StaticExtractor {
        facts: Vec::new(),
        calls: Arc::clone(&calls),
    });
    let audit = SpyAudit::new(false);
    let handle = FactQueue::start(
        FactQueueConfig::default(),
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: Some(Arc::clone(&audit) as Arc<dyn AuditBackend>),
        },
        extractor,
    );
    assert!(enqueue_job(&handle, "ep1", &long_content(), 1.0));
    assert!(enqueue_job(&handle, "ep2", &long_content(), 2.0));
    assert!(wait_until(Duration::from_secs(5), || {
        handle.counters().processed() == 2
    }));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(fact_node_count(&store), 0);
    assert_eq!(audit.calls(), 0);
    assert!(!handle.is_worker_exited());
    handle.shutdown();
    cleanup(&dir);
}

// ── T5：写路径零阻塞（满队列 + 阻塞型 mock extractor） ───────────────────────

#[test]
fn t5_write_path_never_blocks_on_extractor() {
    let _g = db_guard();
    let (store, dir) = open_store("t5");
    let extractor = Arc::new(BlockingExtractor::new());
    let extractor_dyn: Arc<dyn FactExtractor> = extractor.clone();
    let handle = FactQueue::start(
        FactQueueConfig { capacity: 1 },
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: None,
        },
        extractor_dyn,
    );
    // 预填：job1 被 worker 取走并阻塞在 extract 中；job2 占满容量为 1 的通道。
    assert!(enqueue_job(&handle, "ep-pre-1", &long_content(), 1.0));
    assert!(wait_until(Duration::from_secs(5), || {
        extractor.calls.load(Ordering::SeqCst) >= 1
    }));
    assert!(enqueue_job(&handle, "ep-pre-2", &long_content(), 2.0));

    // 写路径：run_pipeline 必须立即返回，且不增加同步 extract 调用数。
    let writer = OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            fact_queue: Some(handle.clone()),
            ..WriterOptions::default()
        },
    );
    let calls_before = extractor.calls.load(Ordering::SeqCst);
    let start = Instant::now();
    let res = writer.run_pipeline(&write_input(&long_content(), 3.0));
    let elapsed = start.elapsed();
    assert_eq!(res.outcome, shm_engine::PipelineOutcome::Created);
    assert!(
        elapsed < Duration::from_millis(300),
        "write path must not block (elapsed={elapsed:?})"
    );
    assert_eq!(
        extractor.calls.load(Ordering::SeqCst),
        calls_before,
        "write path must not call extractor synchronously"
    );
    assert_eq!(
        handle.counters().dropped_full(),
        1,
        "full queue drops newest"
    );

    extractor.release();
    handle.shutdown();
    cleanup(&dir);
}

// ── T6：FACT_MENTIONS 边（AtomicFactNode → EpisodeNode） ─────────────────────

#[test]
fn t6_fact_mentions_edge_created() {
    let _g = db_guard();
    let (store, dir) = open_store("t6");
    store
        .upsert_node(NodeLabel::EpisodeNode, "ep1", &Props::new(), None)
        .expect("episode node");
    let extractor = Arc::new(StaticExtractor {
        facts: vec![rec("Alice", "works_at", "Acme", "")],
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let handle = FactQueue::start(
        FactQueueConfig::default(),
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: None,
        },
        extractor,
    );
    assert!(enqueue_job(&handle, "ep1", &long_content(), 1.0));
    assert!(wait_until(Duration::from_secs(5), || {
        handle.counters().processed() == 1
    }));
    let id = fact_id("Alice", "works_at", "Acme", "");
    let edges = store
        .edges(
            &shm_store::NodeRef {
                label: NodeLabel::AtomicFactNode,
                key: id.clone(),
            },
            Some(EdgeLabel::FactMentions),
        )
        .expect("edges from fact node");
    assert_eq!(edges.len(), 1, "one FACT_MENTIONS edge");
    assert_eq!(edges[0].to.label, NodeLabel::EpisodeNode);
    assert_eq!(edges[0].to.key, "ep1");
    assert_eq!(edges[0].label, EdgeLabel::FactMentions);
    handle.shutdown();
    cleanup(&dir);
}

// ── T7：跨 job 幂等（同 spov → 同节点，props 覆盖） ──────────────────────────

#[test]
fn t7_same_spov_second_write_is_idempotent() {
    let _g = db_guard();
    let (store, dir) = open_store("t7");
    store
        .upsert_node(NodeLabel::EpisodeNode, "ep1", &Props::new(), None)
        .expect("episode node");
    store
        .upsert_node(NodeLabel::EpisodeNode, "ep2", &Props::new(), None)
        .expect("episode node");
    let extractor = Arc::new(StaticExtractor {
        facts: vec![rec("Alice", "works_at", "Acme", "")],
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let handle = FactQueue::start(
        FactQueueConfig::default(),
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: None,
        },
        extractor,
    );
    assert!(enqueue_job(&handle, "ep1", &long_content(), 10.0));
    assert!(wait_until(Duration::from_secs(5), || {
        handle.counters().processed() == 1
    }));
    let id = fact_id("Alice", "works_at", "Acme", "");
    let (_, first) = store
        .get_node(NodeLabel::AtomicFactNode, &id)
        .expect("get")
        .expect("exists");
    assert_eq!(props_f64(&first, "created_at"), Some(10.0));
    assert_eq!(props_str(&first, "source_episode"), Some("ep1"));

    // 第二个 episode 产生同一 spov → 节点数不增，props 覆盖为最新值。
    assert!(enqueue_job(&handle, "ep2", &long_content(), 20.0));
    assert!(wait_until(Duration::from_secs(5), || {
        handle.counters().processed() == 2
    }));
    assert_eq!(
        fact_node_count(&store),
        1,
        "same spov must not create duplicate node"
    );
    let (_, second) = store
        .get_node(NodeLabel::AtomicFactNode, &id)
        .expect("get")
        .expect("exists");
    assert_eq!(props_f64(&second, "created_at"), Some(20.0));
    assert_eq!(props_str(&second, "source_episode"), Some("ep2"));
    handle.shutdown();
    cleanup(&dir);
}

// ── T8：审计（每 job 一次 append，op 含 fact id） ────────────────────────────

#[test]
fn t8_audit_appended_once_per_job() {
    let _g = db_guard();
    let (store, dir) = open_store("t8");
    store
        .upsert_node(NodeLabel::EpisodeNode, "ep1", &Props::new(), None)
        .expect("episode node");
    let audit = SpyAudit::new(false);
    let extractor = Arc::new(StaticExtractor {
        facts: vec![
            rec("Alice", "works_at", "Acme", ""),
            rec("Bob", "lives_in", "Paris", ""),
        ],
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let handle = FactQueue::start(
        FactQueueConfig::default(),
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: Some(Arc::clone(&audit) as Arc<dyn AuditBackend>),
        },
        extractor,
    );
    assert!(enqueue_job(&handle, "ep1", &long_content(), 1.0));
    assert!(wait_until(Duration::from_secs(5), || {
        handle.counters().processed() == 1
    }));
    assert_eq!(audit.calls(), 1, "audit append must be called once per job");
    let ops = audit.last_ops.lock().unwrap().clone();
    assert_eq!(ops.len(), 2);
    for op in &ops {
        assert_eq!(op.op_type, shm_governance::audit::OpType::Create);
        assert_eq!(op.reason, FACT_AUDIT_REASON);
        assert_eq!(op.old_value, None);
        assert_eq!(op.new_value, None);
    }
    let ids: Vec<String> = ops.iter().map(|o| o.node_id.clone()).collect();
    assert!(ids.contains(&fact_id("Alice", "works_at", "Acme", "")));
    assert!(ids.contains(&fact_id("Bob", "lives_in", "Paris", "")));
    let stats = audit.last_stats.lock().unwrap().expect("stats recorded");
    assert_eq!(stats.created, 2);
    assert_eq!(stats.updated, 0);
    assert_eq!(stats.deleted, 0);
    assert_eq!(stats.before_size, 0);
    assert_eq!(stats.after_size, 0);
    handle.shutdown();
    cleanup(&dir);
}

// ── T9：审计 fail-open（append Err → 事实仍落库、不 panic） ───────────────────

#[test]
fn t9_audit_failure_is_fail_open() {
    let _g = db_guard();
    let (store, dir) = open_store("t9");
    store
        .upsert_node(NodeLabel::EpisodeNode, "ep1", &Props::new(), None)
        .expect("episode node");
    let audit = SpyAudit::new(true);
    let extractor = Arc::new(StaticExtractor {
        facts: vec![rec("Alice", "works_at", "Acme", "")],
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let handle = FactQueue::start(
        FactQueueConfig::default(),
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: Some(Arc::clone(&audit) as Arc<dyn AuditBackend>),
        },
        extractor,
    );
    assert!(enqueue_job(&handle, "ep1", &long_content(), 1.0));
    assert!(wait_until(Duration::from_secs(5), || {
        handle.counters().processed() == 1
    }));
    assert_eq!(audit.calls(), 1);
    assert_eq!(handle.counters().facts_written(), 1);
    assert_eq!(fact_node_count(&store), 1);
    handle.shutdown();
    cleanup(&dir);
}

// ── T10：shutdown 排空（N 条全部落库后 join 返回） ───────────────────────────

#[test]
fn t10_shutdown_drains_all_pending_jobs() {
    let _g = db_guard();
    let (store, dir) = open_store("t10");
    for i in 0..5 {
        store
            .upsert_node(
                NodeLabel::EpisodeNode,
                &format!("ep{i}"),
                &Props::new(),
                None,
            )
            .expect("episode node");
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let extractor = Arc::new(SequenceExtractor {
        calls: Arc::clone(&calls),
    });
    let handle = FactQueue::start(
        FactQueueConfig { capacity: 16 },
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: None,
        },
        extractor,
    );
    for i in 0..5 {
        assert!(enqueue_job(
            &handle,
            &format!("ep{i}"),
            &long_content(),
            i as f64
        ));
    }
    handle.shutdown_with_timeout(Duration::from_secs(5));
    assert!(handle.is_worker_exited());
    assert_eq!(
        handle.counters().processed(),
        5,
        "all jobs drained before shutdown returned"
    );
    assert_eq!(handle.counters().facts_written(), 5);
    assert_eq!(handle.counters().dropped_shutdown(), 0);
    assert_eq!(fact_node_count(&store), 5);
    cleanup(&dir);
}

// ── T11：默认关闭零回归（WriterOptions::default() → fact_queue None） ────────

#[test]
fn t11_default_disabled_writer_has_no_queue() {
    let _g = db_guard();
    assert!(WriterOptions::default().fact_queue.is_none());
    assert_eq!(DEFAULT_QUEUE_CAPACITY, 1024);
    let (store, dir) = open_store("t11");
    let writer = OverGraphWriterBackend::new(store.as_ref().clone());
    let res = writer.run_pipeline(&write_input(&long_content(), 1.0));
    assert_eq!(res.outcome, shm_engine::PipelineOutcome::Created);
    std::thread::sleep(Duration::from_millis(30));
    assert_eq!(fact_node_count(&store), 0);
    cleanup(&dir);
}

// ── T12：短文本跳过（< 80 字符不入队；80 字符入队） ─────────────────────────

#[test]
fn t12_short_content_skipped_and_threshold_enqueued() {
    let _g = db_guard();
    let calls = Arc::new(AtomicUsize::new(0));
    let extractor = Arc::new(StaticExtractor {
        facts: Vec::new(),
        calls: Arc::clone(&calls),
    });
    let (store, dir) = open_store("t12");
    let handle = FactQueue::start(
        FactQueueConfig::default(),
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: None,
        },
        extractor,
    );
    let writer = OverGraphWriterBackend::with_options(
        store.as_ref().clone(),
        WriterOptions {
            fact_queue: Some(handle.clone()),
            ..WriterOptions::default()
        },
    );
    // 79 字符 → 不入队。
    let short = "y".repeat(MIN_CONTENT_CHARS - 1);
    let res = writer.run_pipeline(&write_input(&short, 1.0));
    assert_eq!(res.outcome, shm_engine::PipelineOutcome::Created);
    std::thread::sleep(Duration::from_millis(120));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "short content must not be enqueued"
    );

    // 恰好 80 字符 → 入队并被处理。
    let exact = "z".repeat(MIN_CONTENT_CHARS);
    let res = writer.run_pipeline(&write_input(&exact, 2.0));
    assert_eq!(res.outcome, shm_engine::PipelineOutcome::Created);
    assert!(wait_until(Duration::from_secs(5), || {
        calls.load(Ordering::SeqCst) == 1
    }));
    handle.shutdown();
    cleanup(&dir);
}

// ── T13：队列满丢弃（capacity=1 已满 → false、不 panic、已入队仍被处理） ─────

#[test]
fn t13_full_queue_drops_newest_and_keeps_enqueued() {
    let _g = db_guard();
    let (store, dir) = open_store("t13");
    let extractor = Arc::new(BlockingExtractor::new());
    let extractor_dyn: Arc<dyn FactExtractor> = extractor.clone();
    let handle = FactQueue::start(
        FactQueueConfig { capacity: 1 },
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: None,
        },
        extractor_dyn,
    );
    // job1 被 worker 取走（阻塞中）；job2 占满通道。
    assert!(enqueue_job(&handle, "ep-a", &long_content(), 1.0));
    assert!(wait_until(Duration::from_secs(5), || {
        extractor.calls.load(Ordering::SeqCst) >= 1
    }));
    assert!(enqueue_job(&handle, "ep-b", &long_content(), 2.0));
    // job3 队列满 → false + 丢弃计数 +1，不 panic。
    assert!(!enqueue_job(&handle, "ep-c", &long_content(), 3.0));
    assert_eq!(handle.counters().dropped_full(), 1);

    extractor.release();
    assert!(wait_until(Duration::from_secs(5), || {
        handle.counters().processed() == 2
    }));
    assert_eq!(
        handle.counters().processed(),
        2,
        "enqueued jobs must still be processed"
    );
    handle.shutdown();
    cleanup(&dir);
}

// ── T14：shutdown 超时（慢 extractor + 满队列 → 预算内返回 + 丢弃计数） ───────

#[test]
fn t14_shutdown_timeout_bounded_and_counts_dropped() {
    let _g = db_guard();
    let (store, dir) = open_store("t14");
    let calls = Arc::new(AtomicUsize::new(0));
    let extractor = Arc::new(SlowExtractor {
        delay: Duration::from_millis(10),
        calls: Arc::clone(&calls),
    });
    let n = 50usize;
    let handle = FactQueue::start(
        FactQueueConfig { capacity: n },
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: None,
        },
        extractor,
    );
    for i in 0..n {
        assert!(enqueue_job(
            &handle,
            &format!("ep{i}"),
            &long_content(),
            i as f64
        ));
    }
    let start = Instant::now();
    handle.shutdown_with_timeout(Duration::from_millis(200));
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_millis(1500),
        "shutdown must be bounded (elapsed={elapsed:?})"
    );
    assert!(handle.is_worker_exited(), "worker must have exited");
    let processed = handle.counters().processed();
    let dropped = handle.counters().dropped_shutdown();
    assert!(
        dropped > 0,
        "deadline must drop remaining jobs (processed={processed}, dropped={dropped})"
    );
    assert_eq!(
        processed + dropped,
        n,
        "jobs are either processed or dropped"
    );
    cleanup(&dir);
}

// ── T15：handle 克隆存活时 shutdown 仍能退出 worker（不依赖 drop sender） ────

#[test]
fn t15_shutdown_works_while_handle_clones_alive() {
    let _g = db_guard();
    let (store, dir) = open_store("t15");
    let extractor = Arc::new(StaticExtractor {
        facts: Vec::new(),
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let handle = FactQueue::start(
        FactQueueConfig::default(),
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: None,
        },
        extractor,
    );
    // 克隆仍存活（不 drop）；shutdown 依赖显式 stop 信号而非 sender 全 drop。
    let clones: Vec<_> = (0..3).map(|_| handle.clone()).collect();
    assert!(enqueue_job(&handle, "ep1", &long_content(), 1.0));
    let start = Instant::now();
    handle.shutdown_with_timeout(Duration::from_secs(2));
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "shutdown must not hang while clones are alive"
    );
    assert!(handle.is_worker_exited());
    // shutdown 幂等：再次调用立即返回。
    let start2 = Instant::now();
    handle.shutdown_with_timeout(Duration::from_secs(2));
    assert!(start2.elapsed() < Duration::from_millis(100));
    assert_eq!(clones.len(), 3);
    drop(clones);
    cleanup(&dir);
}

// ── T16：worker 健壮（单 job panic 不杀 worker） ─────────────────────────────

#[test]
fn t16_extractor_panic_does_not_kill_worker() {
    let _g = db_guard();
    let (store, dir) = open_store("t16");
    store
        .upsert_node(NodeLabel::EpisodeNode, "ep1", &Props::new(), None)
        .expect("episode node");
    let calls = Arc::new(AtomicUsize::new(0));
    let extractor = Arc::new(PanicOnceExtractor {
        calls: Arc::clone(&calls),
    });
    let handle = FactQueue::start(
        FactQueueConfig::default(),
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: None,
        },
        extractor,
    );
    assert!(enqueue_job(&handle, "ep1", &long_content(), 1.0));
    assert!(enqueue_job(&handle, "ep1", &long_content(), 2.0));
    assert!(wait_until(Duration::from_secs(5), || {
        handle.counters().processed() == 2
    }));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "worker survived first job panic"
    );
    assert_eq!(handle.counters().facts_written(), 1);
    assert_eq!(fact_node_count(&store), 1);
    handle.shutdown();
    cleanup(&dir);
}

// ── T17：空抽取 → 零节点零审计 + MIN_CONTENT_CHARS 常量 ─────────────────────

#[test]
fn t17_empty_facts_no_writes_and_min_content_chars_const() {
    assert_eq!(MIN_CONTENT_CHARS, 80);
    let _g = db_guard();
    let (store, dir) = open_store("t17");
    let audit = SpyAudit::new(false);
    let extractor = Arc::new(StaticExtractor {
        facts: Vec::new(),
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let handle = FactQueue::start(
        FactQueueConfig::default(),
        FactSink {
            store: Arc::clone(&store),
            write_gate: None,
            audit: Some(Arc::clone(&audit) as Arc<dyn AuditBackend>),
        },
        extractor,
    );
    assert!(enqueue_job(&handle, "ep1", &long_content(), 1.0));
    assert!(wait_until(Duration::from_secs(5), || {
        handle.counters().processed() == 1
    }));
    assert_eq!(fact_node_count(&store), 0);
    assert_eq!(handle.counters().facts_written(), 0);
    assert_eq!(audit.calls(), 0, "no audit block when no facts written");
    handle.shutdown();
    cleanup(&dir);
}

// ── 直接调用 write_atomic_facts（seam 签名 + 写门） ──────────────────────────

#[test]
fn write_atomic_facts_direct_seam_and_shared_gate() {
    let _g = db_guard();
    let (store, dir) = open_store("seam");
    store
        .upsert_node(NodeLabel::EpisodeNode, "ep1", &Props::new(), None)
        .expect("episode node");
    let gate = Mutex::new(());
    let audit = SpyAudit::new(false);
    let written = write_atomic_facts(
        &store,
        Some(&gate),
        Some(audit.as_ref()),
        "ep1",
        42.0,
        &[rec("Alice", "works_at", "Acme", "")],
    );
    assert_eq!(written, 1);
    assert_eq!(fact_node_count(&store), 1);
    assert_eq!(audit.calls(), 1);
    // 写门已释放（审计在写门外）。
    assert!(gate.try_lock().is_ok());
    cleanup(&dir);
}
