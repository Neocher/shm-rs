//! R9-13：LLM 事实抽取异步队列（写路径零阻塞）+ 事实落库。
//!
//! 架构（design §1）：
//! - 队列 + worker + 落库都在本模块（**不**依赖 `shm-llm`：trait 注入解耦，无循环依赖）。
//! - 写路径（[`crate::writer`]）：episode 落库成功后仅 `try_send`（**非阻塞**；满则丢弃 +
//!   `eprintln!`），**绝不**同步调用 LLM。
//! - worker 单线程循环：`recv_timeout(50ms)`（检查显式停机信号 `stop`）→ 抽取（单 job
//!   `catch_unwind`，panic 不杀 worker）→ 校验（`AtomicFact::new` Err 跳过）→ 落库
//!   （写门内 `upsert_node` + `FACT_MENTIONS` 边）→ 审计（**每 job 一次** `append`，fail-open）。
//! - 停机（修正 1）：`FactQueueHandle` 持 `stop: Arc<AtomicBool>`；`shutdown` 置 stop →
//!   worker 在 `timeout` 预算内 drain 剩余 job → 到期丢弃剩余 + `eprintln!` 报丢弃数 → join；
//!   `shutdown` 幂等（重复调用直接返回）。
//!
//! 漂移（design §8）：
//! - D1：不实现双时态取代（P3 defer）——事实 props **不含** `supersedes`/`superseded_at`/
//!   `superseded_by` 三键（修正 2 口径）。
//! - 审计每 job 一次（修正 3）：`ops` = 本 job 实际落库 facts 的 Create op（`node_id = fact.id`，
//!   `reason = "llm_fact_extract"`）；`stats = { created: N, updated: 0, deleted: 0,
//!   before_size: 0, after_size: 0 }`。
//! - 短文本门槛 [`MIN_CONTENT_CHARS`] = 80 与 `shm-llm::fact_extract::MIN_CONTENT_CHARS`
//!   同源（Python `len(content) < 80`）；`shm-http` 不依赖 `shm-llm`，由 `shm-server` 侧断言相等。

use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{
    Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError, sync_channel,
};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use shm_governance::audit::{AuditOperation, BlockStats, OpType};
use shm_model::fact::AtomicFact;
use shm_store::{EdgeLabel, NodeLabel, NodeRef, PropValue, Props};
use shm_store_overgraph::OverGraphStore;

use crate::sidecar::audit::AuditBackend;

/// 短文本门槛（与 `shm-llm::fact_extract::MIN_CONTENT_CHARS` 同源，Python `len(content) < 80`
/// → 不发起抽取；`shm-http` 不依赖 `shm-llm`，由 `shm-server` 测试断言两边相等）。
pub const MIN_CONTENT_CHARS: usize = 80;

/// 有界队列默认容量（`llm.queue_capacity` 缺省 1024，P6）。
pub const DEFAULT_QUEUE_CAPACITY: usize = 1024;

/// `shutdown()` 默认排空预算（修正 1：有界，默认 5s）。
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// worker 等待循环 tick（修正 1：`recv_timeout(50ms)` 检查 `stop`）。
pub const WORKER_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// `shutdown` 等待 worker 退出的宽限（在 `timeout` 之外，避免在途单 job 卡住）。
pub const SHUTDOWN_GRACE: Duration = Duration::from_millis(250);

/// 事实审计 `reason`（修正 3）。
pub const FACT_AUDIT_REASON: &str = "llm_fact_extract";

/// 一条抽取出的事实三元组（载荷，`shm-llm` 适配器映射到本类型）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FactRecord {
    pub subject: String,
    pub predicate: String,
    pub object: String,
    pub valid_time: String,
}

/// 队列载荷：一次 episode 写入 = 一个 job。
#[derive(Debug, Clone, PartialEq)]
pub struct FactJob {
    pub episode_id: String,
    pub content: String,
    pub created_at: f64,
}

/// 事实抽取器（trait 注入；真实实现 = `shm-server` 的 `LlmFactExtractor`，测试用 mock）。
pub trait FactExtractor: Send + Sync {
    /// 从 `content` 抽取事实；永不 panic 是调用方约定（worker 仍 `catch_unwind` 兜底）。
    fn extract(&self, content: &str) -> Vec<FactRecord>;
}

/// 队列配置（有界容量）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FactQueueConfig {
    pub capacity: usize,
}

impl Default for FactQueueConfig {
    fn default() -> Self {
        Self {
            capacity: DEFAULT_QUEUE_CAPACITY,
        }
    }
}

/// 事实落库所需句柄（store + 共享写门 + 审计后端）。
pub struct FactSink {
    pub store: Arc<OverGraphStore>,
    pub write_gate: Option<Arc<Mutex<()>>>,
    pub audit: Option<Arc<dyn AuditBackend>>,
}

/// 队列运行计数（观测；`/health` 不加键，P5）。
#[derive(Debug, Default)]
pub struct FactQueueCounters {
    /// worker 已处理的 job 数。
    pub processed: AtomicUsize,
    /// worker 实际落库的事实节点数。
    pub facts_written: AtomicUsize,
    /// 队列满被丢弃的 job 数（`enqueue` → `false`）。
    pub dropped_full: AtomicUsize,
    /// shutdown 超时被丢弃的剩余 job 数。
    pub dropped_shutdown: AtomicUsize,
}

impl FactQueueCounters {
    pub fn processed(&self) -> usize {
        self.processed.load(Ordering::SeqCst)
    }
    pub fn facts_written(&self) -> usize {
        self.facts_written.load(Ordering::SeqCst)
    }
    pub fn dropped_full(&self) -> usize {
        self.dropped_full.load(Ordering::SeqCst)
    }
    pub fn dropped_shutdown(&self) -> usize {
        self.dropped_shutdown.load(Ordering::SeqCst)
    }
}

/// 队列启动器（`start()` 派生 worker 线程并保留 `JoinHandle` 供停机 join）。
pub struct FactQueue;

impl FactQueue {
    /// 启动队列（有界容量 `config.capacity`；`capacity == 0` → 1，避免零容量死锁）并派生 worker。
    pub fn start(
        config: FactQueueConfig,
        sink: FactSink,
        extractor: Arc<dyn FactExtractor>,
    ) -> FactQueueHandle {
        let capacity = config.capacity.max(1);
        let (tx, rx) = sync_channel::<FactJob>(capacity);
        let stop = Arc::new(AtomicBool::new(false));
        let exited = Arc::new(AtomicBool::new(false));
        let deadline: Arc<Mutex<Option<Instant>>> = Arc::new(Mutex::new(None));
        let counters = Arc::new(FactQueueCounters::default());

        let worker_stop = Arc::clone(&stop);
        let worker_exited = Arc::clone(&exited);
        let worker_deadline = Arc::clone(&deadline);
        let worker_counters = Arc::clone(&counters);
        let handle = std::thread::Builder::new()
            .name("shm-fact-queue".to_string())
            .spawn(move || {
                worker_loop(
                    rx,
                    sink,
                    extractor,
                    worker_counters,
                    worker_stop,
                    worker_deadline,
                    worker_exited,
                );
            })
            .expect("spawn fact queue worker");

        FactQueueHandle {
            tx: Arc::new(Mutex::new(tx)),
            stop,
            exited,
            deadline,
            counters,
            worker: Arc::new(Mutex::new(Some(handle))),
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            shutdown_done: Arc::new(AtomicBool::new(false)),
        }
    }
}

/// 队列句柄（`Clone`；writer / main / 测试共享同一队列与 worker）。
#[derive(Clone)]
pub struct FactQueueHandle {
    tx: Arc<Mutex<SyncSender<FactJob>>>,
    stop: Arc<AtomicBool>,
    exited: Arc<AtomicBool>,
    deadline: Arc<Mutex<Option<Instant>>>,
    counters: Arc<FactQueueCounters>,
    worker: Arc<Mutex<Option<JoinHandle<()>>>>,
    shutdown_timeout: Duration,
    shutdown_done: Arc<AtomicBool>,
}

impl FactQueueHandle {
    /// 非阻塞入队（`try_send`）；满 → 丢弃新任务 + `eprintln!`，返回 `false`。
    ///
    /// 写路径调用本方法后立即返回——**绝不**在此同步调用 LLM。
    pub fn enqueue(&self, job: FactJob) -> bool {
        let result = {
            let tx = self
                .tx
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            tx.try_send(job)
        };
        match result {
            Ok(()) => true,
            Err(TrySendError::Full(_)) => {
                self.counters.dropped_full.fetch_add(1, Ordering::SeqCst);
                eprintln!(
                    "fact_queue: queue full, dropping job (drop-newest; write path not blocked)"
                );
                false
            }
            Err(TrySendError::Disconnected(_)) => {
                eprintln!("fact_queue: worker unavailable, dropping job");
                false
            }
        }
    }

    /// 运行计数（观测 / 测试）。
    pub fn counters(&self) -> Arc<FactQueueCounters> {
        Arc::clone(&self.counters)
    }

    /// worker 是否已退出（`shutdown` 返回后为 `true`）。
    pub fn is_worker_exited(&self) -> bool {
        self.exited.load(Ordering::SeqCst)
    }

    /// 覆写 `shutdown()` 的默认排空预算（构造后 builder；默认 5s）。
    pub fn with_shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    /// 停机（幂等）：置 `stop` → 在预算内 drain 剩余 job → 超时丢弃剩余 + `eprintln!` → join。
    pub fn shutdown(&self) {
        self.shutdown_with_timeout(self.shutdown_timeout);
    }

    /// 带显式排空预算的停机（修正 1：显式停机信号，不依赖 sender 全 drop；幂等）。
    pub fn shutdown_with_timeout(&self, timeout: Duration) {
        if self.shutdown_done.load(Ordering::SeqCst) {
            return;
        }
        let deadline = Instant::now() + timeout;
        *self
            .deadline
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(deadline);
        self.stop.store(true, Ordering::SeqCst);

        // 等待 worker 退出（最多 timeout + 宽限；在途单 job 可能略超预算）。
        let wait_until = deadline + SHUTDOWN_GRACE;
        while !self.exited.load(Ordering::SeqCst) && Instant::now() < wait_until {
            std::thread::sleep(Duration::from_millis(2));
        }
        if !self.exited.load(Ordering::SeqCst) {
            eprintln!(
                "fact_queue: worker did not exit within grace (in-flight job slow); returning without join"
            );
            return;
        }
        let handle = {
            let mut slot = self
                .worker
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            slot.take()
        };
        if let Some(handle) = handle {
            let _ = handle.join();
        }
        self.shutdown_done.store(true, Ordering::SeqCst);
    }
}

/// worker 主循环（单线程；`recv_timeout(50ms)` 检查 `stop`；停机时限定预算 drain）。
fn worker_loop(
    rx: Receiver<FactJob>,
    sink: FactSink,
    extractor: Arc<dyn FactExtractor>,
    counters: Arc<FactQueueCounters>,
    stop: Arc<AtomicBool>,
    deadline: Arc<Mutex<Option<Instant>>>,
    exited: Arc<AtomicBool>,
) {
    let mut deadline_hit = false;
    loop {
        let job = if stop.load(Ordering::SeqCst) {
            // 停机 drain：超过预算 → 丢弃剩余并退出。
            let expired = deadline
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_some_and(|d| Instant::now() >= d);
            if expired {
                deadline_hit = true;
                break;
            }
            match rx.try_recv() {
                Ok(job) => job,
                Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => break,
            }
        } else {
            match rx.recv_timeout(WORKER_POLL_INTERVAL) {
                Ok(job) => job,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => {
                    // sender 全 drop（未调 shutdown 的退化路径）：把剩余排空后退出。
                    drain_remaining(
                        &rx,
                        &counters,
                        &mut deadline_hit,
                        &deadline,
                        &sink,
                        &extractor,
                    );
                    break;
                }
            }
        };
        process_job(&job, &sink, &extractor, &counters);
        counters.processed.fetch_add(1, Ordering::SeqCst);
    }
    if deadline_hit {
        let mut dropped = 0usize;
        while rx.try_recv().is_ok() {
            dropped += 1;
        }
        if dropped > 0 {
            counters
                .dropped_shutdown
                .fetch_add(dropped, Ordering::SeqCst);
            eprintln!("fact_queue: shutdown deadline reached, dropped {dropped} pending job(s)");
        }
    }
    exited.store(true, Ordering::SeqCst);
}

/// sender 已全 drop 但通道仍有剩余时：按当前 deadline 排空（同停机 drain 语义）。
fn drain_remaining(
    rx: &Receiver<FactJob>,
    counters: &Arc<FactQueueCounters>,
    deadline_hit: &mut bool,
    deadline: &Arc<Mutex<Option<Instant>>>,
    sink: &FactSink,
    extractor: &Arc<dyn FactExtractor>,
) {
    while let Ok(job) = rx.try_recv() {
        let expired = deadline
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_some_and(|d| Instant::now() >= d);
        if expired {
            *deadline_hit = true;
            break;
        }
        process_job(&job, sink, extractor, counters);
        counters.processed.fetch_add(1, Ordering::SeqCst);
    }
}

/// 单 job 处理：抽取（`catch_unwind`）→ 落库 + 审计（fail-open，不 panic 不阻断后续 job）。
fn process_job(
    job: &FactJob,
    sink: &FactSink,
    extractor: &Arc<dyn FactExtractor>,
    counters: &Arc<FactQueueCounters>,
) {
    let facts = match catch_unwind(AssertUnwindSafe(|| extractor.extract(&job.content))) {
        Ok(facts) => facts,
        Err(_) => {
            eprintln!(
                "fact_queue: extractor panicked, job skipped (episode_id={})",
                job.episode_id
            );
            Vec::new()
        }
    };
    if facts.is_empty() {
        return;
    }
    let written = write_atomic_facts(
        &sink.store,
        sink.write_gate.as_deref(),
        sink.audit.as_deref(),
        &job.episode_id,
        job.created_at,
        &facts,
    );
    if written > 0 {
        counters.facts_written.fetch_add(written, Ordering::SeqCst);
    }
}

/// 事实落库（对齐 Python `create_atomic_fact` L898-953 的节点 + 边部分）：
///
/// 1. `AtomicFact::new(...)` Err（空三元组）→ 跳过；同一 job 内按 `fact.id` 去重（保首次）。
/// 2. 写门内：`upsert_node(AtomicFactNode, fact.id, props)`（幂等：`fact_<sha1>` 确定性 id）
///    + `upsert_edge(AtomicFactNode → EpisodeNode, FACT_MENTIONS)`（边失败 eprintln，不影响节点）。
/// 3. 写门外：审计**每 job 一次** `append`（Create ops，`node_id = fact.id`，
///    `reason = FACT_AUDIT_REASON`；`stats.created = N`，其余零；fail-open）。
///
/// 返回本 job 实际落库的事实数。
pub fn write_atomic_facts(
    store: &OverGraphStore,
    write_gate: Option<&Mutex<()>>,
    audit: Option<&dyn AuditBackend>,
    episode_id: &str,
    now: f64,
    facts: &[FactRecord],
) -> usize {
    let mut built: Vec<AtomicFact> = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for record in facts {
        match AtomicFact::new(
            &record.subject,
            &record.predicate,
            &record.object,
            &record.valid_time,
            episode_id,
            1.0,
            now,
        ) {
            Ok(fact) => {
                // 单 job 内按确定性 id 去重（同 spov 只落一次）。
                if seen.insert(fact.id().0.clone()) {
                    built.push(fact);
                }
            }
            Err(_) => {
                // 空三元组等非法事实：跳过（不产生脏数据）。
            }
        }
    }
    if built.is_empty() {
        return 0;
    }

    let mut written: Vec<String> = Vec::with_capacity(built.len());
    {
        let _guard =
            write_gate.map(|gate| gate.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
        for fact in &built {
            let fact_id = fact.id().0.clone();
            let props = fact_props(fact);
            if let Err(e) = store.upsert_node(NodeLabel::AtomicFactNode, &fact_id, &props, None) {
                eprintln!("fact_queue: upsert AtomicFactNode {fact_id} failed: {e}");
                continue;
            }
            let edge_props = Props::new();
            let from = NodeRef {
                label: NodeLabel::AtomicFactNode,
                key: fact_id.clone(),
            };
            let to = NodeRef {
                label: NodeLabel::EpisodeNode,
                key: episode_id.to_string(),
            };
            if let Err(e) = store.upsert_edge(&from, &to, &EdgeLabel::FactMentions, &edge_props) {
                eprintln!("fact_queue: FACT_MENTIONS edge {fact_id} -> {episode_id} failed: {e}");
            }
            written.push(fact_id);
        }
    }

    if let Some(audit) = audit
        && !written.is_empty()
    {
        let ops: Vec<AuditOperation> = written
            .iter()
            .map(|id| AuditOperation {
                op_type: OpType::Create,
                node_id: id.clone(),
                old_value: None,
                new_value: None,
                reason: FACT_AUDIT_REASON.to_string(),
            })
            .collect();
        let stats = BlockStats {
            created: written.len() as u64,
            updated: 0,
            deleted: 0,
            before_size: 0,
            after_size: 0,
        };
        if let Err(e) = audit.append(&ops, &stats) {
            eprintln!("fact_queue: audit append failed (fail-open): {e}");
        }
    }

    written.len()
}

/// 事实节点 props（修正 2：**不写** supersede 三键；只写 9 键）。
fn fact_props(fact: &AtomicFact) -> Props {
    let mut props = Props::new();
    props.insert("id".to_string(), PropValue::Str(fact.id().0.clone()));
    props.insert(
        "subject".to_string(),
        PropValue::Str(fact.subject().to_string()),
    );
    props.insert(
        "predicate".to_string(),
        PropValue::Str(fact.predicate().to_string()),
    );
    props.insert(
        "object".to_string(),
        PropValue::Str(fact.object().to_string()),
    );
    props.insert(
        "valid_time".to_string(),
        PropValue::Str(fact.valid_time().to_string()),
    );
    props.insert(
        "source_episode".to_string(),
        PropValue::Str(fact.source_episode().to_string()),
    );
    props.insert(
        "confidence".to_string(),
        PropValue::Float(fact.confidence()),
    );
    props.insert("archived".to_string(), PropValue::Bool(fact.archived()));
    props.insert(
        "created_at".to_string(),
        PropValue::Float(fact.created_at()),
    );
    props
}
