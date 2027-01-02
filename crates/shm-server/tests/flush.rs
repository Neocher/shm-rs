//! R9-1（TASK-20261229-08）后台 flush 线程 + 配置 + batch 末尾 flush 断言（T-F1..T-F10）。
//!
//! hermetic：全部注入 `ManualClock`（`AtomicU64` 存 `f64::to_bits`，零长 sleep）、
//! tmp 目录（硬拒生产路径）、DB open/close 经全局 Mutex 串行化。

use std::path::{Path, PathBuf};

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use shm_http::{
    AppContext, Clock, FixedClock, HttpConfig, HttpRequest, InMemoryRetrievalBackend,
    InMemoryStoreBackend, OverGraphWriterBackend, RateLimitConfig, RateLimiter, WorkingMemory,
    WriterOptions, handle,
};
use shm_server::config::{Config, flush_config_from};
use shm_server::flush::{
    FlushCounters, FlushSchedulerConfig, flush_tick, should_flush, spawn_flush_scheduler,
};
use shm_store::{NodeLabel, PropValue, Props, Query, QueryResult, Store};
use shm_store_overgraph::OverGraphStore;

static DIR_SEQ: AtomicUsize = AtomicUsize::new(0);
static DB_SERIAL: Mutex<()> = Mutex::new(());

fn db_guard() -> MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

fn fresh_dir(name: &str) -> PathBuf {
    let n = DIR_SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!("shm_r91_{}_{}_{}", std::process::id(), name, n));
    assert!(
        !shm_store_overgraph::is_production_path(&dir),
        "flush 测试目录必须落在 tmp，不得指向生产 data/"
    );
    dir
}

/// ManualClock：`AtomicU64` 存 `f64::to_bits`（跨线程安全，不用 `Cell`）。
#[derive(Clone)]
struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
    fn new(start: f64) -> Self {
        Self(Arc::new(AtomicU64::new(start.to_bits())))
    }
    fn set(&self, t: f64) {
        self.0.store(t.to_bits(), Ordering::SeqCst);
    }
    fn get(&self) -> f64 {
        f64::from_bits(self.0.load(Ordering::SeqCst))
    }
    fn now_fn(&self) -> shm_server::flush::NowFn {
        let clock = self.clone();
        Arc::new(move || clock.get())
    }
}

fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if cond() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    cond()
}

fn count_segment_files(dir: &Path) -> usize {
    fn walk(dir: &Path, out: &mut usize) {
        if let Ok(rd) = std::fs::read_dir(dir) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p, out);
                } else if p
                    .file_name()
                    .and_then(|s| s.to_str())
                    .is_some_and(|n| n.contains("segment"))
                {
                    *out += 1;
                }
            }
        }
    }
    let mut n = 0;
    walk(dir, &mut n);
    n
}

fn upsert_entity(store: &mut OverGraphStore, key: &str, v: i64) {
    let mut p = Props::new();
    p.insert("v".to_string(), PropValue::Int(v));
    store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EntityNode,
            key: key.to_string(),
            props: p,
            dense_vector: None,
        })
        .expect("UpsertNode");
}

fn get_entity(store: &mut OverGraphStore, key: &str) -> Option<Props> {
    match store
        .execute(&Query::GetNode {
            label: NodeLabel::EntityNode,
            key: key.to_string(),
        })
        .expect("GetNode")
    {
        QueryResult::Nodes(mut rows) => rows.pop().map(|(_, p)| p),
        QueryResult::Empty => None,
        other => panic!("unexpected GetNode result: {other:?}"),
    }
}

fn dev_config() -> HttpConfig {
    let mut cfg = HttpConfig::default();
    cfg.auth.dev_mode = true;
    cfg
}

fn all_keep_cfg() -> FlushSchedulerConfig {
    FlushSchedulerConfig {
        flush_interval_seconds: 30.0,
        flush_max_writes: 1000,
        flush_quiet_seconds: 2.0,
        flush_after_batch: true,
    }
}

fn make_ctx(writer: Box<dyn shm_http::WriterBackend>) -> AppContext {
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(1000));
    AppContext {
        store: Box::new(InMemoryStoreBackend::default()),
        retrieval: Box::new(InMemoryRetrievalBackend),
        writer,
        rate_limiter: RateLimiter::new(
            RateLimitConfig {
                window: 60,
                max: 10_000,
                retry_after: 60,
            },
            clock,
        ),
        working_memory: WorkingMemory::new(),
        dream: shm_http::DreamShared::default(),
        candidates: Arc::new(shm_http::InMemoryDreamCandidateStore::default()),
        ontology: shm_http::OntologyRegistry::default(),
        evidence: None,
        passages: None,
        usage: None,
    }
}

fn post(path: &str, body: &str) -> HttpRequest {
    HttpRequest::new("POST", path).json(body)
}

// ── T-F1：interval 触发 + 成功后 writes 清零 / last_flush 推进 ──────────────
#[test]
fn t_f1_interval_trigger_resets_writes_and_advances_last_flush() {
    let cfg = FlushSchedulerConfig {
        flush_interval_seconds: 30.0,
        flush_max_writes: 0,
        flush_quiet_seconds: 0.0,
        flush_after_batch: true,
    };
    let counters = FlushCounters::new();
    counters.record_write(1000.0);
    let mut last_flush = 1000.0;
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = Arc::clone(&calls);
    let mut flush = || -> Result<(), String> {
        calls_cb.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    // 未满 30s → 不触发。
    assert!(!flush_tick(
        &cfg,
        &counters,
        &mut last_flush,
        1010.0,
        &mut flush
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    // now - last_flush == 30 → 触发。
    assert!(flush_tick(
        &cfg,
        &counters,
        &mut last_flush,
        1030.0,
        &mut flush
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(counters.writes(), 0, "成功后 writes 必须清零");
    assert_eq!(last_flush, 1030.0, "成功后 last_flush 推进到 now");
    // writes==0 → 后续 tick 不再 flush。
    assert!(!flush_tick(
        &cfg,
        &counters,
        &mut last_flush,
        1100.0,
        &mut flush
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

// ── T-F2：writes >= flush_max_writes 触发（不等 interval）──────────────────
#[test]
fn t_f2_max_writes_trigger() {
    let cfg = FlushSchedulerConfig {
        flush_interval_seconds: 0.0,
        flush_max_writes: 3,
        flush_quiet_seconds: 0.0,
        flush_after_batch: true,
    };
    let counters = FlushCounters::new();
    let mut last_flush = 1000.0;
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = Arc::clone(&calls);
    let mut flush = || -> Result<(), String> {
        calls_cb.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    counters.record_write(1000.0);
    counters.record_write(1000.0);
    assert!(!flush_tick(
        &cfg,
        &counters,
        &mut last_flush,
        1000.1,
        &mut flush
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0, "2 < 3 不触发");
    counters.record_write(1000.2);
    assert!(flush_tick(
        &cfg,
        &counters,
        &mut last_flush,
        1000.3,
        &mut flush
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1, "3 >= 3 触发");
    assert_eq!(counters.writes(), 0);
}

// ── T-F3：flush 失败 → 计数不清零、下一 tick 重试、不 panic ─────────────────
#[test]
fn t_f3_flush_failure_keeps_count_retries_and_never_panics() {
    let cfg = FlushSchedulerConfig {
        flush_interval_seconds: 0.0,
        flush_max_writes: 2,
        flush_quiet_seconds: 0.0,
        flush_after_batch: true,
    };
    let counters = FlushCounters::new();
    counters.record_write(10.0);
    counters.record_write(10.0);
    let mut last_flush = 0.0;
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_cb = Arc::clone(&attempts);
    let mut flush = || -> Result<(), String> {
        let n = attempts_cb.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            Err("injected flush failure".to_string())
        } else {
            Ok(())
        }
    };
    assert!(!flush_tick(
        &cfg,
        &counters,
        &mut last_flush,
        11.0,
        &mut flush
    ));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(counters.writes(), 2, "失败时计数不清零");
    assert_eq!(last_flush, 0.0, "失败时 last_flush 不推进");
    // 下一 tick 重试（writes >= max 仍真）→ 成功 → 清零。
    assert!(flush_tick(
        &cfg,
        &counters,
        &mut last_flush,
        12.0,
        &mut flush
    ));
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(counters.writes(), 0);
    assert_eq!(last_flush, 12.0);
}

// ── T-F4：stop_and_join 后不再 flush；flush_close 仍恰一次 ──────────────────
#[test]
fn t_f4_stop_and_join_stops_flush_and_flush_close_still_once() {
    let _g = db_guard();
    let dir = fresh_dir("tf4");
    let store = OverGraphStore::open(&dir).expect("open");
    let mut writer_store = store.clone();
    let clock = ManualClock::new(1000.0);
    let counters = FlushCounters::new();
    let cfg = all_keep_cfg();
    let handle = spawn_flush_scheduler(
        store,
        counters.clone(),
        cfg,
        Duration::from_millis(2),
        clock.now_fn(),
    );

    upsert_entity(&mut writer_store, "f4-a", 1);
    counters.record_write(1000.0);
    clock.set(1002.0); // quiet ≥ 2s → 触发 flush
    let before = count_segment_files(&dir);
    assert!(
        wait_until(Duration::from_secs(2), || {
            count_segment_files(&dir) > before && counters.writes() == 0
        }),
        "quiet 触发后应出现新 segment 且 writes 清零（flush 已执行）"
    );
    assert_eq!(counters.writes(), 0, "flush 成功后 writes 清零");

    handle.stop_and_join();
    let seg_after_stop = count_segment_files(&dir);
    // stop 后再写 + 推进时钟：线程已 join，不得再 flush（不得出现新 segment）。
    upsert_entity(&mut writer_store, "f4-b", 2);
    counters.record_write(1002.0);
    clock.set(1010.0);
    std::thread::sleep(Duration::from_millis(40));
    assert_eq!(
        count_segment_files(&dir),
        seg_after_stop,
        "stop_and_join 后线程不得再 flush"
    );

    // 退出钩子 flush_close：恰一次 flush + close。
    let hud = writer_store.flush().expect("flush_close flush");
    assert!(
        hud.is_some(),
        "非空 memtable 的 flush_close flush 应建新 segment"
    );
    assert!(
        count_segment_files(&dir) > seg_after_stop,
        "flush_close flush 应产生新 segment"
    );
    assert!(get_entity(&mut writer_store, "f4-b").is_some());
    writer_store.close().expect("flush_close close");
    let _ = std::fs::remove_dir_all(&dir);
}

// ── T-F5：on_write 每次都成功 upsert 回调一次；batch N=N；失败不回调 ────────
#[test]
fn t_f5_on_write_called_once_per_successful_upsert() {
    let _g = db_guard();
    let dir = fresh_dir("tf5");
    let store = OverGraphStore::open(&dir).expect("open");
    let calls = Arc::new(AtomicUsize::new(0));
    let cb = Arc::clone(&calls);
    let writer = OverGraphWriterBackend::with_options(
        store,
        WriterOptions {
            on_write: Some(Arc::new(move || {
                cb.fetch_add(1, Ordering::SeqCst);
            })),
            ..WriterOptions::default()
        },
    );
    let store_handle = writer.store();
    let ctx = make_ctx(Box::new(writer));
    let cfg = dev_config();

    // 单条成功 upsert → 回调 1 次。
    let resp = handle(
        post("/memories/episodes", r#"{"content":"one"}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(calls.load(Ordering::SeqCst), 1, "单条写 → 1 次回调");

    // batch N=3 → +3 次回调。
    let body = r#"{"episodes":[{"content":"a"},{"content":"b"},{"content":"c"}]}"#;
    let resp = handle(post("/memories/episodes/batch", body), &cfg, &ctx);
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        4,
        "batch N=3 → 3 次回调（总计 4）"
    );

    // 失败（store 关闭 → 503）→ 不回调。
    store_handle.as_ref().clone().close().expect("close");
    let resp = handle(
        post("/memories/episodes", r#"{"content":"fail"}"#),
        &cfg,
        &ctx,
    );
    assert_eq!(resp.status, 503, "body={}", resp.body);
    assert_eq!(calls.load(Ordering::SeqCst), 4, "失败不得回调");
    let _ = std::fs::remove_dir_all(&dir);
}

// ── T-F6：flush_after_batch true=1 次 flush / false=0 次 ───────────────────
#[test]
fn t_f6_flush_after_batch_true_one_false_zero() {
    let _g = db_guard();
    let cfg = dev_config();
    let body = r#"{"episodes":[{"content":"a"},{"content":"b"},{"content":"c"}]}"#;

    // true → 恰好 1 次。
    let dir_t = fresh_dir("tf6_true");
    let store_t = OverGraphStore::open(&dir_t).expect("open");
    let writer_t = OverGraphWriterBackend::with_options(
        store_t,
        WriterOptions {
            flush_after_batch: true,
            ..WriterOptions::default()
        },
    );
    let fc_t = writer_t.flush_count();
    let ctx_t = make_ctx(Box::new(writer_t));
    let seg_t_before = count_segment_files(&dir_t);
    let resp = handle(post("/memories/episodes/batch", body), &cfg, &ctx_t);
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(
        fc_t.load(Ordering::SeqCst),
        1,
        "flush_after_batch=true 应恰好 1 次 flush"
    );
    assert!(
        count_segment_files(&dir_t) > seg_t_before,
        "flush_after_batch=true 应在 batch 末尾产生新 segment"
    );
    drop(ctx_t);
    let _ = std::fs::remove_dir_all(&dir_t);

    // false → 0 次。
    let dir_f = fresh_dir("tf6_false");
    let store_f = OverGraphStore::open(&dir_f).expect("open");
    let writer_f = OverGraphWriterBackend::with_options(
        store_f,
        WriterOptions {
            flush_after_batch: false,
            ..WriterOptions::default()
        },
    );
    let fc_f = writer_f.flush_count();
    let ctx_f = make_ctx(Box::new(writer_f));
    let seg_f_before = count_segment_files(&dir_f);
    let resp = handle(post("/memories/episodes/batch", body), &cfg, &ctx_f);
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(
        fc_f.load(Ordering::SeqCst),
        0,
        "flush_after_batch=false 应零次 flush"
    );
    assert_eq!(
        count_segment_files(&dir_f),
        seg_f_before,
        "flush_after_batch=false 不得产生新 segment（抓逐写 flush 加回）"
    );
    drop(ctx_f);
    let _ = std::fs::remove_dir_all(&dir_f);
}

// ── T-F7：非法配置回落默认；0 = 禁用；合法值生效 ───────────────────────────
#[test]
fn t_f7_config_fallback_zero_and_valid() {
    let env = std::collections::BTreeMap::new();
    let defaults = FlushSchedulerConfig::default();

    // 缺 write 段 → 默认。
    let cfg = Config::from_yaml_str("api:\n  host: \"127.0.0.1\"\n", &env).expect("parse");
    assert_eq!(flush_config_from(&cfg), defaults);

    // 负数 / 非法类型 → 回落默认。
    let bad = "write:\n  flush_interval_seconds: -1\n  flush_max_writes: -5\n  flush_quiet_seconds: -0.1\n  flush_after_batch: notabool\n";
    let cfg = Config::from_yaml_str(bad, &env).expect("parse bad");
    assert_eq!(flush_config_from(&cfg), defaults);

    let bad_types = "write:\n  flush_interval_seconds: abc\n  flush_max_writes: xyz\n  flush_quiet_seconds: nope\n  flush_after_batch: 123\n";
    let cfg = Config::from_yaml_str(bad_types, &env).expect("parse bad types");
    assert_eq!(flush_config_from(&cfg), defaults);

    // 0 是合法值（禁用对应触发）。
    let zeros = "write:\n  flush_interval_seconds: 0\n  flush_max_writes: 0\n  flush_quiet_seconds: 0\n  flush_after_batch: false\n";
    let cfg = Config::from_yaml_str(zeros, &env).expect("parse zeros");
    let got = flush_config_from(&cfg);
    assert_eq!(got.flush_interval_seconds, 0.0);
    assert_eq!(got.flush_max_writes, 0);
    assert_eq!(got.flush_quiet_seconds, 0.0);
    assert!(!got.flush_after_batch);

    // 合法值生效。
    let valid = "write:\n  flush_interval_seconds: 10\n  flush_max_writes: 250\n  flush_quiet_seconds: 1.5\n  flush_after_batch: false\n";
    let cfg = Config::from_yaml_str(valid, &env).expect("parse valid");
    let got = flush_config_from(&cfg);
    assert_eq!(got.flush_interval_seconds, 10.0);
    assert_eq!(got.flush_max_writes, 250);
    assert_eq!(got.flush_quiet_seconds, 1.5);
    assert!(!got.flush_after_batch);
}

// ── T-F8：单条写响应 200 且 flush 调用计数 == 0（逐写 flush 删干净）────────
#[test]
fn t_f8_single_write_200_and_zero_flush_calls() {
    let _g = db_guard();
    let dir = fresh_dir("tf8");
    let store = OverGraphStore::open(&dir).expect("open");
    let writer = OverGraphWriterBackend::new(store);
    let fc = writer.flush_count();
    let ctx = make_ctx(Box::new(writer));
    let seg_before = count_segment_files(&dir);
    let resp = handle(
        post("/memories/episodes", r#"{"content":"single"}"#),
        &dev_config(),
        &ctx,
    );
    assert_eq!(resp.status, 200, "body={}", resp.body);
    assert_eq!(
        fc.load(Ordering::SeqCst),
        0,
        "单条写响应 200 且不得调用 store.flush（逐写 flush 已删除）"
    );
    assert_eq!(
        count_segment_files(&dir),
        seg_before,
        "单条写不得产生新 segment（抓「逐写 store.flush 被加回」）"
    );
    drop(ctx);
    let _ = std::fs::remove_dir_all(&dir);
}

// ── T-F9：quiet：静默 ≥2s 触发；持续写期间不提前触发 ───────────────────────
#[test]
fn t_f9_quiet_trigger_and_continuous_writes() {
    let cfg = FlushSchedulerConfig {
        flush_interval_seconds: 30.0,
        flush_max_writes: 1000,
        flush_quiet_seconds: 2.0,
        flush_after_batch: true,
    };
    let counters = FlushCounters::new();
    let mut last_flush = 100.0;
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = Arc::clone(&calls);
    let mut flush = || -> Result<(), String> {
        calls_cb.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    // 写后静默 < 2s：不触发。
    counters.record_write(100.0);
    assert!(!flush_tick(
        &cfg,
        &counters,
        &mut last_flush,
        101.9,
        &mut flush
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    // 静默 ≥ 2s：触发。
    assert!(flush_tick(
        &cfg,
        &counters,
        &mut last_flush,
        102.0,
        &mut flush
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(counters.writes(), 0);

    // 持续写：每 <2s 有一次写 → 不触发 quiet；间隔未到 30s 也不触发 interval。
    counters.record_write(102.0);
    assert!(!flush_tick(
        &cfg,
        &counters,
        &mut last_flush,
        103.5,
        &mut flush
    ));
    counters.record_write(103.0); // 持续写刷新 last_write
    assert!(!flush_tick(
        &cfg,
        &counters,
        &mut last_flush,
        104.5,
        &mut flush
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1, "持续写期间不得提前触发");
    // 停写后静默满 2s（105.0 - 103.0 == 2.0）→ 触发。
    assert!(flush_tick(
        &cfg,
        &counters,
        &mut last_flush,
        105.0,
        &mut flush
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

// ── T-F10：writes==0 不调用 flush；空 memtable flush 不报错不算失败 ────────
#[test]
fn t_f10_zero_writes_no_flush_and_empty_flush_ok() {
    let cfg = FlushSchedulerConfig {
        flush_interval_seconds: 1.0,
        flush_max_writes: 1,
        flush_quiet_seconds: 1.0,
        flush_after_batch: true,
    };
    let counters = FlushCounters::new();
    let mut last_flush = 0.0;
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = Arc::clone(&calls);
    let mut flush = || -> Result<(), String> {
        calls_cb.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    assert!(!should_flush(1000.0, 0, 0.0, 0.0, &cfg));
    assert!(!flush_tick(
        &cfg,
        &counters,
        &mut last_flush,
        1000.0,
        &mut flush
    ));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "writes==0 时不得调用 flush"
    );

    // 空 memtable 上 flush 返回 Ok(None)（不报错、不算失败）。
    let _g = db_guard();
    let dir = fresh_dir("tf10");
    let mut store = OverGraphStore::open(&dir).expect("open");
    let before = count_segment_files(&dir);
    let seg = store.flush().expect("empty memtable flush must be Ok");
    assert!(seg.is_none(), "空 memtable flush 应返回 None（无新段）");
    assert_eq!(
        count_segment_files(&dir),
        before,
        "空 memtable flush 不产生新段"
    );
    store.close().expect("close");
    let _ = std::fs::remove_dir_all(&dir);
}
