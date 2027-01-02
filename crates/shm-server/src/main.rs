//! `shm-server` 二进制入口：解析配置 → open_locked（真实 OverGraph 后端）→ bind → spawn dream
//! 调度 → serve → 信号退出（薄壳）。
//!
//! R8W-1：真实三后端（store / writer / retrieval）共享同一 `Rc<RefCell<OverGraphStore>>`；
//! 启动顺序：`open_locked`（失败 exit 1、不 bind、不 spawn）→ writer → store/retrieval 后端 →
//! bind → signal → scheduler → serve（退出前 `flush` + `close` 恰一次）。

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use shm_http::{
    AuditBackend, AuditChainFile, DreamBackground, DreamDataSource, DreamShared, Embed,
    EvidenceFile, FactExtractor, FactQueue, FactQueueConfig, FactQueueHandle, FactSink,
    FileDreamCandidateStore, HttpEmbed, OverGraphDreamDataSource, OverGraphRetrievalBackend,
    OverGraphStoreBackend, OverGraphWriterBackend, PassageIndex, PassageSearch, PassageSync,
    SidecarReranker, VectorBackfill, WriterOptions, build_bm25_index_for_config,
    build_entity_index_for_config,
};
use shm_server::backfill::{self, spawn_backfill, spawn_passages};
use shm_server::config::{
    Config, bm25_config_from, ef_search_config_from, entity_config_from, flush_config_from,
    llm_config_from, parse_embed_endpoint, process_env, process_env_with_dev_mode,
    rerank_enabled_from, resolve_data_dir,
};
use shm_server::flush::{FlushCounters, spawn_flush_scheduler_with_gate};
use shm_server::scheduler::{self, PipelineDreamRunner, shutdown_after_serve, spawn_scheduler};
use shm_server::warm;
use shm_server::{Server, signal};
use shm_store_overgraph::OverGraphStore;

/// 调度线程 tick 间隔（生产默认 1000ms；测试用短 tick 经 [`spawn_scheduler`] 直调）。
const SCHEDULER_TICK: Duration = Duration::from_millis(1000);

/// 后台 flush 线程 tick 间隔（R9-1；生产默认 1000ms）。
const FLUSH_TICK: Duration = Duration::from_millis(1000);

/// 默认配置路径：仓根 `config/defaults.yaml`（相对 crate 目录解析，编译期确定 repo 根）。
fn default_config_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/defaults.yaml")
}

fn config_path_from(env: &std::collections::BTreeMap<String, String>) -> PathBuf {
    match env.get("SHM_CONFIG_PATH") {
        Some(p) if !p.is_empty() => PathBuf::from(p),
        _ => default_config_path(),
    }
}

fn run() -> Result<(), String> {
    let env = process_env();
    let path = config_path_from(&env);
    let config =
        Config::load(&path, &env).map_err(|e| format!("config {}: {e}", path.display()))?;
    let api = config.api().map_err(|e| e.to_string())?;

    let dream_cfg = scheduler::dream_config_from(&config);
    let flush_cfg = flush_config_from(&config);
    let bm25_cfg = bm25_config_from(&config);
    // R9-16：`retrieval.entity_enabled`（默认 true）+ 复用 `fusion_entity_topk`。
    let entity_cfg = entity_config_from(&config);
    // R9-13：`llm` 段（`enabled` 默认 false → 无队列 → 零回归；`queue_capacity` 默认 1024）。
    let llm_cfg = llm_config_from(&config);
    // R9-12：ef_search（env `SHM_GRAPH__HNSW__EF_SEARCH` 优先 → config `graph.hnsw.ef_search`；
    // 合法 1..=1024，非法/缺失 → 64）。
    let ef_search = ef_search_config_from(&config, &env);
    let (max_duration, cpu_affinity, memory_limit) = scheduler::recorded_only(&config);

    // R8W-1（design §2）：SHM_DATA_DIR 优先（缺省 `./data`），DB = `{data_dir}/shm_overgraph_db`；
    // `config/defaults.yaml` 的 `overgraph.database_path` 忽略（漂移 D1）。
    let data_dir = resolve_data_dir(&env);
    let db_path = data_dir.join("shm_overgraph_db");
    std::fs::create_dir_all(&data_dir)
        .map_err(|e| format!("data dir {}: {e}", data_dir.display()))?;
    // 仪表盘：密钥与日志目录启动时读一次（SHM_LOG_DIR 缺省 <data dir>/logs）。
    shm_http::dashboard::init(shm_http::dashboard::DashboardConfig {
        api_key: std::env::var("SHM_DASHBOARD_API_KEY")
            .ok()
            .filter(|k| !k.is_empty()),
        log_dir: std::env::var_os("SHM_LOG_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| data_dir.join("logs")),
    });
    // open_locked 失败（锁占用 / 目录不可创建）→ Err → exit 1（**在 bind 之前**，不 spawn）。
    let mut store = OverGraphStore::open_locked(&db_path)
        .map_err(|e| format!("open {}: {e}", db_path.display()))?;
    // R9-12：就地设置 ef_search（保留持锁原实例——`with_ef_search` 是 clone 且不复制
    // `lock_file`，若用它替换会 drop 持锁实例、提前释放 flock；`with_ef_search` 供共享句柄用）。
    store.set_ef_search(ef_search);
    // R9-7（P3/P4）：BM25 内存倒排索引——启动建（fail-open：读错 → WARNING + 空索引，不阻断启动）。
    // `bm25_enabled=false` → 不建索引、不注入（bm25 通道空 = 现状零回归）。
    let build_start = std::time::Instant::now();
    let bm25 = build_bm25_index_for_config(&store, &bm25_cfg);
    let build_ms = build_start.elapsed().as_millis();
    match &bm25 {
        Some(index) => {
            let stats = index
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .stats();
            eprintln!(
                "shm-server bm25: built index of {} docs in {build_ms}ms ({} terms, {} postings \
                 entries, ~{} bytes, k1={}, b={}, top_k={})",
                stats.total_docs,
                stats.terms,
                stats.postings_entries,
                stats.estimated_bytes,
                bm25_cfg.k1,
                bm25_cfg.b,
                bm25_cfg.top_k,
            );
        }
        None => eprintln!("shm-server bm25: disabled (retrieval.bm25_enabled=false)"),
    }
    // R9-16：实体内存索引——启动建（fail-open：读错 → WARNING + 空索引，不阻断启动）。
    // `entity_enabled=false` → 不建索引、不注入（entity 通道空 = 现状零回归）。
    let build_start = std::time::Instant::now();
    let entity_index = build_entity_index_for_config(&store, &entity_cfg);
    let build_ms = build_start.elapsed().as_millis();
    match &entity_index {
        Some(index) => {
            let stats = index
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .stats();
            eprintln!(
                "shm-server entity: built index of {} entities in {build_ms}ms \
                 (skipped_archived={}, skipped_invalid={}, top_k={})",
                stats.total_entities,
                stats.skipped_archived,
                stats.skipped_invalid,
                entity_cfg.top_k,
            );
        }
        None => eprintln!("shm-server entity: disabled (retrieval.entity_enabled=false)"),
    }
    // R8W-3：dream 真实数据源（`store.clone()` 共享 DatabaseEngine 句柄；原实例仍持 flock）。
    let dream_source: Arc<dyn DreamDataSource> =
        Arc::new(OverGraphDreamDataSource::new(store.clone()));
    let scheduler_dream_store = store.clone();
    // R8W-3：文件侧车（全部由 data_dir 派生）——audit / evidence / dream_candidates。
    let audit_file = AuditChainFile::new(data_dir.join("audit_chain.json"));
    if let Err(e) = audit_file.recover() {
        eprintln!("shm-server audit: recovery failed: {e}");
    }
    let audit: Arc<dyn AuditBackend> = Arc::new(audit_file);
    // 整链校验要读完整个文件（数百 MB），放后台；结果供 `/health.chain_verified`。
    {
        let audit = Arc::clone(&audit);
        std::thread::spawn(move || match audit.trace("") {
            Some(t) if !t.chain_verified => {
                eprintln!("shm-server audit: chain verification FAILED")
            }
            _ => {}
        });
    }
    // R9-4（P1）：`Arc`（后台线程须持 owned 句柄）。
    let candidates: Arc<dyn shm_http::DreamCandidateStore> = Arc::new(
        FileDreamCandidateStore::new(data_dir.join("dream_candidates")),
    );
    let evidence = EvidenceFile::new(data_dir.join("evidence_tracker.json")).load_stats();
    // R8W-2：SHM_EMBED_URL → 一个无状态 HttpEmbed，clone 进 writer 与 retrieval
    // （clone 共享；非每请求重建、非可变共享态）。
    let embed = HttpEmbed::new(parse_embed_endpoint(
        env.get("SHM_EMBED_URL").map(String::as_str),
    ));
    // R9-1：注入时钟（dream scheduler 与 flush scheduler 共用）+ 写计数/last_write 回调。
    let now_fn: scheduler::NowFn = Arc::new(scheduler::system_now);
    let flush_counters = FlushCounters::new();
    // 有写入时立即唤醒段落同步线程（线程稍后才启动，故经 OnceLock 取句柄）。
    let passages_thread: Arc<OnceLock<std::thread::Thread>> = Arc::new(OnceLock::new());
    let on_write: Arc<dyn Fn() + Send + Sync> = {
        let counters = flush_counters.clone();
        let now = Arc::clone(&now_fn);
        let wake = Arc::clone(&passages_thread);
        Arc::new(move || {
            counters.record_write(now());
            if let Some(t) = wake.get() {
                t.unpark();
            }
        })
    };
    let flush_store = store.clone();
    // R9-6 P4：写单通道门（worker 写段 / flush 线程 / dream persist 三方互斥；单锁无嵌套）。
    let write_gate: Arc<Mutex<()>> = Arc::new(Mutex::new(()));
    // R9-13：LLM 事实抽取异步队列（`llm.enabled=true` 才建；默认关闭 → 无队列 → R9-6 序列不变）。
    // 事实写与 writer 共享同一把写门；审计复用现有 `AuditBackend`（每 job 一次 append，fail-open）。
    let fact_queue: Option<FactQueueHandle> = if llm_cfg.enabled {
        let client = Arc::new(shm_server::llm_fact::build_client());
        let extractor: Arc<dyn FactExtractor> =
            Arc::new(shm_server::llm_fact::LlmFactExtractor::new(client));
        let sink = FactSink {
            store: Arc::new(store.clone()),
            write_gate: Some(Arc::clone(&write_gate)),
            audit: Some(Arc::clone(&audit)),
        };
        let handle = FactQueue::start(
            FactQueueConfig {
                capacity: llm_cfg.queue_capacity,
            },
            sink,
            extractor,
        );
        eprintln!(
            "shm-server llm: fact queue enabled (capacity={})",
            llm_cfg.queue_capacity
        );
        Some(handle)
    } else {
        eprintln!("shm-server llm: fact queue disabled (llm.enabled=false)");
        None
    };
    // 初值 true：启动后先扫一遍，补上历史遗留的无向量记忆。
    let vector_pending = Arc::new(AtomicBool::new(true));
    let backfill_job = VectorBackfill {
        store: store.clone(),
        embed: Arc::new(embed.clone()),
        write_gate: Some(Arc::clone(&write_gate)),
        pending: Arc::clone(&vector_pending),
        on_write: Some(Arc::clone(&on_write)),
    };
    // 后台归档重复记忆用的写入端：与主写入端共用写门和审计，不写新记忆。
    let dedupe = scheduler::dream_auto_dedupe_from(&config).then(|| {
        let writer = OverGraphWriterBackend::with_options(
            store.clone(),
            WriterOptions {
                on_write: Some(Arc::clone(&on_write)),
                write_gate: Some(Arc::clone(&write_gate)),
                ..WriterOptions::default()
            },
        );
        let audit = Arc::clone(&audit);
        Box::new(
            move || match writer.archive_exact_duplicates(Some(audit.as_ref())) {
                Ok(0) => {}
                Ok(n) => eprintln!("dream: archived {n} exact duplicate memories"),
                Err(e) => eprintln!("dream: archiving duplicates failed: {e}"),
            },
        ) as Box<dyn Fn() + Send + Sync>
    });
    let writer = OverGraphWriterBackend::with_options(
        store,
        WriterOptions {
            embed: Some(Arc::new(embed.clone())),
            on_write: Some(on_write),
            flush_after_batch: flush_cfg.flush_after_batch,
            write_gate: Some(Arc::clone(&write_gate)),
            bm25: bm25.clone(),
            entities: entity_index.clone(),
            fact_queue: fact_queue.clone(),
            dream_apply_enabled: scheduler::dream_apply_enabled_from(&config),
            vector_pending: Some(vector_pending),
            ..WriterOptions::default()
        },
    );
    let mut shared_store = writer.store();
    let rerank_client = embed.clone();
    let passage_embed: Arc<dyn Embed> = Arc::new(embed.clone());
    let passage_index = Arc::new(PassageIndex::default());
    let store_backend = OverGraphStoreBackend::with_audit(Arc::clone(&shared_store), audit);
    let retrieval = match (bm25.clone(), entity_index.clone()) {
        (Some(bm25_index), entity) => OverGraphRetrievalBackend::with_bm25_and_entity(
            Arc::clone(&shared_store),
            Box::new(embed),
            Some(bm25_index),
            bm25_cfg.top_k,
            entity,
            entity_cfg.top_k,
        ),
        (None, Some(entity)) => OverGraphRetrievalBackend::with_entity_index(
            Arc::clone(&shared_store),
            Box::new(embed),
            entity,
            entity_cfg.top_k,
        ),
        (None, None) => OverGraphRetrievalBackend::new(Arc::clone(&shared_store), Box::new(embed)),
    };
    let reranker = rerank_enabled_from(&config)
        .then(|| SidecarReranker::new(Arc::clone(&shared_store), rerank_client));
    let retrieval = match &reranker {
        Some(r) => retrieval.with_reranker(Box::new(r.clone())),
        None => retrieval,
    };
    let passage_search = PassageSearch::new(
        Arc::clone(&shared_store),
        Arc::clone(&passage_index),
        Arc::clone(&passage_embed),
        reranker,
    );
    let passage_job = PassageSync {
        store: (*shared_store).clone(),
        embed: passage_embed,
        index: passage_index,
    };

    // R9-12：启动预热（bind 前；只读 1 次 `vector_search_dense(q0, k=10)`；fail-open——
    // 快照缺/解码失败/空库/引擎报错 → 只打日志、继续启动）。
    let warm_outcome = warm::warm_vector_search(&shared_store, &warm::default_corpus_path());
    warm::log_outcome(&warm_outcome, ef_search);
    let server = Server::bind(&api.host, api.port)
        .map_err(|e| format!("bind {}:{} failed: {e}", api.host, api.port))?;
    let addr = server
        .local_addr()
        .map_err(|e| format!("local_addr failed: {e}"))?;

    signal::install();
    // A2A 路由挂在主端口：密钥启动时读一次；AgentCard 用真实地址与版本。
    let a2a_key = std::env::var("A2A_API_KEY").ok().filter(|k| !k.is_empty());
    if a2a_key.is_none() {
        eprintln!("shm-server a2a: A2A_API_KEY not set, /memory/* relies on main auth only");
    }
    shm_http::a2a_gateway::init(shm_http::a2a_gateway::A2aConfig {
        api_key: a2a_key,
        url: format!("http://{addr}"),
        version: shm_http::VERSION.to_string(),
    });
    // R9-6 P2：worker/队列配置校验日志（env 原值 → 合法域 1..=64 / 越界回退 4；queue 0=auto）。
    if let Some(raw_workers) = env.get("SHM_API__WORKERS") {
        let parsed = shm_server::config::parse_workers(Some(raw_workers.as_str()));
        eprintln!(
            "shm-server config: SHM_API__WORKERS={raw_workers:?} -> workers={parsed} \
             (valid 1..=64; out-of-range/invalid falls back to 4)"
        );
    }
    if let Some(raw_queue) = env.get("SHM_API__REQUEST_QUEUE") {
        let parsed = shm_server::config::parse_request_queue(Some(raw_queue.as_str()));
        eprintln!(
            "shm-server config: SHM_API__REQUEST_QUEUE={raw_queue:?} -> request_queue={parsed} \
             (0 = auto workers*256; positive = fixed capacity)"
        );
    }
    println!(
        "shm-server listening on {addr} (log_level={}, cors_origins={}, workers={}, request_queue={})",
        api.log_level,
        api.cors_origins.len(),
        api.workers,
        if api.request_queue == 0 {
            format!("auto({})", api.workers * 256)
        } else {
            api.request_queue.to_string()
        }
    );
    // P5：三项覆盖参数只读记录、不实现（D2）。
    eprintln!(
        "shm-server dream: idle_timeout_seconds={} accum_threshold={} min_interval_seconds={} \
         (recorded-only: max_dream_duration_seconds={max_duration:?}, \
         cpu_affinity_low_priority={cpu_affinity:?}, memory_limit_mb={memory_limit:?})",
        dream_cfg.idle_timeout_seconds, dream_cfg.accum_threshold, dream_cfg.min_interval_seconds
    );
    let _ = std::io::Write::flush(&mut std::io::stdout());

    // R6：共享 dream 快照（调度线程写 ↔ AppContext `/health` 读）。
    // R8W-3：共享 dream 数据源（`OverGraphDreamDataSource` 替换 `EmptyDreamDataSource`）。
    // R9-4：生产 spawner = 可 join 追踪器（`DreamBackground`），收尾按序 join 后再 close。
    let background = DreamBackground::new();
    // R9-5：dream 生命周期状态落文件侧车（`data/dream_state.json`；重启后 health 连续）。
    let shared = DreamShared::new(scheduler::system_now())
        .with_state_file(data_dir.join("dream_state.json"))
        .with_source(Arc::clone(&dream_source))
        .with_spawner(background.spawner());
    let shared = if scheduler::dream_llm_summary_from(&config) {
        let client = shm_server::llm_fact::build_client();
        if client.has_api_key() {
            eprintln!("shm-server llm: dream summaries enabled");
            shared.with_summarizer(Arc::new(shm_server::llm_summary::LlmSummarizer::new(
                client,
            )))
        } else {
            eprintln!("shm-server llm: dream summaries disabled (DEEPSEEK_API_KEY not set)");
            shared
        }
    } else {
        shared
    };
    // R9-1：后台 flush 线程（共享 `store.clone()`；独立于 dream scheduler，互不共享状态）。
    let flush_handle = spawn_flush_scheduler_with_gate(
        flush_store,
        flush_counters,
        flush_cfg,
        FLUSH_TICK,
        Arc::clone(&now_fn),
        Some(write_gate),
    );
    let backfill_handle = spawn_backfill(backfill_job, backfill::INTERVAL, backfill::MAX_INTERVAL);
    let passages_handle = spawn_passages(passage_job, backfill::INTERVAL, backfill::MAX_INTERVAL);
    let _ = passages_thread.set(passages_handle.thread().clone());
    let runner = PipelineDreamRunner::new(Box::new(OverGraphDreamDataSource::new(
        scheduler_dream_store,
    )));
    let scheduler_handle = spawn_scheduler(
        shared.clone(),
        dream_cfg,
        SCHEDULER_TICK,
        now_fn,
        Box::new(match dedupe {
            Some(f) => runner.with_after_run(f),
            None => runner,
        }),
    );

    let env = process_env_with_dev_mode();
    let mut http_cfg = shm_server::http::build_http_config(&env);
    // R9-6 P2：worker/队列数取 `api.workers` / `api.request_queue`（YAML + `SHM_API__WORKERS`
    // 等 env 覆盖后统一经 `api()` 校验：1..=64 越界回退 4；request_queue 0=auto）。
    http_cfg.workers = api.workers;
    http_cfg.request_queue = api.request_queue;
    http_cfg.origin = shm_http::OriginPolicy {
        loopback_only: shm_http::middleware::is_loopback_host(&api.host),
        allowed: api.cors_origins,
    };
    let mut ctx = shm_server::http::build_context_with_sidecars(
        &http_cfg,
        Box::new(store_backend),
        Box::new(writer),
        Box::new(retrieval),
        shared.clone(),
        candidates,
        evidence,
    );
    ctx.passages = Some(Box::new(passage_search));
    ctx.usage = Some(shm_http::usage::UsageLog::new(
        data_dir.join("usage_log.jsonl"),
    ));
    // accept 循环结束（serve 返回）后按固定顺序收尾（R9-4 硬要求 2）：
    // ① dream 调度线程 stop_and_join（它持 store.clone()，idle dream 可能在跑）
    // ② join 显式 dream 后台 jobs（有界；SIGTERM 时若 dream 在跑，退出最多延后 ~22s，
    //    systemd `TimeoutStopSec` 90s 足够）
    // ③ flush 线程 stop_and_join
    // ④ 退出钩子 flush_close 恰一次（flush memtable → 新 segment + close 落盘）。
    // 所有后台线程 join 后才 close，close 后无线程再触碰 store。
    let result = server.serve_with_context(http_cfg, ctx, None);
    // R9-13：`llm.enabled=true` 时在 worker pool drain 完成后、`scheduler.stop_and_join` 之前
    // 关事实队列（事实写依赖 store，必须早于 close；默认关闭整步跳过）。
    if let Some(handle) = &fact_queue {
        handle.shutdown();
    }
    // 补录线程持 store 克隆，也必须先于 close 退出。
    backfill_handle.stop_and_join();
    passages_handle.stop_and_join();
    shared.begin_stop();
    shutdown_after_serve(scheduler_handle, &background, flush_handle, || {
        // R9-6：store 为 `Arc<OverGraphStore>`；全部后台线程与 `AppContext` 已 drop，
        // Arc 唯一引用 → `get_mut` 取原实例承担 `flush()/close()`（不靠克隆句柄 close，
        // 与 `store.rs` 文档「克隆句柄不得调用 close()」一致）。兜底：若仍有他引用，
        // 用克隆句柄 flush/close（共享同一 DatabaseEngine）。
        match Arc::get_mut(&mut shared_store) {
            Some(s) => {
                let _ = s.flush();
                let _ = s.close();
            }
            None => {
                let mut s = (*shared_store).clone();
                let _ = s.flush();
                let _ = s.close();
            }
        }
    });
    result.map_err(|e| format!("serve failed: {e}"))
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("shm-server: {msg}");
            ExitCode::FAILURE
        }
    }
}
