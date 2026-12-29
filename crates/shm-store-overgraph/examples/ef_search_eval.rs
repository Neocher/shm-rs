//! R9-12 `ef_search` 评测器（`scripts/eval_ef_search.py` 的 Rust 侧独立进程 harness）。
//!
//! 不进 verify.sh（数字随机器/二进制波动）；由 `scripts/eval_ef_search.py` 在 tmp 副本上
//! 每次 `--ef` 起一个**独立进程**调用。
//!
//! 两个子模式（CLI）：
//! - `--seed --db <dir> --corpus <json>`：新建 tmp DB（dense 512d / cosine），把
//!   `snapshots/vector_corpus.json` 的 64 条向量写为 `EpisodeNode`（key = `ids[i]`），
//!   `flush` + `close`，stdout 输出 `{"seeded": 64}`。
//! - `--db <dir> --corpus <json> --topk <json> --ef <n> [--k 10] [--hot 20]`：打开该 tmp DB，
//!   `with_ef_search(n)`，对 8 条 query 各测 1 次「冷」（本进程该 query 首次）+ `--hot` 次「热」，
//!   对比 `snapshots/vector_topk.json` 的冻结 top-10 算 `recall@10`，stdout 输出 JSON。
//!
//! 退出码：0 成功 / 2 用法 / 5 路径命中生产 `data/shm_overgraph_db`（硬拒，不打开）。

use std::collections::BTreeMap;
use std::path::Path;
use std::process::ExitCode;
use std::time::Instant;

use serde_json::{Value, json};
use shm_store::{NodeLabel, PropValue, Props, Query, Store};
use shm_store_overgraph::{DENSE_DIM, OverGraphStore};

const DEFAULT_K: usize = 10;
const DEFAULT_HOT: usize = 20;

// ─────────────────────────── 解析（serde_json，dev-dep） ───────────────────────────

fn decode_f32le_hex(hex: &str) -> Result<Vec<f32>, String> {
    let hex = hex.trim();
    if !hex.len().is_multiple_of(8) {
        return Err(format!("hex length {} is not a multiple of 8", hex.len()));
    }
    let bytes = hex.as_bytes();
    let mut out = Vec::with_capacity(hex.len() / 8);
    let mut i = 0;
    while i < bytes.len() {
        let mut chunk = [0u8; 4];
        for (j, slot) in chunk.iter_mut().enumerate() {
            let hi = (bytes[i + j * 2] as char)
                .to_digit(16)
                .ok_or_else(|| format!("non-hex character at byte {}", i + j * 2))?;
            let lo = (bytes[i + j * 2 + 1] as char)
                .to_digit(16)
                .ok_or_else(|| format!("non-hex character at byte {}", i + j * 2 + 1))?;
            *slot = ((hi << 4) | lo) as u8;
        }
        out.push(f32::from_le_bytes(chunk));
        i += 8;
    }
    Ok(out)
}

struct Corpus {
    ids: Vec<String>,
    vectors: Vec<Vec<f32>>,
    /// `(qid, query_vector)`，按快照 `queries` 顺序。
    queries: Vec<(u64, Vec<f32>)>,
}

fn parse_corpus(text: &str) -> Result<Corpus, String> {
    let root: Value = serde_json::from_str(text).map_err(|e| format!("corpus json: {e}"))?;
    let ids: Vec<String> = root
        .get("ids")
        .and_then(Value::as_array)
        .ok_or("corpus.ids missing")?
        .iter()
        .map(|v| {
            v.as_str()
                .map(str::to_string)
                .ok_or("corpus.ids entry not string")
        })
        .collect::<Result<_, _>>()?;
    let raw_vectors = root
        .get("vectors")
        .and_then(Value::as_array)
        .ok_or("corpus.vectors missing")?;
    if raw_vectors.len() != ids.len() {
        return Err(format!(
            "corpus ids/vectors length mismatch: {} vs {}",
            ids.len(),
            raw_vectors.len()
        ));
    }
    let mut vectors = Vec::with_capacity(raw_vectors.len());
    for (i, v) in raw_vectors.iter().enumerate() {
        let hex = v
            .as_str()
            .ok_or_else(|| format!("corpus.vectors[{i}] not string"))?;
        let vec = decode_f32le_hex(hex)?;
        if vec.len() != DENSE_DIM {
            return Err(format!(
                "corpus.vectors[{i}] dim {} != {DENSE_DIM}",
                vec.len()
            ));
        }
        vectors.push(vec);
    }
    let raw_queries = root
        .get("queries")
        .and_then(Value::as_array)
        .ok_or("corpus.queries missing")?;
    let mut queries = Vec::with_capacity(raw_queries.len());
    for (i, q) in raw_queries.iter().enumerate() {
        let qid = q.get("qid").and_then(Value::as_u64).unwrap_or(i as u64);
        let hex = q
            .get("vector")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("corpus.queries[{i}].vector missing"))?;
        let vec = decode_f32le_hex(hex)?;
        if vec.len() != DENSE_DIM {
            return Err(format!(
                "corpus.queries[{i}] dim {} != {DENSE_DIM}",
                vec.len()
            ));
        }
        queries.push((qid, vec));
    }
    Ok(Corpus {
        ids,
        vectors,
        queries,
    })
}

/// `vector_topk.json` → `qid -> [key, ...]`（冻结 golden top-k 的 key 序列）。
fn parse_topk(text: &str) -> Result<BTreeMap<u64, Vec<String>>, String> {
    let root: Value = serde_json::from_str(text).map_err(|e| format!("topk json: {e}"))?;
    let raw = root
        .get("queries")
        .and_then(Value::as_array)
        .ok_or("topk.queries missing")?;
    let mut out = BTreeMap::new();
    for (i, q) in raw.iter().enumerate() {
        let qid = q.get("qid").and_then(Value::as_u64).unwrap_or(i as u64);
        let results = q
            .get("results")
            .and_then(Value::as_array)
            .ok_or_else(|| format!("topk.queries[{i}].results missing"))?;
        let mut keys = Vec::with_capacity(results.len());
        for r in results {
            let key = r
                .as_array()
                .and_then(|a| a.first())
                .and_then(Value::as_str)
                .ok_or_else(|| format!("topk.queries[{i}].results entry is not [key,score]"))?;
            keys.push(key.to_string());
        }
        out.insert(qid, keys);
    }
    Ok(out)
}

// ─────────────────────────── 统计 ───────────────────────────

fn round4(x: f64) -> f64 {
    (x * 10000.0).round() / 10000.0
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    let idx = (((sorted.len() - 1) as f64) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn summarize(mut vals: Vec<f64>) -> (f64, f64) {
    vals.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    (pct(&vals, 0.50), pct(&vals, 0.95))
}

// ─────────────────────────── 子模式 ───────────────────────────

fn seed(db: &Path, corpus: &Corpus) -> Result<usize, String> {
    let mut store = OverGraphStore::open_dense(db).map_err(|e| format!("open_dense: {e}"))?;
    for (id, v) in corpus.ids.iter().zip(&corpus.vectors) {
        let mut props = Props::new();
        props.insert("content".to_string(), PropValue::Str(id.clone()));
        store
            .execute(&Query::UpsertNode {
                label: NodeLabel::EpisodeNode,
                key: id.clone(),
                props,
                dense_vector: Some(v.clone()),
            })
            .map_err(|e| format!("UpsertNode {id}: {e}"))?;
    }
    store.flush().map_err(|e| format!("flush: {e}"))?;
    store.close().map_err(|e| format!("close: {e}"))?;
    Ok(corpus.ids.len())
}

struct Args {
    seed: bool,
    db: String,
    corpus: String,
    topk: String,
    ef: usize,
    k: usize,
    hot: usize,
}

fn parse_args(argv: &[String]) -> Result<Args, String> {
    let mut a = Args {
        seed: false,
        db: String::new(),
        corpus: String::new(),
        topk: String::new(),
        ef: 64,
        k: DEFAULT_K,
        hot: DEFAULT_HOT,
    };
    let mut i = 0;
    while i < argv.len() {
        let need = |i: usize| -> Result<&String, String> {
            argv.get(i + 1)
                .ok_or_else(|| format!("missing value for {}", argv[i]))
        };
        match argv[i].as_str() {
            "--seed" => a.seed = true,
            "--db" => {
                a.db = need(i)?.clone();
                i += 1;
            }
            "--corpus" => {
                a.corpus = need(i)?.clone();
                i += 1;
            }
            "--topk" => {
                a.topk = need(i)?.clone();
                i += 1;
            }
            "--ef" => {
                a.ef = need(i)?.parse().map_err(|_| "invalid --ef".to_string())?;
                i += 1;
            }
            "--k" => {
                a.k = need(i)?.parse().map_err(|_| "invalid --k".to_string())?;
                i += 1;
            }
            "--hot" => {
                a.hot = need(i)?.parse().map_err(|_| "invalid --hot".to_string())?;
                i += 1;
            }
            other => return Err(format!("unknown arg {other}")),
        }
        i += 1;
    }
    if a.db.is_empty() || a.corpus.is_empty() {
        return Err("--db and --corpus are required".to_string());
    }
    if !a.seed && a.topk.is_empty() {
        return Err("--topk is required unless --seed".to_string());
    }
    Ok(a)
}

fn run_search(a: &Args) -> Result<Value, String> {
    let corpus = parse_corpus(
        &std::fs::read_to_string(&a.corpus).map_err(|e| format!("read corpus: {e}"))?,
    )?;
    let golden =
        parse_topk(&std::fs::read_to_string(&a.topk).map_err(|e| format!("read topk: {e}"))?)?;
    let store = OverGraphStore::open_dense(Path::new(&a.db))
        .map_err(|e| format!("open_dense: {e}"))?
        .with_ef_search(a.ef);

    let mut per_query: Vec<Value> = Vec::with_capacity(corpus.queries.len());
    let mut cold_all: Vec<f64> = Vec::with_capacity(corpus.queries.len());
    let mut hot_all: Vec<f64> = Vec::with_capacity(corpus.queries.len() * a.hot);
    let mut recall_sum = 0.0f64;

    for (qid, qvec) in &corpus.queries {
        // 冷：本进程该 query 首次调用（fresh process 的第一次 search，含页缓存/图冷启动）。
        let t0 = Instant::now();
        let hits = store
            .vector_search_dense(qvec, a.k, None)
            .map_err(|e| format!("vector_search_dense qid={qid}: {e}"))?;
        let cold_ms = t0.elapsed().as_secs_f64() * 1000.0;
        cold_all.push(cold_ms);

        let got: Vec<String> = hits.iter().map(|(k, _)| k.clone()).collect();
        let gold = golden
            .get(qid)
            .ok_or_else(|| format!("golden missing qid={qid}"))?;
        let hit = gold.iter().filter(|g| got.contains(g)).count();
        let recall = if gold.is_empty() {
            0.0
        } else {
            hit as f64 / gold.len() as f64
        };
        recall_sum += recall;

        let mut hot: Vec<f64> = Vec::with_capacity(a.hot);
        for _ in 0..a.hot {
            let t = Instant::now();
            let h = store
                .vector_search_dense(qvec, a.k, None)
                .map_err(|e| format!("hot vector_search_dense qid={qid}: {e}"))?;
            hot.push(t.elapsed().as_secs_f64() * 1000.0);
            std::hint::black_box(&h);
        }
        hot_all.extend_from_slice(&hot);
        let (hot_p50, hot_p95) = summarize(hot);
        per_query.push(json!({
            "qid": qid,
            "recall_at_10": round4(recall),
            "hits": got.len(),
            "cold_ms": round4(cold_ms),
            "hot_p50_ms": round4(hot_p50),
            "hot_p95_ms": round4(hot_p95),
        }));
    }

    let (cold_p50, cold_p95) = summarize(cold_all);
    let (hot_p50, hot_p95) = summarize(hot_all);
    let n = corpus.queries.len();
    Ok(json!({
        "ef_search": a.ef,
        "k": a.k,
        "query_count": n,
        "hot_iters": a.hot,
        "recall_at_10": round4(if n == 0 { 0.0 } else { recall_sum / n as f64 }),
        "cold_p50_ms": round4(cold_p50),
        "cold_p95_ms": round4(cold_p95),
        "hot_p50_ms": round4(hot_p50),
        "hot_p95_ms": round4(hot_p95),
        "per_query": per_query,
    }))
}

fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let a = match parse_args(&argv) {
        Ok(a) => a,
        Err(e) => {
            eprintln!(
                "usage: ef_search_eval --seed|--ef <n> --db <dir> --corpus <json> [--topk <json>] [--k 10] [--hot 20]"
            );
            eprintln!("error: {e}");
            return ExitCode::from(2);
        }
    };
    let db = Path::new(&a.db);
    if shm_store_overgraph::is_production_path(db) {
        eprintln!("refuse: 生产 data/ 路径 {}，拒绝打开", db.display());
        return ExitCode::from(5);
    }
    if a.seed {
        let corpus = match std::fs::read_to_string(&a.corpus)
            .map_err(|e| format!("read corpus: {e}"))
            .and_then(|t| parse_corpus(&t))
        {
            Ok(c) => c,
            Err(e) => {
                eprintln!("seed failed: {e}");
                return ExitCode::from(4);
            }
        };
        match seed(db, &corpus) {
            Ok(n) => {
                println!("{}", json!({ "seeded": n }));
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("seed failed: {e}");
                ExitCode::from(4)
            }
        }
    } else {
        match run_search(&a) {
            Ok(v) => {
                println!("{v}");
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("search failed: {e}");
                ExitCode::from(4)
            }
        }
    }
}
