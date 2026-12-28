//! OverGraph 只读副本自检测量器（TASK-20261228-01 捕获脚本的 Rust 侧辅助）。
//!
//! `scripts/capture_prod_fixture.py` 通过 `cargo run --example measure_overgraph -- <db_dir>`
//! 调用本二进制，读取 `DatabaseEngine::open` 后的 `node_count()`（含 WAL 重放）与
//! `load_manifest_readonly` 的 segments 求和，输出到 stdout 供捕获脚本解析。
//!
//! 关键语义（与 tests/prod_fixture.rs 完全一致，保证 `node_count_open` 可复现）：
//! - 只 open 一次，读完即 `drop`（**不调 close()**）——`close()` 会 flush memtable，
//!   改写副本 manifest（4→5 segments）并改变 node_count，破坏副本 pristine 状态；
//!   `drop` 走 best-effort shutdown，不 flush，副本保持 pristine。
//! - `node_count()` 是 overgraph 的「近似 live 计数」（memtable + segments - tombstones），
//!   与 Python 绑定 `count_nodes_by_labels` 求和（准确 per-label 计数）**不同口径**，
//!   故捕获必须走本 Rust 侧，不能用 Python 绑定测量 node_count_open。

use overgraph::{DatabaseEngine, DbOptions};
use std::path::PathBuf;
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 2 {
        eprintln!("usage: measure_overgraph <db_dir>");
        return ExitCode::from(2);
    }
    let db_dir = PathBuf::from(&args[1]);

    // 打开副本（create_if_missing:true 默认；副本内变化可接受，但 drop 不 flush）。
    let db = match DatabaseEngine::open(&db_dir, &DbOptions::default()) {
        Ok(db) => db,
        Err(e) => {
            eprintln!("measure_open_failed: {e}");
            return ExitCode::from(3);
        }
    };

    let node_count = match db.node_count() {
        Ok(n) => n,
        Err(e) => {
            eprintln!("measure_node_count_failed: {e}");
            return ExitCode::from(3);
        }
    };

    let readonly_sum = match overgraph::manifest::load_manifest_readonly(&db_dir) {
        Ok(Some(m)) => m.segments.iter().map(|s| s.node_count).sum::<u64>(),
        Ok(None) => {
            eprintln!("measure_manifest_missing");
            return ExitCode::from(3);
        }
        Err(e) => {
            eprintln!("measure_manifest_failed: {e}");
            return ExitCode::from(3);
        }
    };

    // 机器可解析输出（capture 脚本 grep `node_count=` / `readonly_sum=`）。
    println!("node_count={node_count}");
    println!("readonly_sum={readonly_sum}");

    // 不调 close()：drop 不 flush，副本保持 pristine。
    drop(db);
    ExitCode::SUCCESS
}
