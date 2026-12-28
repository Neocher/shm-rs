//! 生产库只读副本夹具断言（TASK-20261228-01，design §3 #1–#6）。
//!
//! 打开 `target/fixtures/shm_overgraph_db/` 副本（`SHM_FIXTURE_DIR` 覆盖），断言
//! `DatabaseEngine::node_count()` == 捕获时实测记录（node_count_open）且 > 0，并做
//! 只读佐证（manifest segments 求和 == node_count_segments）与「只碰副本、不碰生产」。
//!
//! 关键语义（与 examples/measure_overgraph.rs 一致）：
//! - 只 open 一次，读完即 drop（**不调 close()**）——close 会 flush WAL 改写副本
//!   manifest，破坏 pristine 与重跑确定性；drop 不 flush。
//! - node_count() 是 overgraph 的「近似 live 计数」（含 WAL 重放 + 跨源重复），
//!   与 load_manifest_readonly 的 segments 原始求和是不同口径（§8 漂移表）。

use overgraph::{DatabaseEngine, DbOptions};
use std::fs;
use std::path::{Path, PathBuf};

// ─────────────────────────── 最小 JSON 解析（stdlib-only，shm-store 无 serde_json） ───────────────────────────

#[derive(Debug, Clone)]
enum J {
    Null,
    Num(f64),
    Str(String),
    Obj(Vec<(String, J)>),
}

impl J {
    fn get(&self, key: &str) -> Option<&J> {
        match self {
            J::Obj(kvs) => kvs.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }
    fn as_usize(&self) -> usize {
        match self {
            J::Num(n) => *n as usize,
            _ => panic!("expected number, got {self:?}"),
        }
    }
    fn as_str(&self) -> &str {
        match self {
            J::Str(s) => s,
            _ => panic!("expected string"),
        }
    }
    fn is_null(&self) -> bool {
        matches!(self, J::Null)
    }
}

fn skip_ws(b: &[u8], i: &mut usize) {
    while *i < b.len() && matches!(b[*i], b' ' | b'\t' | b'\n' | b'\r') {
        *i += 1;
    }
}

fn parse_str(b: &[u8], i: &mut usize) -> String {
    assert_eq!(b[*i], b'"');
    *i += 1;
    let mut out = String::new();
    while *i < b.len() && b[*i] != b'"' {
        if b[*i] == b'\\' {
            *i += 1;
            match b[*i] {
                b'"' => out.push('"'),
                b'\\' => out.push('\\'),
                b'n' => out.push('\n'),
                b'r' => out.push('\r'),
                b't' => out.push('\t'),
                b'u' => {
                    let h = std::str::from_utf8(&b[*i + 1..*i + 5]).expect("\\uXXXX");
                    let c = u32::from_str_radix(h, 16).expect("hex");
                    out.push(char::from_u32(c).expect("codepoint"));
                    *i += 4;
                }
                o => panic!("bad escape {o}"),
            }
            *i += 1;
        } else {
            out.push(b[*i] as char);
            *i += 1;
        }
    }
    assert_eq!(b[*i], b'"');
    *i += 1;
    out
}

fn parse_num(b: &[u8], i: &mut usize) -> J {
    let start = *i;
    if b[*i] == b'-' {
        *i += 1;
    }
    while *i < b.len() && b[*i].is_ascii_digit() {
        *i += 1;
    }
    if *i < b.len() && b[*i] == b'.' {
        *i += 1;
        while *i < b.len() && b[*i].is_ascii_digit() {
            *i += 1;
        }
    }
    if *i < b.len() && matches!(b[*i], b'e' | b'E') {
        *i += 1;
        if *i < b.len() && matches!(b[*i], b'+' | b'-') {
            *i += 1;
        }
        while *i < b.len() && b[*i].is_ascii_digit() {
            *i += 1;
        }
    }
    let s = std::str::from_utf8(&b[start..*i]).expect("number");
    J::Num(s.parse::<f64>().expect("valid number"))
}

fn parse_obj(b: &[u8], i: &mut usize) -> J {
    assert_eq!(b[*i], b'{');
    *i += 1;
    let mut kvs = Vec::new();
    skip_ws(b, i);
    if b[*i] == b'}' {
        *i += 1;
        return J::Obj(kvs);
    }
    loop {
        skip_ws(b, i);
        let k = parse_str(b, i);
        skip_ws(b, i);
        assert_eq!(b[*i], b':');
        *i += 1;
        let v = parse_value(b, i);
        kvs.push((k, v));
        skip_ws(b, i);
        match b[*i] {
            b',' => *i += 1,
            b'}' => {
                *i += 1;
                return J::Obj(kvs);
            }
            o => panic!("bad obj sep {o}"),
        }
    }
}

fn parse_value(b: &[u8], i: &mut usize) -> J {
    skip_ws(b, i);
    match b[*i] {
        b'{' => parse_obj(b, i),
        b'"' => J::Str(parse_str(b, i)),
        b'n' => {
            assert_eq!(&b[*i..*i + 4], b"null");
            *i += 4;
            J::Null
        }
        c if c.is_ascii_digit() || c == b'-' => parse_num(b, i),
        o => panic!("unexpected byte {o} at {i}"),
    }
}

fn parse(s: &str) -> J {
    let b = s.as_bytes();
    let mut i = 0;
    let v = parse_value(b, &mut i);
    skip_ws(b, &mut i);
    assert_eq!(i, b.len(), "trailing content");
    v
}

// ─────────────────────────── 路径解析 ───────────────────────────

fn fixture_root() -> PathBuf {
    if let Ok(dir) = std::env::var("SHM_FIXTURE_DIR") {
        return PathBuf::from(dir);
    }
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("target")
        .join("fixtures")
}

// ─────────────────────────── 测试 ───────────────────────────

#[test]
fn prod_fixture_opens_copy_and_matches_manifest() {
    let root = fixture_root();
    let db_dir = root.join("shm_overgraph_db");
    let manifest_path = root.join("prod_fixture_manifest.json");

    // #1 夹具缺失 → 响亮 skip（cargo test 仍绿，CI 无生产库不 flaky）。
    if !db_dir.join("manifest.current").is_file() || !manifest_path.is_file() {
        eprintln!(
            "SKIP: 生产库副本夹具缺失（{} 或 {}），跳过 prod_fixture 断言。\
             先跑 `python3 scripts/capture_prod_fixture.py` 生成。",
            db_dir.display(),
            manifest_path.display()
        );
        return;
    }

    let manifest_text = fs::read_to_string(&manifest_path).expect("read manifest");
    let mj = parse(&manifest_text);
    let node_count_open = mj
        .get("node_count_open")
        .expect("node_count_open")
        .as_usize();
    let node_count_segments = mj
        .get("node_count_segments")
        .expect("node_count_segments")
        .as_usize();
    let source_path = mj
        .get("source_path")
        .expect("source_path")
        .as_str()
        .to_string();

    // #6 部分：copied_at 必须为 null（无时钟依赖，逐字节确定）。
    assert!(
        mj.get("copied_at").map(|v| v.is_null()).unwrap_or(false),
        "manifest.copied_at 必须为 null（hermetic/无时钟）"
    );

    let production_db = PathBuf::from(&source_path);

    // #5 夹具路径前缀不得落在生产 data/shm_overgraph_db 下。
    let db_canon = db_dir.canonicalize().unwrap_or_else(|_| db_dir.clone());
    let prod_canon = production_db
        .canonicalize()
        .unwrap_or_else(|_| production_db.clone());
    assert_ne!(
        db_canon, prod_canon,
        "夹具路径 == 生产路径，禁止 open 生产库"
    );
    assert!(
        !db_canon.starts_with(&prod_canon),
        "夹具路径 {} 落在生产库 {} 下",
        db_canon.display(),
        prod_canon.display()
    );

    // #4 生产 manifest 在 open 前后不变（只读佐证：测试只 open 副本，不碰生产）。
    let prod_manifest = production_db.join("manifest.current");
    let prod_bytes_before = fs::read(&prod_manifest).expect("read production manifest (只读)");

    // #2 open 副本成功 + node_count == node_count_open 且 > 0。
    let db = DatabaseEngine::open(&db_dir, &DbOptions::default())
        .expect("open copy 成功（Result<Self, EngineError>）");
    let node_count = db.node_count().expect("node_count()?");
    assert!(node_count_open > 0, "manifest.node_count_open 必须 > 0");
    assert_eq!(
        node_count, node_count_open,
        "open.node_count() == manifest.node_count_open"
    );
    assert!(node_count > 0, "open.node_count() 必须 > 0");

    // #3 只读佐证：manifest segments 求和 == node_count_segments；且 ≤ open 值。
    let readonly = overgraph::manifest::load_manifest_readonly(&db_dir)
        .expect("load_manifest_readonly ok")
        .expect("manifest.current 存在");
    let readonly_sum: u64 = readonly.segments.iter().map(|s| s.node_count).sum();
    assert_eq!(
        readonly_sum as usize, node_count_segments,
        "readonly segments 求和 == manifest.node_count_segments"
    );
    // §8：WAL 重放下 open.node_count()（含 memtable）≥ readonly segments 求和。
    assert!(
        readonly_sum as usize <= node_count,
        "readonly segments 求和 {} ≤ open.node_count() {}",
        readonly_sum,
        node_count
    );

    let prod_bytes_after = fs::read(&prod_manifest).expect("read production manifest (只读)");
    assert_eq!(
        prod_bytes_before, prod_bytes_after,
        "open 副本不得改写生产 manifest（字节 before==after）"
    );

    // 不调 close()：drop 不 flush，副本保持 pristine，重跑确定。
    drop(db);
}
