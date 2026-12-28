//! OverGraph Rust↔Python 读写对拍断言（TASK-20261228-03，design §E #1–#10）。
//!
//! 读 golden（`fixtures/overgraph_parity.json`，Python 侧真值 + fingerprint），开同一份
//! 生产库副本，用 Rust `overgraph` crate 重算三面（标签计数 / 抽样节点·边 / 向量 top-k），
//! 逐面断言 == golden 的 python 值。夹具缺失 → 响亮 skip；fingerprint 不符 → FAIL。
//!
//! 关键语义（与 examples/overgraph_parity.rs 一致）：
//! - 只 open 一次，读完即 drop（不调 close()）——close 会 flush 改写副本 manifest，
//!   破坏 pristine 与重跑确定性；drop 不 flush。
//! - `DbOptions::default()` 的 `dense_vector: None` 会从 manifest 读回持久化的
//!   `dense_vector` 配置（{dimension:512, metric:Cosine, hnsw:{m:16, ef_construction:200}}）。
//! - `ef_search` 两侧显式同一常量 128（P2 锁定，避免默认漂移）。
//! - label_filter 两侧都不传（None）；edge_uniqueness 两侧一致（default false == Python False）。

use overgraph::{
    DatabaseEngine, DbOptions, PageRequest, VectorHit, VectorSearchMode, VectorSearchRequest,
};
use std::fs;
use std::path::{Path, PathBuf};

// 两侧显式锁定的检索参数（design P2 / 孔明核实事实 #4）。
const EF_SEARCH: usize = 128;

// ─────────────────────────── 最小 JSON 解析（stdlib-only，shm-store 无 serde_json） ───────────────────────────

#[derive(Debug, Clone)]
enum J {
    Null,
    Bool,
    Num(f64),
    Str(String),
    Obj(Vec<(String, J)>),
    Arr(Vec<J>),
}

impl J {
    fn get(&self, key: &str) -> Option<&J> {
        match self {
            J::Obj(kvs) => kvs.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }
    fn as_str(&self) -> &str {
        match self {
            J::Str(s) => s,
            other => panic!("expected string, got {other:?}"),
        }
    }
    fn as_f64(&self) -> f64 {
        match self {
            J::Num(n) => *n,
            other => panic!("expected number, got {other:?}"),
        }
    }
    fn as_usize(&self) -> usize {
        match self {
            J::Num(n) => *n as usize,
            other => panic!("expected number, got {other:?}"),
        }
    }
    fn is_null(&self) -> bool {
        matches!(self, J::Null)
    }
    fn arr(&self) -> &[J] {
        match self {
            J::Arr(a) => a,
            other => panic!("expected array, got {other:?}"),
        }
    }
    fn obj(&self) -> &[(String, J)] {
        match self {
            J::Obj(kvs) => kvs,
            other => panic!("expected object, got {other:?}"),
        }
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
                b'b' => out.push('\u{8}'),
                b'f' => out.push('\u{c}'),
                b'/' => out.push('/'),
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

fn parse_arr(b: &[u8], i: &mut usize) -> J {
    assert_eq!(b[*i], b'[');
    *i += 1;
    let mut items = Vec::new();
    skip_ws(b, i);
    if b[*i] == b']' {
        *i += 1;
        return J::Arr(items);
    }
    loop {
        skip_ws(b, i);
        items.push(parse_value(b, i));
        skip_ws(b, i);
        match b[*i] {
            b',' => *i += 1,
            b']' => {
                *i += 1;
                return J::Arr(items);
            }
            o => panic!("bad arr sep {o}"),
        }
    }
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
        b'[' => parse_arr(b, i),
        b'"' => J::Str(parse_str(b, i)),
        b't' => {
            assert_eq!(&b[*i..*i + 4], b"true");
            *i += 4;
            J::Bool
        }
        b'f' => {
            assert_eq!(&b[*i..*i + 5], b"false");
            *i += 5;
            J::Bool
        }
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

fn golden_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("overgraph_parity.json")
}

// ─────────────────────────── Rust 侧重算 ───────────────────────────

fn sorted_labels(labels: &[overgraph::NodeLabelInfo]) -> Vec<String> {
    let mut v: Vec<String> = labels.iter().map(|l| l.label.clone()).collect();
    v.sort();
    v
}

fn sorted_edge_labels(labels: &[overgraph::EdgeLabelInfo]) -> Vec<String> {
    let mut v: Vec<String> = labels.iter().map(|l| l.label.clone()).collect();
    v.sort();
    v
}

/// f32le hex → Vec<f32>（与 capture 脚本 `struct.pack("<512f")` 对齐）。
fn decode_query_hex(hex: &str) -> Vec<f32> {
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex byte"))
        .collect::<Vec<u8>>();
    bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|c| f32::from_le_bytes(*c))
        .collect()
}

fn node_keys_per_label(db: &DatabaseEngine, label: &str, limit: usize) -> Vec<String> {
    let page = db
        .get_nodes_by_labels_paged(
            label,
            &PageRequest {
                limit: Some(limit),
                after: None,
            },
        )
        .expect("get_nodes_by_labels_paged");
    let mut keys: Vec<String> = page.items.iter().map(|n| n.key.clone()).collect();
    keys.sort();
    keys
}

/// 边三元组（from_key, to_key）排序后返回；端点节点缺失（删除）则跳过。
fn edge_triples_per_label(db: &DatabaseEngine, label: &str, limit: usize) -> Vec<(String, String)> {
    let page = db
        .get_edges_by_label_paged(
            label,
            &PageRequest {
                limit: Some(limit),
                after: None,
            },
        )
        .expect("get_edges_by_label_paged");
    let mut triples: Vec<(String, String)> = Vec::new();
    for e in &page.items {
        let from_key = match db.get_node(e.from) {
            Ok(Some(n)) => n.key,
            _ => continue, // 端点缺失 → 跳过（两侧一致）
        };
        let to_key = match db.get_node(e.to) {
            Ok(Some(n)) => n.key,
            _ => continue,
        };
        triples.push((from_key, to_key));
    }
    triples.sort();
    triples
}

fn topk(db: &DatabaseEngine, query: Vec<f32>, k: usize) -> Vec<VectorHit> {
    db.vector_search(&VectorSearchRequest {
        mode: VectorSearchMode::Dense,
        dense_query: Some(query),
        sparse_query: None,
        k,
        label_filter: None,
        ef_search: Some(EF_SEARCH),
        scope: None,
        dense_weight: None,
        sparse_weight: None,
        fusion_mode: None,
    })
    .expect("vector_search")
}

// ─────────────────────────── 测试 ───────────────────────────

#[test]
fn overgraph_parity_matches_python_golden() {
    let root = fixture_root();
    let db_dir = root.join("shm_overgraph_db");
    let manifest_path = root.join("prod_fixture_manifest.json");
    let golden_fp = golden_path();

    // #1 夹具或 golden 缺失 → 响亮 skip（cargo test 仍绿，CI 无生产库不 flaky）。
    if !db_dir.join("manifest.current").is_file() || !manifest_path.is_file() {
        eprintln!(
            "SKIP: 生产库副本夹具缺失（{} 或 {}），跳过 overgraph_parity 断言。\
             先跑 `python3 scripts/capture_prod_fixture.py` 生成。",
            db_dir.display(),
            manifest_path.display()
        );
        return;
    }
    if !golden_fp.is_file() {
        eprintln!(
            "SKIP: 对拍 golden 缺失（{}），跳过 overgraph_parity 断言。\
             先跑 `python3 scripts/capture_overgraph_parity.py` 生成。",
            golden_fp.display()
        );
        return;
    }

    // #10 全文确定性：captured_at 必须为 null（无墙钟，逐字节可复现）。
    let golden_text = fs::read_to_string(&golden_fp).expect("read golden");
    let gj = parse(&golden_text);
    assert!(
        gj.get("captured_at").map(|v| v.is_null()).unwrap_or(false),
        "golden.captured_at 必须为 null（hermetic/无墙钟）"
    );

    let manifest_text = fs::read_to_string(&manifest_path).expect("read manifest");
    let mj = parse(&manifest_text);

    // #2 fingerprint 闸：golden 记录的 fingerprint 必须 == 当前夹具 manifest。
    let golden_fp_obj = gj.get("fixture_fingerprint").expect("fixture_fingerprint");
    let golden_sha = golden_fp_obj
        .get("manifest_sha256")
        .expect("manifest_sha256")
        .as_str();
    let golden_nc = golden_fp_obj
        .get("node_count_open")
        .expect("node_count_open")
        .as_usize();
    let golden_ns = golden_fp_obj
        .get("node_count_segments")
        .expect("node_count_segments")
        .as_usize();
    let cur_sha = mj
        .get("source_manifest_sha256")
        .expect("source_manifest_sha256")
        .as_str();
    let cur_nc = mj
        .get("node_count_open")
        .expect("node_count_open")
        .as_usize();
    let cur_ns = mj
        .get("node_count_segments")
        .expect("node_count_segments")
        .as_usize();
    assert_eq!(
        golden_sha, cur_sha,
        "fingerprint.manifest_sha256 不符：golden={golden_sha} 当前={cur_sha}（夹具变了，重跑 capture + 重录 golden）"
    );
    assert_eq!(
        golden_nc, cur_nc,
        "fingerprint.node_count_open 不符：golden={golden_nc} 当前={cur_nc}"
    );
    assert_eq!(
        golden_ns, cur_ns,
        "fingerprint.node_count_segments 不符：golden={golden_ns} 当前={cur_ns}"
    );

    let ef_search = gj
        .get("ef_search")
        .map(|v| v.as_usize())
        .unwrap_or(EF_SEARCH);
    assert_eq!(
        ef_search, EF_SEARCH,
        "golden.ef_search 必须 == 锁定常量 {EF_SEARCH}"
    );

    // 打开副本（drop 不 flush，副本保持 pristine）。
    let db = DatabaseEngine::open(&db_dir, &DbOptions::default()).expect("open copy");

    let surfaces = gj.get("surfaces").expect("surfaces");
    let query_vectors = gj.get("query_vectors").expect("query_vectors").arr();
    let queries: Vec<(String, Vec<f32>)> = query_vectors
        .iter()
        .map(|qv| {
            (
                qv.get("qid").expect("qid").as_str().to_string(),
                decode_query_hex(qv.get("hex").expect("hex").as_str()),
            )
        })
        .collect();

    // #3/#4 标签计数：Rust 侧逐 label 精确 == golden python 值。
    let lc = surfaces.get("label_counts").expect("label_counts");
    let node_labels_json = lc.get("node_labels").expect("node_labels").obj();
    let edge_labels_json = lc.get("edge_labels").expect("edge_labels").obj();
    // 标签集也必须逐位一致（Rust 侧 list_*_labels 排序后 == golden 的 label 键集）。
    let rust_node_labels = sorted_labels(&db.list_node_labels().expect("list_node_labels"));
    let golden_node_labels: Vec<String> = node_labels_json.iter().map(|(k, _)| k.clone()).collect();
    assert_eq!(
        rust_node_labels, golden_node_labels,
        "node label 集合不符（Rust 侧多/少 label）"
    );
    let rust_edge_labels = sorted_edge_labels(&db.list_edge_labels().expect("list_edge_labels"));
    let golden_edge_labels: Vec<String> = edge_labels_json.iter().map(|(k, _)| k.clone()).collect();
    assert_eq!(
        rust_edge_labels, golden_edge_labels,
        "edge label 集合不符（Rust 侧多/少 label）"
    );
    for (label, entry) in node_labels_json {
        let python_count = entry.get("python").expect("python").as_usize();
        let rust_count = db
            .count_nodes_by_labels(label.as_str())
            .expect("count_nodes_by_labels") as usize;
        assert_eq!(
            rust_count, python_count,
            "node label `{label}` 计数不符：rust={rust_count} python={python_count}"
        );
    }
    for (label, entry) in edge_labels_json {
        let python_count = entry.get("python").expect("python").as_usize();
        let rust_count = db
            .count_edges_by_label(label)
            .expect("count_edges_by_label") as usize;
        assert_eq!(
            rust_count, python_count,
            "edge label `{label}` 计数不符：rust={rust_count} python={python_count}"
        );
    }

    // #5/#6 抽样节点 key 集 / 边三元组集：排序后逐条精确相等。
    let sne = surfaces
        .get("sampled_nodes_edges")
        .expect("sampled_nodes_edges");
    let node_keys_json = sne.get("node_keys").expect("node_keys").obj();
    let edge_triples_json = sne.get("edge_triples").expect("edge_triples").obj();
    const SAMPLE_N: usize = 100;
    for (label, keys_json) in node_keys_json {
        let golden_keys: Vec<String> = keys_json
            .arr()
            .iter()
            .map(|k| k.as_str().to_string())
            .collect();
        let rust_keys = node_keys_per_label(&db, label, SAMPLE_N);
        assert_eq!(
            rust_keys, golden_keys,
            "node label `{label}` 抽样 key 集不符"
        );
    }
    for (label, triples_json) in edge_triples_json {
        let golden_triples: Vec<(String, String)> = triples_json
            .arr()
            .iter()
            .map(|t| {
                let a = t.arr();
                (a[0].as_str().to_string(), a[1].as_str().to_string())
            })
            .collect();
        let rust_triples = edge_triples_per_label(&db, label, SAMPLE_N);
        assert_eq!(
            rust_triples, golden_triples,
            "edge label `{label}` 抽样三元组集不符"
        );
    }

    // #7/#8 向量 top-k：node_id 顺序精确相等 + score 容差 ≤1e-6。
    let vt = surfaces.get("vector_topk").expect("vector_topk");
    let results = vt.get("results").expect("results").arr();
    assert_eq!(
        results.len(),
        queries.len(),
        "golden 结果数与 query 数不一致"
    );
    for r in results {
        let qid = r.get("qid").expect("qid").as_str();
        let k = r.get("k").expect("k").as_usize();
        let golden_ids: Vec<u64> = r
            .get("node_ids")
            .expect("node_ids")
            .arr()
            .iter()
            .map(|v| v.as_usize() as u64)
            .collect();
        let golden_scores: Vec<f64> = r
            .get("scores")
            .expect("scores")
            .arr()
            .iter()
            .map(|v| v.as_f64())
            .collect();
        let query = queries
            .iter()
            .find(|(q, _)| q == qid)
            .unwrap_or_else(|| panic!("query {qid} 未在 query_vectors 中"))
            .1
            .clone();
        let hits = topk(&db, query, k);
        let rust_ids: Vec<u64> = hits.iter().map(|h| h.node_id).collect();
        assert_eq!(
            rust_ids, golden_ids,
            "qid={qid} topk node_id 顺序不符：rust={rust_ids:?} python={golden_ids:?}"
        );
        assert_eq!(hits.len(), golden_scores.len(), "qid={qid} 命中数不符");
        for (idx, (h, &gs)) in hits.iter().zip(golden_scores.iter()).enumerate() {
            let delta = (h.score as f64 - gs).abs();
            assert!(
                delta <= 1e-6,
                "qid={qid} topk[{idx}] score 漂移：rust={} python={gs} delta={delta}",
                h.score
            );
        }
    }

    // #9 三面 verdict 均 `match`（golden 记 mismatch → 测试直接 FAIL）。
    for surface in ["label_counts", "sampled_nodes_edges", "vector_topk"] {
        let s = surfaces.get(surface).expect(surface);
        let verdict = s.get("verdict").expect("verdict").as_str();
        assert_eq!(
            verdict, "match",
            "surface `{surface}` verdict == {verdict}（非 match）——对拍发现真实分歧，不得标记为匹配"
        );
    }

    // 不调 close()：drop 不 flush，副本保持 pristine，重跑确定。
    drop(db);
}
