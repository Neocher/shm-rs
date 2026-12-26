//! vector_topk golden 对拍（TASK-20261226-03）。
//!
//! 独立 oracle：golden 由 `scripts/revector_topk.py` 的 Python 纯函数余弦 top-k 生成，
//! Rust `FlatVectorIndex`（26-02）读同一语料 + query，独立复现 → 真对拍（非自比）。
//!
//! - 只读 `snapshots/vector_corpus.json` 与 `snapshots/vector_topk.json`（不读 Python、
//!   不调被测实现当 oracle）。
//! - shm-store 无 serde_json dev-dep（零新外部 crate），故内嵌 stdlib-only 最小 JSON
//!   解析器（object/array/string/number/bool/null），只覆盖两个快照的实际形状。

use shm_store::{FlatVectorIndex, IndexError, VectorIndex};
use std::fs;
use std::path::PathBuf;

// ─────────────────────────── 最小 JSON 解析（stdlib-only） ───────────────────────────

#[derive(Debug, Clone)]
enum J {
    Null,
    Num(f64),
    Str(String),
    Arr(Vec<J>),
    Obj(Vec<(String, J)>),
}

impl J {
    fn get(&self, key: &str) -> &J {
        match self {
            J::Obj(kvs) => kvs
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v)
                .unwrap_or_else(|| panic!("JSON object missing key `{key}`")),
            _ => panic!("expected object for key `{key}`"),
        }
    }
    fn as_f64(&self) -> f64 {
        match self {
            J::Num(n) => *n,
            _ => panic!("expected number"),
        }
    }
    fn as_usize(&self) -> usize {
        self.as_f64() as usize
    }
    fn as_str(&self) -> &str {
        match self {
            J::Str(s) => s,
            _ => panic!("expected string"),
        }
    }
    fn as_arr(&self) -> &[J] {
        match self {
            J::Arr(a) => a,
            _ => panic!("expected array"),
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
                b'u' => {
                    let h = std::str::from_utf8(&b[*i + 1..*i + 5]).expect("\\uXXXX");
                    let c = u32::from_str_radix(h, 16).expect("hex");
                    out.push(char::from_u32(c).expect("valid codepoint"));
                    *i += 4;
                }
                o => panic!("bad escape byte {o}"),
            }
            *i += 1;
        } else {
            // 快照字符串全 ASCII（hex / vec_xxx / 元信息），单字节 push 安全。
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
    let s = std::str::from_utf8(&b[start..*i]).expect("number bytes");
    J::Num(s.parse::<f64>().expect("valid number"))
}

fn parse_value(b: &[u8], i: &mut usize) -> J {
    skip_ws(b, i);
    match b[*i] {
        b'{' => parse_obj(b, i),
        b'[' => parse_arr(b, i),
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
        items.push(parse_value(b, i));
        skip_ws(b, i);
        match b[*i] {
            b',' => *i += 1,
            b']' => {
                *i += 1;
                return J::Arr(items);
            }
            o => panic!("bad array sep byte {o}"),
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
            o => panic!("bad obj sep byte {o}"),
        }
    }
}

fn parse(s: &str) -> J {
    let b = s.as_bytes();
    let mut i = 0;
    let v = parse_value(b, &mut i);
    skip_ws(b, &mut i);
    assert_eq!(i, b.len(), "trailing content after JSON");
    v
}

// ─────────────────────────── 快照读取 + 解码 ───────────────────────────

fn snapshots_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../snapshots")
}

fn load(name: &str) -> J {
    let path = snapshots_dir().join(name);
    let text = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {name}: {e}"));
    parse(&text)
}

/// hex f32le（`struct.pack("<512f").hex()`）解码为 f32 向量。
fn decode_f32le(hex: &str) -> Vec<f32> {
    assert_eq!(hex.len() % 8, 0, "hex 长度须为 8 的倍数");
    let mut v = Vec::with_capacity(hex.len() / 8);
    for i in (0..hex.len()).step_by(8) {
        // hex 按内存字节序（小端）排列：u32::from_str_radix 是大端读取，须 swap_bytes。
        let u = u32::from_str_radix(&hex[i..i + 8], 16)
            .expect("valid hex")
            .swap_bytes();
        v.push(f32::from_bits(u));
    }
    v
}

fn norm(v: &[f32]) -> f64 {
    v.iter()
        .map(|&x| (x as f64) * (x as f64))
        .sum::<f64>()
        .sqrt()
}

/// Python `round(cos, 4)` 对齐：把 f32 余弦 round 到 4 位小数（f64 运算）。
fn round4(x: f32) -> f64 {
    ((x as f64) * 10000.0).round() / 10000.0
}

fn corpus_doc() -> J {
    load("vector_corpus.json")
}

fn topk_doc() -> J {
    load("vector_topk.json")
}

/// 灌入语料，返回 (索引, 语料 ids)。
fn build_index() -> (FlatVectorIndex, Vec<String>) {
    let c = corpus_doc();
    let dim = c.get("dim").as_usize();
    let ids: Vec<String> = c
        .get("ids")
        .as_arr()
        .iter()
        .map(|x| x.as_str().to_string())
        .collect();
    let vectors = c.get("vectors").as_arr();
    assert_eq!(ids.len(), vectors.len());

    let mut idx = FlatVectorIndex::new(dim);
    for (id, hex) in ids.iter().zip(vectors.iter()) {
        let v = decode_f32le(hex.as_str());
        idx.insert(id.clone(), &v).expect("corpus vector 可插入");
    }
    (idx, ids)
}

/// 读取 8 条 query 的原始 f32 向量（来自 vector_corpus.json 的 queries[].vector）。
fn query_vectors() -> Vec<Vec<f32>> {
    corpus_doc()
        .get("queries")
        .as_arr()
        .iter()
        .map(|q| decode_f32le(q.get("vector").as_str()))
        .collect()
}

/// 读取 8 条 query 的 golden results：`(id 序列, score 序列)`（来自 vector_topk.json）。
fn golden_results() -> Vec<(Vec<String>, Vec<f64>)> {
    topk_doc()
        .get("queries")
        .as_arr()
        .iter()
        .map(|q| {
            let mut ids = Vec::new();
            let mut scores = Vec::new();
            for r in q.get("results").as_arr() {
                let pair = r.as_arr();
                ids.push(pair[0].as_str().to_string());
                scores.push(pair[1].as_f64());
            }
            (ids, scores)
        })
        .collect()
}

// ─────────────────────────── A 组：语料/query 完整性 ───────────────────────────

#[test]
fn corpus_integrity() {
    let c = corpus_doc();
    assert_eq!(c.get("dim").as_usize(), 512);
    let count = c.get("count").as_usize();
    assert_eq!(count, 64);
    let ids = c.get("ids").as_arr();
    let vectors = c.get("vectors").as_arr();
    assert_eq!(ids.len(), count, "ids.len == count");
    assert_eq!(vectors.len(), count, "vectors.len == count");
    for (hex, id) in vectors.iter().zip(ids.iter()) {
        let v = decode_f32le(hex.as_str());
        assert_eq!(v.len(), 512, "corpus {} 应为 512 个 f32", id.as_str());
    }
    // queries 数量与 qid 0..8 一一对应。
    let queries = c.get("queries").as_arr();
    assert_eq!(queries.len(), 8);
    for (qid, q) in queries.iter().enumerate() {
        assert_eq!(q.get("qid").as_usize(), qid);
        assert_eq!(q.get("seed").as_usize(), 42 + qid);
        assert_eq!(decode_f32le(q.get("vector").as_str()).len(), 512);
    }
}

#[test]
fn corpus_unit_norm() {
    let c = corpus_doc();
    for hex in c.get("vectors").as_arr() {
        let v = decode_f32le(hex.as_str());
        let n = norm(&v);
        assert!((n - 1.0).abs() <= 1e-6, "corpus 向量范数 {n} 偏离 1");
    }
}

#[test]
fn query_unit_norm() {
    for v in query_vectors() {
        let n = norm(&v);
        assert!((n - 1.0).abs() <= 1e-6, "query 范数 {n} 偏离 1");
    }
}

#[test]
fn tie_break_id_ascending() {
    // 两个相同向量 → cosine 全等 → 排序按 id 字典序升序（非插入序）。
    let dim = 512;
    let mut idx = FlatVectorIndex::new(dim);
    let mut e0 = vec![0.0f32; dim];
    e0[0] = 1.0;
    // 故意以逆字典序插入，验证 sort 会按 id 升序重排。
    idx.insert("vec_zzz".to_string(), &e0).unwrap();
    idx.insert("vec_aaa".to_string(), &e0).unwrap();
    idx.insert("vec_mmm".to_string(), &e0).unwrap();

    let hits = idx.search(&e0, 3).expect("search ok");
    let ids: Vec<&str> = hits.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(ids, vec!["vec_aaa", "vec_mmm", "vec_zzz"]);
    // cosine 全等（都为 1.0）。
    for (_, s) in &hits {
        assert!((*s - 1.0).abs() <= 1e-6, "cos 应为 1.0，得 {s}");
    }
}

// ─────────────────────────── B 组：Rust 对拍 golden ───────────────────────────

#[test]
fn golden_id_sequence_matches() {
    let (idx, _) = build_index();
    let queries = query_vectors();
    let golden = golden_results();
    assert_eq!(queries.len(), golden.len());
    for (q, (g_ids, _)) in queries.iter().zip(golden.iter()) {
        let hits = idx.search(q, 10).expect("search ok");
        let ids: Vec<String> = hits.iter().map(|(id, _)| id.clone()).collect();
        assert_eq!(ids, *g_ids, "id 序列须逐位 == golden");
    }
}

#[test]
fn golden_score_matches() {
    let (idx, _) = build_index();
    let queries = query_vectors();
    let golden = golden_results();
    for (q, (_, g_scores)) in queries.iter().zip(golden.iter()) {
        let hits = idx.search(q, 10).expect("search ok");
        assert_eq!(hits.len(), g_scores.len());
        for ((_, s), g) in hits.iter().zip(g_scores.iter()) {
            let r = round4(*s);
            assert!(
                (r - g).abs() <= 1e-6,
                "round4 后 score {r} 偏离 golden {g} 超 1e-6"
            );
        }
    }
}

#[test]
fn search_deterministic() {
    let (idx, _) = build_index();
    let q = &query_vectors()[0];
    let first = idx.search(q, 10).expect("search ok");
    for _ in 0..100 {
        let again = idx.search(q, 10).expect("search ok");
        assert_eq!(again.len(), first.len());
        for (a, b) in again.iter().zip(first.iter()) {
            assert_eq!(a.0, b.0, "id 确定性");
            assert_eq!(a.1.to_bits(), b.1.to_bits(), "score 逐位确定性");
        }
    }
}

#[test]
fn dimension_mismatch_errors() {
    let (idx, _) = build_index();
    let bad = vec![0.0f32; 511];
    match idx.search(&bad, 10) {
        Err(IndexError::DimensionMismatch { expected, got }) => {
            assert_eq!(expected, 512);
            assert_eq!(got, 511);
        }
        other => panic!("应 Err(DimensionMismatch)，得 {other:?}"),
    }
}
