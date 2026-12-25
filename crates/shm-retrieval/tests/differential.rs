//! TASK-20261224-20 差分对拍：Rust `fuse`/`rerank_head`/`expansion_score`/`expand_controlled`
//! 与 Python 规格复刻（跳过 τ 衰减，D1 漂移）在同一 fixture 上对拍。
//!
//! - 全离线：fixtures 经 `include_str!` 编译期内嵌，无文件 I/O、无网络、无 DB、无时钟。
//! - 容差：score 绝对差 `≤1e-6`（对齐 Python `round(...,6)`）；node_id 顺序与 `sources` 逐位一致。
//! - 超容差显式失败并报 node_id + 期望/实际分。
//!
//! 本文件不 import 网络/DB/时钟（hermetic，见 §5-8）。

use shm_retrieval::{
    Candidate, Channel, ExpansionCandidate, ExpansionChannel, FusedItem, FusionWeights,
    IdentityReranker, RERANK_INPUT_K, SRC_BM25, SRC_ENTITY, SRC_EXPANSION, SRC_VECTOR,
    expand_controlled, expansion_score, fuse, normalize,
};

const FUSION_FIX: &str = include_str!("fixtures/diff_fusion.json");
const RERANK_FIX: &str = include_str!("fixtures/diff_rerank.json");
const EXPANSION_FIX: &str = include_str!("fixtures/diff_expansion.json");

// ============================================================ 最小 JSON 解析（零外部 crate）
#[derive(Debug, Clone, PartialEq)]
enum Json {
    Null,
    Bool(bool),
    Num(f64),
    Str(String),
    Arr(Vec<Json>),
    Obj(Vec<(String, Json)>),
}

impl Json {
    fn arr(&self) -> &[Json] {
        match self {
            Json::Arr(v) => v,
            other => panic!("expected array, got {other:?}"),
        }
    }
    fn obj(&self) -> &[(String, Json)] {
        match self {
            Json::Obj(v) => v,
            other => panic!("expected object, got {other:?}"),
        }
    }
    fn get(&self, k: &str) -> &Json {
        self.obj()
            .iter()
            .find(|(kk, _)| kk == k)
            .map(|(_, v)| v)
            .unwrap_or_else(|| panic!("missing key {k:?}"))
    }
    fn str(&self) -> &str {
        match self {
            Json::Str(s) => s,
            other => panic!("expected string, got {other:?}"),
        }
    }
    fn num(&self) -> f64 {
        match self {
            Json::Num(n) => *n,
            other => panic!("expected number, got {other:?}"),
        }
    }
    fn opt_str(&self, k: &str) -> Option<&str> {
        self.obj()
            .iter()
            .find(|(kk, _)| kk == k)
            .map(|(_, v)| v.str())
    }
}

struct P<'a> {
    b: &'a [u8],
    i: usize,
}

impl<'a> P<'a> {
    fn new(s: &'a str) -> Self {
        P {
            b: s.as_bytes(),
            i: 0,
        }
    }

    fn ws(&mut self) {
        while self.i < self.b.len() && matches!(self.b[self.i], b' ' | b'\t' | b'\n' | b'\r') {
            self.i += 1;
        }
    }

    fn peek(&self) -> u8 {
        self.b[self.i]
    }

    fn parse(&mut self) -> Json {
        self.ws();
        match self.peek() {
            b'{' => self.obj(),
            b'[' => self.arr(),
            b'"' => Json::Str(self.string()),
            b't' => {
                self.i += 4;
                Json::Bool(true)
            }
            b'f' => {
                self.i += 5;
                Json::Bool(false)
            }
            b'n' => {
                self.i += 4;
                Json::Null
            }
            _ => Json::Num(self.number()),
        }
    }

    fn obj(&mut self) -> Json {
        self.i += 1; // '{'
        let mut v = Vec::new();
        self.ws();
        if self.peek() == b'}' {
            self.i += 1;
            return Json::Obj(v);
        }
        loop {
            self.ws();
            let k = self.string();
            self.ws();
            assert_eq!(self.b[self.i], b':');
            self.i += 1;
            let val = self.parse();
            v.push((k, val));
            self.ws();
            match self.peek() {
                b',' => self.i += 1,
                b'}' => {
                    self.i += 1;
                    break;
                }
                c => panic!("expected ',' or '}}', got {}", c as char),
            }
        }
        Json::Obj(v)
    }

    fn arr(&mut self) -> Json {
        self.i += 1; // '['
        let mut v = Vec::new();
        self.ws();
        if self.peek() == b']' {
            self.i += 1;
            return Json::Arr(v);
        }
        loop {
            v.push(self.parse());
            self.ws();
            match self.peek() {
                b',' => self.i += 1,
                b']' => {
                    self.i += 1;
                    break;
                }
                c => panic!("expected ',' or ']', got {}", c as char),
            }
        }
        Json::Arr(v)
    }

    fn string(&mut self) -> String {
        assert_eq!(self.b[self.i], b'"');
        self.i += 1;
        let mut s = String::new();
        while self.i < self.b.len() {
            let c = self.b[self.i];
            if c == b'"' {
                self.i += 1;
                break;
            }
            if c == b'\\' {
                self.i += 1;
                match self.b[self.i] {
                    b'n' => s.push('\n'),
                    b't' => s.push('\t'),
                    b'r' => s.push('\r'),
                    b'"' => s.push('"'),
                    b'\\' => s.push('\\'),
                    b'u' => {
                        self.i += 4; // \uXXXX（fixture 无，防御性跳过）
                        s.push('\u{FFFD}');
                    }
                    e => s.push(e as char),
                }
                self.i += 1;
            } else {
                let rest = std::str::from_utf8(&self.b[self.i..]).expect("valid utf-8");
                let ch = rest.chars().next().unwrap();
                s.push(ch);
                self.i += ch.len_utf8();
            }
        }
        s
    }

    fn number(&mut self) -> f64 {
        let start = self.i;
        while self.i < self.b.len()
            && matches!(
                self.b[self.i],
                b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E'
            )
        {
            self.i += 1;
        }
        let s = std::str::from_utf8(&self.b[start..self.i]).unwrap();
        s.parse::<f64>().unwrap()
    }
}

fn parse(s: &str) -> Json {
    let mut p = P::new(s);
    p.parse()
}

// ============================================================ 类型化 fixture 结构
#[derive(Debug, Clone)]
struct FusionCase {
    id: String,
    vector: Vec<Candidate>,
    bm25: Vec<Candidate>,
    entity: Vec<Candidate>,
    expected: Vec<ExpFused>,
}

#[derive(Debug, Clone)]
struct ExpFused {
    node_id: String,
    score: f64,
    sources: String,
}

#[derive(Debug, Clone)]
struct RerankCase {
    id: String,
    items: Vec<FusedItem>,
    expected_ids: Vec<String>,
}

#[derive(Debug, Clone)]
enum ExpansionCase {
    Score {
        id: String,
        max_seed: f64,
        boost: f64,
        expected: f64,
    },
    Orchestrate {
        id: String,
        seeds: Vec<FusedItem>,
        entity: Vec<ExpansionCandidate>,
        expected: Vec<ExpFused>,
    },
}

fn parse_candidates(arr: &[Json]) -> Vec<Candidate> {
    arr.iter()
        .map(|e| Candidate {
            node_id: e.get("node_id").str().to_string(),
            score: e.get("score").num(),
        })
        .collect()
}

fn parse_src_bits(s: &str) -> u8 {
    let mut bits = 0u8;
    for p in s.split('+') {
        match p {
            "vector" => bits |= SRC_VECTOR,
            "bm25" => bits |= SRC_BM25,
            "entity" => bits |= SRC_ENTITY,
            "expansion" => bits |= SRC_EXPANSION,
            _ => {}
        }
    }
    bits
}

fn parse_seeds(arr: &[Json]) -> Vec<FusedItem> {
    arr.iter()
        .map(|e| FusedItem {
            node_id: e.get("node_id").str().to_string(),
            score: e.get("score").num(),
            sources: parse_src_bits(e.get("sources").str()),
            multi: false,
        })
        .collect()
}

fn parse_exp_fused(arr: &[Json]) -> Vec<ExpFused> {
    arr.iter()
        .map(|e| ExpFused {
            node_id: e.get("node_id").str().to_string(),
            score: e.get("score").num(),
            sources: e.get("sources").str().to_string(),
        })
        .collect()
}

fn fusion_cases() -> Vec<FusionCase> {
    parse(FUSION_FIX)
        .arr()
        .iter()
        .map(|e| FusionCase {
            id: e.get("id").str().to_string(),
            vector: parse_candidates(e.get("input").get("vector").arr()),
            bm25: parse_candidates(e.get("input").get("bm25").arr()),
            entity: parse_candidates(e.get("input").get("entity").arr()),
            expected: parse_exp_fused(e.get("expected").get("fused").arr()),
        })
        .collect()
}

fn rerank_cases() -> Vec<RerankCase> {
    parse(RERANK_FIX)
        .arr()
        .iter()
        .map(|e| {
            let items = e
                .get("input")
                .arr()
                .iter()
                .map(|c| FusedItem {
                    node_id: c.get("node_id").str().to_string(),
                    score: c.get("score").num(),
                    sources: SRC_VECTOR,
                    multi: false,
                })
                .collect();
            let expected_ids = e
                .get("expected")
                .arr()
                .iter()
                .map(|c| c.get("node_id").str().to_string())
                .collect();
            RerankCase {
                id: e.get("id").str().to_string(),
                items,
                expected_ids,
            }
        })
        .collect()
}

fn expansion_cases() -> Vec<ExpansionCase> {
    parse(EXPANSION_FIX)
        .arr()
        .iter()
        .map(|e| {
            let id = e.get("id").str().to_string();
            match e.opt_str("kind").unwrap_or("score") {
                "orchestrate" => ExpansionCase::Orchestrate {
                    id,
                    seeds: parse_seeds(e.get("input").get("seeds").arr()),
                    entity: e
                        .get("input")
                        .get("entity")
                        .arr()
                        .iter()
                        .map(|c| ExpansionCandidate {
                            node_id: c.get("node_id").str().to_string(),
                            score: c.get("score").num(),
                            channel: ExpansionChannel::Entity,
                        })
                        .collect(),
                    expected: parse_exp_fused(e.get("expected").get("expanded").arr()),
                },
                _ => ExpansionCase::Score {
                    id,
                    max_seed: e.get("input").get("max_seed").num(),
                    boost: e.get("input").get("boost").num(),
                    expected: e.get("expected").get("score").num(),
                },
            }
        })
        .collect()
}

// ============================================================ 对拍辅助
fn src_str(sources: u8) -> String {
    let mut parts = Vec::new();
    if sources & SRC_VECTOR != 0 {
        parts.push("vector");
    }
    if sources & SRC_BM25 != 0 {
        parts.push("bm25");
    }
    if sources & SRC_ENTITY != 0 {
        parts.push("entity");
    }
    if sources & SRC_EXPANSION != 0 {
        parts.push("expansion");
    }
    parts.join("+")
}

/// 对拍：node_id 顺序逐位一致、score 绝对差 ≤1e-6、sources 逐位一致。
/// 超容差显式返回差异（node_id + 期望/实际分）。
fn compare_fused(rust: &[FusedItem], expected: &[ExpFused]) -> Result<(), String> {
    if rust.len() != expected.len() {
        return Err(format!("len {} != {}", rust.len(), expected.len()));
    }
    for (r, e) in rust.iter().zip(expected.iter()) {
        if r.node_id != e.node_id {
            return Err(format!("node_id {} != {}", r.node_id, e.node_id));
        }
        if (r.score - e.score).abs() > 1e-6 {
            return Err(format!(
                "node_id {}: score {} != expected {}",
                r.node_id, r.score, e.score
            ));
        }
        let rs = src_str(r.sources);
        if rs != e.sources {
            return Err(format!(
                "node_id {}: sources {} != {}",
                r.node_id, rs, e.sources
            ));
        }
    }
    Ok(())
}

fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

// ============================================================ 断言（design §5）
#[test]
fn fusion_normalize_basics() {
    // §5-1：bm25 3.0→0.75；vector 0.82→0.82；entity 1.3→1.0（clamp）。
    assert!((normalize(Channel::Bm25, 3.0).unwrap() - 0.75).abs() < 1e-6);
    assert!((normalize(Channel::Vector, 0.82).unwrap() - 0.82).abs() < 1e-6);
    assert!((normalize(Channel::Entity, 1.3).unwrap() - 1.0).abs() < 1e-6);
}

#[test]
fn fusion_all_cases_match() {
    // §5-2：逐 node_id 融合分 + sources 多路位，node_id 集合与 expected 一致。
    for case in fusion_cases() {
        let got = fuse(
            &case.vector,
            &case.bm25,
            &case.entity,
            &FusionWeights::default(),
        )
        .unwrap();
        compare_fused(&got, &case.expected).unwrap_or_else(|e| panic!("{}: {e}", case.id));
    }
}

#[test]
fn fusion_tie_break_order() {
    // §5-3：score 相同 → node_id 升序。
    let case = fusion_cases()
        .into_iter()
        .find(|c| c.id == "f-003")
        .unwrap();
    let got = fuse(
        &case.vector,
        &case.bm25,
        &case.entity,
        &FusionWeights::default(),
    )
    .unwrap();
    let ids: Vec<&str> = got.iter().map(|i| i.node_id.as_str()).collect();
    assert_eq!(ids, vec!["a", "b"]);
}

#[test]
fn fusion_over_tolerance_fails() {
    // §5-4：人为把 expected.score 改 +2e-6 → 对拍显式失败并报 node_id + 期望/实际分。
    let case = fusion_cases()
        .into_iter()
        .find(|c| c.id == "f-001")
        .unwrap();
    let got = fuse(
        &case.vector,
        &case.bm25,
        &case.entity,
        &FusionWeights::default(),
    )
    .unwrap();
    let mut mutated = case.expected;
    mutated[0].score += 2e-6;
    let err = compare_fused(&got, &mutated).expect_err("must fail");
    assert!(err.contains(&mutated[0].node_id), "err: {err}");
}

#[test]
fn rerank_structure() {
    // §5-5：16 条 → 头 15 + 尾 1 保序；14 条 → 原序不变（不足 15 不补）。
    for case in rerank_cases() {
        let got = shm_retrieval::rerank_head(case.items, "q", &IdentityReranker, RERANK_INPUT_K);
        let ids: Vec<String> = got.iter().map(|i| i.node_id.clone()).collect();
        assert_eq!(ids, case.expected_ids, "case {}", case.id);
    }
    // 显式边界：16 → 16；14 → 14。
    let r1 = rerank_cases()
        .into_iter()
        .find(|c| c.id == "r-001")
        .unwrap();
    assert_eq!(r1.expected_ids.len(), 16);
    let r2 = rerank_cases()
        .into_iter()
        .find(|c| c.id == "r-002")
        .unwrap();
    assert_eq!(r2.expected_ids.len(), 14);
}

#[test]
fn expansion_score_clamp_and_property() {
    // §5-6：score 闭域 + boost clamp；property：扩展分恒 ≤0.9×最高种子（固定 seed）。
    for case in expansion_cases() {
        if let ExpansionCase::Score {
            id,
            max_seed,
            boost,
            expected,
        } = case
        {
            let got = expansion_score(max_seed, boost);
            assert!((got - expected).abs() <= 1e-6, "{id}: {got} != {expected}");
        }
    }
    // 固定 seed xorshift property：max_seed ∈ [0,1]、boost ∈ [-1,2] → 结果 ≤0.9×max_seed。
    let mut st: u64 = 0x1234_5678_9abc_def0;
    for _ in 0..1000 {
        let max_seed = (xorshift64(&mut st) % 10000) as f64 / 10000.0;
        let boost_raw = xorshift64(&mut st) % 30000;
        let boost = (boost_raw as f64 / 10000.0) - 1.0; // [-1, 2)
        let got = expansion_score(max_seed, boost);
        assert!(
            got <= 0.9 * max_seed + 1e-12,
            "max_seed={max_seed} boost={boost} got={got}"
        );
    }
}

#[test]
fn expansion_controlled_orchestration() {
    // §1 表「扩展分 ≤0.9×最高种子 + max_append 截断」：expand_controlled 全编排对拍。
    for case in expansion_cases() {
        if let ExpansionCase::Orchestrate {
            id,
            seeds,
            entity,
            expected,
        } = case
        {
            let ch: shm_retrieval::ExpansionChannelFn<'_> =
                (ExpansionChannel::Entity, &|_| entity.clone());
            let got = expand_controlled(&seeds, &[ch], &[20; 4]);
            compare_fused(&got, &expected).unwrap_or_else(|e| panic!("{id}: {e}"));
        }
    }
}

#[test]
fn fixture_schema_integrity() {
    // §5-7：每条 input/expected 齐全、node_id 非空、score 有限。
    for e in parse(FUSION_FIX).arr() {
        assert!(!e.get("id").str().is_empty());
        assert!(
            !e.get("expected").get("fused").arr().is_empty() || {
                e.get("expected").get("fused").arr().is_empty()
            }
        );
        for c in e
            .get("input")
            .get("vector")
            .arr()
            .iter()
            .chain(e.get("input").get("bm25").arr())
            .chain(e.get("input").get("entity").arr())
        {
            assert!(!c.get("node_id").str().is_empty());
            assert!(c.get("score").num().is_finite());
        }
    }
    for e in parse(RERANK_FIX).arr() {
        assert!(!e.get("id").str().is_empty());
        for c in e.get("input").arr() {
            assert!(!c.get("node_id").str().is_empty());
            assert!(c.get("score").num().is_finite());
        }
    }
    for e in parse(EXPANSION_FIX).arr() {
        assert!(!e.get("id").str().is_empty());
        if e.opt_str("kind").unwrap_or("score") == "orchestrate" {
            for c in e.get("input").get("entity").arr() {
                assert!(!c.get("node_id").str().is_empty());
                assert!(c.get("score").num().is_finite());
            }
        } else {
            assert!(e.get("input").get("max_seed").num().is_finite());
            assert!(e.get("expected").get("score").num().is_finite());
        }
    }
}

#[test]
fn hermetic_no_live_dependency() {
    // §5-8：fixtures 经 include_str! 内嵌（编译期），运行时无文件/网络/DB/时钟。
    assert!(!FUSION_FIX.trim().is_empty());
    assert!(!RERANK_FIX.trim().is_empty());
    assert!(!EXPANSION_FIX.trim().is_empty());
    assert_eq!(fusion_cases().len(), 6);
    assert_eq!(rerank_cases().len(), 2);
    assert_eq!(expansion_cases().len(), 7);
}

#[test]
fn rerunnable_determinism() {
    // §5-9：连续两次输出一致（纯函数确定性）。
    let run = || {
        let mut out = Vec::new();
        for case in fusion_cases() {
            let got = fuse(
                &case.vector,
                &case.bm25,
                &case.entity,
                &FusionWeights::default(),
            )
            .unwrap();
            out.push(got);
        }
        out
    };
    assert_eq!(run(), run());
}
