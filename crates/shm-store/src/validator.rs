//! typed 数据校验器：四项校验（label 计数 / audit / 向量 / 社区）+ 累积报告。
//!
//! - **结构 + 自洽 + 范围校验**，不重算 247MB audit 链（不引 blake3）、不重算实时向量
//!   top-k（embedding 属 M3）。
//! - **两层区分**：文件读不到 / JSON 非法 → `Err(StoreError)`；校验不一致 → 累积进
//!   `report.checks`（该条 `pass:false`），`report.pass=false`，不 fail-fast。
//! - label 映射复用 10 的 `Importer`（零计数跳过 + 非零未知 → `Err(UnknownLabel)`）；
//!   该 `Err` 被捕获为 `label_mapping` 检查失败，不向上抛（其余校验照跑）。

use std::collections::BTreeMap;
use std::path::Path;

use crate::error::StoreError;
use crate::importer::Importer;
use crate::json::{self, JsonVal};
use crate::raw::{RawLabelCount, RawNode, RawReader};

/// 单条校验结果。
#[derive(Debug, Clone, PartialEq)]
pub struct CheckOutcome {
    pub name: &'static str,
    pub pass: bool,
    pub detail: String,
}

/// 校验报告：所有检查的结果聚合。
#[derive(Debug, Clone, PartialEq)]
pub struct ValidationReport {
    pub checks: Vec<CheckOutcome>,
    /// `== checks.iter().all(|c| c.pass)`。
    pub pass: bool,
}

/// 只读数据校验器。
pub struct Validator;

/// 仅提供 label 计数的 reader（复用 `Importer::import` 的 label 映射 + 零计数跳过，
/// 不依赖 manifest/sample 文件，避免把 manifest 损坏混入 label_mapping 检查）。
struct LabelCountsReader {
    counts: RawLabelCount,
}

impl RawReader for LabelCountsReader {
    fn label_counts(&self) -> Result<RawLabelCount, StoreError> {
        Ok(self.counts.clone())
    }
    fn nodes(&self, _label: &str, _limit: usize) -> Result<Vec<RawNode>, StoreError> {
        Ok(Vec::new())
    }
    fn edges(&self, _label: &str, _limit: usize) -> Result<Vec<crate::raw::RawEdge>, StoreError> {
        Ok(Vec::new())
    }
}

impl Validator {
    pub fn validate(dir: &Path) -> Result<ValidationReport, StoreError> {
        // 读 + 解析五文件；任何 IO/解析失败 → Err（读都读不了）。
        let manifest = read_json(dir, "manifest.json")?;
        let label_counts = read_json(dir, "label_counts.json")?;
        let audit = read_json(dir, "audit_chain_summary.json")?;
        let vector = read_json(dir, "vector_topk.json")?;
        let community = read_json(dir, "community_index_summary.json")?;

        let mut checks = Vec::new();

        checks.push(check_manifest(&manifest));

        let (lm, graph) = check_label_mapping(&label_counts);
        checks.push(lm);

        checks.push(check_node_total(&label_counts, &manifest, graph.as_ref()));

        checks.push(check_audit(&audit));
        checks.push(check_vector(&vector));
        checks.push(check_community(&community));

        let pass = checks.iter().all(|c| c.pass);
        Ok(ValidationReport { checks, pass })
    }
}

// ─────────────────────────── 各检查 ───────────────────────────

fn check_manifest(manifest: &JsonVal) -> CheckOutcome {
    let name = "manifest";
    match as_object(manifest, name).and_then(|o| int_field(o, "schema_version")) {
        Ok(1) => CheckOutcome {
            name,
            pass: true,
            detail: "schema_version==1".to_string(),
        },
        Ok(v) => CheckOutcome {
            name,
            pass: false,
            detail: format!("schema_version {v} != 1"),
        },
        Err(e) => CheckOutcome {
            name,
            pass: false,
            detail: e.to_string(),
        },
    }
}

/// `Importer::import` 复用 label 映射 + 零计数跳过；`UnknownLabel` 捕获为失败。
/// 返回 `(check, graph)`（graph 供 `node_total` 复用，失败时为 None）。
fn check_label_mapping(
    label_counts: &JsonVal,
) -> (CheckOutcome, Option<crate::importer::ImportedGraph>) {
    let name = "label_mapping";
    let counts = match as_object(label_counts, name).and_then(|o| {
        Ok(RawLabelCount {
            node_labels: u64_map(field(o, "node_labels")?)?,
            edge_labels: u64_map(field(o, "edge_labels")?)?,
        })
    }) {
        Ok(c) => c,
        Err(e) => {
            return (
                CheckOutcome {
                    name,
                    pass: false,
                    detail: e.to_string(),
                },
                None,
            );
        }
    };

    match Importer::import(&LabelCountsReader { counts }) {
        Ok(graph) => {
            let detail = format!(
                "node_labels={} edge_labels={}",
                graph.node_counts.len(),
                graph.edge_counts.len()
            );
            (
                CheckOutcome {
                    name,
                    pass: true,
                    detail,
                },
                Some(graph),
            )
        }
        Err(StoreError::UnknownLabel(s)) => (
            CheckOutcome {
                name,
                pass: false,
                detail: s,
            },
            None,
        ),
        Err(e) => (
            CheckOutcome {
                name,
                pass: false,
                detail: e.to_string(),
            },
            None,
        ),
    }
}

fn check_node_total(
    label_counts: &JsonVal,
    manifest: &JsonVal,
    graph: Option<&crate::importer::ImportedGraph>,
) -> CheckOutcome {
    let name = "node_total";
    let n = as_object(label_counts, name).and_then(|o| int_field(o, "node_total"));
    let m = as_object(manifest, name)
        .and_then(|o| field(o, "runtime_ref"))
        .and_then(|v| as_object(v, "runtime_ref"))
        .and_then(|o| int_field(o, "node_count"));

    let (Ok(n), Ok(m)) = (n, m) else {
        return CheckOutcome {
            name,
            pass: false,
            detail: "missing node_total / runtime_ref.node_count".to_string(),
        };
    };

    let mut pass = true;
    let mut detail = String::new();

    if n != m {
        pass = false;
        detail.push_str(&format!("node_total {n} != runtime_ref.node_count {m}"));
    }

    if let Some(g) = graph {
        let sum = g.node_counts.values().sum::<u64>();
        if sum as i64 != n {
            pass = false;
            if !detail.is_empty() {
                detail.push_str("; ");
            }
            detail.push_str(&format!("Σ node_counts {sum} != node_total {n}"));
        }
    }

    if pass {
        detail = format!("node_total=Σ={n}=runtime_ref.node_count");
    }

    CheckOutcome { name, pass, detail }
}

fn check_audit(audit: &JsonVal) -> CheckOutcome {
    let name = "audit";
    let obj = match as_object(audit, name) {
        Ok(o) => o,
        Err(e) => return fail(name, e),
    };
    let block_count = int_field(obj, "block_count");
    let first = str_field(obj, "first_hash");
    let last = str_field(obj, "last_hash");
    let algo = str_field(obj, "hash_algorithm");
    let formula = str_field(obj, "hash_formula");

    let mut errs: Vec<String> = Vec::new();
    match block_count {
        Ok(b) if b <= 0 => errs.push(format!("block_count {b} <= 0")),
        Err(e) => errs.push(e.to_string()),
        _ => {}
    }
    match first {
        Ok(s) if !is_64_hex(&s) => errs.push("first_hash not 64-hex".to_string()),
        Err(e) => errs.push(e.to_string()),
        _ => {}
    }
    match last {
        Ok(s) if !is_64_hex(&s) => errs.push("last_hash not 64-hex".to_string()),
        Err(e) => errs.push(e.to_string()),
        _ => {}
    }
    match algo {
        Ok(s) if s != "blake3" => errs.push(format!("hash_algorithm {s} != blake3")),
        Err(e) => errs.push(e.to_string()),
        _ => {}
    }
    match formula {
        Ok(s) if s.is_empty() => errs.push("hash_formula empty".to_string()),
        Err(e) => errs.push(e.to_string()),
        _ => {}
    }

    if errs.is_empty() {
        let b = int_field(obj, "block_count").unwrap_or(0);
        let a = str_field(obj, "hash_algorithm").unwrap_or_default();
        CheckOutcome {
            name,
            pass: true,
            detail: format!("block_count={b} algorithm={a}"),
        }
    } else {
        CheckOutcome {
            name,
            pass: false,
            detail: errs.join("; "),
        }
    }
}

fn check_vector(vector: &JsonVal) -> CheckOutcome {
    let name = "vector";
    let obj = match as_object(vector, name) {
        Ok(o) => o,
        Err(e) => return fail(name, e),
    };
    let mut errs: Vec<String> = Vec::new();

    let dim = int_field(obj, "dim");
    match dim {
        Ok(d) if d != 512 => errs.push(format!("dim {d} != 512")),
        Err(e) => errs.push(e.to_string()),
        _ => {}
    }

    let queries = match field(obj, "queries").and_then(as_array) {
        Ok(q) => q,
        Err(e) => return fail(name, e),
    };
    if queries.is_empty() {
        errs.push("queries empty".to_string());
    }
    for (i, q) in queries.iter().enumerate() {
        let qo = match as_object(q, "query") {
            Ok(o) => o,
            Err(e) => {
                errs.push(format!("query[{i}]: {e}"));
                continue;
            }
        };
        if let Ok(d) = int_field(qo, "dim")
            && d != 512
        {
            errs.push(format!("query[{i}].dim {d} != 512"));
        }
        if let Ok(h) = str_field(qo, "query_vec_sha256")
            && !is_64_hex(&h)
        {
            errs.push(format!("query[{i}].query_vec_sha256 not 64-hex"));
        }
        let top_k = int_field(qo, "top_k");
        let results = match field(qo, "results").and_then(as_array) {
            Ok(r) => r,
            Err(e) => {
                errs.push(format!("query[{i}]: {e}"));
                continue;
            }
        };
        if let Ok(k) = top_k
            && results.len() as i64 != k
        {
            errs.push(format!(
                "query[{i}].results.len() {} != top_k {k}",
                results.len()
            ));
        }
        for (j, r) in results.iter().enumerate() {
            match check_vector_result(r) {
                Ok(()) => {}
                Err(e) => errs.push(format!("query[{i}].results[{j}]: {e}")),
            }
        }
    }

    if errs.is_empty() {
        let d = int_field(obj, "dim").unwrap_or(0);
        let n = queries.len();
        let k = int_field(obj, "top_k").unwrap_or(0);
        CheckOutcome {
            name,
            pass: true,
            detail: format!("dim={d} queries={n} top_k={k}"),
        }
    } else {
        CheckOutcome {
            name,
            pass: false,
            detail: errs.join("; "),
        }
    }
}

fn check_vector_result(r: &JsonVal) -> Result<(), String> {
    let pair = as_array(r).map_err(|e| e.to_string())?;
    if pair.len() != 2 {
        return Err(format!("result pair len {} != 2", pair.len()));
    }
    match &pair[0] {
        JsonVal::Str(s) if !s.is_empty() => {}
        _ => return Err("ep_id empty/non-str".to_string()),
    }
    let score = as_f64(&pair[1]).map_err(|e| e.to_string())?;
    if !(-1.0..=1.0).contains(&score) {
        return Err(format!("score {score} out of [-1,1]"));
    }
    Ok(())
}

fn check_community(community: &JsonVal) -> CheckOutcome {
    let name = "community";
    let obj = match as_object(community, name) {
        Ok(o) => o,
        Err(e) => return fail(name, e),
    };
    let mut errs: Vec<String> = Vec::new();

    let meta = field(obj, "_meta").and_then(|v| as_object(v, "_meta"));
    let (community_total, edge_total) = match meta {
        Ok(o) => (int_field(o, "community_total"), int_field(o, "edge_total")),
        Err(e) => (Err(e.clone()), Err(e)),
    };
    match &community_total {
        Ok(c) if *c <= 0 => errs.push(format!("_meta.community_total {c} <= 0")),
        Err(e) => errs.push(e.clone()),
        _ => {}
    }
    match &edge_total {
        Ok(e) if *e <= 0 => errs.push(format!("_meta.edge_total {e} <= 0")),
        Err(e) => errs.push(e.clone()),
        _ => {}
    }

    let actual = int_field(obj, "community_total_actual");
    match (&community_total, &actual) {
        (Ok(c), Ok(a)) if c != a => {
            errs.push(format!(
                "community_total_actual {a} != _meta.community_total {c}"
            ));
        }
        (_, Err(e)) => errs.push(e.clone()),
        _ => {}
    }

    let sample = match field(obj, "sample").and_then(as_array) {
        Ok(s) => s,
        Err(e) => return fail(name, e),
    };
    let sample_size = int_field(obj, "sample_size");
    if let Ok(ss) = sample_size
        && sample.len() as i64 != ss
    {
        errs.push(format!("sample.len() {} != sample_size {ss}", sample.len()));
    }
    if sample.is_empty() {
        errs.push("sample empty".to_string());
    }
    for (i, s) in sample.iter().enumerate() {
        let so = match as_object(s, "sample") {
            Ok(o) => o,
            Err(e) => {
                errs.push(format!("sample[{i}]: {e}"));
                continue;
            }
        };
        match str_field(so, "cid") {
            Ok(cid) if cid.is_empty() => errs.push(format!("sample[{i}].cid empty")),
            Err(e) => errs.push(format!("sample[{i}]: {e}")),
            _ => {}
        }
        match int_field(so, "member_count") {
            Ok(mc) if mc < 0 => errs.push(format!("sample[{i}].member_count {mc} < 0")),
            Err(e) => errs.push(format!("sample[{i}]: {e}")),
            _ => {}
        }
    }

    if errs.is_empty() {
        let ct = community_total.unwrap_or(0);
        let et = edge_total.unwrap_or(0);
        let n = sample.len();
        CheckOutcome {
            name,
            pass: true,
            detail: format!("community_total={ct} edge_total={et} sample={n}"),
        }
    } else {
        CheckOutcome {
            name,
            pass: false,
            detail: errs.join("; "),
        }
    }
}

// ─────────────────────────── JSON 辅助（stdlib json.rs 之上） ───────────────────────────

fn read_json(dir: &Path, name: &str) -> Result<JsonVal, StoreError> {
    let p = dir.join(name);
    let raw = std::fs::read_to_string(&p)
        .map_err(|e| StoreError::Other(format!("read {}: {e}", p.display())))?;
    json::parse(&raw).map_err(|e| StoreError::Other(format!("parse {name}: {e}")))
}

fn fail(name: &'static str, detail: String) -> CheckOutcome {
    CheckOutcome {
        name,
        pass: false,
        detail,
    }
}

fn as_object<'a>(v: &'a JsonVal, ctx: &str) -> Result<&'a BTreeMap<String, JsonVal>, String> {
    match v {
        JsonVal::Object(m) => Ok(m),
        _ => Err(format!("{ctx}: expected object")),
    }
}

fn as_array(v: &JsonVal) -> Result<&[JsonVal], String> {
    match v {
        JsonVal::Array(a) => Ok(a.as_slice()),
        _ => Err("expected array".to_string()),
    }
}

fn field<'a>(o: &'a BTreeMap<String, JsonVal>, key: &str) -> Result<&'a JsonVal, String> {
    o.get(key).ok_or_else(|| format!("missing field {key}"))
}

fn str_field(o: &BTreeMap<String, JsonVal>, key: &str) -> Result<String, String> {
    match field(o, key)? {
        JsonVal::Str(s) => Ok(s.clone()),
        _ => Err(format!("{key}: expected string")),
    }
}

fn int_field(o: &BTreeMap<String, JsonVal>, key: &str) -> Result<i64, String> {
    match field(o, key)? {
        JsonVal::Int(n) => Ok(*n),
        _ => Err(format!("{key}: expected integer")),
    }
}

fn u64_map(v: &JsonVal) -> Result<BTreeMap<String, u64>, String> {
    let obj = as_object(v, "label map")?;
    let mut out = BTreeMap::new();
    for (k, val) in obj {
        let n = match val {
            JsonVal::Int(n) if *n >= 0 => *n as u64,
            _ => return Err(format!("{k}: expected non-negative int")),
        };
        out.insert(k.clone(), n);
    }
    Ok(out)
}

fn as_f64(v: &JsonVal) -> Result<f64, String> {
    match v {
        JsonVal::Float(f) => Ok(*f),
        JsonVal::Int(n) => Ok(*n as f64),
        _ => Err("expected number".to_string()),
    }
}

/// 64 位十六进制（blake3/sha256 摘要形状）。
fn is_64_hex(s: &str) -> bool {
    s.len() == 64
        && s.chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}
