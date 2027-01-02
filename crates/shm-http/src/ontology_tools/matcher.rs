//! 跨本体匹配（对齐 Python `OntologyMatcher.match_report`）：精确 > 词法 > 结构。

use std::collections::BTreeSet;

use serde_json::{Value, json};

use crate::ontology::OntologyRegistry;

const LEXICAL_THRESHOLD: f64 = 0.75;
const STRUCTURAL_THRESHOLD: f64 = 0.6;

/// 小写、非字母数字折成空格、压缩空白。
fn normalize(name: &str) -> String {
    let spaced: String = name
        .to_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { ' ' })
        .collect();
    spaced.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// a、b 中最长公共块 `(i, j, len)`：同长取 a 中最靠前、再取 b 中最靠前（difflib 无 junk 语义）。
fn longest_match(a: &[u8], b: &[u8]) -> (usize, usize, usize) {
    let (mut bi, mut bj, mut best) = (0, 0, 0);
    let mut prev = vec![0usize; b.len() + 1];
    for (i, ca) in a.iter().enumerate() {
        let mut cur = vec![0usize; b.len() + 1];
        for (j, cb) in b.iter().enumerate() {
            if ca == cb {
                let k = prev[j] + 1;
                cur[j + 1] = k;
                if k > best {
                    (bi, bj, best) = (i + 1 - k, j + 1 - k, k);
                }
            }
        }
        prev = cur;
    }
    (bi, bj, best)
}

fn matched(a: &[u8], b: &[u8]) -> usize {
    let (i, j, k) = longest_match(a, b);
    if k == 0 {
        return 0;
    }
    k + matched(&a[..i], &b[..j]) + matched(&a[i + k..], &b[j + k..])
}

/// difflib `SequenceMatcher(None, a, b).ratio()`（仅 ASCII、短串；不做 autojunk）。
fn seq_ratio(a: &str, b: &str) -> f64 {
    let total = a.len() + b.len();
    if total == 0 {
        return 1.0;
    }
    2.0 * matched(a.as_bytes(), b.as_bytes()) as f64 / total as f64
}

fn round4(x: f64) -> f64 {
    (x * 1e4).round() / 1e4
}

fn neighbors(reg: &OntologyRegistry, name: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let Some(t) = reg.get_entity_type(name) else {
        return out;
    };
    if let Some(p) = &t.parent {
        out.insert(normalize(p));
    }
    for e in reg.list_edge_types() {
        if e.source_types
            .iter()
            .chain(&e.target_types)
            .any(|s| s == name)
        {
            out.insert(normalize(&e.name));
        }
    }
    for other in reg.list_entity_types() {
        if other.parent.as_deref() == Some(name) {
            out.insert(normalize(&other.name));
        }
    }
    out
}

fn jaccard(a: &BTreeSet<String>, b: &BTreeSet<String>) -> f64 {
    if a.is_empty() && b.is_empty() {
        return 0.0;
    }
    a.intersection(b).count() as f64 / a.union(b).count() as f64
}

/// 匹配报告（响应体）。
pub fn match_report(src: &OntologyRegistry, dst: &OntologyRegistry, max_types: usize) -> Value {
    let src_names: Vec<String> = src
        .list_entity_types()
        .into_iter()
        .map(|t| t.name)
        .collect();
    let dst_names: Vec<String> = dst
        .list_entity_types()
        .into_iter()
        .map(|t| t.name)
        .collect();
    let mut results: Vec<(String, String, f64, &'static str)> = Vec::new();
    let mut done = BTreeSet::new();
    for s in &src_names {
        for d in &dst_names {
            if s == d || normalize(s) == normalize(d) {
                done.insert((s.clone(), d.clone()));
                results.push((s.clone(), d.clone(), 1.0, "exact"));
            }
        }
    }
    for s in &src_names {
        for d in &dst_names {
            if done.contains(&(s.clone(), d.clone())) {
                continue;
            }
            let ratio = seq_ratio(&normalize(s), &normalize(d));
            if ratio >= LEXICAL_THRESHOLD {
                results.push((s.clone(), d.clone(), round4(ratio), "lexical"));
                done.insert((s.clone(), d.clone()));
            }
        }
    }
    let structural = src_names.len() <= max_types && dst_names.len() <= max_types;
    if structural {
        let sn: Vec<_> = src_names.iter().map(|n| neighbors(src, n)).collect();
        let dn: Vec<_> = dst_names.iter().map(|n| neighbors(dst, n)).collect();
        for (i, s) in src_names.iter().enumerate() {
            for (j, d) in dst_names.iter().enumerate() {
                if done.contains(&(s.clone(), d.clone())) {
                    continue;
                }
                let jac = jaccard(&sn[i], &dn[j]);
                if jac >= STRUCTURAL_THRESHOLD {
                    results.push((s.clone(), d.clone(), round4(jac), "structural"));
                }
            }
        }
    }
    let rank = |m: &str| match m {
        "exact" => 0,
        "lexical" => 1,
        _ => 2,
    };
    results.sort_by(|a, b| {
        b.2.total_cmp(&a.2)
            .then(rank(a.3).cmp(&rank(b.3)))
            .then(a.0.cmp(&b.0))
            .then(a.1.cmp(&b.1))
    });
    let mut by_method = serde_json::Map::new();
    for r in &results {
        let n = by_method.entry(r.3).or_insert(json!(0));
        *n = json!(n.as_u64().unwrap_or(0) + 1);
    }
    let avg = if results.is_empty() {
        0.0
    } else {
        round4(results.iter().map(|r| r.2).sum::<f64>() / results.len() as f64)
    };
    json!({
        "total_matches": results.len(),
        "by_method": by_method,
        "avg_score": avg,
        "thresholds": {"lexical": LEXICAL_THRESHOLD, "structural": STRUCTURAL_THRESHOLD},
        "max_types": max_types,
        "structural_computed": structural,
        "matches": results.iter().map(|r| json!({
            "source": r.0, "target": r.1, "score": r.2, "method": r.3,
        })).collect::<Vec<_>>(),
    })
}
