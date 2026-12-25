//! TASK-20261226-01 schema_evolver 行为测试（TDD）。
//!
//! 覆盖 design §4 的 golden 向量与行为断言：confidence 10 组、decide 8 边界、
//! KeyHasher sha256[:8] 4 组、accumulate_votes 聚合/去重/分区、accumulate_rel_votes
//! 硬编码分区、空输入深拷贝原样返回、cand.conf 与 confidence 一致。

use shm_engine::schema_evolver::{
    Action, AttrEvidence, AttrStat, KeyHasher, RelEvidence, SchemaConfig, Sha256KeyHasher,
    Solidified, accumulate_rel_votes, accumulate_votes, confidence, decide,
};
use std::collections::BTreeMap;

fn votes(pairs: &[(&str, u32)]) -> BTreeMap<String, u32> {
    pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
}

fn weights(pairs: &[(&str, f64)]) -> BTreeMap<String, f64> {
    pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
}

fn stat(conf: f64, vkey: &str) -> AttrStat {
    AttrStat {
        attr_name: "role".to_string(),
        value: "Alice".to_string(),
        value_blake3: vkey.to_string(),
        votes: BTreeMap::new(),
        evidence: Vec::new(),
        confidence: conf,
    }
}

fn solidified(conf: f64, vkey: &str, active: bool) -> Solidified {
    Solidified {
        value: "Alice".to_string(),
        value_blake3: vkey.to_string(),
        version: 1,
        conf,
        active,
    }
}

fn cfg() -> SchemaConfig {
    SchemaConfig::default()
}

fn approx(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-9
}

type ConfidenceCase = (BTreeMap<String, u32>, Option<BTreeMap<String, f64>>, f64);

// ── confidence golden（design §4 表）────────────────────────────────────────
#[test]
fn confidence_golden() {
    let cases: Vec<ConfidenceCase> = vec![
        (votes(&[]), None, 0.0),
        (votes(&[("p", 1)]), None, 0.38),
        (votes(&[("p", 5)]), None, 0.7),
        (votes(&[("p", 6)]), None, 0.7), // CAP 封顶
        (votes(&[("a", 1), ("b", 1)]), None, 0.68),
        (votes(&[("a", 5), ("b", 5)]), None, 1.0),
        (votes(&[("a", 1), ("b", 4)]), None, 0.8),
        (votes(&[("a", 5), ("b", 5), ("c", 5)]), None, 1.0),
        (
            votes(&[("a", 1), ("b", 1)]),
            Some(weights(&[("a", 0.5), ("b", 0.5)])),
            0.68,
        ),
        (
            votes(&[("a", 1), ("b", 1)]),
            Some(weights(&[("a", -1.0)])),
            0.68,
        ), // 负权重回退等权
    ];
    for (v, w, golden) in cases {
        assert!(
            approx(confidence(&v, w.as_ref()), golden),
            "confidence({v:?},{w:?}) = {} != {golden}",
            confidence(&v, w.as_ref())
        );
    }
}

// ── decide 边界（design §4 表）──────────────────────────────────────────────
#[test]
fn decide_golden() {
    let c = cfg();
    // (stat_vkey, conf, solidified, expected)
    let cases: Vec<(&str, f64, Option<Solidified>, Action)> = vec![
        ("k1", 0.3499, None, Action::Ignore),
        ("k1", 0.35, None, Action::Emerge), // `<` 严格
        ("k1", 0.5999, None, Action::Emerge),
        ("k1", 0.60, None, Action::Solidify), // `>=`
        ("k1", 0.4, Some(solidified(0.7, "k1", true)), Action::Ignore), // 同值 conf< 固化
        (
            "k1",
            0.8,
            Some(solidified(0.7, "k1", true)),
            Action::Strengthen,
        ), // 同值 conf>
        (
            "k2",
            0.8499,
            Some(solidified(0.7, "k1", true)),
            Action::Ignore,
        ), // 异值 < conf+hyst
        (
            "k2",
            0.85,
            Some(solidified(0.7, "k1", true)),
            Action::Correct,
        ), // 异值 >= conf+hyst
    ];
    for (vkey, conf, solid, expected) in cases {
        let s = stat(conf, vkey);
        assert_eq!(
            decide(&s, solid.as_ref(), &c),
            expected,
            "decide(conf={conf}, vkey={vkey}, solidified={solid:?})"
        );
    }
}

// ── KeyHasher sha256[:8]（design §4 表）─────────────────────────────────────
#[test]
fn key_hasher_golden() {
    let h = Sha256KeyHasher;
    let cases = [
        ("Alice", "3bc51062"),
        ("", "e3b0c442"),
        ("ep001:role:Alice:ner", "c8b9aaf1"),
        ("ep001:role:Alice:coref", "bf083ea2"),
    ];
    for (input, golden) in cases {
        assert_eq!(h.key(input), golden, "key({input:?})");
    }
}

// ── accumulate_votes 行为 ───────────────────────────────────────────────────
#[test]
fn accumulate_votes_aggregates_by_value() {
    let h = Sha256KeyHasher;
    let ex = vec![
        AttrEvidence {
            attr_name: "role".to_string(),
            attr_value: "Alice".to_string(),
            partition: "ner".to_string(),
            evidence_episode_id: "ep001".to_string(),
        },
        AttrEvidence {
            attr_name: "role".to_string(),
            attr_value: "Alice".to_string(),
            partition: "ner".to_string(),
            evidence_episode_id: "ep002".to_string(),
        },
    ];
    let out = accumulate_votes(BTreeMap::new(), &ex, &h);
    let block = out.get("role").unwrap();
    // 同 value 两证据聚合为 1 候选
    assert_eq!(block.candidates.len(), 1);
    let cand = block.candidates.get("3bc51062").unwrap();
    // votes 按分区累加（同一分区 2 票）
    assert_eq!(cand.votes.get("ner"), Some(&2));
}

#[test]
fn accumulate_votes_dedup_replay() {
    let h = Sha256KeyHasher;
    let mk = |ep: &str| AttrEvidence {
        attr_name: "role".to_string(),
        attr_value: "Alice".to_string(),
        partition: "ner".to_string(),
        evidence_episode_id: ep.to_string(),
    };
    let ex = vec![mk("ep001"), mk("ep001")]; // 同一证据重放
    let out = accumulate_votes(BTreeMap::new(), &ex, &h);
    let cand = out.get("role").unwrap().candidates.get("3bc51062").unwrap();
    assert_eq!(cand.votes.get("ner"), Some(&1)); // 不二次计票
}

#[test]
fn accumulate_votes_partition_diversity() {
    let h = Sha256KeyHasher;
    let ex = vec![
        AttrEvidence {
            attr_name: "role".to_string(),
            attr_value: "Alice".to_string(),
            partition: "ner".to_string(),
            evidence_episode_id: "ep001".to_string(),
        },
        AttrEvidence {
            attr_name: "role".to_string(),
            attr_value: "Alice".to_string(),
            partition: "coref".to_string(),
            evidence_episode_id: "ep001".to_string(),
        },
    ];
    let out = accumulate_votes(BTreeMap::new(), &ex, &h);
    let cand = out.get("role").unwrap().candidates.get("3bc51062").unwrap();
    assert_eq!(cand.votes.len(), 2); // 两个分区
    // 2 分区各 1 票 → confidence == 0.68（diversity 提分）
    assert!(approx(cand.conf, 0.68), "conf={}", cand.conf);
}

#[test]
fn accumulate_votes_evidence_dedup() {
    let h = Sha256KeyHasher;
    let ex = vec![
        AttrEvidence {
            attr_name: "role".to_string(),
            attr_value: "Alice".to_string(),
            partition: "ner".to_string(),
            evidence_episode_id: "ep001".to_string(),
        },
        AttrEvidence {
            attr_name: "role".to_string(),
            attr_value: "Alice".to_string(),
            partition: "coref".to_string(),
            evidence_episode_id: "ep001".to_string(),
        },
    ];
    let out = accumulate_votes(BTreeMap::new(), &ex, &h);
    let cand = out.get("role").unwrap().candidates.get("3bc51062").unwrap();
    // 同一 episode 只进一次 evidence 列表
    assert_eq!(cand.evidence, vec!["ep001".to_string()]);
}

#[test]
fn accumulate_votes_empty_returns_copy() {
    let h = Sha256KeyHasher;
    let mut sidecar: BTreeMap<String, _> = BTreeMap::new();
    sidecar.insert(
        "role".to_string(),
        shm_engine::schema_evolver::AttrBlock {
            candidates: BTreeMap::new(),
            solidified: None,
        },
    );
    let out = accumulate_votes(sidecar.clone(), &[], &h);
    assert_eq!(out, sidecar); // 深拷贝原样
}

#[test]
fn accumulate_votes_conf_consistent() {
    let h = Sha256KeyHasher;
    let ex = vec![AttrEvidence {
        attr_name: "role".to_string(),
        attr_value: "Alice".to_string(),
        partition: "ner".to_string(),
        evidence_episode_id: "ep001".to_string(),
    }];
    let out = accumulate_votes(BTreeMap::new(), &ex, &h);
    let cand = out.get("role").unwrap().candidates.get("3bc51062").unwrap();
    // cand.conf == confidence(votes)
    assert!(approx(cand.conf, confidence(&cand.votes, None)));
}

// ── accumulate_rel_votes 行为（对齐 _merge_rels_sidecar）────────────────────
#[test]
fn accumulate_rel_votes_hardcoded_partition() {
    let rels = vec![
        RelEvidence {
            dst_entity_id: "Bob".to_string(),
            predicate: "colleague".to_string(),
        },
        RelEvidence {
            dst_entity_id: "Bob".to_string(),
            predicate: "colleague".to_string(),
        },
    ];
    let out = accumulate_rel_votes(BTreeMap::new(), &rels);
    let slot = out.get("colleague").unwrap().get("Bob").unwrap();
    // 硬编码分区 rel_extract，无证据去重 → 2 票
    assert_eq!(slot.votes.get("rel_extract"), Some(&2));
    assert_eq!(slot.votes.len(), 1);
}

#[test]
fn accumulate_rel_votes_conf() {
    let rels = vec![RelEvidence {
        dst_entity_id: "Bob".to_string(),
        predicate: "colleague".to_string(),
    }];
    let out = accumulate_rel_votes(BTreeMap::new(), &rels);
    let slot = out.get("colleague").unwrap().get("Bob").unwrap();
    // conf = confidence(votes)，单分区 1 票 = 0.38
    assert!(approx(slot.conf, 0.38), "conf={}", slot.conf);
    assert!(approx(slot.conf, confidence(&slot.votes, None)));
}

#[test]
fn accumulate_rel_votes_empty_returns_copy() {
    let out = accumulate_rel_votes(BTreeMap::new(), &[]);
    assert!(out.is_empty());
}
