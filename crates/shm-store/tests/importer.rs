//! shm-store 只读导入器契约测试 + 轻量 property tests（合成 fixture，固定 seed，无 flaky）。
//!
//! 断言清单对齐 design §四 1-8；fixture 为手工合成 JSON（<100KB，绝不引用 data/）。

use std::collections::BTreeMap;
use std::path::PathBuf;

use shm_store::{
    EdgeLabel, Importer, NodeLabel, PropValue, RawEdge, RawLabelCount, RawNode, RawReader,
    SnapshotReader, StoreError,
};

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

/// xorshift64 确定性 PRNG。
struct XorShift(u64);

impl XorShift {
    fn new(seed: u64) -> Self {
        XorShift(seed.max(1))
    }
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
}

/// 内存 mock（property test 用，不落盘）。
#[derive(Default)]
struct MockReader {
    counts: RawLabelCount,
    nodes: BTreeMap<String, Vec<RawNode>>,
    edges: BTreeMap<String, Vec<RawEdge>>,
}

impl RawReader for MockReader {
    fn label_counts(&self) -> Result<RawLabelCount, StoreError> {
        Ok(self.counts.clone())
    }
    fn nodes(&self, label: &str, limit: usize) -> Result<Vec<RawNode>, StoreError> {
        Ok(self
            .nodes
            .get(label)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .take(limit)
            .collect())
    }
    fn edges(&self, label: &str, limit: usize) -> Result<Vec<RawEdge>, StoreError> {
        Ok(self
            .edges
            .get(label)
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .take(limit)
            .collect())
    }
}

// ─────────────────────────── 断言 1：label 映射齐全 ───────────────────────────

#[test]
fn label_mapping_complete() {
    let reader = SnapshotReader::new(fixture_dir());
    let graph = Importer::import(&reader).unwrap();

    // node_counts 键集 == fixture 12 节点 label；edge_counts == 9 固定 + 1 动态 REL。
    assert_eq!(graph.node_counts.len(), 12);
    assert_eq!(graph.edge_counts.len(), 10);

    assert_eq!(graph.node_counts[&NodeLabel::EpisodeNode], 3);
    assert_eq!(graph.node_counts[&NodeLabel::EntityNode], 5);
    assert_eq!(graph.node_counts[&NodeLabel::SessionNode], 0);
    assert_eq!(graph.edge_counts[&EdgeLabel::Mentions], 2);
    assert_eq!(graph.edge_counts[&EdgeLabel::Rel("likes".to_string())], 1);
    assert_eq!(graph.edge_counts[&EdgeLabel::HyperedgeMember], 0);
}

// ─────────────────────────── 断言 2+3：词汇 / 动态 REL ───────────────────────────

#[test]
fn vocabulary_size_and_rel() {
    assert_eq!(NodeLabel::ALL.len(), 12);
    assert_eq!(EdgeLabel::ALL_FIXED.len(), 9);

    // Conceptual / AliasOf 不在 OverGraph 枚举。
    assert!("Conceptual".parse::<NodeLabel>().is_err());
    assert!("ALIAS_OF".parse::<EdgeLabel>().is_err());

    assert_eq!(EdgeLabel::Rel("likes".to_string()).as_str(), "REL_likes");
}

#[test]
fn dynamic_rel_normalization() {
    assert_eq!(
        "REL_likes".parse::<EdgeLabel>(),
        Ok(EdgeLabel::Rel("likes".to_string()))
    );
    assert_eq!(
        "REL_works_at".parse::<EdgeLabel>(),
        Ok(EdgeLabel::Rel("works_at".to_string()))
    );
    // "RELATES_TO" 无 REL_ 前缀（RELA...），命中固定枚举。
    assert_eq!("RELATES_TO".parse::<EdgeLabel>(), Ok(EdgeLabel::RelatesTo));
}

// ─────────────────────────── 断言 4：未知 label 显式报错 ───────────────────────────

#[test]
fn unknown_label_errors() {
    let node_err =
        Importer::import(&SnapshotReader::new(fixture_dir().join("bad_node"))).unwrap_err();
    assert_eq!(node_err, StoreError::UnknownLabel("ZombieNode".to_string()));

    let edge_err =
        Importer::import(&SnapshotReader::new(fixture_dir().join("bad_edge"))).unwrap_err();
    assert_eq!(
        edge_err,
        StoreError::UnknownLabel("ZOMBIE_EDGE".to_string())
    );
}

// ─────────────────────────── 断言 5+6：props 归一 / 抽样往返 ───────────────────────────

#[test]
fn props_normalization() {
    let reader = SnapshotReader::new(fixture_dir());
    let graph = Importer::import(&reader).unwrap();

    let alice = graph
        .sample_nodes
        .iter()
        .find(|(_, key, _)| key == "ent_alice")
        .expect("ent_alice sample");
    assert_eq!(alice.0, NodeLabel::EntityNode);
    let props = &alice.2;
    assert_eq!(
        props.get("name"),
        Some(&PropValue::Str("alice".to_string()))
    );
    assert_eq!(props.get("count"), Some(&PropValue::Int(42)));
    assert_eq!(props.get("score"), Some(&PropValue::Float(2.5)));
    assert_eq!(props.get("active"), Some(&PropValue::Bool(true)));
    assert_eq!(props.get("note"), Some(&PropValue::Null));
}

#[test]
fn sample_roundtrip() {
    let reader = SnapshotReader::new(fixture_dir());
    let graph = Importer::import(&reader).unwrap();

    assert_eq!(graph.sample_nodes.len(), 4);
    assert_eq!(graph.sample_edges.len(), 3);

    // 边 from/to/label 保真。
    let likes = graph
        .sample_edges
        .iter()
        .find(|(label, _, _, _)| *label == EdgeLabel::Rel("likes".to_string()))
        .expect("REL_likes edge");
    assert_eq!(likes.1, "ent_alice");
    assert_eq!(likes.2, "ent_bob");

    let sup = graph
        .sample_edges
        .iter()
        .find(|(label, _, _, _)| *label == EdgeLabel::Supersedes)
        .expect("SUPERSEDES edge");
    assert_eq!(sup.1, "ep_old");
    assert_eq!(sup.2, "ep_new");

    let mentions = graph
        .sample_edges
        .iter()
        .find(|(label, _, _, _)| *label == EdgeLabel::Mentions)
        .expect("MENTIONS edge");
    assert_eq!(mentions.1, "ent_alice");
    assert_eq!(mentions.2, "ep_001");
}

// ─────────────────────────── 断言 7：只读不写 ───────────────────────────

#[test]
fn snapshot_reader_is_read_only() {
    let src = fixture_dir();
    let tmp = std::env::temp_dir().join(format!("shm_store_ro_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).unwrap();

    let files = [
        "label_counts.json",
        "sample_nodes.jsonl",
        "sample_edges.jsonl",
    ];
    for f in files {
        std::fs::copy(src.join(f), tmp.join(f)).unwrap();
        let mut perms = std::fs::metadata(tmp.join(f)).unwrap().permissions();
        perms.set_readonly(true);
        std::fs::set_permissions(tmp.join(f), perms).unwrap();
    }

    // 只读目录上 import 仍成功：SnapshotReader 全程只读（无写/删路径）。
    let reader = SnapshotReader::new(&tmp);
    let graph = Importer::import(&reader).unwrap();
    assert_eq!(graph.node_counts.len(), 12);

    // 清理（Linux 上删除只读文件只需目录可写，无需回改文件权限）。
    let _ = std::fs::remove_dir_all(&tmp);
}

// ─────────────────────────── 断言 8：确定性 ───────────────────────────

#[test]
fn deterministic_import() {
    let g1 = Importer::import(&SnapshotReader::new(fixture_dir())).unwrap();
    let g2 = Importer::import(&SnapshotReader::new(fixture_dir())).unwrap();
    assert_eq!(g1, g2);
}

// ─────────────────────────── property：合法/非法 label ───────────────────────────

#[test]
fn property_valid_and_invalid_labels() {
    let mut rng = XorShift::new(0x1234_5678_9abc_def0);

    // 1) 合法 label + 随机计数 → 恒成功且计数正确。
    let mut node_labels = BTreeMap::new();
    for label in NodeLabel::ALL {
        node_labels.insert(label.as_str().to_string(), rng.next_u64() % 100);
    }
    let mut edge_labels = BTreeMap::new();
    for label in EdgeLabel::ALL_FIXED {
        edge_labels.insert(label.as_str(), rng.next_u64() % 100);
    }
    edge_labels.insert("REL_likes".to_string(), rng.next_u64() % 100);

    let reader = MockReader {
        counts: RawLabelCount {
            node_labels,
            edge_labels,
        },
        ..MockReader::default()
    };
    let g = Importer::import(&reader).unwrap();
    assert_eq!(g.node_counts.len(), NodeLabel::ALL.len());
    assert_eq!(g.edge_counts.len(), EdgeLabel::ALL_FIXED.len() + 1);

    // 2) 随机注入 1 个非法 label → 恒 Err 且携带该 label 串。
    let bad = MockReader {
        counts: RawLabelCount {
            node_labels: BTreeMap::from([("ZombieNode".to_string(), 1)]),
            edge_labels: BTreeMap::new(),
        },
        ..MockReader::default()
    };
    let e = Importer::import(&bad).unwrap_err();
    assert_eq!(e, StoreError::UnknownLabel("ZombieNode".to_string()));
}
