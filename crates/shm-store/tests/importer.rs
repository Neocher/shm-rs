//! shm-store 只读导入器契约测试（design §四 A/B 组）+ 轻量 property（固定 seed）。
//!
//! A 组：`SnapshotReader` 真读 02 冻结 `snapshots/` 三文件（不造样本冒充）。
//! B 组：`JsonlReader` 读合成 fixture（props 归一 / 边映射 / 未知 Err）。
//! 数据源分工对齐孔明 1A；fixture 均手工合成（<100KB，绝不引用 data/）。

use std::collections::BTreeMap;
use std::path::PathBuf;

use shm_store::{
    EdgeLabel, Importer, JsonlReader, NodeLabel, PropValue, RawEdge, RawLabelCount, RawNode,
    RawReader, SnapshotReader, StoreError,
};

fn fixtures_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

/// 仓库根 `snapshots/`（02 冻结三文件；CARGO_MANIFEST_DIR = crates/shm-store）。
fn snapshots_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../snapshots")
}

// ─────────────────────────── A 组：SnapshotReader 真读 02 快照 ───────────────────────────

#[test]
fn snapshot_reads_manifest_and_three_files() {
    let reader = SnapshotReader::new(snapshots_dir()).expect("snapshots/ 三文件应可读");
    let counts = reader.label_counts().expect("label_counts.json 应可读");
    // schema_version==1 已在 new() 校验；label_counts 结构完整。
    assert!(counts.node_labels.contains_key("CommunityNode"));
    assert!(counts.edge_labels.contains_key("MENTIONS"));
}

#[test]
fn node_label_counts_12_mapped() {
    let reader = SnapshotReader::new(snapshots_dir()).unwrap();
    let graph = Importer::import(&reader).expect("12 节点 label 应全映射，无 Err");
    // 12 个 OverGraph 节点枚举成员；零计数的 SessionNode/VisualNode/PropertyVerNode 也在。
    assert_eq!(graph.node_counts.len(), 12);
    assert_eq!(graph.node_counts.get(&NodeLabel::SessionNode), Some(&0));
    assert_eq!(graph.node_counts.get(&NodeLabel::VisualNode), Some(&0));
    assert_eq!(graph.node_counts.get(&NodeLabel::PropertyVerNode), Some(&0));
    assert_eq!(
        graph.node_counts.get(&NodeLabel::CommunityNode),
        Some(&52451)
    );
}

#[test]
fn conceptual_zero_skipped() {
    // 真实 label_counts.json 含 `Conceptual: 0`（GraphLite 面，不在 12 枚举）。
    // 零计数且不在枚举 → 跳过（不记入、不 Err）。
    let reader = SnapshotReader::new(snapshots_dir()).unwrap();
    let graph = Importer::import(&reader).expect("Conceptual:0 应跳过不 Err");
    assert!(!graph.node_counts.keys().any(|l| l.as_str() == "Conceptual"));
}

#[test]
fn edge_label_7_fixed_mapped() {
    let reader = SnapshotReader::new(snapshots_dir()).unwrap();
    let graph = Importer::import(&reader).expect("7 固定边 label 应全映射，无 Err");
    // 真实 edge_labels 7 固定（HYPEREDGE_MEMBER/SESSION_MEMBER 当前 0 边不出现）。
    assert_eq!(graph.edge_counts.len(), 7);
    assert_eq!(
        graph.edge_counts.get(&EdgeLabel::CommunityMember),
        Some(&405137)
    );
    assert_eq!(graph.edge_counts.get(&EdgeLabel::Mentions), Some(&2453));
    assert_eq!(graph.edge_counts.get(&EdgeLabel::IsA), Some(&185));
    assert_eq!(graph.edge_counts.get(&EdgeLabel::Supersedes), Some(&2));
}

#[test]
fn node_samples_read_with_empty_props() {
    let reader = SnapshotReader::new(snapshots_dir()).unwrap();
    let graph = Importer::import(&reader).unwrap();
    // 真实 sample_fixtures.json：100 条 node_samples，每条 {label, key, content_len, has_summary}。
    assert_eq!(graph.sample_nodes.len(), 100);
    for (_, _, props) in &graph.sample_nodes {
        assert!(props.is_empty(), "snapshot 路径 props 应恒空");
    }
    // 抽样 key 非空（content_len/has_summary 不进 RawNode）。
    assert!(graph.sample_nodes.iter().all(|(_, k, _)| !k.is_empty()));
}

#[test]
fn snapshot_edges_always_empty() {
    let reader = SnapshotReader::new(snapshots_dir()).unwrap();
    assert_eq!(
        reader.edges("MENTIONS", 10).unwrap(),
        Vec::new(),
        "02 快照无 edge_samples，SnapshotReader.edges 恒空"
    );
    let graph = Importer::import(&reader).unwrap();
    assert!(graph.sample_edges.is_empty());
}

#[test]
fn snapshot_read_only() {
    // 只读性质：import 前后 snapshots/ 目录条目与文件内容不变（SnapshotReader 仅 read 打开）。
    let dir = snapshots_dir();
    let before = list_files(&dir);
    let reader = SnapshotReader::new(&dir).unwrap();
    let _ = Importer::import(&reader).unwrap();
    let after = list_files(&dir);
    assert_eq!(before, after, "import 不得新增/删除/改名任何快照文件");
}

#[test]
fn deterministic_import() {
    let reader1 = SnapshotReader::new(snapshots_dir()).unwrap();
    let reader2 = SnapshotReader::new(snapshots_dir()).unwrap();
    let g1 = Importer::import(&reader1).unwrap();
    let g2 = Importer::import(&reader2).unwrap();
    assert_eq!(g1, g2, "同快照两次 import 应确定相等");
}

fn list_files(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

// ─────────────────────────── B 组：合成 fixture 测 schema 层 ───────────────────────────

#[test]
fn props_normalization() {
    let reader = JsonlReader::new(fixtures_dir());
    let graph = Importer::import(&reader).unwrap();
    let alice = graph
        .sample_nodes
        .iter()
        .find(|(l, k, _)| l == &NodeLabel::EntityNode && k == "ent_alice")
        .expect("ent_alice 应存在");
    let props = &alice.2;
    assert_eq!(props.get("name"), Some(&PropValue::Str("alice".into())));
    assert_eq!(props.get("count"), Some(&PropValue::Int(42)));
    assert_eq!(props.get("score"), Some(&PropValue::Float(2.5)));
    assert_eq!(props.get("active"), Some(&PropValue::Bool(true)));
    assert_eq!(props.get("note"), Some(&PropValue::Null));
}

#[test]
fn edge_mapping_and_rel_normalization() {
    let reader = JsonlReader::new(fixtures_dir());
    let graph = Importer::import(&reader).unwrap();
    let labels: Vec<&EdgeLabel> = graph.sample_edges.iter().map(|(l, _, _, _)| l).collect();
    assert!(
        labels.contains(&&EdgeLabel::Mentions),
        "MENTIONS → Mentions"
    );
    assert!(
        labels.contains(&&EdgeLabel::Rel("likes".into())),
        "REL_likes → Rel(\"likes\")"
    );
    // label_counts.json 的 REL_likes 计数映射到 Rel("likes")。
    assert_eq!(
        graph.edge_counts.get(&EdgeLabel::Rel("likes".into())),
        Some(&1)
    );
}

#[test]
fn unknown_label_nonzero_errors() {
    // ZombieNode:1（非零未知节点）→ Err，携带原串。
    let node_err = Importer::import(&JsonlReader::new(fixtures_dir().join("bad_node")))
        .expect_err("非零未知节点应 Err");
    assert!(matches!(&node_err, StoreError::UnknownLabel(s) if s == "ZombieNode"));

    // ZOMBIE_EDGE:1（非零未知边）→ Err。
    let edge_err = Importer::import(&JsonlReader::new(fixtures_dir().join("bad_edge")))
        .expect_err("非零未知边应 Err");
    assert!(matches!(&edge_err, StoreError::UnknownLabel(s) if s == "ZOMBIE_EDGE"));
}

#[test]
fn enum_shapes() {
    assert_eq!(NodeLabel::ALL.len(), 12, "无 Conceptual（GraphLite 面）");
    assert_eq!(EdgeLabel::ALL_FIXED.len(), 9, "无 AliasOf（GraphLite 面）");
}

#[test]
fn sample_roundtrip() {
    let reader = JsonlReader::new(fixtures_dir());
    let graph = Importer::import(&reader).unwrap();
    let likes = graph
        .sample_edges
        .iter()
        .find(|(l, from, to, _)| {
            l == &EdgeLabel::Rel("likes".into()) && from == "ent_alice" && to == "ent_bob"
        })
        .expect("REL_likes 边应保真 from/to/label");
    assert_eq!(likes.3.get("confidence"), Some(&PropValue::Float(0.9)));
}

// ─────────────────────────── property（固定 seed，无 flaky）───────────────────────────

/// xorshift64 确定性 PRNG。
struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[(self.next() as usize) % xs.len()]
    }
}

/// 内存 mock（property test 用，不落盘）。
#[derive(Default)]
struct MemReader {
    counts: RawLabelCount,
    nodes: BTreeMap<String, Vec<RawNode>>,
}

impl RawReader for MemReader {
    fn label_counts(&self) -> Result<RawLabelCount, StoreError> {
        Ok(self.counts.clone())
    }
    fn nodes(&self, label: &str, _limit: usize) -> Result<Vec<RawNode>, StoreError> {
        Ok(self.nodes.get(label).cloned().unwrap_or_default())
    }
    fn edges(&self, _label: &str, _limit: usize) -> Result<Vec<RawEdge>, StoreError> {
        Ok(Vec::new())
    }
}

#[test]
fn property_valid_invalid_and_zero_unknown_labels() {
    let mut rng = XorShift(0x9e37_79b9_7f4a_7c15);
    let node_labels: Vec<&str> = NodeLabel::ALL.iter().map(|l| l.as_str()).collect();
    let edge_labels: Vec<String> = EdgeLabel::ALL_FIXED.iter().map(|l| l.as_str()).collect();

    for _ in 0..200 {
        // 合法 label 流：import 恒成功且计数累计正确（同 label 重复命中累加，不复写）。
        let mut counts = RawLabelCount::default();
        for _ in 0..8 {
            let nl = *rng.pick(&node_labels);
            let n = rng.next() % 5;
            *counts.node_labels.entry(nl.to_string()).or_insert(0) += n;
        }
        for _ in 0..4 {
            let el = rng.pick(&edge_labels).clone();
            let n = rng.next() % 5;
            *counts.edge_labels.entry(el).or_insert(0) += n;
        }
        let expected_nodes = counts.node_labels.values().sum::<u64>();
        let expected_edges = counts.edge_labels.values().sum::<u64>();
        let reader = MemReader {
            counts: counts.clone(),
            nodes: BTreeMap::new(),
        };
        let g = Importer::import(&reader).expect("合法 label 流应恒成功");
        assert_eq!(g.node_counts.values().sum::<u64>(), expected_nodes);
        assert_eq!(g.edge_counts.values().sum::<u64>(), expected_edges);

        // 注入 1 个非零未知 label → 恒 Err 且携带该串。
        let mut bad = counts.clone();
        let unknown = format!("Zombie{}", rng.next() % 1000);
        bad.node_labels.insert(unknown.clone(), 1 + rng.next() % 9);
        let err = Importer::import(&MemReader {
            counts: bad,
            nodes: BTreeMap::new(),
        })
        .expect_err("非零未知 label 应 Err");
        assert!(matches!(&err, StoreError::UnknownLabel(s) if s == &unknown));

        // 注入零计数未知 label → 恒跳过不 Err。
        let mut skip = counts.clone();
        skip.node_labels
            .insert(format!("Ghost{}", rng.next() % 1000), 0);
        let g = Importer::import(&MemReader {
            counts: skip,
            nodes: BTreeMap::new(),
        })
        .expect("零计数未知 label 应跳过不 Err");
        assert_eq!(g.node_counts.values().sum::<u64>(), expected_nodes);
    }
}
