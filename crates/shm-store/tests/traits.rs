//! shm-store trait 契约测试 + property tests（in-memory mock backend，固定 seed，无 flaky）。
//!
//! 断言清单对齐 design §五 1-8；mock（`InMemoryStore`/`InMemoryIndex`/`FifoQueue`）纯内存。

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use shm_store::{
    EdgeLabel, EdgeRef, IndexError, NodeLabel, NodeRef, PropValue, Props, Query, QueryResult,
    QueueError, SingleWriter, Store, StoreError, StoreStats, Transaction, TxError, VectorIndex,
    WriteOp,
};

// ─────────────────────────── mock backend ───────────────────────────

#[derive(Default)]
struct Inner {
    nodes: BTreeMap<(NodeLabel, String), Props>,
    edges: Vec<EdgeRef>,
}

#[derive(Clone, Default)]
struct Shared(Arc<Mutex<Inner>>);

fn apply(inner: &mut Inner, q: &Query) -> Result<(), StoreError> {
    match q {
        Query::UpsertNode {
            label, key, props, ..
        } => {
            inner.nodes.insert((*label, key.clone()), props.clone());
            Ok(())
        }
        Query::UpsertEdge {
            from,
            to,
            label,
            props,
        } => {
            inner.edges.push(EdgeRef {
                from: from.clone(),
                to: to.clone(),
                label: label.clone(),
                props: props.clone(),
            });
            Ok(())
        }
        _ => Err(StoreError::Other("non-write query in apply".to_string())),
    }
}

#[derive(Default)]
struct InMemoryStore {
    shared: Shared,
}

impl Store for InMemoryStore {
    type Tx = InMemoryTx;

    fn begin_tx(&mut self) -> Result<Self::Tx, StoreError> {
        Ok(InMemoryTx {
            shared: self.shared.clone(),
            staged: Vec::new(),
            finished: false,
        })
    }

    fn execute(&mut self, query: &Query) -> Result<QueryResult, StoreError> {
        let mut inner = self.shared.0.lock().unwrap();
        match query {
            Query::UpsertNode { .. } | Query::UpsertEdge { .. } => {
                apply(&mut inner, query)?;
                Ok(QueryResult::Empty)
            }
            Query::GetNode { label, key } => {
                let props = inner.nodes.get(&(*label, key.clone())).cloned();
                Ok(QueryResult::Nodes(match props {
                    Some(p) => vec![(
                        NodeRef {
                            label: *label,
                            key: key.clone(),
                        },
                        p,
                    )],
                    None => vec![],
                }))
            }
            Query::CountNodes { label } => {
                let n = match label {
                    Some(l) => inner.nodes.keys().filter(|(ll, _)| ll == l).count(),
                    None => inner.nodes.len(),
                };
                Ok(QueryResult::Count(n))
            }
            Query::GetEdges { node, label } => {
                let out: Vec<EdgeRef> = inner
                    .edges
                    .iter()
                    .filter(|e| e.from == *node || e.to == *node)
                    .filter(|e| label.as_ref().is_none_or(|l| &e.label == l))
                    .cloned()
                    .collect();
                Ok(QueryResult::Edges(out))
            }
            Query::IncomingEdges { node, label } => {
                // 入边：只保留 `to == node` 的边（源端点 = `from`，端点方向不混入出边）。
                let out: Vec<EdgeRef> = inner
                    .edges
                    .iter()
                    .filter(|e| e.to == *node)
                    .filter(|e| label.as_ref().is_none_or(|l| &e.label == l))
                    .cloned()
                    .collect();
                Ok(QueryResult::Edges(out))
            }
            Query::DeleteNode { label, key } => {
                inner.nodes.remove(&(*label, key.clone()));
                let nref = NodeRef {
                    label: *label,
                    key: key.clone(),
                };
                inner.edges.retain(|e| e.from != nref && e.to != nref);
                Ok(QueryResult::Empty)
            }
            Query::VectorSearch { .. } | Query::BareReturn { .. } => Err(StoreError::Other(
                "not supported by InMemoryStore".to_string(),
            )),
        }
    }

    fn stats(&self) -> Result<StoreStats, StoreError> {
        let inner = self.shared.0.lock().unwrap();
        Ok(StoreStats {
            node_count: inner.nodes.len(),
            edge_count: inner.edges.len(),
            index_size: 0,
        })
    }
}

struct InMemoryTx {
    shared: Shared,
    staged: Vec<Query>,
    finished: bool,
}

impl Transaction for InMemoryTx {
    fn stage(&mut self, ops: Vec<Query>) -> Result<(), TxError> {
        if self.finished {
            return Err(TxError::AlreadyFinished);
        }
        self.staged.extend(ops);
        Ok(())
    }

    fn commit(mut self) -> Result<(), TxError> {
        if self.finished {
            return Err(TxError::AlreadyFinished);
        }
        let mut inner = self.shared.0.lock().unwrap();
        for q in &self.staged {
            apply(&mut inner, q).map_err(|e| TxError::Commit(e.to_string()))?;
        }
        self.finished = true;
        Ok(())
    }

    fn rollback(mut self) -> Result<(), TxError> {
        if self.finished {
            return Err(TxError::AlreadyFinished);
        }
        self.staged.clear();
        self.finished = true;
        Ok(())
    }
}

struct FifoQueue {
    capacity: usize,
    items: RefCell<VecDeque<WriteOp>>,
}

impl FifoQueue {
    fn new(capacity: usize) -> Self {
        FifoQueue {
            capacity,
            items: RefCell::new(VecDeque::new()),
        }
    }
}

impl SingleWriter for FifoQueue {
    fn enqueue(&self, op: WriteOp) -> Result<(), QueueError> {
        let mut items = self.items.borrow_mut();
        if items.len() >= self.capacity {
            return Err(QueueError::Full);
        }
        items.push_back(op);
        Ok(())
    }

    fn capacity(&self) -> usize {
        self.capacity
    }

    fn size(&self) -> usize {
        self.items.borrow().len()
    }

    fn drain(&mut self) -> Vec<WriteOp> {
        self.items.get_mut().drain(..).collect()
    }
}

#[derive(Default)]
struct InMemoryIndex {
    vectors: BTreeMap<String, Vec<f32>>,
}

fn cosine(a: &[f32], b: &[f32]) -> f32 {
    let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
    let na: f32 = a.iter().map(|x| x * x).sum::<f32>().sqrt();
    let nb: f32 = b.iter().map(|x| x * x).sum::<f32>().sqrt();
    if na == 0.0 || nb == 0.0 {
        0.0
    } else {
        dot / (na * nb)
    }
}

impl VectorIndex for InMemoryIndex {
    fn search(&self, query: &[f32], k: usize) -> Result<Vec<(String, f32)>, IndexError> {
        if self.vectors.is_empty() {
            return Ok(vec![]);
        }
        let mut scored: Vec<(String, f32)> = self
            .vectors
            .iter()
            .map(|(id, v)| (id.clone(), cosine(query, v)))
            .collect();
        scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        scored.truncate(k);
        Ok(scored)
    }

    fn insert(&mut self, id: String, vec: &[f32]) -> Result<(), IndexError> {
        self.vectors.insert(id, vec.to_vec());
        Ok(())
    }

    fn size(&self) -> usize {
        self.vectors.len()
    }
}

// ─────────────────────────── helpers ───────────────────────────

fn props(v: i64) -> Props {
    BTreeMap::from([("v".to_string(), PropValue::Int(v))])
}

fn write_op(key: &str) -> WriteOp {
    WriteOp {
        query: Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: key.to_string(),
            props: props(0),
            dense_vector: None,
        },
    }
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
    fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
}

// ─────────────────────────── 断言 1-5：trait 契约 ───────────────────────────

#[test]
fn tx_atomicity_commit_and_rollback() {
    // commit → 3 节点可见。
    let mut store = InMemoryStore::default();
    {
        let mut tx = store.begin_tx().unwrap();
        let ops = (0..3)
            .map(|i| Query::UpsertNode {
                label: NodeLabel::EpisodeNode,
                key: format!("e{i}"),
                props: props(i),
                dense_vector: None,
            })
            .collect();
        tx.stage(ops).unwrap();
        assert_eq!(store.stats().unwrap().node_count, 0, "stage 不可见");
        tx.commit().unwrap();
    }
    assert_eq!(store.stats().unwrap().node_count, 3);

    // rollback → 计数回到 txn 前。
    let mut store2 = InMemoryStore::default();
    {
        let mut tx = store2.begin_tx().unwrap();
        tx.stage(vec![Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: "x".to_string(),
            props: props(1),
            dense_vector: None,
        }])
        .unwrap();
        tx.rollback().unwrap();
    }
    assert_eq!(store2.stats().unwrap().node_count, 0);
}

#[test]
fn typed_query_crud_roundtrip() {
    let mut store = InMemoryStore::default();

    // UpsertNode → GetNode 返回同 props。
    store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EntityNode,
            key: "ent1".to_string(),
            props: props(42),
            dense_vector: None,
        })
        .unwrap();
    match store
        .execute(&Query::GetNode {
            label: NodeLabel::EntityNode,
            key: "ent1".to_string(),
        })
        .unwrap()
    {
        QueryResult::Nodes(nodes) => {
            assert_eq!(nodes.len(), 1);
            assert_eq!(nodes[0].0.label, NodeLabel::EntityNode);
            assert_eq!(nodes[0].0.key, "ent1");
            assert_eq!(nodes[0].1, props(42));
        }
        other => panic!("expected Nodes, got {other:?}"),
    }

    // CountNodes(Some) 只数该 label。
    store
        .execute(&Query::UpsertNode {
            label: NodeLabel::EpisodeNode,
            key: "ep1".to_string(),
            props: props(1),
            dense_vector: None,
        })
        .unwrap();
    assert_eq!(
        store
            .execute(&Query::CountNodes {
                label: Some(NodeLabel::EntityNode)
            })
            .unwrap(),
        QueryResult::Count(1)
    );
    assert_eq!(
        store
            .execute(&Query::CountNodes {
                label: Some(NodeLabel::EpisodeNode)
            })
            .unwrap(),
        QueryResult::Count(1)
    );
    assert_eq!(
        store.execute(&Query::CountNodes { label: None }).unwrap(),
        QueryResult::Count(2)
    );

    // UpsertEdge + GetEdges 往返一致。
    let from = NodeRef {
        label: NodeLabel::EpisodeNode,
        key: "ep1".to_string(),
    };
    let to = NodeRef {
        label: NodeLabel::EntityNode,
        key: "ent1".to_string(),
    };
    store
        .execute(&Query::UpsertEdge {
            from: from.clone(),
            to: to.clone(),
            label: EdgeLabel::Mentions,
            props: props(7),
        })
        .unwrap();
    match store
        .execute(&Query::GetEdges {
            node: from.clone(),
            label: Some(EdgeLabel::Mentions),
        })
        .unwrap()
    {
        QueryResult::Edges(edges) => {
            assert_eq!(edges.len(), 1);
            assert_eq!(edges[0].from, from);
            assert_eq!(edges[0].to, to);
            assert_eq!(edges[0].label, EdgeLabel::Mentions);
            assert_eq!(edges[0].props, props(7));
        }
        other => panic!("expected Edges, got {other:?}"),
    }
}

#[test]
fn single_writer_fifo_and_backpressure() {
    let mut q = FifoQueue::new(3);
    assert_eq!(q.capacity(), 3);
    q.enqueue(write_op("a")).unwrap();
    q.enqueue(write_op("b")).unwrap();
    q.enqueue(write_op("c")).unwrap();
    let drained = q.drain();
    assert_eq!(drained.len(), 3);
    assert_eq!(drained[0], write_op("a"));
    assert_eq!(drained[1], write_op("b"));
    assert_eq!(drained[2], write_op("c"));
    assert_eq!(q.size(), 0);

    // capacity 满 → Err(QueueFull)。
    let q2 = FifoQueue::new(1);
    q2.enqueue(write_op("x")).unwrap();
    assert_eq!(q2.enqueue(write_op("y")), Err(QueueError::Full));
    assert_eq!(q2.size(), 1);
}

#[test]
fn vector_index_roundtrip_and_empty() {
    let mut idx = InMemoryIndex::default();
    // 空索引 → []。
    assert_eq!(idx.search(&[1.0, 0.0], 1).unwrap(), vec![]);

    idx.insert("v1".to_string(), &[1.0, 0.0]).unwrap();
    assert_eq!(idx.size(), 1);
    let hits = idx.search(&[1.0, 0.0], 1).unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].0, "v1");
}

#[test]
fn label_vocabulary_matches_python() {
    // 12 节点 label（逐常量对照 Python LABEL_*，OverGraph 面；不含 Conceptual）。
    let nodes: [(NodeLabel, &str); 12] = [
        (NodeLabel::EpisodeNode, "EpisodeNode"),
        (NodeLabel::HyperedgeNode, "HyperedgeNode"),
        (NodeLabel::SessionNode, "SessionNode"),
        (NodeLabel::VisualNode, "VisualNode"),
        (NodeLabel::PropertyVerNode, "PropertyVerNode"),
        (NodeLabel::CommunityNode, "CommunityNode"),
        (NodeLabel::SystemNode, "SystemNode"),
        (NodeLabel::ConflictNode, "ConflictNode"),
        (NodeLabel::EntityNode, "EntityNode"),
        (NodeLabel::AtomicFactNode, "AtomicFactNode"),
        (NodeLabel::OntologyType, "OntologyType"),
        (NodeLabel::OntologyEntity, "OntologyEntity"),
    ];
    for (label, s) in nodes {
        assert_eq!(label.as_str(), s);
    }

    // 9 固定边 label（逐常量对照 Python 实际用到的边 label，OverGraph 面；不含 AliasOf）。
    let edges: [(EdgeLabel, &str); 9] = [
        (EdgeLabel::Mentions, "MENTIONS"),
        (EdgeLabel::FactMentions, "FACT_MENTIONS"),
        (EdgeLabel::Supersedes, "SUPERSEDES"),
        (EdgeLabel::HyperedgeMember, "HYPEREDGE_MEMBER"),
        (EdgeLabel::CommunityMember, "COMMUNITY_MEMBER"),
        (EdgeLabel::SessionMember, "SESSION_MEMBER"),
        (EdgeLabel::HebbianConnection, "HEBBIAN_CONNECTION"),
        (EdgeLabel::RelatesTo, "RELATES_TO"),
        (EdgeLabel::IsA, "IS_A"),
    ];
    for (label, s) in edges {
        assert_eq!(label.as_str(), s);
    }

    // 动态 REL_<pred>。
    assert_eq!(EdgeLabel::Rel("likes".to_string()).as_str(), "REL_likes");
}

// ─────────────────────────── 断言 6-8：property tests ───────────────────────────

#[test]
fn random_crud_invariants() {
    let mut rng = XorShift::new(0x9e37_79b9_7f4a_7c15);
    let mut store = InMemoryStore::default();
    let mut model: BTreeMap<(NodeLabel, String), Props> = BTreeMap::new();
    let labels = [
        NodeLabel::EpisodeNode,
        NodeLabel::EntityNode,
        NodeLabel::CommunityNode,
    ];

    for _ in 0..500 {
        let li = (rng.below(labels.len() as u64)) as usize;
        let label = labels[li];
        let key = format!("k{}", rng.below(5));
        match rng.below(10) {
            0..=4 => {
                let p = props(rng.below(100) as i64);
                store
                    .execute(&Query::UpsertNode {
                        label,
                        key: key.clone(),
                        props: p.clone(),
                        dense_vector: None,
                    })
                    .unwrap();
                model.insert((label, key), p);
            }
            5..=6 => {
                let got = store
                    .execute(&Query::GetNode {
                        label,
                        key: key.clone(),
                    })
                    .unwrap();
                let expect = model.get(&(label, key)).cloned();
                match (got, expect) {
                    (QueryResult::Nodes(nodes), Some(p)) => {
                        assert_eq!(nodes.len(), 1);
                        assert_eq!(nodes[0].1, p);
                    }
                    (QueryResult::Nodes(nodes), None) => assert!(nodes.is_empty()),
                    (other, _) => panic!("unexpected GetNode result: {other:?}"),
                }
            }
            7..=8 => {
                let got = store
                    .execute(&Query::CountNodes { label: Some(label) })
                    .unwrap();
                let expect = model.keys().filter(|(l, _)| *l == label).count();
                assert_eq!(got, QueryResult::Count(expect));
            }
            _ => {
                // 事务：stage 2 upsert，随机 commit/rollback，计数回 txn 前或 txn 后。
                let before = model.len();
                let mut tx = store.begin_tx().unwrap();
                let mut staged: Vec<Query> = Vec::new();
                for j in 0..2 {
                    let kl = labels[(rng.below(labels.len() as u64)) as usize];
                    let kk = format!("t{}", j);
                    let pp = props(rng.below(100) as i64);
                    staged.push(Query::UpsertNode {
                        label: kl,
                        key: kk.clone(),
                        props: pp.clone(),
                        dense_vector: None,
                    });
                }
                tx.stage(staged.clone()).unwrap();
                if rng.below(2) == 0 {
                    tx.commit().unwrap();
                    for q in staged {
                        if let Query::UpsertNode {
                            label, key, props, ..
                        } = q
                        {
                            model.insert((label, key), props);
                        }
                    }
                    assert_eq!(store.stats().unwrap().node_count, model.len());
                } else {
                    tx.rollback().unwrap();
                    assert_eq!(store.stats().unwrap().node_count, before);
                }
            }
        }
    }
    // 最终：store count == model 去重后节点数。
    assert_eq!(store.stats().unwrap().node_count, model.len());
}

#[test]
fn queue_capacity_invariants() {
    let mut rng = XorShift::new(0xdead_beef_cafe_f00d);
    let mut q = FifoQueue::new(8);
    let mut expected: Vec<WriteOp> = Vec::new();

    for _ in 0..500 {
        match rng.below(3) {
            0 => {
                let op = write_op(&format!("op{}", expected.len()));
                if q.enqueue(op.clone()).is_ok() {
                    expected.push(op);
                }
            }
            1 => {
                let drained = q.drain();
                assert_eq!(drained, expected);
                expected.clear();
            }
            _ => {
                let _ = q.size();
            }
        }
        assert!(q.size() <= q.capacity());
        assert!(q.size() <= expected.len());
    }
    // 残余 drain 顺序 == enqueue 顺序（前缀关系）。
    assert_eq!(q.drain(), expected);
}

#[test]
fn vector_index_idempotent_overwrite() {
    let mut idx = InMemoryIndex::default();
    idx.insert("v1".to_string(), &[1.0, 0.0, 0.0]).unwrap();
    idx.insert("v1".to_string(), &[0.0, 1.0, 0.0]).unwrap();
    // 同 id 二次 insert 覆盖旧向量，size 不变。
    assert_eq!(idx.size(), 1);
    // 覆盖后 search 命中新向量（top-1 == 覆盖后的向量）。
    let hits = idx.search(&[0.0, 1.0, 0.0], 1).unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].0, "v1");

    // 多向量精确匹配命中率 == 1。
    let vecs = [
        ([1.0f32, 0.0, 0.0], "a"),
        ([0.0, 1.0, 0.0], "b"),
        ([0.0, 0.0, 1.0], "c"),
    ];
    let mut idx2 = InMemoryIndex::default();
    for (v, id) in &vecs {
        idx2.insert((*id).to_string(), v).unwrap();
    }
    assert_eq!(idx2.size(), 3);
    for (v, id) in &vecs {
        let hits = idx2.search(v, 1).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].0, *id);
    }
}
