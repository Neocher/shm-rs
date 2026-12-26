//! TASK-20261224-27 审计链 TDD：golden 向量（canonical/blake3 + 非 ASCII 两组）
//! + verify_chain 12 条断言 + trace_node/AuditTrace。

use shm_governance::audit::{
    AuditBlock, AuditOperation, AuditTrace, BlockStats, ChainAnchor, OpType, TamperKind,
    canonical_ops_json, canonical_stats_json, compute_hash, json_escape_string, trace_node,
    verify_chain,
};
use shm_governance::stream::{BlockSource, JsonArraySource};

fn b3(s: &str) -> String {
    blake3::hash(s.as_bytes()).to_string()
}

fn sample_op() -> AuditOperation {
    AuditOperation {
        op_type: OpType::Create,
        node_id: "ep_0001".to_string(),
        old_value: None,
        new_value: Some("hello".to_string()),
        reason: "explicit".to_string(),
    }
}

fn update_op() -> AuditOperation {
    AuditOperation {
        op_type: OpType::Update,
        node_id: "ep_0001".to_string(),
        old_value: Some("hello".to_string()),
        new_value: Some("world".to_string()),
        reason: "explicit".to_string(),
    }
}

fn sample_stats() -> BlockStats {
    BlockStats {
        created: 1,
        updated: 0,
        deleted: 0,
        before_size: 0,
        after_size: 1,
    }
}

fn stats2() -> BlockStats {
    BlockStats {
        created: 0,
        updated: 1,
        deleted: 0,
        before_size: 1,
        after_size: 1,
    }
}

fn make_block(
    prev_hash: &str,
    ops: Vec<AuditOperation>,
    ts: &str,
    stats: BlockStats,
) -> AuditBlock {
    let hash = compute_hash(prev_hash, &ops, &stats, ts);
    AuditBlock {
        prev_hash: prev_hash.to_string(),
        operations: ops,
        timestamp: ts.to_string(),
        stats,
        hash,
    }
}

fn legal_chain() -> Vec<AuditBlock> {
    let g = "0".repeat(64);
    let b0 = make_block(&g, vec![sample_op()], "2026-12-24T00:00:00", sample_stats());
    let b1 = make_block(&b0.hash, vec![update_op()], "2026-12-24T00:00:01", stats2());
    vec![b0, b1]
}

fn legal_chain3() -> Vec<AuditBlock> {
    let g = "0".repeat(64);
    let b0 = make_block(&g, vec![sample_op()], "2026-12-24T00:00:00", sample_stats());
    let b1 = make_block(&b0.hash, vec![update_op()], "2026-12-24T00:00:01", stats2());
    let b2 = make_block(
        &b1.hash,
        vec![sample_op()],
        "2026-12-24T00:00:02",
        sample_stats(),
    );
    vec![b0, b1, b2]
}

fn anchor_of(chain: &[AuditBlock]) -> ChainAnchor {
    ChainAnchor {
        block_count: chain.len(),
        last_hash: chain.last().unwrap().hash.clone(),
        first_hash: Some(chain[0].hash.clone()),
    }
}

fn verify(v: Vec<AuditBlock>) -> shm_governance::audit::VerifyReport {
    verify_chain(v.into_iter().map(Ok), None)
}

// ---- golden：canonical 序列化（字节级） ----

#[test]
fn canonical_ops_json_golden() {
    let ops = vec![sample_op()];
    assert_eq!(
        canonical_ops_json(&ops),
        "[{\"new_value\": \"hello\", \"node_id\": \"ep_0001\", \"old_value\": null, \"op_type\": \"create\", \"reason\": \"explicit\"}]"
    );
}

#[test]
fn canonical_stats_json_golden() {
    assert_eq!(
        canonical_stats_json(&sample_stats()),
        "{\"after_size\": 1, \"before_size\": 0, \"created\": 1, \"deleted\": 0, \"updated\": 0}"
    );
}

// ---- golden：blake3 中间量 ----

#[test]
fn ops_hash_golden() {
    let ops = vec![sample_op()];
    assert_eq!(
        b3(&canonical_ops_json(&ops)),
        "2d5c5e25a9cc4458371851a6b284e61e0746265d2e76fb6d9ed0628eb4173ad0"
    );
}

#[test]
fn stats_hash_golden() {
    assert_eq!(
        b3(&canonical_stats_json(&sample_stats())),
        "be6bce5c102dc43ad1b848175ea8a84f748ba19ed084e96e04e2089707a9e30f"
    );
}

#[test]
fn empty_ops_and_stats_hash_golden() {
    // 空 ops → "[]"
    assert_eq!(canonical_ops_json(&[]), "[]");
    assert_eq!(
        b3(&canonical_ops_json(&[])),
        "d53d18c23212ea7b6300594bb89bce60218f6eff2b9d628b8cc42d3e79bbd5ab"
    );
    // 空 stats → "{}"（BlockStats 恒五字段，`{}` 只作 blake3 参考值）
    assert_eq!(
        b3("{}"),
        "6e46dd10defc9b56c29a6ec56b508c21f54c08192194e4df25bf36f0c9c3c279"
    );
}

#[test]
fn block_hash_golden() {
    let prev = "0".repeat(64);
    let hash = compute_hash(
        &prev,
        &[sample_op()],
        &sample_stats(),
        "2026-12-24T00:00:00",
    );
    assert_eq!(
        hash,
        "23ae3ea13cc93350a87ca3076e38784224291ad359a81faf8ad33c77ed249204"
    );
}

// ---- golden：非 ASCII 边界（ensure_ascii 不对称） ----

#[test]
fn nonascii_ops_ensure_ascii_false() {
    let op = AuditOperation {
        op_type: OpType::Create,
        node_id: "ep_中文".to_string(),
        old_value: None,
        new_value: Some("你好".to_string()),
        reason: "explicit".to_string(),
    };
    let ops_json = canonical_ops_json(std::slice::from_ref(&op));
    assert_eq!(
        ops_json,
        "[{\"new_value\": \"你好\", \"node_id\": \"ep_中文\", \"old_value\": null, \"op_type\": \"create\", \"reason\": \"explicit\"}]"
    );
    assert_eq!(
        b3(&ops_json),
        "1cc663989ea237244238982695b143f2de1b2e22085dadc364754aae4eb1acd7"
    );
}

#[test]
fn nonascii_stats_ensure_ascii_true() {
    // ensure_ascii=true：非 ASCII → \uXXXX（小写 hex，4 位）。
    assert_eq!(json_escape_string("备注", true), "\"\\u5907\\u6ce8\"");
    // 反向：ensure_ascii=false 原样。
    assert_eq!(json_escape_string("你好", false), "\"你好\"");
    // 复现 Python `{"after_size":1,"note":"备注"}` 的 stats_json 并核对 golden hash。
    let stats_json = format!(
        "{{\"after_size\": 1, \"note\": {}}}",
        json_escape_string("备注", true)
    );
    assert_eq!(
        b3(&stats_json),
        "18bc1de7d8813a088e742ac2112c7a64275ec35e4b4cd67268f0be59fe64bdd4"
    );
}

// ---- verify_chain 12 条断言 ----

#[test]
fn verify_legal_chain() {
    let chain = legal_chain();
    let expect_last = chain.last().unwrap().hash.clone();
    let r = verify(chain);
    assert!(r.chain_verified);
    assert_eq!(r.block_count, 2);
    assert_eq!(r.last_hash.as_deref(), Some(expect_last.as_str()));
    assert!(r.tamper.is_none());
}

#[test]
fn verify_empty_chain() {
    let r = verify(vec![]);
    assert!(!r.chain_verified);
    assert_eq!(r.block_count, 0);
}

#[test]
fn verify_hash_tamper() {
    let mut chain = legal_chain();
    chain[0].hash = "00".repeat(32); // 篡改 hash（未重算）
    let r = verify(chain);
    assert!(!r.chain_verified);
    assert_eq!(r.tamper, Some((0, TamperKind::HashMismatch)));
}

#[test]
fn verify_ops_tamper() {
    let mut chain = legal_chain();
    chain[0].operations = vec![update_op()]; // 改 operations 未重算 hash
    let r = verify(chain);
    assert!(!r.chain_verified);
    assert_eq!(r.tamper, Some((0, TamperKind::HashMismatch)));
}

#[test]
fn verify_prev_tamper() {
    let mut chain = legal_chain();
    chain[1].prev_hash = "00".repeat(32); // 改 prev_hash
    let r = verify(chain);
    assert!(!r.chain_verified);
    assert_eq!(r.tamper, Some((1, TamperKind::PrevLinkMismatch)));
}

#[test]
fn verify_middle_removed() {
    let chain = legal_chain3();
    let mut removed = vec![chain[0].clone(), chain[2].clone()];
    // 链 [b0, b2]，b2.prev_hash 指向 b1.hash ≠ b0.hash → 链接断。
    removed[1].prev_hash = chain[1].hash.clone(); // 还原成「真删 b1」：b2.prev=b1.hash，但前块是 b0
    let r = verify(removed);
    assert!(!r.chain_verified);
    assert_eq!(r.tamper, Some((1, TamperKind::PrevLinkMismatch)));
}

#[test]
fn verify_swap() {
    let mut chain = legal_chain();
    chain.swap(0, 1); // 相邻交换
    let r = verify(chain);
    assert!(!r.chain_verified);
}

#[test]
fn verify_tail_truncated_with_anchor() {
    let chain = legal_chain3();
    let anchor = anchor_of(&chain);
    let truncated = vec![chain[0].clone(), chain[1].clone()];
    let r = verify_chain(truncated.into_iter().map(Ok), Some(&anchor));
    assert!(!r.chain_verified);
}

#[test]
fn verify_genesis_removed_with_anchor() {
    let chain = legal_chain3();
    let anchor = anchor_of(&chain);
    let removed = vec![chain[1].clone(), chain[2].clone()];
    let r = verify_chain(removed.into_iter().map(Ok), Some(&anchor));
    assert!(!r.chain_verified);
    assert_eq!(r.tamper, Some((0, TamperKind::PrevLinkMismatch)));
}

#[test]
fn verify_tail_truncated_no_anchor_degenerate() {
    // 无 anchor 时尾部截断退化为 true（Python 缺陷，显式断言此退化行为）。
    let chain = legal_chain3();
    let truncated = vec![chain[0].clone(), chain[1].clone()];
    let r = verify(truncated);
    assert!(r.chain_verified);
    assert_eq!(r.block_count, 2);
}

// ---- trace_node / AuditTrace ----

#[test]
fn trace_node_aggregates_in_order() {
    let chain = legal_chain3();
    let ops = trace_node(chain.into_iter(), "ep_0001");
    assert_eq!(ops.len(), 3);
    assert_eq!(ops[0].op_type, OpType::Create);
    assert_eq!(ops[1].op_type, OpType::Update);
    assert_eq!(ops[2].op_type, OpType::Create);
}

#[test]
fn audit_trace_fields_complete() {
    let chain = legal_chain();
    let ops = trace_node(chain.clone().into_iter(), "ep_0001");
    let t = AuditTrace {
        node_id: "ep_0001".to_string(),
        operations: ops.clone(),
        chain_verified: true,
        total_blocks: chain.len(),
    };
    assert_eq!(t.node_id, "ep_0001");
    assert_eq!(t.operations.len(), 2);
    assert!(t.chain_verified);
    assert_eq!(t.total_blocks, 2);
}

// ---- stream：JsonArraySource ----

#[test]
fn json_array_source_parses_blocks() {
    let json = concat!(
        "[",
        "{\"prev_hash\":\"0000000000000000000000000000000000000000000000000000000000000000\",",
        "\"operations\":[],\"timestamp\":\"2026-12-24T00:00:00\",",
        "\"stats\":{\"created\":0,\"updated\":0,\"deleted\":0,\"before_size\":0,\"after_size\":0},",
        "\"hash\":\"h\"}",
        "]"
    );
    let mut src = JsonArraySource::new(json.as_bytes());
    let mut it = src.blocks().unwrap();
    let block = it.next().unwrap().unwrap();
    assert_eq!(block.prev_hash.len(), 64);
    assert!(block.operations.is_empty());
    assert_eq!(block.stats.after_size, 0);
    assert!(it.next().is_none());
}

#[test]
fn json_array_source_bad_json_is_parse_error() {
    let json = "[{\"prev_hash\": 123}]"; // prev_hash 应为字符串
    let mut src = JsonArraySource::new(json.as_bytes());
    let mut it = src.blocks().unwrap();
    let item = it.next().unwrap();
    assert!(item.is_err());
}

fn block_json(prev: &str, node: &str) -> String {
    format!(
        concat!(
            "{{\"prev_hash\":\"{}\",\"operations\":[{{\"op_type\":\"create\",\"node_id\":\"{}\",",
            "\"old_value\":null,\"new_value\":\"x\",\"reason\":\"\"}}],",
            "\"timestamp\":\"2026-12-24T00:00:00\",",
            "\"stats\":{{\"created\":1,\"updated\":0,\"deleted\":0,\"before_size\":0,\"after_size\":1}},",
            "\"hash\":\"h\"}}"
        ),
        prev, node
    )
}

#[test]
fn json_array_source_streams_multiple_blocks_with_whitespace() {
    let mut json = String::from("[\n");
    json.push_str(&block_json(&"0".repeat(64), "ep_1"));
    json.push_str(",\n\t");
    json.push_str(&block_json(&"p".repeat(64), "ep_2"));
    json.push_str("\n]\n");
    let mut src = JsonArraySource::new(json.as_bytes());
    let mut it = src.blocks().unwrap();
    let b0 = it.next().unwrap().unwrap();
    let b1 = it.next().unwrap().unwrap();
    assert_eq!(b0.operations[0].node_id, "ep_1");
    assert_eq!(b1.operations[0].node_id, "ep_2");
    assert!(it.next().is_none());
}

#[test]
fn json_array_source_empty_array() {
    let mut src = JsonArraySource::new("[]".as_bytes());
    let mut it = src.blocks().unwrap();
    assert!(it.next().is_none());
}

#[test]
fn json_array_source_string_with_comma_and_bracket() {
    // node_id 含逗号与方括号，验证分帧不误判顶层分隔符。
    let json = format!("[{}]", block_json(&"0".repeat(64), "ep,[1]"));
    let mut src = JsonArraySource::new(json.as_bytes());
    let mut it = src.blocks().unwrap();
    let b0 = it.next().unwrap().unwrap();
    assert_eq!(b0.operations[0].node_id, "ep,[1]");
    assert!(it.next().is_none());
}
