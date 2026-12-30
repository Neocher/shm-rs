//! TASK-20261229-03（R8W-3）— `audit_chain.json` 文件侧车：流式读 + O(1) 内存追加。
//!
//! 断言 A1–A6 + 修正 1（流式追加：Python 3 块夹具追加 1 块逐字节相等 / `[]` / 缺文件 genesis /
//! 坏尾 Err 原文件不变 / 末尾大块 >64KB 倒读）+ Python 固定 timestamp 对拍。
//! hermetic：只写 `temp_dir()` 唯一目录，不碰生产 data/。

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use shm_governance::audit::{
    AuditOperation as GovOp, BlockStats, OpType as GovOpType, TamperKind, compute_hash,
    verify_chain,
};
use shm_governance::stream::{BlockSource, JsonArraySource};
use shm_http::{
    AuditBackend, AuditChainFile, Clock, FixedClock, HttpConfig, HttpRequest, TokenInfo, handle,
    serialize_audit_block, test_context,
};
use shm_store_overgraph::OverGraphStore;

/// 全局串行化 DB open/close（overgraph 全局参与者池竞争；同 embed_pipeline 口径）。
static DB_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn db_guard() -> std::sync::MutexGuard<'static, ()> {
    DB_SERIAL.lock().unwrap_or_else(|p| p.into_inner())
}

static SEQ: AtomicUsize = AtomicUsize::new(0);

fn fresh_dir(name: &str) -> PathBuf {
    let n = SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "shm_r8w3_audit_{}_{}_{}",
        std::process::id(),
        name,
        n
    ));
    let comps: Vec<String> = dir
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => s.to_str().map(str::to_string),
            _ => None,
        })
        .collect();
    assert!(
        !comps
            .windows(2)
            .any(|w| w[0] == "data" && w[1] == "shm_overgraph_db"),
        "测试目录必须落在 tmp，不得指向生产 data/"
    );
    let _ = fs::create_dir_all(&dir);
    dir
}

fn fixture(name: &str) -> String {
    let p = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/sidecar")
        .join(name);
    fs::read_to_string(&p).unwrap_or_else(|e| panic!("read {}: {e}", p.display()))
}

fn admin_cfg() -> HttpConfig {
    let mut cfg = HttpConfig::default();
    cfg.auth.tokens.insert(
        "secret".to_string(),
        TokenInfo {
            scope: "admin".to_string(),
        },
    );
    cfg
}

fn get_audit(node_id: &str) -> HttpRequest {
    HttpRequest::new("GET", &format!("/memories/audit/{node_id}"))
        .header("Authorization", "Bearer secret")
}

fn block_of(prev: &str, ops: &[GovOp], stats: &BlockStats, ts: &str) -> (String, String) {
    let hash = compute_hash(prev, ops, stats, ts);
    let json = serialize_audit_block(prev, ops, ts, stats, &hash);
    (json, hash)
}

fn empties() -> BlockStats {
    BlockStats {
        created: 0,
        updated: 0,
        deleted: 0,
        before_size: 0,
        after_size: 0,
    }
}

// ═══ A1：夹具 3 块 verify_chain 通过 + trace 正确 ═══

#[test]
fn a1_fixture_three_blocks_verify_ok_and_trace() {
    let dir = fresh_dir("a1");
    let path = dir.join("audit_chain.json");
    fs::write(&path, fixture("audit_chain_3blocks.json")).unwrap();
    let audit = AuditChainFile::new(&path);

    let trace = audit.trace("n1").expect("trace 可用");
    assert_eq!(trace.node_id, "n1");
    assert!(trace.chain_verified, "3 块夹具链必须通过校验");
    assert_eq!(trace.total_blocks, 3);
    assert_eq!(trace.operations.len(), 2);
    assert_eq!(trace.operations[0].op_type, GovOpType::Create);
    assert_eq!(trace.operations[1].op_type, GovOpType::Update);

    // 未知节点 → operations: []（永不 404），链仍 verified。
    let unknown = audit.trace("nope").expect("trace 可用");
    assert!(unknown.operations.is_empty());
    assert!(unknown.chain_verified);
    assert_eq!(unknown.total_blocks, 3);

    let _ = fs::remove_dir_all(&dir);
}

// ═══ A2：篡改块 → tamper Some(HashMismatch) + chain_verified=false ═══

#[test]
fn a2_tampered_block_reports_hash_mismatch() {
    let dir = fresh_dir("a2");
    let path = dir.join("audit_chain.json");
    let raw = fixture("audit_chain_3blocks.json");
    let mut v: serde_json::Value = serde_json::from_str(&raw).unwrap();
    v[0]["operations"][0]["reason"] = serde_json::Value::String("tampered".to_string());
    fs::write(&path, serde_json::to_string(&v).unwrap()).unwrap();

    let file = fs::File::open(&path).unwrap();
    let mut source = JsonArraySource::new(file);
    let blocks = source.blocks().unwrap();
    let report = verify_chain(blocks, None);
    assert!(!report.chain_verified);
    assert_eq!(report.tamper, Some((0, TamperKind::HashMismatch)));

    let audit = AuditChainFile::new(&path);
    let trace = audit.trace("n1").expect("trace 可用");
    assert!(!trace.chain_verified, "篡改链 → chain_verified=false");
    assert_eq!(trace.operations.len(), 2, "仍返回已解析块的 ops");

    let _ = fs::remove_dir_all(&dir);
}

// ═══ A3 + 修正 1：Python 3 块夹具 → 追加 1 块 → 逐字节相等 + verify 通过 ═══

#[test]
fn a3_append_matches_python_json_dump_byte_for_byte() {
    let dir = fresh_dir("a3");
    let path = dir.join("audit_chain.json");
    fs::write(&path, fixture("audit_chain_3blocks.json")).unwrap();

    let meta: serde_json::Value =
        serde_json::from_str(&fixture("audit_append_block4_meta.json")).unwrap();
    let secs = meta["utc_secs"].as_u64().expect("utc_secs");
    let expect_hash = meta["hash"].as_str().expect("hash").to_string();

    let audit = AuditChainFile::with_clock(&path, Box::new(move || secs));
    let ops = vec![
        GovOp {
            op_type: GovOpType::Delete,
            node_id: "n3".to_string(),
            old_value: Some("旧内容".to_string()),
            new_value: None,
            reason: "tau_decay".to_string(),
        },
        GovOp {
            op_type: GovOpType::Update,
            node_id: "n4".to_string(),
            old_value: Some("a".to_string()),
            new_value: Some("b".to_string()),
            reason: "community_merge".to_string(),
        },
    ];
    let stats = BlockStats {
        created: 2,
        updated: 1,
        deleted: 1,
        before_size: 3,
        after_size: 2,
    };

    let hash = audit.append(&ops, &stats).expect("append 成功");
    assert_eq!(hash, expect_hash, "追加块 hash 必须与 Python BLAKE3 相等");

    let actual = fs::read_to_string(&path).unwrap();
    let expected = fixture("audit_chain_4blocks_expected.json");
    assert_eq!(
        actual, expected,
        "追加后文件必须与 Python json.dump(ensure_ascii=False) 输出逐字节相等"
    );

    // 重读 verify_chain 通过（4 块）+ trace 新块 ops。
    let audit2 = AuditChainFile::new(&path);
    let trace = audit2.trace("n3").expect("trace");
    assert!(trace.chain_verified, "追加后链必须通过校验");
    assert_eq!(trace.total_blocks, 4);
    assert_eq!(trace.operations.len(), 1);
    assert_eq!(trace.operations[0].op_type, GovOpType::Delete);
    assert_eq!(trace.operations[0].old_value.as_deref(), Some("旧内容"));
    assert_eq!(trace.operations[0].new_value, None);
    assert_eq!(trace.operations[0].reason, "tau_decay");

    let _ = fs::remove_dir_all(&dir);
}

// ═══ A4：缺 audit 文件 → trace None → HTTP 503 ═══

#[test]
fn a4_missing_audit_file_trace_none_and_http_503() {
    let _g = db_guard();
    let dir = fresh_dir("a4");
    let audit = AuditChainFile::new(dir.join("audit_chain.json"));
    assert!(audit.trace("n1").is_none(), "缺文件 → None（handler 503）");

    let store = OverGraphStore::open(dir.join("db")).expect("open db");
    let store_rc = Arc::new(store);
    let backend = shm_http::OverGraphStoreBackend::with_audit(
        Arc::clone(&store_rc),
        Arc::new(AuditChainFile::new(dir.join("audit_chain.json"))),
    );
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(0));
    let mut ctx = test_context(clock);
    ctx.store = Box::new(backend);

    let resp = handle(get_audit("n1"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 503, "{}", resp.body);
    assert_eq!(resp.body, "{\"detail\":\"Audit chain not available\"}");

    drop(ctx);
    let _ = store_rc.as_ref().clone().close();
    let _ = fs::remove_dir_all(&dir);
}

// ═══ A5：坏 JSON（截断）→ chain_verified=false + 返回已解析 ops ═══

#[test]
fn a5_truncated_json_unverified_but_keeps_parsed_ops() {
    let dir = fresh_dir("a5");
    let path = dir.join("audit_chain.json");
    let full = fixture("audit_chain_3blocks.json");
    let boundary = full.find("}, {").expect("block boundary");
    // 保留第 1 块 + 第 2 块前 120 字节（截断，无闭合 `]`）。
    let truncated = &full[..boundary + 3 + 120];
    fs::write(&path, truncated).unwrap();

    let audit = AuditChainFile::new(&path);
    let trace = audit.trace("n1").expect("坏 JSON → 仍尽力返回已解析 ops");
    assert!(!trace.chain_verified, "坏 JSON → chain_verified=false");
    assert_eq!(trace.total_blocks, 1, "total_blocks 取读到的块数");
    assert_eq!(trace.operations.len(), 1, "第 1 块 n1 的 create op 仍返回");
    assert_eq!(trace.operations[0].op_type, GovOpType::Create);

    let _ = fs::remove_dir_all(&dir);
}

// ═══ A6：247MB 级合成链流式 trace（#[ignore] 大文件用例）═══

#[test]
#[ignore = "big-file streaming test; run with --ignored (SHM_BIG_CHAIN_MB 可选大小, 默认 64)"]
fn a6_big_chain_streaming_trace() {
    let dir = fresh_dir("a6");
    let path = dir.join("audit_chain.json");
    let mb: usize = std::env::var("SHM_BIG_CHAIN_MB")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(64);
    let target_bytes = mb * 1024 * 1024;
    let ts = "2026-12-29T00:00:00";
    let stats = empties();
    let sample_len = block_of(&"0".repeat(64), &[], &stats, ts).0.len();
    let per_block = sample_len + 2;
    let blocks = (target_bytes / per_block).max(1);

    // 流式写（O(单 block) 内存生成）：空 ops / 零 stats 的合成链。
    {
        use std::io::{BufWriter, Write};
        let file = fs::File::create(&path).unwrap();
        let mut w = BufWriter::new(file);
        w.write_all(b"[").unwrap();
        let mut prev = "0".repeat(64);
        for i in 0..blocks {
            if i > 0 {
                w.write_all(b", ").unwrap();
            }
            let (json, hash) = block_of(&prev, &[], &stats, ts);
            w.write_all(json.as_bytes()).unwrap();
            prev = hash;
        }
        w.write_all(b"]").unwrap();
        w.flush().unwrap();
    }

    let audit = AuditChainFile::new(&path);
    let trace = audit.trace("no-such-node").expect("trace");
    assert!(trace.chain_verified, "大链校验必须通过");
    assert_eq!(trace.total_blocks, blocks);
    assert!(trace.operations.is_empty());

    let _ = fs::remove_dir_all(&dir);
}

// ═══ 修正 1 边界：`[]` 空文件 → 写首块 ═══

#[test]
fn append_to_empty_array_file_writes_first_block() {
    let dir = fresh_dir("empty_arr");
    let path = dir.join("audit_chain.json");
    fs::write(&path, "[]").unwrap();

    let audit = AuditChainFile::with_clock(&path, Box::new(|| 1_700_000_000u64));
    let hash = audit.append(&[], &empties()).expect("append 到 [] 成功");

    let content = fs::read_to_string(&path).unwrap();
    let expected_first = compute_hash(&"0".repeat(64), &[], &empties(), "2023-11-14T22:13:20");
    assert_eq!(hash, expected_first);
    assert!(content.starts_with('['));
    assert!(content.ends_with(']'));
    assert!(!content.contains(", {"), "首块不得出现分隔符");
    assert!(content.contains(&hash));

    let trace = AuditChainFile::new(&path).trace("x").unwrap();
    assert!(trace.chain_verified);
    assert_eq!(trace.total_blocks, 1);

    let _ = fs::remove_dir_all(&dir);
}

// ═══ 修正 1 边界：缺文件 → genesis（prev_hash = 64 个 '0'）═══

#[test]
fn append_creates_missing_file_with_genesis_prev_hash() {
    let dir = fresh_dir("missing");
    let path = dir.join("nested").join("audit_chain.json");

    let audit = AuditChainFile::with_clock(&path, Box::new(|| 1_700_000_000u64));
    let ops = vec![GovOp {
        op_type: GovOpType::Create,
        node_id: "n1".to_string(),
        old_value: None,
        new_value: Some("v".to_string()),
        reason: "explicit".to_string(),
    }];
    let stats = BlockStats {
        created: 1,
        updated: 0,
        deleted: 0,
        before_size: 0,
        after_size: 1,
    };
    let hash = audit.append(&ops, &stats).expect("缺文件 → 创建首块");

    let v: serde_json::Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
    let arr = v.as_array().expect("顶层数组");
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["prev_hash"].as_str().unwrap(), "0".repeat(64));
    assert_eq!(arr[0]["hash"].as_str().unwrap(), hash);
    assert_eq!(
        hash,
        compute_hash(&"0".repeat(64), &ops, &stats, "2023-11-14T22:13:20")
    );

    let trace = AuditChainFile::new(&path).trace("n1").unwrap();
    assert!(trace.chain_verified);
    assert_eq!(trace.total_blocks, 1);
    assert_eq!(trace.operations.len(), 1);

    let _ = fs::remove_dir_all(&dir);
}

// ═══ 修正 1 边界：坏尾 → Err 且原文件字节不变（不覆盖/不截断）═══

#[test]
fn append_bad_tail_errors_and_keeps_file_unchanged() {
    for (name, body) in [
        ("garbage", "not json at all"),
        ("bad_object", "[{\"bad\": }]"),
        ("no_close", "[{\"prev_hash\": \"abc\""),
    ] {
        let dir = fresh_dir(name);
        let path = dir.join("audit_chain.json");
        fs::write(&path, body).unwrap();
        let before = fs::read(&path).unwrap();

        let audit = AuditChainFile::with_clock(&path, Box::new(|| 1_700_000_000u64));
        let err = audit
            .append(&[], &empties())
            .expect_err("坏尾必须 Err（不覆盖、不截断）");
        let msg = err.to_string();
        assert!(
            msg.contains("sidecar"),
            "{name}: 错误应带 sidecar 上下文: {msg}"
        );

        let after = fs::read(&path).unwrap();
        assert_eq!(after, before, "{name}: 坏尾时原文件字节必须保持不变");

        let _ = fs::remove_dir_all(&dir);
    }
}

// ═══ 修正 1 边界：末尾大块（>64KB，跨多个倒读分块）倒读正确 ═══

#[test]
fn append_after_block_larger_than_tail_chunk() {
    let dir = fresh_dir("big_tail");
    let path = dir.join("audit_chain.json");
    let ts = "2026-12-29T00:00:00";
    let big = "x".repeat(100_000);

    let (b1, h1) = block_of(&"0".repeat(64), &[], &empties(), ts);
    let ops2 = vec![GovOp {
        op_type: GovOpType::Update,
        node_id: "big".to_string(),
        old_value: Some(big),
        new_value: Some("y".to_string()),
        reason: "big".to_string(),
    }];
    let (b2, h2) = block_of(&h1, &ops2, &empties(), ts);
    assert!(b2.len() > 64 * 1024, "测试前置：尾块必须 >64KB");
    fs::write(&path, format!("[{b1}, {b2}]")).unwrap();

    let audit = AuditChainFile::with_clock(&path, Box::new(|| 1_700_000_000u64));
    let h3 = audit.append(&[], &empties()).expect("大尾块追加成功");
    let expected_h3 = compute_hash(&h2, &[], &empties(), "2023-11-14T22:13:20");
    assert_eq!(h3, expected_h3, "大尾块倒读必须正确取到 prev_hash");

    let trace = AuditChainFile::new(&path).trace("big").unwrap();
    assert!(trace.chain_verified);
    assert_eq!(trace.total_blocks, 3);
    assert_eq!(trace.operations.len(), 1);
    assert_eq!(trace.operations[0].new_value.as_deref(), Some("y"));

    let _ = fs::remove_dir_all(&dir);
}

// ═══ 修正 2 前置：ops 为空也追加块；带尾随空白/换行也正常 ═══

#[test]
fn append_empty_ops_and_trailing_whitespace() {
    let dir = fresh_dir("empty_ops");
    let path = dir.join("audit_chain.json");
    fs::write(&path, "  []  \n").unwrap();

    let audit = AuditChainFile::with_clock(&path, Box::new(|| 1_700_000_000u64));
    let h1 = audit.append(&[], &empties()).expect("空 ops 也追加");
    let h2 = audit.append(&[], &empties()).expect("第二次追加");

    assert_ne!(h1, h2);
    let trace = AuditChainFile::new(&path).trace("x").unwrap();
    assert!(trace.chain_verified);
    assert_eq!(trace.total_blocks, 2);

    let _ = fs::remove_dir_all(&dir);
}

// ═══ 读路径经 HTTP：200 真实形状 ═══

#[test]
fn audit_trace_http_200_with_fixture_chain() {
    let _g = db_guard();
    let dir = fresh_dir("http200");
    let path = dir.join("audit_chain.json");
    fs::write(&path, fixture("audit_chain_3blocks.json")).unwrap();

    let store = OverGraphStore::open(dir.join("db")).expect("open db");
    let store_rc = Arc::new(store);
    let backend = shm_http::OverGraphStoreBackend::with_audit(
        Arc::clone(&store_rc),
        Arc::new(AuditChainFile::new(&path)),
    );
    let clock: Arc<dyn Clock> = Arc::new(FixedClock::new(0));
    let mut ctx = test_context(clock);
    ctx.store = Box::new(backend);

    let resp = handle(get_audit("n1"), &admin_cfg(), &ctx);
    assert_eq!(resp.status, 200, "{}", resp.body);
    let v: serde_json::Value = serde_json::from_str(&resp.body).unwrap();
    assert_eq!(v["node_id"], "n1");
    assert_eq!(v["chain_verified"], true);
    assert_eq!(v["total_blocks"], 3);
    assert_eq!(v["operations"].as_array().unwrap().len(), 2);
    assert_eq!(v["operations"][0]["op_type"], "create");

    drop(ctx);
    let _ = store_rc.as_ref().clone().close();
    let _ = fs::remove_dir_all(&dir);
}

/// 并发追加不丢块、不断链；并发 trace 不读到半个块。
#[test]
fn concurrent_appends_keep_chain_intact() {
    let dir = fresh_dir("concurrent");
    let audit = AuditChainFile::new(dir.join("audit_chain.json"));
    std::thread::scope(|s| {
        for t in 0..4 {
            let audit = &audit;
            s.spawn(move || {
                for i in 0..10 {
                    let op = GovOp {
                        op_type: GovOpType::Create,
                        node_id: format!("n{t}_{i}"),
                        old_value: None,
                        new_value: None,
                        reason: "t".to_string(),
                    };
                    audit.append(&[op], &empties()).expect("append");
                    assert!(audit.trace("n0_0").expect("trace").chain_verified);
                }
            });
        }
    });
    let trace = audit.trace("n0_0").expect("trace");
    assert!(trace.chain_verified);
    assert_eq!(trace.total_blocks, 40);
    let _ = fs::remove_dir_all(&dir);
}

// ── 崩溃恢复：追加写到一半，journal 仍在 ─────────────────────────────────────

/// 建 2 块的链，返回（路径, 追加第 2 块前的字节, 追加后的字节）。
fn two_block_chain(name: &str) -> (PathBuf, Vec<u8>, Vec<u8>) {
    let path = fresh_dir(name).join("audit_chain.json");
    let chain = AuditChainFile::new(&path);
    let op = |id: &str| GovOp {
        op_type: GovOpType::Create,
        node_id: id.to_string(),
        old_value: None,
        new_value: None,
        reason: "r".to_string(),
    };
    chain.append(&[op("n1")], &empties()).unwrap();
    let before = fs::read(&path).unwrap();
    // 第 2 块带空 ops：截在 `"operations": []` 之后也必须认得出是半个块。
    chain.append(&[], &empties()).unwrap();
    let after = fs::read(&path).unwrap();
    assert!(!journal_of(&path).exists(), "正常追加后不留 journal");
    (path, before, after)
}

fn journal_of(path: &Path) -> PathBuf {
    path.with_file_name("audit_chain.json.journal")
}

#[test]
fn torn_append_is_rolled_back_at_every_cut_point() {
    let (path, before, after) = two_block_chain("torn");
    let pos = before.len() - 1; // 旧 `]` 的位置
    for cut in pos..=after.len() {
        fs::write(&path, &after[..cut]).unwrap();
        fs::write(
            journal_of(&path),
            format!("{{\"pos\":{pos},\"empty\":false}}"),
        )
        .unwrap();
        let chain = AuditChainFile::new(&path);
        chain.recover().unwrap_or_else(|e| panic!("cut={cut}: {e}"));
        let expect = if cut == after.len() { &after } else { &before };
        assert_eq!(&fs::read(&path).unwrap(), expect, "cut={cut}");
        assert!(!journal_of(&path).exists());
    }
    // 恢复后可继续追加，整链有效。
    fs::write(&path, &after[..pos + 5]).unwrap();
    fs::write(
        journal_of(&path),
        format!("{{\"pos\":{pos},\"empty\":false}}"),
    )
    .unwrap();
    let chain = AuditChainFile::new(&path);
    chain.append(&[], &empties()).expect("append after crash");
    assert_eq!(chain.last_verified(), None);
    let t = chain.trace("n1").unwrap();
    assert!(t.chain_verified);
    assert_eq!(t.total_blocks, 2);
    assert_eq!(chain.last_verified(), Some(true));
}

#[test]
fn corruption_without_journal_is_left_alone() {
    let (path, _, after) = two_block_chain("nojournal");
    // 截在块内 `"operations": []` 之后：不得误判成空链而续写。
    let text = String::from_utf8(after.clone()).unwrap();
    let cut = text.rfind("[]").unwrap() + 2;
    fs::write(&path, &after[..cut]).unwrap();
    let chain = AuditChainFile::new(&path);
    chain.recover().unwrap();
    assert!(chain.append(&[], &empties()).is_err());
    assert_eq!(fs::read(&path).unwrap(), &after[..cut]);
}
