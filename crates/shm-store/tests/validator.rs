//! typed 数据校验器契约测试（design §四 A/B/C/D 组）。
//!
//! A 组：真实 `snapshots/` 正向（全绿 + 具体值 + 确定性）。
//! B 组：合成 corrupt 负向（逐项破坏一个字段，断言对应 check 失败且其余仍跑）。
//! C 组：错误分层（IO/解析 → Err）。
//! D 组：property（固定 seed 破坏一个字段 → 恰一条 check 失败）。

use std::path::{Path, PathBuf};

use shm_store::{CheckOutcome, ValidationReport, Validator};

fn snapshots_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../snapshots")
}

fn validator_fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/validator")
        .join(name)
}

fn check<'a>(r: &'a ValidationReport, name: &str) -> &'a CheckOutcome {
    r.checks
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("missing check {name}"))
}

// ─────────────────────────── A 组：真实 snapshots/ 正向 ───────────────────────────

#[test]
fn a_all_green() {
    let r = Validator::validate(&snapshots_dir()).expect("真实 snapshots 应可校验");
    assert!(r.pass, "真实 snapshots 应全绿: {:?}", r.checks);
    assert_eq!(r.checks.len(), 6, "六项检查全跑");
    for c in &r.checks {
        assert!(c.pass, "check {} should pass: {}", c.name, c.detail);
    }
}

#[test]
fn a_label_counts_typed() {
    let r = Validator::validate(&snapshots_dir()).unwrap();
    let d = &check(&r, "label_mapping").detail;
    assert!(d.contains("node_labels=12"), "detail: {d}");
    assert!(d.contains("edge_labels=7"), "detail: {d}");
}

#[test]
fn a_node_total_54324() {
    let r = Validator::validate(&snapshots_dir()).unwrap();
    assert!(check(&r, "node_total").detail.contains("54324"));
}

#[test]
fn a_audit_blake3_10968() {
    let r = Validator::validate(&snapshots_dir()).unwrap();
    let d = &check(&r, "audit").detail;
    assert!(d.contains("10968"), "detail: {d}");
    assert!(d.contains("blake3"), "detail: {d}");
}

#[test]
fn a_vector_512_8_10() {
    let r = Validator::validate(&snapshots_dir()).unwrap();
    let d = &check(&r, "vector").detail;
    assert!(d.contains("512"), "detail: {d}");
    assert!(d.contains("queries=8"), "detail: {d}");
    assert!(d.contains("top_k=10"), "detail: {d}");
}

#[test]
fn a_community_51801_399631_100() {
    let r = Validator::validate(&snapshots_dir()).unwrap();
    let d = &check(&r, "community").detail;
    assert!(d.contains("51801"), "detail: {d}");
    assert!(d.contains("399631"), "detail: {d}");
    assert!(d.contains("sample=100"), "detail: {d}");
}

#[test]
fn a_deterministic() {
    let r1 = Validator::validate(&snapshots_dir()).unwrap();
    let r2 = Validator::validate(&snapshots_dir()).unwrap();
    assert_eq!(r1, r2);
}

// ─────────────────────────── B 组：合成 corrupt 负向 ───────────────────────────

#[test]
fn b_corrupt_cases() {
    let cases: [(&str, &str); 9] = [
        ("node_total_wrong", "node_total"),
        ("unknown_label", "label_mapping"),
        ("audit_bad_hash", "audit"),
        ("audit_bad_algo", "audit"),
        ("vector_short", "vector"),
        ("vector_bad_score", "vector"),
        ("community_zero", "community"),
        ("community_no_cid", "community"),
        ("manifest_bad_schema", "manifest"),
    ];
    for (dir, expected_fail) in cases {
        let r = Validator::validate(&validator_fixture(dir)).unwrap();
        assert!(!r.pass, "{dir}");
        assert_eq!(r.checks.len(), 6, "{dir}: 六项检查全跑（非 fail-fast）");
        assert!(
            !check(&r, expected_fail).pass,
            "{dir}: {expected_fail} should fail (detail={})",
            check(&r, expected_fail).detail
        );
        let fail_count = r.checks.iter().filter(|c| !c.pass).count();
        assert_eq!(fail_count, 1, "{dir}: 恰一条 check 失败");
    }
}

// ─────────────────────────── C 组：错误分层 ───────────────────────────

#[test]
fn c_missing_manifest_errors() {
    let r = Validator::validate(&validator_fixture("missing_manifest"));
    assert!(r.is_err(), "缺失 manifest.json 应 Err");
}

#[test]
fn c_bad_json_errors() {
    let r = Validator::validate(&validator_fixture("bad_json"));
    assert!(r.is_err(), "label_counts.json 非 JSON 应 Err");
}

// ─────────────────────────── D 组：property（固定 seed） ───────────────────────────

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
}

fn corrupt(dir: &Path, kind: &str) {
    match kind {
        "hash" => replace(
            &dir.join("audit_chain_summary.json"),
            "dddec966f2955a1e9996ff7a008e5e963b8545fc5600569a415829024ccce008",
            "xyz",
        ),
        "score" => replace(&dir.join("vector_topk.json"), "0.5", "1.5"),
        "count" => replace(&dir.join("label_counts.json"), "100", "999"),
        "cid" => replace(
            &dir.join("community_index_summary.json"),
            "\"cid\": \"c1\",",
            "",
        ),
        _ => unreachable!("unknown kind {kind}"),
    }
}

fn replace(path: &Path, from: &str, to: &str) {
    let s = std::fs::read_to_string(path).unwrap();
    assert!(
        s.contains(from),
        "{} should contain {:?}",
        path.display(),
        from
    );
    std::fs::write(path, s.replace(from, to)).unwrap();
}

#[test]
fn d_property_corruption() {
    let base = validator_fixture("valid");
    let r0 = Validator::validate(&base).unwrap();
    assert!(r0.pass, "合法合成快照应全绿");
    assert_eq!(r0.checks.iter().filter(|c| !c.pass).count(), 0);

    let files = [
        "manifest.json",
        "label_counts.json",
        "audit_chain_summary.json",
        "vector_topk.json",
        "community_index_summary.json",
    ];
    let kinds = ["hash", "score", "count", "cid"];
    let mut rng = XorShift(0x1234_5678_9abc_def0);

    for i in 0..8 {
        let kind = kinds[(rng.next() as usize) % kinds.len()];
        let tmp = std::env::temp_dir().join(format!("shm-val-{}-{i}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();
        for f in files {
            std::fs::copy(base.join(f), tmp.join(f)).unwrap();
        }
        corrupt(&tmp, kind);

        let r = Validator::validate(&tmp).unwrap();
        assert!(!r.pass, "kind={kind} 应破坏通过状态");
        let fail_count = r.checks.iter().filter(|c| !c.pass).count();
        assert_eq!(fail_count, 1, "kind={kind}: 恰一条 check 失败");

        // 确定性
        let r2 = Validator::validate(&tmp).unwrap();
        assert_eq!(r, r2, "kind={kind}");

        std::fs::remove_dir_all(&tmp).ok();
    }
}
