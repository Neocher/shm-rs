//! TASK-20261229-12 — R9-5 DreamState 持久化（T1–T13 可证伪断言）。
//!
//! hermetic：只写 `std::env::temp_dir()` 下的 unique 目录；不读 `$HOME`、
//! 不碰生产 `data/`、不联网。

use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;
use shm_http::{DreamShared, dream_id};

static NEXT_ID: AtomicU64 = AtomicU64::new(0);

/// 测试用 unique 临时目录（Drop 时尽力清理）。
struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = NEXT_ID.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "shm_dream_persist_{}_{}_{}",
            std::process::id(),
            tag,
            n
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn state_file(&self) -> PathBuf {
        self.path.join("dream_state.json")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn read_json(path: &Path) -> Value {
    let text = fs::read_to_string(path).expect("state file should exist");
    serde_json::from_str(&text).expect("state file should be valid JSON")
}

// ── T1：complete 落盘字段（抓落盘字段错/漏写）──────────────────────────────
#[test]
fn t1_complete_persists_state_file() {
    let tmp = TempDir::new("t1");
    let path = tmp.state_file();
    let shared = DreamShared::new(100.0).with_state_file(path.clone());

    shared.complete(250.0);

    assert!(path.exists(), "complete must create state file");
    let v = read_json(&path);
    assert_eq!(v["version"], 1);
    assert_eq!(v["run_count"], 1);
    assert_eq!(v["has_run"], true);
    assert_eq!(v["last_run_time"].as_f64(), Some(250.0));
    assert_eq!(v["last_activity_time"].as_f64(), Some(250.0));
    assert_eq!(v["new_node_count"], 0);

    // 硬要求 3：固定键序 + 紧凑 JSON（无空格/换行）。
    let raw = fs::read_to_string(&path).unwrap();
    assert_eq!(
        raw,
        "{\"version\":1,\"run_count\":1,\"last_run_time\":250.0,\"last_activity_time\":250.0,\"has_run\":true,\"new_node_count\":0}"
    );
}

// ── T2：重启连续（抓重启计数不连续）────────────────────────────────────────
#[test]
fn t2_restart_restores_count_and_last_dream_time() {
    let tmp = TempDir::new("t2");
    let path = tmp.state_file();
    let first = DreamShared::new(100.0).with_state_file(path.clone());
    first.complete(250.0);

    let second = DreamShared::new(999.0).with_state_file(path.clone());
    let snap = second.snapshot();
    assert_eq!(snap.run_count, 1);
    assert_eq!(snap.last_dream_time, Some(250.0));
    assert!(!snap.running);
    // 硬要求 4：加载后 is_running=false、run_epoch=0。
    assert!(!second.is_running());
    assert_eq!(second.current_epoch(), 0);
}

// ── T3：坏 JSON → 全默认、不 panic（抓坏文件崩溃）────────────────────────────
#[test]
fn t3_bad_json_falls_back_to_defaults() {
    let tmp = TempDir::new("t3");
    let path = tmp.state_file();
    fs::write(&path, b"not json at all \x00\xff").unwrap();

    let shared = DreamShared::new(100.0).with_state_file(path.clone());
    let snap = shared.snapshot();
    assert_eq!(snap.run_count, 0);
    assert_eq!(snap.last_dream_time, None);
    let st = shared.state();
    assert!(!st.scheduler.is_running);
    assert_eq!(st.scheduler.last_run_time, 100.0);
    assert_eq!(st.scheduler.last_activity_time, 100.0);
    assert_eq!(st.scheduler.new_node_count, 0);
}

// ── T4：version 门 + 缺键 default + has_run=false 忽略文件 last_run_time ────
#[test]
fn t4_version_gate_and_missing_keys() {
    // 修正 1：version==1 且缺键 → 保留 run_count=5、其余 default。
    let tmp = TempDir::new("t4a");
    let path = tmp.state_file();
    fs::write(&path, br#"{"version":1,"run_count":5}"#).unwrap();
    let shared = DreamShared::new(100.0).with_state_file(path.clone());
    assert_eq!(shared.snapshot().run_count, 5);
    let st = shared.state();
    assert!(!st.has_run);
    assert_eq!(st.scheduler.last_run_time, 100.0);
    assert_eq!(st.scheduler.last_activity_time, 100.0);
    assert_eq!(st.scheduler.new_node_count, 0);
    assert_eq!(shared.snapshot().last_dream_time, None);

    // 修正 1：version==0 → 全 default。
    let tmp0 = TempDir::new("t4b");
    let path0 = tmp0.state_file();
    fs::write(&path0, br#"{"version":0,"run_count":5}"#).unwrap();
    let shared0 = DreamShared::new(100.0).with_state_file(path0.clone());
    assert_eq!(shared0.snapshot().run_count, 0);
    assert_eq!(shared0.state().scheduler.last_run_time, 100.0);

    // 修正 1：无 version → 全 default。
    let tmp1 = TempDir::new("t4c");
    let path1 = tmp1.state_file();
    fs::write(&path1, br#"{"run_count":5}"#).unwrap();
    let shared1 = DreamShared::new(100.0).with_state_file(path1.clone());
    assert_eq!(shared1.snapshot().run_count, 0);
    assert_eq!(shared1.state().scheduler.last_run_time, 100.0);

    // 硬要求 4：has_run=false 忽略文件 last_run_time，用 start；last_dream_time 仍 None。
    let tmp2 = TempDir::new("t4d");
    let path2 = tmp2.state_file();
    fs::write(
        &path2,
        br#"{"version":1,"has_run":false,"last_run_time":999.0,"last_activity_time":888.0,"run_count":7}"#,
    )
    .unwrap();
    let shared2 = DreamShared::new(100.0).with_state_file(path2.clone());
    let st2 = shared2.state();
    assert_eq!(st2.run_count, 7);
    assert!(!st2.has_run);
    assert_eq!(
        st2.scheduler.last_run_time, 100.0,
        "has_run=false → 用 start"
    );
    assert_eq!(st2.scheduler.last_activity_time, 888.0);
    assert_eq!(shared2.snapshot().last_dream_time, None);
}

// ── T5：截断 JSON → 全默认、不 panic（抓截断崩溃）───────────────────────────
#[test]
fn t5_truncated_json_falls_back_to_defaults() {
    let tmp = TempDir::new("t5");
    let path = tmp.state_file();
    fs::write(&path, b"{").unwrap();

    let shared = DreamShared::new(100.0).with_state_file(path.clone());
    assert_eq!(shared.snapshot().run_count, 0);
    assert_eq!(shared.snapshot().last_dream_time, None);
    assert_eq!(shared.state().scheduler.last_run_time, 100.0);
}

// ── T6：写失败 fail-open（父路径是普通文件 → 写必失败；不 panic、状态仍推进）──
#[test]
fn t6_write_failure_is_fail_open() {
    let tmp = TempDir::new("t6");
    // 确定性失败：父路径是普通文件，不是目录 → create_dir_all/open 必失败。
    let blocker = tmp.path().join("afile");
    fs::write(&blocker, b"i am a regular file").unwrap();
    let path = blocker.join("dream_state.json");

    let shared = DreamShared::new(100.0).with_state_file(path.clone());
    shared.complete(250.0); // 写必失败 → 只 eprintln，不 panic

    let snap = shared.snapshot();
    assert_eq!(snap.run_count, 1, "状态仍推进");
    assert_eq!(snap.last_dream_time, Some(250.0));
    assert_eq!(shared.last_error(), None, "落盘失败不污染 last_error");
    assert!(!path.exists());
}

// ── T7：原子写（抓未 rename / .tmp 泄漏）──────────────────────────────────
#[test]
fn t7_atomic_write_leaves_no_tmp() {
    let tmp = TempDir::new("t7");
    let path = tmp.state_file();
    let shared = DreamShared::new(100.0).with_state_file(path.clone());
    shared.complete(250.0);

    let entries: Vec<String> = fs::read_dir(tmp.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(entries, vec!["dream_state.json".to_string()]);
    assert!(!fs::read_to_string(&path).unwrap().contains('\n'));
}

// ── T8：abort 落盘（抓 abort 未持久化间隔门）────────────────────────────────
#[test]
fn t8_abort_persists_interval_gate() {
    let tmp = TempDir::new("t8");
    let path = tmp.state_file();
    let shared = DreamShared::new(100.0).with_state_file(path.clone());
    shared.complete(250.0);

    shared.abort(300.0);

    let v = read_json(&path);
    assert_eq!(v["last_run_time"].as_f64(), Some(300.0));
    assert_eq!(v["last_activity_time"].as_f64(), Some(300.0));
    assert_eq!(v["run_count"], 1, "abort 不计数");
    assert_eq!(v["has_run"], true);
}

// ── T9：complete_if_epoch stale 不落盘（抓 epoch 守卫绕过落盘）──────────────
#[test]
fn t9_complete_if_epoch_stale_does_not_persist() {
    let tmp = TempDir::new("t9");
    let path = tmp.state_file();
    let shared = DreamShared::new(100.0).with_state_file(path.clone());
    shared.complete(250.0);
    let before = fs::read(&path).unwrap();
    let ino_before = fs::metadata(&path).unwrap().ino();

    assert!(!shared.complete_if_epoch(99, 300.0));

    let after = fs::read(&path).unwrap();
    assert_eq!(before, after, "stale epoch 不得写文件");
    // 原子写是 tmp+rename：即便字节相同也会换 inode，用 inode 锁「未调用 persist」。
    assert_eq!(
        fs::metadata(&path).unwrap().ino(),
        ino_before,
        "stale epoch 不得触发原子写（inode 应不变）"
    );
    assert_eq!(shared.snapshot().run_count, 1);
}

// ── T10：重启连续 + dream_id（epoch 从 1 起、id 跨重启不同）─────────────────
#[test]
fn t10_restart_continuity_and_dream_id_epoch() {
    let tmp = TempDir::new("t10");
    let path = tmp.state_file();
    let first = DreamShared::new(100.0).with_state_file(path.clone());
    first.complete(200.0);
    first.complete(300.0);
    let e1 = first.begin_explicit().expect("accepted before restart");
    assert_eq!(e1, 1);
    let id_before = dream_id(350, e1);
    first.complete(401.0);

    assert_eq!(first.snapshot().run_count, 3);
    assert_eq!(first.snapshot().last_dream_time, Some(401.0));

    let second = DreamShared::new(1000.0).with_state_file(path.clone());
    assert_eq!(second.snapshot().run_count, 3);
    assert_eq!(second.snapshot().last_dream_time, Some(401.0));
    assert_eq!(second.current_epoch(), 0, "epoch 重启归 0");

    let e2 = second.begin_explicit().expect("accepted after restart");
    assert_eq!(e2, 1, "新 trigger epoch 从 1 起");
    let id_after = dream_id(1001, e2);
    assert_ne!(id_before, id_after);
    assert_eq!(id_after, "dream_1001_1");
}

// ── T11：默认不落盘回归（state_file=None 短路）──────────────────────────────
#[test]
fn t11_default_construct_does_not_write() {
    let tmp = TempDir::new("t11");
    let shared = DreamShared::new(0.0);
    shared.complete(5.0);
    assert_eq!(shared.snapshot().run_count, 1);
    let entries = fs::read_dir(tmp.path()).unwrap().count();
    assert_eq!(entries, 0, "未注入 state_file → 不写任何文件");
}

// ── T13：abort_if_epoch stale 不落盘（硬要求 2）─────────────────────────────
#[test]
fn t13_abort_if_epoch_stale_does_not_persist() {
    let tmp = TempDir::new("t13");
    let path = tmp.state_file();
    let shared = DreamShared::new(100.0).with_state_file(path.clone());
    shared.complete(250.0);
    let before = fs::read(&path).unwrap();
    let ino_before = fs::metadata(&path).unwrap().ino();

    assert!(!shared.abort_if_epoch(99, 300.0));

    let after = fs::read(&path).unwrap();
    assert_eq!(before, after, "stale epoch 不得写文件");
    assert_eq!(
        fs::metadata(&path).unwrap().ino(),
        ino_before,
        "stale epoch 不得触发原子写（inode 应不变）"
    );
}
