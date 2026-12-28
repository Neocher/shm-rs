//! 跨进程单写者锁（design §5 #9/#10/#15）。
//!
//! - 真 spawn 子进程 `hold_lock` 持 `<db_dir>.lock` advisory flock；
//! - 父进程 `open_locked` 同路径 → `Err("database locked by another process")`；
//! - kill 子进程 → 释放锁 → 父 `open_locked` 成功；
//! - 测试结束清理 tmp 目录 + `<db_dir>.lock`（无残留锁文件）。

mod common;

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use common::{db_guard, fresh_dir};
use shm_store::StoreError;
use shm_store_overgraph::OverGraphStore;

/// 锁文件兄弟路径（与 `store.rs::lock_file_path` 同口径：`<db_dir>.lock`）。
fn lock_path(dir: &Path) -> PathBuf {
    let mut os = dir.as_os_str().to_owned();
    os.push(".lock");
    PathBuf::from(os)
}

/// spawn 子进程持锁，阻塞至其打印 `locked` 后返回 `Child`（持锁中）。
fn spawn_holder(lock: &Path) -> std::process::Child {
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_hold_lock"))
        .arg(lock)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("spawn hold_lock");
    let mut line = String::new();
    BufReader::new(child.stdout.take().expect("child stdout"))
        .read_line(&mut line)
        .expect("read locked marker");
    assert_eq!(line.trim(), "locked", "子进程应打印 locked 标记");
    child
}

/// #9 子进程持锁时，父 `open_locked` 同路径 → `Err(locked)`。
#[test]
fn open_locked_blocks_on_second_process() {
    let _g = db_guard();
    let dir = fresh_dir("proc_lock_blocks");
    let lock = lock_path(&dir);

    let mut child = spawn_holder(&lock);
    let err = OverGraphStore::open_locked(&dir).unwrap_err();
    match &err {
        StoreError::Other(msg) => {
            assert!(msg.contains("locked"), "锁错误文本应含 locked，得：{msg}");
        }
        other => panic!("期望 StoreError::Other(locked)，得 {other:?}"),
    }

    // 清理：kill 子进程 + 删 tmp 与锁文件。
    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_file(&lock);
}

/// #10 子进程退出释放锁 → 父 `open_locked` 成功。
#[test]
fn open_locked_succeeds_after_child_exits() {
    let _g = db_guard();
    let dir = fresh_dir("proc_lock_release");
    let lock = lock_path(&dir);

    let mut child = spawn_holder(&lock);
    // 先确认持锁中：父 open_locked 失败。
    assert!(
        OverGraphStore::open_locked(&dir).is_err(),
        "子进程持锁时父必须失败"
    );
    // 子进程退出 → 释放 flock。
    child.kill().expect("kill child");
    child.wait().expect("wait child");

    let mut store = OverGraphStore::open_locked(&dir).expect("子进程退出后 open_locked 应成功");
    store.close().unwrap();

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_file(&lock);
}

/// #15 跨进程锁全链：spawn 持锁 → 父 Err → 子退出 → 父成功 → 无残留锁文件。
#[test]
fn cross_process_lock_full_cycle_no_residual() {
    let _g = db_guard();
    let dir = fresh_dir("proc_lock_full");
    let lock = lock_path(&dir);

    // 1. 子进程持锁。
    let mut child = spawn_holder(&lock);
    // 2. 父 open_locked → Err。
    let err = OverGraphStore::open_locked(&dir).unwrap_err();
    assert!(
        matches!(&err, StoreError::Other(m) if m.contains("locked")),
        "持锁中父 open_locked 必须 Err(locked)，得 {err:?}"
    );
    // 3. 子进程退出。
    child.kill().expect("kill");
    child.wait().expect("wait");
    // 4. 父 open_locked 成功。
    let mut store = OverGraphStore::open_locked(&dir).expect("释放后重开成功");
    store.close().unwrap();
    // 5. 清理：删除 tmp 目录（连同 DB）与侧车锁文件 → 无残留。
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_file(&lock);
    assert!(!lock.exists(), "测试结束不得残留锁文件 {}", lock.display());
    assert!(!dir.exists(), "测试结束不得残留 DB 目录");
}
