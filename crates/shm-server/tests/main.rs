//! `shm-server` 二进制入口契约测试（进程级，hermetic：tmp YAML + `env_clear` + port 0）。
//!
//! 硬要求 3：配置缺失 / `api.port` 非 int / 端口占用 → 非零退出 + stderr（不 panic）。
//! 硬要求 1：SIGTERM handler 注册后 serve 正常退出（exit 0）。

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_shm-server");

fn tmp_config(tag: &str, body: &str) -> PathBuf {
    let path =
        std::env::temp_dir().join(format!("shm-server-main-{}-{tag}.yaml", std::process::id()));
    std::fs::write(&path, body).expect("write tmp config");
    path
}

fn clean_cmd() -> Command {
    let mut cmd = Command::new(BIN);
    cmd.env_clear();
    cmd
}

/// 唯一 tmp `SHM_DATA_DIR`（R8W-1 起 `main` 启动即 `open_locked` 真实 DB；测试必须指向 tmp，
/// 不得在仓库 cwd 下建 `./data` 或让并行测试抢同一把锁）。
fn tmp_data_dir(tag: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("shm-server-main-{}-{tag}-data", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn wait_timeout(child: &mut Child, timeout: Duration) -> Option<ExitStatus> {
    let start = Instant::now();
    loop {
        match child.try_wait().expect("try_wait") {
            Some(status) => return Some(status),
            None if start.elapsed() > timeout => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
            None => std::thread::sleep(Duration::from_millis(20)),
        }
    }
}

#[test]
fn missing_config_path_exits_nonzero_with_stderr() {
    let missing = std::env::temp_dir().join(format!(
        "shm-server-missing-{}/defaults.yaml",
        std::process::id()
    ));
    let out = clean_cmd()
        .env("SHM_CONFIG_PATH", &missing)
        .output()
        .expect("run shm-server");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "stderr={stderr:?}");
    assert!(stderr.contains("config"), "stderr={stderr:?}");
    assert!(!stderr.contains("panicked"), "must not panic: {stderr:?}");
}

#[test]
fn invalid_api_port_exits_nonzero_with_stderr() {
    let cfg = tmp_config("bad-port", "api:\n  host: \"127.0.0.1\"\n  port: abc\n");
    let out = clean_cmd()
        .env("SHM_CONFIG_PATH", &cfg)
        .output()
        .expect("run shm-server");
    let _ = std::fs::remove_file(&cfg);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "stderr={stderr:?}");
    assert!(stderr.contains("api.port"), "stderr={stderr:?}");
    assert!(!stderr.contains("panicked"), "must not panic: {stderr:?}");
}

#[test]
fn occupied_port_exits_nonzero_with_stderr() {
    let occupied = TcpListener::bind("127.0.0.1:0").expect("occupy a port");
    let port = occupied.local_addr().expect("addr").port();
    let cfg = tmp_config(
        "occupied",
        &format!("api:\n  host: \"127.0.0.1\"\n  port: {port}\n"),
    );
    let data_dir = tmp_data_dir("occupied");
    let out = clean_cmd()
        .env("SHM_CONFIG_PATH", &cfg)
        .env("SHM_DATA_DIR", &data_dir)
        .output()
        .expect("run shm-server");
    let _ = std::fs::remove_file(&cfg);
    let _ = std::fs::remove_dir_all(&data_dir);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "stderr={stderr:?}");
    assert!(stderr.contains("bind"), "stderr={stderr:?}");
    assert!(!stderr.contains("panicked"), "must not panic: {stderr:?}");
}

/// T3（main 层）：`SHM_DATA_DIR` 不可创建（父路径是文件）→ exit 1，且未 bind / 未打印
/// listening 行（open_locked 在 bind 之前失败）。
#[test]
fn uncreatable_data_dir_exits_nonzero_before_bind() {
    let blocker =
        std::env::temp_dir().join(format!("shm-server-main-{}-blocker", std::process::id()));
    std::fs::write(&blocker, b"x").expect("write blocker file");
    let data_dir = blocker.join("nested");
    let cfg = tmp_config("bad-data-dir", "api:\n  host: \"127.0.0.1\"\n  port: 0\n");
    let out = clean_cmd()
        .env("SHM_CONFIG_PATH", &cfg)
        .env("SHM_DATA_DIR", &data_dir)
        .output()
        .expect("run shm-server");
    let _ = std::fs::remove_file(&cfg);
    let _ = std::fs::remove_file(&blocker);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "stderr={stderr:?}");
    assert!(
        !stdout.contains("shm-server listening on"),
        "open_locked 失败必须在 bind/打印前退出: stdout={stdout:?}"
    );
    assert!(stderr.contains("data dir"), "stderr={stderr:?}");
    assert!(!stderr.contains("panicked"), "must not panic: {stderr:?}");
}

#[test]
fn starts_with_port_zero_and_exits_zero_on_sigterm() {
    let cfg = tmp_config("sigterm", "api:\n  host: \"127.0.0.1\"\n  port: 0\n");
    let data_dir = tmp_data_dir("sigterm");
    let mut child = clean_cmd()
        .env("SHM_CONFIG_PATH", &cfg)
        .env("SHM_DATA_DIR", &data_dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn shm-server");

    let mut reader = BufReader::new(child.stdout.take().expect("piped stdout"));
    let mut line = String::new();
    let n = reader.read_line(&mut line).expect("read readiness line");
    if n == 0 {
        let mut err = String::new();
        if let Some(mut se) = child.stderr.take() {
            let _ = se.read_to_string(&mut err);
        }
        let _ = wait_timeout(&mut child, Duration::from_secs(2));
        let _ = std::fs::remove_file(&cfg);
        let _ = std::fs::remove_dir_all(&data_dir);
        panic!("child exited before readiness line; stderr={err:?}");
    }
    assert!(
        line.starts_with("shm-server listening on "),
        "unexpected readiness line: {line:?}"
    );
    let addr: SocketAddr = line
        .trim_start_matches("shm-server listening on ")
        .split(' ')
        .next()
        .expect("addr token")
        .parse()
        .expect("parse listening addr");
    assert_ne!(addr.port(), 0, "port 0 must resolve to a random port");

    // 确认真的在监听
    TcpStream::connect_timeout(&addr, Duration::from_millis(500)).expect("server accepts connect");

    // SIGTERM → handler 置位 → serve 退出 → exit 0
    // SAFETY: `child.id()` 是本进程刚 spawn 的子进程 PID。
    let rc = unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    assert_eq!(rc, 0, "kill(SIGTERM) failed");
    let status = wait_timeout(&mut child, Duration::from_secs(5)).expect("child exits on SIGTERM");
    let _ = std::fs::remove_file(&cfg);
    let _ = std::fs::remove_dir_all(&data_dir);
    assert!(status.success(), "expected exit 0, got {status:?}");
}

/// R9-1（硬要求 3）：写一条 → SIGTERM 优雅退出 → 退出钩子 `flush_close` 在
/// flush/scheduler 两后台线程停止后恰好落盘一次；重开 DB 能读到该 episode。
#[test]
fn write_then_sigterm_persists_via_flush_close_after_threads_stopped() {
    use shm_store::{NodeLabel, Query, QueryResult, Store};

    let cfg = tmp_config(
        "sigterm-persist",
        "api:\n  host: \"127.0.0.1\"\n  port: 0\n",
    );
    let data_dir = tmp_data_dir("sigterm-persist");
    let mut child = clean_cmd()
        .env("SHM_CONFIG_PATH", &cfg)
        .env("SHM_DATA_DIR", &data_dir)
        .env("DEV_MODE", "true")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn shm-server");

    let mut reader = BufReader::new(child.stdout.take().expect("piped stdout"));
    let mut line = String::new();
    let n = reader.read_line(&mut line).expect("read readiness line");
    if n == 0 {
        let _ = wait_timeout(&mut child, Duration::from_secs(2));
        let _ = std::fs::remove_file(&cfg);
        let _ = std::fs::remove_dir_all(&data_dir);
        panic!("child exited before readiness line");
    }
    let addr: SocketAddr = line
        .trim_start_matches("shm-server listening on ")
        .split(' ')
        .next()
        .expect("addr token")
        .parse()
        .expect("parse listening addr");

    // POST /memories/episodes（DEV_MODE=true 免鉴权）
    let body = r#"{"content":"sigterm-persist"}"#;
    let request = format!(
        "POST /memories/episodes HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read timeout");
    stream.write_all(request.as_bytes()).expect("write request");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).expect("read response");
    assert!(
        resp.starts_with("HTTP/1.1 200"),
        "write should return 200: {resp:?}"
    );
    let (_, json_body) = resp.split_once("\r\n\r\n").expect("split headers/body");
    let v: serde_json::Value = serde_json::from_str(json_body).expect("parse write response");
    let episode_id = v["episode_id"].as_str().expect("episode_id").to_string();

    // SIGTERM → 优雅退出 → flush_close 落盘
    // SAFETY: `child.id()` 是本进程刚 spawn 的子进程 PID。
    let rc = unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    assert_eq!(rc, 0, "kill(SIGTERM) failed");
    let status = wait_timeout(&mut child, Duration::from_secs(5)).expect("child exits on SIGTERM");
    assert!(status.success(), "expected exit 0, got {status:?}");

    // 重开 DB 读回（子进程已退出，会话释放可能短暂延迟）。
    let db_dir = data_dir.join("shm_overgraph_db");
    let mut store = None;
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(10) {
        match shm_store_overgraph::OverGraphStore::open(&db_dir) {
            Ok(s) => {
                store = Some(s);
                break;
            }
            Err(_) => std::thread::sleep(Duration::from_millis(25)),
        }
    }
    let mut store = store.expect("reopen db after child exit");
    match store
        .execute(&Query::GetNode {
            label: NodeLabel::EpisodeNode,
            key: episode_id.clone(),
        })
        .expect("GetNode")
    {
        QueryResult::Nodes(rows) => assert_eq!(
            rows.len(),
            1,
            "SIGTERM 退出后 flush_close 应把写落盘（{episode_id}）"
        ),
        QueryResult::Empty => panic!("episode {episode_id} 未落盘（flush_close 未执行？）"),
        other => panic!("unexpected GetNode result: {other:?}"),
    }
    let _ = store.close();
    let _ = std::fs::remove_file(&cfg);
    let _ = std::fs::remove_dir_all(&data_dir);
}
