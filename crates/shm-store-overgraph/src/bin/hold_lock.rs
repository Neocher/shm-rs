//! 测试 helper：持 `<lock_path>` advisory flock 直到被终止（命令行/信号退出）。
//!
//! 用法：`hold_lock <lock_path>` —— 创建并锁住文件，打印 `locked` 到 stdout 后阻塞；
//! 父进程（测试）读到 `locked` 即验证互斥，随后 kill 本进程 → OS 释放 flock。
//!
//! 仅测试用（`cargo test` 自动编译，`env!("CARGO_BIN_EXE_hold_lock")` 取路径）。

use std::io::Write;

fn main() {
    let path = std::env::args()
        .nth(1)
        .expect("usage: hold_lock <lock_path>");
    let file = std::fs::File::create(&path).expect("create lock file");
    file.try_lock().expect("acquire lock");
    println!("locked");
    std::io::stdout().flush().expect("flush stdout");
    // 阻塞至被 kill（SIGKILL/SIGTERM 默认终止 → 进程退出 → OS 释放 flock）。
    loop {
        std::thread::sleep(std::time::Duration::from_secs(3600));
    }
}
