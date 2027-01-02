//! 把当前提交号写进 `SHM_COMMIT`，供 `/health` 显示。

use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    let text = String::from_utf8(out.stdout).ok()?;
    out.status.success().then(|| text.trim().to_string())
}

fn main() {
    println!("cargo:rerun-if-changed=..");
    // 每次提交、切换分支都会追加这个文件。
    if let Some(log) = git(&["rev-parse", "--git-path", "logs/HEAD"]) {
        println!("cargo:rerun-if-changed={log}");
    }
    let commit = match git(&["rev-parse", "--short", "HEAD"]) {
        Some(c) => match git(&["status", "--porcelain", "--untracked-files=no"]) {
            Some(s) if s.is_empty() => c,
            _ => format!("{c}-dirty"),
        },
        None => "unknown".to_string(),
    };
    println!("cargo:rustc-env=SHM_COMMIT={commit}");
}
