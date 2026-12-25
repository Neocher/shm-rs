#!/usr/bin/env python3.12
"""SHM-RS M4 检索微基准录制（TASK-20261224-21）。

运行 `cargo run --release --example bench_pipeline` → 捕获 stdout JSON →
注入 env（host/cpu_model/rustc/os/commit/captured_at/instance）→
写 `benchmarks/retrieval_gate.json`（不覆盖 03 的 baseline.json/schema.json）。

用法：python3.12 scripts/bench_retrieval.py [--release]
"""

import json
import os
import platform
import subprocess
import sys
import time
import uuid

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
OUT_PATH = os.path.join(REPO_ROOT, "benchmarks", "retrieval_gate.json")


def sh(cmd, cwd):
    print(f"$ {' '.join(cmd)}")
    r = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    if r.returncode != 0:
        print(r.stderr, file=sys.stderr)
        sys.exit(r.returncode)
    return r.stdout


def rustc_version():
    try:
        out = subprocess.run(["rustc", "--version"], capture_output=True, text=True)
        return out.stdout.strip()
    except Exception:  # noqa: BLE001
        return "unknown"


def git_commit():
    try:
        out = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
        )
        return out.stdout.strip()
    except Exception:  # noqa: BLE001
        return "unknown"


def main():
    release = "--release" in sys.argv[1:]
    cargo = ["cargo", "run"]
    if release:
        cargo.append("--release")
    cargo += ["--example", "bench_pipeline"]
    stdout = sh(cargo, cwd=REPO_ROOT)
    # 找最后一段完整 JSON（example 输出为单段 JSON）。
    data = json.loads(stdout)

    data["env"] = {
        "host": platform.node(),
        "cpu_model": platform.processor() or "unknown",
        "rustc": rustc_version(),
        "os": f"{platform.system()} {platform.release()}",
        "commit": git_commit(),
        "captured_at": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + "+00:00",
        "instance": "rust-pure-pipeline",
    }

    os.makedirs(os.path.dirname(OUT_PATH), exist_ok=True)
    with open(OUT_PATH, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
        f.write("\n")
    print(f"wrote {OUT_PATH}")
    print(f"  fuse.p50_us={data['pipeline']['fuse']['p50_us']}")
    print(f"  total.p50_us={data['pipeline']['total']['p50_us']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
