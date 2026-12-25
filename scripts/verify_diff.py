#!/usr/bin/env python3.12
"""SHM-RS M4 差分对拍复跑入口（TASK-20261224-20）。

默认离线：只跑 `cargo test -p shm-retrieval --test differential`（hermetic 数据断言）。
`--live http://127.0.0.1:8000`：可选现网复跑（低并发、失败即停），默认关闭（design §7-4）。

用法：
    python3.12 scripts/verify_diff.py                 # 离线（推荐，CI 无服务也绿）
    python3.12 scripts/verify_diff.py --live http://127.0.0.1:8000   # 可选现网复跑
"""

import subprocess
import sys

REPO_ROOT = None  # 由 main 定位


def run_offline() -> int:
    """离线：cargo test 单跑对拍（hermetic）。"""
    cmd = ["cargo", "test", "-p", "shm-retrieval", "--test", "differential"]
    print(f"$ {' '.join(cmd)}")
    r = subprocess.run(cmd, cwd=REPO_ROOT)
    return r.returncode


def run_live(base: str) -> int:
    """可选现网复跑（失败即停，低并发）。仅 GET /health 探活 + 一次 retrieve 冒烟。"""
    import json
    import urllib.request

    base = base.rstrip("/")
    print(f"[live] probing {base} (low concurrency, fail-fast) ...")
    try:
        with urllib.request.urlopen(f"{base}/health", timeout=5) as r:
            if r.status != 200:
                print(f"FAIL: /health status {r.status}")
                return 1
            print("  /health OK")
        # 一次 retrieve 冒烟（只读，低并发）
        body = json.dumps({"query": "differential smoke", "limit": 3}).encode()
        req = urllib.request.Request(
            f"{base}/memories/retrieve",
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as r:
            if r.status != 200:
                print(f"FAIL: /memories/retrieve status {r.status}")
                return 1
            print("  /memories/retrieve OK")
    except Exception as e:  # noqa: BLE001
        print(f"FAIL: {e}")
        return 1
    # 仍跑离线对拍（fixtures 是权威）
    return run_offline()


def main(argv):
    global REPO_ROOT
    import os

    REPO_ROOT = os.path.abspath(
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
    )
    if "--live" in argv:
        idx = argv.index("--live")
        base = argv[idx + 1] if idx + 1 < len(argv) else "http://127.0.0.1:8000"
        return run_live(base)
    return run_offline()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
