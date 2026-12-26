#!/usr/bin/env python3
"""SHM-RS M8 一致率门入口（stdlib-only）。

默认 offline：两步 shell out hermetic Rust 门（`shadow_report` + `shadow_consistency`），
退出码 = 两步 `subprocess.call` 的 OR（任一非零即非零）；只读 `ops/shadow_report.json`
的 `passed` 打印一行汇总，不另算阈值、不引入第二套阈值。

--live <base>：探测 Rust 只读服务；未就绪 → 打印 BLOCKED 且 exit 2（真实服务未就绪，
不误报数字）。真实双读对拍待 M8 前置（Rust 只读服务 + 真实向量后端）就绪后实现。
"""

import argparse
import json
import subprocess
import sys

BLOCKED_MSG = "BLOCKED: rust read service not available (M8 前置未就绪)"
REPORT_PATH = "ops/shadow_report.json"


def run_offline() -> int:
    """hermetic 门：两步 cargo test，退出码 OR；零网络（不 import socket/urllib）。"""
    steps = [
        ["cargo", "test", "-p", "shm-http", "--test", "shadow_report"],
        ["cargo", "test", "-p", "shm-http", "--test", "shadow_consistency"],
    ]
    rc = 0
    for cmd in steps:
        rc |= subprocess.call(cmd)
    # 读报告 passed 打印一行汇总（只透传，不据此重算阈值）。
    try:
        with open(REPORT_PATH, "r", encoding="utf-8") as f:
            report = json.load(f)
        print(
            "shadow_report summary: "
            f"passed={report.get('passed')} "
            f"rate={report.get('rate')} "
            f"matched={report.get('matched')}/{report.get('total')}"
        )
    except (OSError, ValueError) as exc:
        print(f"shadow_report 读取失败（退出码已由 cargo test 决定）: {exc}")
    return rc


def probe_live(_base: str) -> bool:
    """探测 Rust 只读服务是否就绪。

    Rust 只读服务是 M8 前置待交付（本任务不实现，见 design §0/§3.2），当前未
    部署 → 恒「未就绪」。不向 base 发真实请求（避免误打 Python 参考服务/生产负载）。
    真实就绪判定待 M8 前置任务（Rust 只读服务 + 真实向量后端）落地后实现。
    """
    return False


def run_live(base: str) -> int:
    if not probe_live(base):
        print(BLOCKED_MSG)
        return 2
    # 就绪路径契约（本任务只定义契约，不实现；当前不可达）：
    # 只读、并发 1、失败即停，仅 GET /health + POST /memories/retrieve(limit≤10)
    # + POST /search/vector(limit≤10)，逐请求对拍 → 一致率 → 阈值判定。
    return 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--live",
        metavar="BASE",
        default=None,
        help="对拍目标服务 base URL（如 http://127.0.0.1:8000）",
    )
    args = parser.parse_args(argv)
    if args.live:
        return run_live(args.live)
    return run_offline()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
