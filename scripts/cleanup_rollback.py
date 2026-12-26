#!/usr/bin/env python3
"""SHM-RS M8 回滚保留清理：超窗后由 operator 显式 --force 清理运行期产物。

不删只读配置（ops/rollback_config.json、ops/shadow_*.json）。无 --force 一律拒绝（exit 2）。

删除目标（运行期产物）：
  ops/cutover_report.json
  ops/cutover_rollback_point.json
  ops/cutover_plan.json
  drill_report.json

退出码：
  0  清理完成
  2  未授权（无 --force）
  3  运行时错误
"""
import argparse
import json
import sys
from pathlib import Path

RUNTIME_ARTIFACTS = [
    "ops/cutover_report.json",
    "ops/cutover_rollback_point.json",
    "ops/cutover_plan.json",
    "drill_report.json",
]


def default_root() -> Path:
    return Path(__file__).resolve().parent.parent


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="cleanup_rollback.py",
                                description="SHM-RS M8 回滚保留清理（须 --force）")
    p.add_argument("--force", action="store_true", help="显式确认清理运行期产物")
    p.add_argument("--root", default=None, help="仓库根目录（默认脚本上两级）")
    p.add_argument("--json", action="store_true")
    args = p.parse_args(argv)

    root = Path(args.root).resolve() if args.root else default_root()
    targets = [root / rel for rel in RUNTIME_ARTIFACTS]

    if not args.force:
        existing = [t for t in targets if t.exists()]
        detail = "无 --force，拒绝清理"
        if existing:
            detail += f"（{len(existing)} 个运行期产物存在）"
        if args.json:
            sys.stdout.write(json.dumps(
                {"schema_version": 1, "cleaned": False, "reason": detail},
                indent=2, sort_keys=True) + "\n")
        else:
            print("status: refused")
            print(f"reason: {detail}")
        return 2

    cleaned = []
    for t in targets:
        if t.is_file():
            try:
                t.unlink()
                cleaned.append(t.relative_to(root).as_posix())
            except OSError as e:
                sys.stderr.write(f"删除失败 {t}: {e}\n")
                return 3

    if args.json:
        sys.stdout.write(json.dumps(
            {"schema_version": 1, "cleaned": True, "removed": cleaned},
            indent=2, sort_keys=True) + "\n")
    else:
        print("status: cleaned")
        for c in cleaned:
            print(f"  removed: {c}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
