#!/usr/bin/env python3
"""SHM-RS M8 回滚演练：在 --root（测试 tmp）上演练 rollback.py 的还原（复用其逻辑）。

默认 dry-run：只读校验「备份存在 + checksum 匹配」，零写入。
--apply：import rollback 复用 load_rollback_context/backup_checksum/main 执行还原，
状态置 rolled_back，写 <root>/drill_report.json（generated_at:null，逐字节确定）。

诚实边界：本仓无 Rust 可运行服务可切回，演练只做本地可判定检查（备份存在 + checksum
匹配 + 状态置 rolled_back）；真实 Python 主服务健康由 operator 确认，不伪造真实切流。

退出码：
  0  dry-run 校验通过 / --apply 演练通过
  3  运行时错误（无 rollback_point / 备份缺失 / checksum 不匹配 / 回滚失败）
"""
import argparse
import contextlib
import io
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import rollback  # 复用 36 逻辑（有 __main__ guard，import 无副作用）


def default_root() -> Path:
    return Path(__file__).resolve().parent.parent


def emit(drill, json_out):
    if json_out:
        sys.stdout.write(json.dumps(drill, indent=2, sort_keys=True) + "\n")
    else:
        print(f"scenario: {drill['scenario']}")
        print(f"dry_run: {drill['dry_run']}")
        for c in drill["checks"]:
            mark = "PASS" if c["ok"] else "FAIL"
            print(f"  [{mark}] {c['id']}")
        print(f"rolled_back: {drill['rolled_back']}")


def run_drill(root: Path, apply: bool, json_out: bool) -> int:
    try:
        _report, rp = rollback.load_rollback_context(root)
    except SystemExit as e:
        return int(e.code or 3)

    backup_path = rp.get("backup_path") if isinstance(rp, dict) else None
    bp = Path(backup_path) if backup_path else None
    backup_exists = bool(
        bp and bp.is_dir() and (bp / rollback.BACKUP_MANIFEST).is_file()
    )
    actual = rollback.backup_checksum(bp)
    expected = rp.get("data_checksum") if isinstance(rp, dict) else None
    checksum_match = (expected is None) or (actual == expected)

    rolled_back = False
    if apply:
        # 复用 rollback.main 执行还原（写 ops/cutover_report.json status=rolled_back）
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = rollback.main(["--root", str(root), "--json"])
        if rc != 0:
            return 3
        try:
            report2, _ = rollback.load_rollback_context(root)
        except SystemExit:
            return 3
        rolled_back = report2.get("status") == "rolled_back"

    checks = [
        {"id": "backup_exists", "ok": backup_exists},
        {"id": "checksum_match", "ok": checksum_match},
        {"id": "status_rolled_back", "ok": rolled_back},
    ]

    if not apply:
        reason = ("dry-run 校验通过（备份存在 + checksum 匹配）；--apply 才会置 rolled_back"
                  "并写 drill_report.json" if (backup_exists and checksum_match)
                  else "dry-run 校验失败")
        drill = {
            "schema_version": 1,
            "scenario": "rollback_drill",
            "dry_run": True,
            "checks": checks,
            "rolled_back": False,
            "reason": reason,
            "generated_at": None,
        }
        emit(drill, json_out)
        return 0 if (backup_exists and checksum_match) else 3

    reason = ("演练通过：本地可判定检查全过；真实主服务健康由 operator 确认"
              if rolled_back else "演练失败")
    drill = {
        "schema_version": 1,
        "scenario": "rollback_drill",
        "dry_run": False,
        "checks": checks,
        "rolled_back": rolled_back,
        "reason": reason,
        "generated_at": None,
    }
    emit(drill, json_out)
    out = root / "drill_report.json"
    out.write_bytes((json.dumps(drill, indent=2, sort_keys=True) + "\n").encode("utf-8"))
    return 0 if rolled_back else 3


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="rollback_drill.py",
                                description="SHM-RS M8 回滚演练")
    p.add_argument("--apply", action="store_true",
                   help="执行演练（复用 rollback 还原）并写 drill_report.json")
    p.add_argument("--json", action="store_true")
    p.add_argument("--root", default=None)
    args = p.parse_args(argv)
    root = Path(args.root).resolve() if args.root else default_root()
    return run_drill(root, args.apply, args.json)


if __name__ == "__main__":
    sys.exit(main())
