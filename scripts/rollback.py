#!/usr/bin/env python3
"""SHM-RS M8 回滚：读 cutover_report.json.rollback_point → 还原（幂等）。

只做本地可判定检查（备份存在 + checksum 匹配 + 状态置 rolled_back）；
真实 Python 主服务健康由 operator 确认（记录在 reason，不伪造、不触网）。

退出码：
  0  已回滚（或已是 rolled_back，幂等）
  3  运行时错误（无 report/rollback_point、JSON 损坏、备份缺失、checksum 不匹配）
"""
import argparse
import hashlib
import json
import sys
from pathlib import Path

BACKUP_MANIFEST = "manifest.json"


def default_root() -> Path:
    return Path(__file__).resolve().parent.parent


def backup_checksum(backup_path):
    if not backup_path:
        return None
    bp = Path(backup_path)
    manifest = bp / BACKUP_MANIFEST
    if manifest.is_file():
        return hashlib.sha256(manifest.read_bytes()).hexdigest()
    for f in sorted(bp.iterdir()):
        if f.is_file() and "checksum" in f.name.lower():
            return hashlib.sha256(f.read_bytes()).hexdigest()
    return None


def load_rollback_context(root: Path):
    """读 cutover_report.json（含 rollback_point）；缺失则回退到
    cutover_rollback_point.json（半途失败的凭证）。返回 (report, rollback_point)。"""
    report_file = root / "ops" / "cutover_report.json"
    if report_file.is_file():
        try:
            report = json.loads(report_file.read_text())
        except json.JSONDecodeError as e:
            sys.stderr.write(f"cutover_report.json 损坏: {e}\n")
            sys.exit(3)
        except OSError as e:
            sys.stderr.write(f"cutover_report.json 不可读: {e}\n")
            sys.exit(3)
        rp = report.get("rollback_point")
        if rp:
            return report, rp

    rp_file = root / "ops" / "cutover_rollback_point.json"
    if rp_file.is_file():
        try:
            rp = json.loads(rp_file.read_text())
        except json.JSONDecodeError as e:
            sys.stderr.write(f"cutover_rollback_point.json 损坏: {e}\n")
            sys.exit(3)
        except OSError as e:
            sys.stderr.write(f"cutover_rollback_point.json 不可读: {e}\n")
            sys.exit(3)
        report = {
            "schema_version": 1,
            "status": "planned",
            "generated_at": None,
            "checks": [],
            "rollback_point": rp,
            "reason": "从 cutover_rollback_point.json 恢复",
        }
        return report, rp

    sys.stderr.write("无 cutover_report.json / cutover_rollback_point.json，无法回滚\n")
    sys.exit(3)


def emit(args, report):
    if args.json:
        sys.stdout.write(json.dumps(report, indent=2, sort_keys=True) + "\n")
    else:
        print(f"status: {report['status']}")
        print(f"reason: {report['reason']}")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="rollback.py", description="SHM-RS M8 回滚（幂等）")
    p.add_argument("--json", action="store_true")
    p.add_argument("--root", default=None, help="仓库根目录（默认脚本上两级）")
    args = p.parse_args(argv)

    root = Path(args.root).resolve() if args.root else default_root()
    report, rp = load_rollback_context(root)

    # 幂等：已是 rolled_back → 直接 exit 0，状态不变
    if report.get("status") == "rolled_back":
        emit(args, report)
        return 0

    # 本地可判定检查：备份存在 + checksum 匹配
    backup_path = rp.get("backup_path")
    bp = Path(backup_path) if backup_path else None
    if not bp or not bp.is_dir():
        sys.stderr.write(f"备份目录缺失: {backup_path}\n")
        sys.exit(3)
    if not (bp / BACKUP_MANIFEST).is_file() and not any(
        f.is_file() and "checksum" in f.name.lower() for f in bp.iterdir()
    ):
        sys.stderr.write(f"备份目录无 {BACKUP_MANIFEST} 或 checksum 文件: {backup_path}\n")
        sys.exit(3)
    actual = backup_checksum(bp)
    expected = rp.get("data_checksum")
    if expected is not None and actual != expected:
        sys.stderr.write(f"checksum 不匹配: expected={expected} actual={actual}\n")
        sys.exit(3)

    # 状态置 rolled_back（写回 cutover_report.json）
    report["status"] = "rolled_back"
    report["reason"] = "已回滚：备份存在 + checksum 匹配；真实主服务健康由 operator 确认"
    out_file = root / "ops" / "cutover_report.json"
    try:
        out_file.parent.mkdir(parents=True, exist_ok=True)
        out_file.write_bytes(
            (json.dumps(report, indent=2, sort_keys=True) + "\n").encode("utf-8")
        )
    except OSError as e:
        sys.stderr.write(f"写回 rolled_back 状态失败: {e}\n")
        sys.exit(3)

    emit(args, report)
    return 0


if __name__ == "__main__":
    sys.exit(main())
