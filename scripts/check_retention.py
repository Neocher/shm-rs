#!/usr/bin/env python3
"""SHM-RS M8 回滚保留检查：判 rollback_point 是否在一个发布周期窗口内。

release_cycle 为逻辑整数计数（非日历时间，保确定性）。窗口 = ops/rollback_config.json
的 retention_window_cycles（默认 1）。

退出码：
  0  in_window（可回滚）
  2  expired（超窗，回滚技术上仍可但须 operator 确认；清理走 cleanup_rollback.py --force）
  3  missing（无 rollback_point / 无 release_cycle 字段 / JSON 损坏）

stdlib only，无时钟、无网络。
"""
import argparse
import json
import sys
from pathlib import Path

DEFAULT_WINDOW = 1


def default_root() -> Path:
    return Path(__file__).resolve().parent.parent


def read_rollback_point(root: Path):
    """读 rollback_point（cutover_report.json → cutover_rollback_point.json 回退）。
    返回 (point|None, err|None)，不 exit。"""
    report_file = root / "ops" / "cutover_report.json"
    if report_file.is_file():
        try:
            report = json.loads(report_file.read_text())
        except (json.JSONDecodeError, OSError) as e:
            return None, f"cutover_report.json 损坏/不可读: {e}"
        rp = report.get("rollback_point")
        if rp:
            return rp, None
    rp_file = root / "ops" / "cutover_rollback_point.json"
    if rp_file.is_file():
        try:
            return json.loads(rp_file.read_text()), None
        except (json.JSONDecodeError, OSError) as e:
            return None, f"cutover_rollback_point.json 损坏/不可读: {e}"
    return None, None


def read_window(root: Path) -> int:
    cfg = root / "ops" / "rollback_config.json"
    if cfg.is_file():
        try:
            data = json.loads(cfg.read_text())
        except (json.JSONDecodeError, OSError):
            data = {}
        w = data.get("retention_window_cycles", DEFAULT_WINDOW)
        if isinstance(w, int) and not isinstance(w, bool) and w >= 0:
            return w
    return DEFAULT_WINDOW


def classify(cycle, current, window):
    if cycle is None:
        return "missing"
    if cycle <= current < cycle + window:
        return "in_window"
    return "expired"


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="check_retention.py",
                                description="SHM-RS M8 回滚保留检查")
    p.add_argument("--current-cycle", type=int, required=True,
                   help="当前发布周期（逻辑整数）")
    p.add_argument("--root", default=None, help="仓库根目录（默认脚本上两级）")
    p.add_argument("--json", action="store_true", help="机器可读输出到 stdout")
    args = p.parse_args(argv)

    root = Path(args.root).resolve() if args.root else default_root()
    window = read_window(root)
    rp, err = read_rollback_point(root)

    cycle = None
    if isinstance(rp, dict):
        c = rp.get("release_cycle")
        if isinstance(c, int) and not isinstance(c, bool):
            cycle = c
    status = classify(cycle, args.current_cycle, window)

    result = {
        "schema_version": 1,
        "status": status,
        "release_cycle": cycle,
        "current_cycle": args.current_cycle,
        "retention_window_cycles": window,
    }
    if err:
        result["detail"] = err

    if args.json:
        sys.stdout.write(json.dumps(result, indent=2, sort_keys=True) + "\n")
    else:
        print(f"status: {status}")
        if cycle is not None:
            print(f"release_cycle: {cycle}")
        print(f"current_cycle: {args.current_cycle}")
        print(f"retention_window_cycles: {window}")

    return {"in_window": 0, "expired": 2, "missing": 3}[status]


if __name__ == "__main__":
    sys.exit(main())
