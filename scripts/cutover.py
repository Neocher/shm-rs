#!/usr/bin/env python3
"""SHM-RS M8 切主编排：前置闸（G1 阴影闸 / G2 Rust 单元探测 / G3 备份点）+ 计划 + 回滚点。

本脚本不翻真实流量：--apply 只写 cutover_plan.json / cutover_rollback_point.json /
cutover_report.json（含 rollback_point），真实 flip 是文档化宿主机步骤（docs/CUTOVER.md）。

退出码：
  0  dry-run 前置全过（可切）/ --apply 编排成功
  2  BLOCKED（前置不满足，未切、未写）
  3  运行时错误（文件缺失 / JSON 损坏 / 意外异常）
  1  --apply 中途失败（rollback_point 已落，可用 rollback.py 回退）

stdlib only，无时钟、无网络、无随机（generated_at/recorded_at 均为 null，逐字节确定）。
"""
import argparse
import hashlib
import json
import sys
from pathlib import Path

DEFAULT_THRESHOLD = 0.98
BACKUP_MANIFEST = "manifest.json"


def default_root() -> Path:
    return Path(__file__).resolve().parent.parent


def _json_bytes(obj) -> bytes:
    return (json.dumps(obj, indent=2, sort_keys=True) + "\n").encode("utf-8")


def load_shadow_report(root: Path):
    """读 <root>/ops/shadow_report.json。返回 (report|None, err|None)。"""
    p = root / "ops" / "shadow_report.json"
    if not p.is_file():
        return None, "shadow_report.json missing"
    try:
        return json.loads(p.read_text()), None
    except json.JSONDecodeError as e:
        return None, f"shadow_report.json 损坏: {e}"
    except OSError as e:
        return None, f"shadow_report.json 不可读: {e}"


def check_g1(shadow) -> tuple:
    """G1 阴影一致率闸：schema_version==1 && passed && rate>=threshold
    && mode=="live" && 三面 surfaces[].comparable 全 true。"""
    if not isinstance(shadow, dict):
        return False, "shadow_report 非 JSON 对象"
    if shadow.get("schema_version") != 1:
        return False, "schema_version != 1"
    if shadow.get("passed") is not True:
        return False, "passed != true"
    if shadow.get("mode") != "live":
        return False, "mode != live（offline 报告不能作切主闸依据）"
    rate = shadow.get("rate")
    threshold = shadow.get("threshold", DEFAULT_THRESHOLD)
    if not isinstance(rate, (int, float)):
        return False, "rate 缺失或非数值"
    if rate < threshold:
        return False, f"rate {rate} < threshold {threshold}"
    surfaces = shadow.get("surfaces")
    if not isinstance(surfaces, dict) or not surfaces:
        return False, "surfaces 缺失或为空"
    for name, s in surfaces.items():
        if not isinstance(s, dict) or s.get("comparable") is not True:
            return False, f"surface {name} comparable != true"
    return True, "阴影一致率闸通过（live + 全 comparable + rate>=threshold）"


def check_g2(root: Path) -> tuple:
    """G2 Rust 可运行单元：任一 crate Cargo.toml 有 [[bin]] 或
    crates/shm-http/src/main.rs 存在。"""
    main_rs = root / "crates" / "shm-http" / "src" / "main.rs"
    if main_rs.is_file():
        return True, "crates/shm-http/src/main.rs 存在"
    crates_dir = root / "crates"
    if crates_dir.is_dir():
        for toml in sorted(crates_dir.glob("*/Cargo.toml")):
            try:
                text = toml.read_text()
            except OSError:
                continue
            if "[[bin]]" in text:
                return True, f"{toml} 含 [[bin]] 目标"
    return False, "无 Rust 可运行单元（无 [[bin]] 目标，无 crates/shm-http/src/main.rs）"


def check_g3(backup_path, active_service) -> tuple:
    """G3 备份点：--backup-path 目录存在且含 manifest.json 或 checksum 文件，
    且 --active-service 非空。"""
    if not active_service or not active_service.strip():
        return False, "缺 --active-service"
    if not backup_path:
        return False, "缺 --backup-path"
    bp = Path(backup_path)
    if not bp.is_dir():
        return False, f"备份目录不存在: {backup_path}"
    if (bp / BACKUP_MANIFEST).is_file():
        return True, f"备份目录有效（{BACKUP_MANIFEST}）: {backup_path}"
    for f in sorted(bp.iterdir()):
        if f.is_file() and "checksum" in f.name.lower():
            return True, f"备份目录有效（{f.name}）: {backup_path}"
    return False, f"备份目录无 {BACKUP_MANIFEST} 或 checksum 文件: {backup_path}"


def backup_checksum(backup_path):
    """对备份目录的 manifest.json（或 checksum 文件）内容算 sha256（确定性）。"""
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


def build_rollback_point(active_service, backup_path, release_cycle=0):
    return {
        "active_service": active_service if active_service else None,
        "backup_path": str(Path(backup_path).resolve()) if backup_path else None,
        "data_checksum": backup_checksum(backup_path),
        "recorded_at": None,
        "release_cycle": release_cycle,
    }


def build_report(checks, all_pass, args, root: Path):
    status = "planned" if all_pass else "blocked"
    if all_pass:
        rp = build_rollback_point(args.active_service, args.backup_path,
                                  args.release_cycle)
        reason = "前置全过；编排完成（未翻流量，真实 flip 见 docs/CUTOVER.md）" \
            if args.apply else "前置全过，可执行 --apply"
    else:
        failed = [c for c in checks if not c.get("ok")]
        rp = None
        reason = "；".join(f"{c['id']}: {c['detail']}" for c in failed)
    return {
        "schema_version": 1,
        "status": status,
        "generated_at": None,
        "checks": checks,
        "rollback_point": rp,
        "reason": reason,
    }


def emit(args, report):
    if args.json:
        sys.stdout.write(json.dumps(report, indent=2, sort_keys=True) + "\n")
    else:
        status = report["status"]
        print(f"status: {status}")
        for c in report["checks"]:
            mark = "PASS" if c["ok"] else "FAIL"
            print(f"  [{mark}] {c['id']}: {c['detail']}")
        print(f"reason: {report['reason']}")


def _runtime_error(args, report_json, msg):
    sys.stderr.write(f"runtime error: {msg}\n")
    if args.json:
        sys.stdout.write(report_json)
    return 3


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="cutover.py", description="SHM-RS M8 切主编排")
    p.add_argument("--apply", action="store_true", help="前置全过后写计划/回滚点（不翻流量）")
    p.add_argument("--json", action="store_true", help="机器可读报告打到 stdout")
    p.add_argument("--root", default=None, help="仓库根目录（默认脚本上两级）")
    p.add_argument("--backup-path", default=None, help="G3 校验的备份目录")
    p.add_argument("--active-service", default=None, help="G3 记录的原活动服务单元标识")
    p.add_argument("--release-cycle", type=int, default=0,
                   help="发布周期（逻辑整数计数，默认 0）")
    args = p.parse_args(argv)

    root = Path(args.root).resolve() if args.root else default_root()

    shadow, err = load_shadow_report(root)
    if err:
        # 文件缺失 / JSON 损坏 → 运行时错误 exit 3（区别于闸不过的 BLOCKED exit 2）
        rpt = {
            "schema_version": 1,
            "status": "blocked",
            "generated_at": None,
            "checks": [{"id": "G1", "ok": False, "detail": err}],
            "rollback_point": None,
            "reason": err,
        }
        return _runtime_error(args, json.dumps(rpt, indent=2, sort_keys=True) + "\n", err)

    g1_ok, g1_detail = check_g1(shadow)
    g2_ok, g2_detail = check_g2(root)
    g3_ok, g3_detail = check_g3(args.backup_path, args.active_service)
    g4_detail = "dry-run: 零写入" if not args.apply else "apply: 允许写入（不翻流量）"
    checks = [
        {"id": "G1", "ok": g1_ok, "detail": g1_detail},
        {"id": "G2", "ok": g2_ok, "detail": g2_detail},
        {"id": "G3", "ok": g3_ok, "detail": g3_detail},
        {"id": "G4", "ok": True, "detail": g4_detail},
    ]
    all_pass = g1_ok and g2_ok and g3_ok

    report = build_report(checks, all_pass, args, root)

    if not args.apply:
        emit(args, report)
        return 0 if all_pass else 2

    # --apply：前置不满足 → BLOCKED，不写任何文件
    if not all_pass:
        emit(args, report)
        return 2

    ops_dir = root / "ops"
    rp = build_rollback_point(args.active_service, args.backup_path,
                              args.release_cycle)
    rollback_point_file = ops_dir / "cutover_rollback_point.json"
    plan_file = ops_dir / "cutover_plan.json"
    report_file = ops_dir / "cutover_report.json"

    try:
        ops_dir.mkdir(parents=True, exist_ok=True)
    except OSError as e:
        return _runtime_error(args, json.dumps(report, indent=2, sort_keys=True) + "\n",
                              f"无法创建 ops 目录: {e}")

    # 1) 先落 rollback_point（切主窗口可回滚的凭证）
    try:
        rollback_point_file.write_bytes(_json_bytes(rp))
    except OSError as e:
        return _runtime_error(args, json.dumps(report, indent=2, sort_keys=True) + "\n",
                              f"写 rollback_point 失败: {e}")

    # 2) 写计划（此步失败 → exit 1：rollback_point 已落可回退）
    try:
        plan = {
            "schema_version": 1,
            "generated_at": None,
            "checks": checks,
            "rollback_point": rp,
            "steps": ["gates", "write_rollback_point", "write_plan", "write_report"],
        }
        plan_file.write_bytes(_json_bytes(plan))
    except OSError as e:
        sys.stderr.write(f"apply 中途失败（rollback_point 已落，可回退）: {e}\n")
        return 1

    # 3) 写报告（此步失败 → exit 1：rollback_point 已落可回退）
    try:
        report_file.write_bytes(_json_bytes(report))
    except OSError as e:
        sys.stderr.write(f"apply 中途失败（rollback_point 已落，可回退）: {e}\n")
        return 1

    emit(args, report)
    return 0


if __name__ == "__main__":
    sys.exit(main())
