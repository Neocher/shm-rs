#!/usr/bin/env python3
"""SHM-RS R8 手动回滚：stop new → start old（幂等；dry-run 默认零副作用）。

用法:
  flip_rollback.py [--active-service shm-server.service] [--new-service shm-rs-server.service]
                   [--apply] [--json] [--root <root>]

- 默认 dry-run：打印 `systemctl --user stop <new>` + `systemctl --user start <active>` 计划，
  不调 runner、不写任何文件，exit 0。
- `--apply`：stop new → start old。**幂等**：连续两次 --apply 都执行同样两步、均 exit 0
  （systemctl stop 对已停服务无害、start 对已起服务无害）。
- 失败：stop new 失败 → exit 3 且**不 start old**（避免 new 未停就起 old 的双 bind）；
  start old 失败 → exit 3。

退出码:
  0  dry-run 预览完成 / 回滚完成
  2  拒绝（服务名为空）
  3  systemctl 失败

不写任何文件（不写 ops/flip_report.json；数据回滚点校验由既有 rollback.py 负责）。
stdlib only；无时钟、无随机。与 flip_cutover.py 共享 flip_common.py 的抽象。
"""
import argparse
import json
import sys
from pathlib import Path

from flip_common import (
    DEFAULT_ACTIVE_SERVICE,
    DEFAULT_EMBED_SERVICE,
    DEFAULT_NEW_SERVICE,
    RealSystemctlRunner,
    run_detail,
    step,
    systemctl_line,
)

SCRIPTS_DIR = Path(__file__).resolve().parent


def _emit(args, payload):
    if args.json:
        sys.stdout.write(json.dumps(payload, indent=2, sort_keys=True) + "\n")
        return
    status = payload.get("status")
    print(f"status: {status}")
    if payload.get("mode") == "dry-run":
        print("plan:")
        for i, line in enumerate(payload.get("plan", []), 1):
            print(f"  {i}. {line}")
        return
    for st in payload.get("steps", []):
        mark = "PASS" if st.get("ok") else "FAIL"
        print(f"  [{mark}] {st['id']}: {st['detail']}")
    if payload.get("reason"):
        print(f"reason: {payload['reason']}")


def _refuse(args, reason: str) -> int:
    payload = {"schema_version": 1, "generated_at": None, "status": "refused", "reason": reason}
    if args.json:
        sys.stdout.write(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    else:
        print(f"status: refused\nreason: {reason}")
    return 2


def main(argv=None, runner=None) -> int:
    p = argparse.ArgumentParser(
        prog="flip_rollback.py",
        description="SHM-RS R8 手动回滚（stop new → start old；默认 dry-run，--apply 才执行）",
    )
    p.add_argument("--active-service", default=DEFAULT_ACTIVE_SERVICE,
                   help="原服务单元（回滚后要 start，默认 shm-server.service）")
    p.add_argument("--new-service", default=DEFAULT_NEW_SERVICE,
                   help="新服务单元（回滚要 stop，默认 shm-rs-server.service）")
    p.add_argument("--embed-service", default=DEFAULT_EMBED_SERVICE,
                   help="embed sidecar 单元（默认 shm-embed.service；仅 --manage-embed 时停）")
    p.add_argument("--manage-embed", action="store_true",
                   help="回滚时一并 stop embed sidecar（默认 false，不动 sidecar）")
    p.add_argument("--apply", action="store_true",
                   help="真正执行 systemctl stop new + start old（默认 dry-run 零副作用）")
    p.add_argument("--json", action="store_true", help="机器可读结果打到 stdout")
    p.add_argument("--root", default=None,
                   help="仓库根（本脚本不写文件；接受该参数与 flip_cutover.py 对齐）")
    args = p.parse_args(argv)

    active = args.active_service.strip() if isinstance(args.active_service, str) else ""
    new = args.new_service.strip() if isinstance(args.new_service, str) else ""
    if not active:
        return _refuse(args, "拒绝：--active-service 不能为空")
    if not new:
        return _refuse(args, "拒绝：--new-service 不能为空")

    embed = None
    if getattr(args, "manage_embed", False):
        embed = (getattr(args, "embed_service", "") or "").strip() or "shm-embed.service"
    plan = [
        systemctl_line("stop", new),
        systemctl_line("start", active),
    ]
    if embed:
        plan.append(systemctl_line("stop", embed))

    if not args.apply:
        payload = {
            "schema_version": 1,
            "generated_at": None,
            "mode": "dry-run",
            "status": "dry-run",
            "active_service": active,
            "new_service": new,
            "plan": plan,
        }
        _emit(args, payload)
        return 0

    runner = runner if runner is not None else RealSystemctlRunner()
    steps = []

    rc, out, err = runner.run("stop", new)
    steps.append(step("stop_new", rc == 0, run_detail(rc, out, err)))
    if rc != 0:
        payload = {
            "schema_version": 1,
            "generated_at": None,
            "mode": "apply",
            "status": "failed",
            "active_service": active,
            "new_service": new,
            "steps": steps,
            "reason": f"stop {new} 失败，未 start {active}",
        }
        _emit(args, payload)
        return 3

    rc, out, err = runner.run("start", active)
    steps.append(step("start_old", rc == 0, run_detail(rc, out, err)))
    if rc != 0:
        payload = {
            "schema_version": 1,
            "generated_at": None,
            "mode": "apply",
            "status": "failed",
            "active_service": active,
            "new_service": new,
            "steps": steps,
            "reason": f"start {active} 失败",
        }
        _emit(args, payload)
        return 3

    if embed:
        rc, out, err = runner.run("stop", embed)
        # stop embed 失败不判回滚失败（sidecar 可残留、无害），只记 detail。
        steps.append(step("stop_embed", rc == 0, run_detail(rc, out, err)))

    payload = {
        "schema_version": 1,
        "generated_at": None,
        "mode": "apply",
        "status": "rolled_back",
        "active_service": active,
        "new_service": new,
        "steps": steps,
    }
    _emit(args, payload)
    return 0


if __name__ == "__main__":
    sys.exit(main())
