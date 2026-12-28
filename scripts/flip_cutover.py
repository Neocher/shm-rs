#!/usr/bin/env python3
"""SHM-RS R8 前向切流编排：备份 → stop old → start new → 冒烟 → 失败自动回滚。

默认 **dry-run**（打印完整计划 = 解析出的 `systemctl --user ...` 命令 + 冒烟命令，零副作用，exit 0）；
`--apply` 才真正调用 systemctl（经 `SystemctlRunner`）并写 `<root>/ops/flip_report.json`。
数据不迁移（服务级切换；`--source` 只读，仅交给 backup_data.py 做只读备份）。

流程（--apply）：
  1. backup: `backup_data.py --source S --dest D --apply --force --clean --json`（非 0 → exit 3，不调任何 systemctl）
  2. stop old: `systemctl --user stop <active-service>`（失败 → exit 3，不 start new）
  3. start new: `systemctl --user start <new-service>`
     - 失败 → 自动回滚（B 口径）：`stop <new>` + `start <active>`；回滚成功 exit 1，回滚失败 exit 3
  4. 冒烟：HTTP `/health` + `/api/health` + `/api/version`（仅 loopback）+ 可选 `--smoke-cmd`
     - 失败 → 回滚（同上）：成功 exit 1，失败 exit 3
  5. 全过 → 写报告 status=flipped，exit 0

退出码：
  0  dry-run 预览完成（零副作用）/ --apply flip 成功且冒烟通过
  1  --apply flip 失败但回滚已完成（stop new + start old 成功）
  2  拒绝：缺必填参数、source 缺失、backup-dir 与 source 重叠、非 loopback 冒烟 URL
  3  运行时错误：备份失败、systemctl 失败、回滚自身失败

stdlib only；无时钟、无随机（generated_at 恒 null）。与 cutover.py / rollback.py 解耦。
"""
import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

from flip_common import (
    DEFAULT_ACTIVE_SERVICE,
    DEFAULT_BASE_URL,
    DEFAULT_EMBED_SERVICE,
    DEFAULT_NEW_SERVICE,
    HttpSmokeChecker,
    LoopbackError,
    RealSystemctlRunner,
    SMOKE_GET_PATHS,
    build_report,
    default_root,
    json_bytes,
    rollback_not_run,
    run_detail,
    step,
    systemctl_line,
    validate_loopback_url,
    wait_http_ready,
    write_flip_report,
)

SCRIPTS_DIR = Path(__file__).resolve().parent


def default_backup_runner(source: Path, backup_dir: Path) -> dict:
    """默认备份：子进程跑 backup_data.py，解析 stdout JSON 取 manifest_sha256。"""
    cmd = [
        sys.executable,
        str(SCRIPTS_DIR / "backup_data.py"),
        "--source", str(source),
        "--dest", str(backup_dir),
        "--apply", "--force", "--clean", "--json",
    ]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True)
    except OSError as e:
        return {"exit": 127, "manifest_sha256": None, "detail": f"无法运行 backup_data.py: {e}"}
    rpt = None
    try:
        rpt = json.loads(proc.stdout)
    except (json.JSONDecodeError, TypeError):
        rpt = None
    sha = rpt.get("manifest_sha256") if isinstance(rpt, dict) else None
    detail = f"exit={proc.returncode}"
    if isinstance(rpt, dict):
        detail += f" status={rpt.get('status')}"
    if proc.returncode != 0:
        err = (proc.stderr or "").strip()
        if err:
            detail += f": {err.splitlines()[0]}"
    return {"exit": proc.returncode, "manifest_sha256": sha, "detail": detail}


def run_smoke_cmd(cmd: str, timeout: float = 60.0):
    """可选 --smoke-cmd（operator 注入 MCP/Hermes 探活）；exit 0 = 通过。"""
    try:
        proc = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as e:
        return False, f"smoke-cmd error: {e}"
    if proc.returncode == 0:
        return True, "exit=0"
    tail = (proc.stderr or "").strip() or (proc.stdout or "").strip()
    tail = tail.splitlines()[0] if tail else ""
    return False, (f"exit={proc.returncode}: {tail}" if tail else f"exit={proc.returncode}")


def evaluate_smoke(smoke_checker, smoke_cmd, required_keys, cmd_timeout: float = 60.0):
    """返回 (smoke_ok, smoke_dict, detail)。smoke_dict 仅含 health / mcp_hermes。"""
    res = smoke_checker.check(tuple(required_keys or ()))
    health = bool(res.get("health"))
    mcp_hermes = "manual"
    details = []
    if res.get("detail"):
        details.append(str(res["detail"]))
    if smoke_cmd:
        ok, detail = run_smoke_cmd(smoke_cmd, timeout=cmd_timeout)
        mcp_hermes = "passed" if ok else "failed"
        details.append(f"smoke-cmd {mcp_hermes}: {detail}")
    smoke_ok = health and mcp_hermes != "failed"
    smoke = {"health": health, "mcp_hermes": mcp_hermes}
    detail = "; ".join(d for d in details if d) or "ok"
    return smoke_ok, smoke, detail


def perform_rollback(runner, active: str, new: str, embed: str = None):
    """自动回滚（B 口径）：stop new → start old [→ stop embed]。

    返回 (rollback_dict, ok)。
    - stop new 失败 → 不再 start old（避免 new 未停就起 old 双 bind）；
      rollback.executed=False（F7：回滚自身失败 → executed=false）。
    - stop new 成功但 start old 失败 → executed=False。
    - 两步都 exit 0 → executed=True, ok=True。
    - `embed`（--manage-embed 时给）：start old 之后追加 `stop embed`；**stop embed 失败
      不判回滚失败**（sidecar 可残留、无害），只记 detail。
    """
    rc_stop, out_s, err_s = runner.run("stop", new)
    stop_detail = run_detail(rc_stop, out_s, err_s)
    if rc_stop != 0:
        return {
            "executed": False,
            "ok": False,
            "detail": f"stop {new} failed: {stop_detail}",
        }, False
    rc_start, out_g, err_g = runner.run("start", active)
    start_detail = run_detail(rc_start, out_g, err_g)
    if rc_start != 0:
        return {
            "executed": False,
            "ok": False,
            "detail": f"stop {new}: {stop_detail}; start {active} failed: {start_detail}",
        }, False
    detail = f"stop {new}: {stop_detail}; start {active}: {start_detail}"
    if embed:
        rc_e, out_e, err_e = runner.run("stop", embed)
        detail += f"; stop {embed}: {run_detail(rc_e, out_e, err_e)}"
    return {
        "executed": True,
        "ok": True,
        "detail": detail,
    }, True


def precheck(source_arg, backup_arg, active: str, new: str, base_url: str):
    """返回 (ok, reason)。失败 → 拒绝 exit 2（零副作用）。"""
    if not source_arg:
        return False, "拒绝：缺必填参数 --source"
    if not backup_arg:
        return False, "拒绝：缺必填参数 --backup-dir"
    if not active or not new:
        return False, "拒绝：服务名不能为空"
    source = Path(source_arg).resolve()
    backup_dir = Path(backup_arg).resolve()
    if not source.is_dir():
        return False, f"拒绝：--source 缺失或不是目录: {source}"
    try:
        os.listdir(source)
    except OSError as e:
        return False, f"拒绝：--source 不可读: {e}"
    if backup_dir == source:
        return False, "拒绝：--backup-dir 不能等于 --source"
    if backup_dir.is_relative_to(source):
        return False, "拒绝：--backup-dir 不能位于 --source 内"
    try:
        validate_loopback_url(base_url)
    except LoopbackError as e:
        return False, str(e)
    return True, "ok"


def _dry_run_plan(args, active, new, source, backup_dir):
    plan = [
        "backup: backup_data.py --source " + str(source) + " --dest " + str(backup_dir)
        + " --apply --force --clean",
    ]
    embed = _embed_service(args)
    if embed:
        plan.append("start embed: " + systemctl_line("start", embed))
    plan.extend([
        "stop old: " + systemctl_line("stop", active),
        "start new: " + systemctl_line("start", new),
    ])
    if args.smoke_wait_seconds > 0:
        plan.append(
            "wait ready: GET " + " ".join(SMOKE_GET_PATHS)
            + f" (retry conn/5xx, max {args.smoke_wait_seconds}s, interval 0.5s)"
        )
    else:
        plan.append("wait ready: disabled (--smoke-wait-seconds 0)")
    plan.extend([
        "smoke: " + ", ".join("GET " + args.base_url.rstrip("/") + p for p in SMOKE_GET_PATHS),
    ])
    if args.smoke_require_key:
        plan.append("smoke require keys (/health top-level): " + ", ".join(args.smoke_require_key))
    if args.smoke_cmd:
        plan.append("smoke-cmd: " + args.smoke_cmd)
    else:
        plan.append("smoke mcp_hermes: manual (无 --smoke-cmd；不假报通过)")
    rollback_line = systemctl_line("stop", new) + " ; " + systemctl_line("start", active)
    if embed:
        rollback_line += " ; " + systemctl_line("stop", embed)
    plan.append("rollback on failure: " + rollback_line)
    return {
        "schema_version": 1,
        "generated_at": None,
        "mode": "dry-run",
        "status": "dry-run",
        "active_service": active,
        "new_service": new,
        "source": str(source),
        "backup_dir": str(backup_dir),
        "plan": plan,
        "smoke": {"health": None, "mcp_hermes": "manual"},
        "rollback": rollback_not_run(),
    }


def _emit(args, payload, report_path=None):
    if args.json:
        sys.stdout.write(json.dumps(payload, indent=2, sort_keys=True) + "\n")
        return
    status = payload.get("status")
    if payload.get("mode") == "dry-run":
        print(f"status: {status}")
        print(f"active_service: {payload['active_service']}")
        print(f"new_service: {payload['new_service']}")
        print(f"source: {payload['source']}")
        print(f"backup_dir: {payload['backup_dir']}")
        print("plan:")
        for i, line in enumerate(payload.get("plan", []), 1):
            print(f"  {i}. {line}")
        return
    print(f"status: {status}")
    for st in payload.get("steps", []):
        mark = "PASS" if st.get("ok") else "FAIL"
        print(f"  [{mark}] {st['id']}: {st['detail']}")
    rb = payload.get("rollback") or {}
    print(f"rollback: executed={rb.get('executed')} ok={rb.get('ok')} detail={rb.get('detail')}")
    if report_path is not None:
        print(f"report: {report_path}")


def _embed_service(args):
    """--manage-embed 时返回 embed 服务名，否则 None（默认不改 sidecar 行为）。"""
    if not getattr(args, "manage_embed", False):
        return None
    embed = getattr(args, "embed_service", "") or ""
    embed = embed.strip() if isinstance(embed, str) else ""
    return embed or "shm-embed.service"


def _refuse(args, reason: str) -> int:
    payload = {"schema_version": 1, "generated_at": None, "status": "refused", "reason": reason}
    if args.json:
        sys.stdout.write(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    else:
        print(f"status: refused\nreason: {reason}")
    return 2


def main(argv=None, runner=None, smoke=None, backup_runner=None, smoke_cmd_timeout=60.0,
         wait_sleep_fn=None, wait_now_fn=None) -> int:
    p = argparse.ArgumentParser(
        prog="flip_cutover.py",
        description="SHM-RS R8 前向切流编排（备份→stop old→start new→冒烟→失败自动回滚；默认 dry-run）",
    )
    p.add_argument("--source", default=None, help="数据目录（必填；只读，交给 backup_data.py）")
    p.add_argument("--backup-dir", default=None, help="备份目录（必填）")
    p.add_argument("--active-service", default=DEFAULT_ACTIVE_SERVICE,
                   help="原服务单元（默认 shm-server.service）")
    p.add_argument("--new-service", default=DEFAULT_NEW_SERVICE,
                   help="新服务单元（默认 shm-rs-server.service）")
    p.add_argument("--embed-service", default=DEFAULT_EMBED_SERVICE,
                   help="embed sidecar 单元（默认 shm-embed.service；仅 --manage-embed 时启停）")
    p.add_argument("--manage-embed", action="store_true",
                   help="切流时一并 start/stop embed sidecar（默认 false，不动 sidecar）")
    p.add_argument("--apply", action="store_true",
                   help="真正执行 systemctl 并写 ops/flip_report.json（默认 dry-run 零副作用）")
    p.add_argument("--smoke-cmd", default=None,
                   help="可选冒烟 shell 命令（exit 0=通过；承载 MCP/Hermes 探活）")
    p.add_argument("--smoke-require-key", action="append", default=[], metavar="KEY",
                   help="要求 /health JSON 顶层含该键（可重复）")
    p.add_argument("--smoke-timeout", type=float, default=5.0, help="HTTP 冒烟超时秒（默认 5）")
    p.add_argument("--smoke-wait-seconds", type=float, default=30.0,
                   help="start new 后等待就绪上限秒（等 SMOKE_GET_PATHS 全 200；仅连接错误/5xx 重试；"
                        "默认 30；0 = 关闭等待）")
    p.add_argument("--smoke-cmd-timeout", type=float, default=None,
                   help="--smoke-cmd 超时秒（默认 60）")
    p.add_argument("--base-url", default=DEFAULT_BASE_URL,
                   help="HTTP 冒烟基址（仅 loopback：127.0.0.1 / localhost / ::1）")
    p.add_argument("--json", action="store_true", help="机器可读报告打到 stdout")
    p.add_argument("--root", default=None, help="仓库根（ops/flip_report.json 落此；默认脚本上两级）")
    args = p.parse_args(argv)

    root = Path(args.root).resolve() if args.root else default_root()
    active = args.active_service.strip() if isinstance(args.active_service, str) else ""
    new = args.new_service.strip() if isinstance(args.new_service, str) else ""

    ok, reason = precheck(args.source, args.backup_dir, active, new, args.base_url)
    if not ok:
        return _refuse(args, reason)

    source = Path(args.source).resolve()
    backup_dir = Path(args.backup_dir).resolve()

    if not args.apply:
        payload = _dry_run_plan(args, active, new, source, backup_dir)
        _emit(args, payload)
        return 0

    runner = runner if runner is not None else RealSystemctlRunner()
    backup_fn = backup_runner if backup_runner is not None else default_backup_runner
    if smoke is None:
        smoke = HttpSmokeChecker(args.base_url, timeout=args.smoke_timeout)
    cmd_timeout = (
        args.smoke_cmd_timeout if args.smoke_cmd_timeout is not None else smoke_cmd_timeout
    )

    steps = []
    smoke_summary = {"health": None, "mcp_hermes": "manual"}
    rollback = rollback_not_run()
    backup_sha = None

    def finish(status: str, code: int) -> int:
        report = build_report(
            active, new, str(backup_dir), backup_sha, steps, smoke_summary, rollback, status
        )
        try:
            path = write_flip_report(root, report)
        except OSError as e:
            sys.stderr.write(f"runtime error: 写 flip_report 失败: {e}\n")
            _emit(args, report)
            return 3
        _emit(args, report, report_path=path)
        return code

    # 1) backup（失败 → exit 3 且不调任何 systemctl）
    bres = backup_fn(source, backup_dir)
    bcode = bres.get("exit", 3)
    backup_sha = bres.get("manifest_sha256")
    bdetail = bres.get("detail") or f"exit={bcode}"
    steps.append(step("backup", bcode == 0, bdetail))
    if bcode != 0:
        return finish("failed", 3)

    # 1b) start embed（--manage-embed 时；失败 → exit 3，不 stop old）
    embed = _embed_service(args)
    if embed:
        rc, out, err = runner.run("start", embed)
        steps.append(step("start_embed", rc == 0, run_detail(rc, out, err)))
        if rc != 0:
            return finish("failed", 3)

    # 2) stop old（失败 → exit 3，不 start new）
    rc, out, err = runner.run("stop", active)
    steps.append(step("stop_old", rc == 0, run_detail(rc, out, err)))
    if rc != 0:
        return finish("failed", 3)

    # 3) start new（失败 → 自动回滚 stop new + start old；B 口径：成功 exit 1 / 失败 exit 3）
    rc, out, err = runner.run("start", new)
    steps.append(step("start_new", rc == 0, run_detail(rc, out, err)))
    if rc != 0:
        rollback, rb_ok = perform_rollback(runner, active, new, embed)
        return finish("rolled_back" if rb_ok else "failed", 1 if rb_ok else 3)

    # 3b) wait ready（仅真实 HttpSmokeChecker 且 --smoke-wait-seconds > 0；FakeSmoke 注入跳过）
    if args.smoke_wait_seconds > 0 and isinstance(smoke, HttpSmokeChecker):
        wait_kwargs = {}
        if wait_sleep_fn is not None:
            wait_kwargs["sleep_fn"] = wait_sleep_fn
        if wait_now_fn is not None:
            wait_kwargs["now_fn"] = wait_now_fn
        ready, wait_detail = wait_http_ready(
            smoke.base_url, SMOKE_GET_PATHS,
            timeout=args.smoke_wait_seconds, interval=0.5,
            **wait_kwargs,
        )
        steps.append(step("wait_ready", ready, wait_detail))
        if not ready:
            rollback, rb_ok = perform_rollback(runner, active, new, embed)
            return finish("rolled_back" if rb_ok else "failed", 1 if rb_ok else 3)

    # 4) 冒烟（失败 → 回滚：成功 exit 1 / 失败 exit 3）
    smoke_ok, smoke_summary, smoke_detail = evaluate_smoke(
        smoke, args.smoke_cmd, args.smoke_require_key, cmd_timeout=cmd_timeout
    )
    steps.append(step("smoke", smoke_ok, smoke_detail))
    if not smoke_ok:
        rollback, rb_ok = perform_rollback(runner, active, new, embed)
        return finish("rolled_back" if rb_ok else "failed", 1 if rb_ok else 3)

    # 5) 全过
    return finish("flipped", 0)


if __name__ == "__main__":
    sys.exit(main())
