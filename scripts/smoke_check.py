#!/usr/bin/env python3
"""SHM-RS R8 冒烟检查（stdlib only；无时钟、无随机，generated_at 恒 null）。

检查项：
- GET /health：200 且为 JSON 且「默认 18 个点号路径键」全部存在（默认键从
  golden/health.json 的 keys 派生：去掉与 record_if_present 匹配的项，
  community_metrics.* 不要求）。
- GET /api/health、GET /api/version：均 200。
- MCP 4 工具 / Hermes memory：本仓无可运行 MCP 端点、无 Hermes 读探活端点，
  恒报 "manual"（不假报通过、不误判失败）；可由 operator 通过 --mcp-cmd /
  --hermes-cmd 注入只读探活命令（exit 0 = passed，非 0 = failed）。

退出码：0 全绿（manual 不判失败）/ 1 任一自动项失败或注入命令非 0 /
2 拒绝（参数错误、非 loopback URL）/ 3 运行时错误。

只复用 flip_common 的 loopback 校验与确定性 JSON 工具（不重构 flip_common）；
点号路径检查内联于此（HttpSmokeChecker 只查顶层键，不支持点号路径）。
仅允许 loopback base-url；不触网、不调 systemctl、不碰生产 data/。
"""
import argparse
import fnmatch
import json
import math
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))
import flip_common  # noqa: E402

SCHEMA_VERSION = 1
DEFAULT_BASE_URL = flip_common.DEFAULT_BASE_URL
DEFAULT_TIMEOUT = 5.0
DEFAULT_CMD_TIMEOUT = 60.0
GOLDEN_HEALTH_PATH = SCRIPTS_DIR.parent / "golden" / "health.json"
SMOKE_PATHS = ("/health", "/api/health", "/api/version")
MANUAL = "manual"


# ---- 默认必查键（从 golden/health.json 派生，不硬编码）----

def default_required_keys(golden_path=None) -> list:
    """从 golden/health.json 的 keys 去掉与 record_if_present 匹配的项（保序）。"""
    path = Path(golden_path) if golden_path is not None else GOLDEN_HEALTH_PATH
    data = json.loads(path.read_text(encoding="utf-8"))
    keys = list(data.get("keys") or [])
    patterns = list(data.get("record_if_present") or [])
    return [k for k in keys if not any(fnmatch.fnmatchcase(k, p) for p in patterns)]


# ---- 传输抽象 ----

class Transport:
    """HTTP GET 抽象：get(path) -> (status:int, body:str, err:str)。"""

    def get(self, path: str) -> tuple:
        raise NotImplementedError


class UrlTransport(Transport):
    """仅 loopback 的 urllib 传输（不触网）。"""

    def __init__(self, base_url: str, timeout: float = DEFAULT_TIMEOUT):
        flip_common.validate_loopback_url(base_url)
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def get(self, path: str) -> tuple:
        url = self.base_url + path
        try:
            with urllib.request.urlopen(url, timeout=self.timeout) as resp:
                body = resp.read().decode("utf-8", errors="replace")
                return int(resp.status), body, ""
        except urllib.error.HTTPError as e:
            body = ""
            try:
                body = e.read().decode("utf-8", errors="replace")
            except OSError:
                body = ""
            return int(e.code), body, ""
        except (urllib.error.URLError, OSError) as e:
            return 0, "", str(e)


# ---- 点号路径检查 ----

def has_dotted_key(payload, dotted_key: str) -> bool:
    cur = payload
    for part in dotted_key.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return False
        cur = cur[part]
    return True


def missing_dotted_keys(payload, required_keys) -> list:
    """返回 required_keys 中不在 payload（按点号路径）的键（保序）。"""
    if not isinstance(payload, dict):
        return list(required_keys)
    return [k for k in required_keys if not has_dotted_key(payload, k)]


def _first_line(text: str) -> str:
    tail = (text or "").strip()
    return tail.splitlines()[0] if tail else ""


def check_health(transport: Transport, required_keys) -> tuple:
    """GET /health → (ok, detail)。"""
    status, body, err = transport.get("/health")
    if err:
        return False, "error: " + _first_line(err)
    if status != 200:
        return False, f"status={status}"
    try:
        payload = json.loads(body)
    except (ValueError, TypeError):
        return False, "invalid json"
    missing = missing_dotted_keys(payload, required_keys)
    if missing:
        return False, "missing keys: " + ", ".join(missing)
    return True, "ok"


def check_status_only(transport: Transport, path: str) -> tuple:
    """只看状态码（/api/health、/api/version）。"""
    status, _body, err = transport.get(path)
    if err:
        return False, "error: " + _first_line(err)
    if status != 200:
        return False, f"status={status}"
    return True, "ok"


# ---- 注入命令（MCP / Hermes 探活）----

def run_injected_cmd(cmd: str, timeout: float = DEFAULT_CMD_TIMEOUT) -> tuple:
    """operator 注入的只读探活命令；exit 0 = passed，非 0/异常 = failed。"""
    try:
        proc = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as e:
        return "failed", f"error: {e}"
    if proc.returncode == 0:
        return "passed", "exit=0"
    tail = _first_line(proc.stderr) or _first_line(proc.stdout)
    detail = f"exit={proc.returncode}" + (f": {tail}" if tail else "")
    return "failed", detail


# ---- 报告 ----

def build_report(base_url: str, health: tuple, api_health: tuple, api_version: tuple,
                 mcp: str, hermes: str, status: str) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "generated_at": None,
        "base_url": base_url,
        "health": {"ok": bool(health[0]), "detail": health[1]},
        "api_health": {"ok": bool(api_health[0]), "detail": api_health[1]},
        "api_version": {"ok": bool(api_version[0]), "detail": api_version[1]},
        "mcp": mcp,
        "hermes": hermes,
        "status": status,
    }


def format_human(report: dict) -> str:
    lines = [f"base_url: {report['base_url']}"]
    for name in ("health", "api_health", "api_version"):
        item = report[name]
        lines.append(f"{name}: {'ok' if item['ok'] else 'failed'} ({item['detail']})")
    lines.append(f"mcp: {report['mcp']}")
    lines.append(f"hermes: {report['hermes']}")
    lines.append(f"status: {report['status']}")
    return "\n".join(lines)


def _parse_args(argv):
    p = argparse.ArgumentParser(
        prog="smoke_check.py",
        description="SHM-RS R8 冒烟检查（仅 loopback；MCP/Hermes 默认 manual）",
    )
    p.add_argument("--base-url", default=DEFAULT_BASE_URL,
                   help="HTTP 冒烟基址（仅 loopback：127.0.0.1 / localhost / ::1）")
    p.add_argument("--require-key", action="append", default=[], metavar="KEY",
                   help="要求 /health 含该点号路径键（可重复，叠加在默认键上）")
    p.add_argument("--no-require-default", action="store_true",
                   help="关闭默认 18 键，只保留显式 --require-key")
    p.add_argument("--mcp-cmd", default=None,
                   help="MCP 4 工具只读探活 shell 命令（exit 0=passed；缺省 manual）")
    p.add_argument("--hermes-cmd", default=None,
                   help="Hermes memory 只读探活 shell 命令（exit 0=passed；缺省 manual）")
    p.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT,
                   help="单次 HTTP 超时秒（默认 5）")
    p.add_argument("--json", action="store_true", help="机器可读 JSON 结果打到 stdout")
    return p.parse_args(argv)


def main(argv=None, transport=None) -> int:
    try:
        args = _parse_args(argv)
    except SystemExit as e:
        # argparse 参数错误 → 2
        return int(e.code) if isinstance(e.code, int) else 2

    if not math.isfinite(args.timeout) or args.timeout <= 0:
        print("拒绝：--timeout 必须为正数", file=sys.stderr)
        return 2

    try:
        flip_common.validate_loopback_url(args.base_url)
    except flip_common.LoopbackError as e:
        print(str(e), file=sys.stderr)
        return 2

    try:
        base_keys = [] if args.no_require_default else default_required_keys()
        required = list(dict.fromkeys(list(base_keys) + [k for k in args.require_key if k]))

        if transport is None:
            transport = UrlTransport(args.base_url, timeout=args.timeout)

        health = check_health(transport, required)
        api_health = check_status_only(transport, "/api/health")
        api_version = check_status_only(transport, "/api/version")

        mcp = MANUAL
        hermes = MANUAL
        mcp_detail = "manual (未提供 --mcp-cmd)"
        hermes_detail = "manual (未提供 --hermes-cmd)"
        if args.mcp_cmd:
            mcp, mcp_detail = run_injected_cmd(args.mcp_cmd)
        if args.hermes_cmd:
            hermes, hermes_detail = run_injected_cmd(args.hermes_cmd)
    except Exception as e:  # 运行时错误 → 3（传输 err 已按失败计，不走这里）
        print(f"smoke_check: internal error: {e}", file=sys.stderr)
        return 3

    ok_auto = bool(health[0] and api_health[0] and api_version[0])
    status = "ok" if (ok_auto and mcp != "failed" and hermes != "failed") else "failed"
    report = build_report(args.base_url, health, api_health, api_version, mcp, hermes, status)

    if args.json:
        sys.stdout.write(flip_common.json_bytes(report).decode("utf-8"))
    else:
        sys.stdout.write(format_human(report) + "\n")
        sys.stdout.write(f"mcp detail: {mcp_detail}\n")
        sys.stdout.write(f"hermes detail: {hermes_detail}\n")
    sys.stdout.flush()
    return 0 if status == "ok" else 1


if __name__ == "__main__":
    sys.exit(main())
