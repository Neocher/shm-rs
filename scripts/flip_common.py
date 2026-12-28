#!/usr/bin/env python3
"""SHM-RS R8 切流/回滚共享：SystemctlRunner / SmokeChecker 抽象 + 确定性报告工具。

stdlib only；无时钟、无随机（generated_at 恒 null）。
- `SystemctlRunner`：`run(action, unit) -> (exit, stdout, stderr)`；`RealSystemctlRunner`
  调 `systemctl --user <action> <unit>`；测试注入 fake（不调 systemctl）。
- `SmokeChecker`：`check(required_keys) -> {"health": bool, "mcp_hermes": str, "detail": str}`；
  `HttpSmokeChecker` 仅允许 loopback URL（stdlib urllib），MCP/Hermes 恒报 "manual"
  （不可自动化，不假报通过；由 `flip_cutover.py --smoke-cmd` 承载）。
"""
import json
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import urlparse

SCHEMA_VERSION = 1
DEFAULT_ACTIVE_SERVICE = "shm-server.service"
DEFAULT_NEW_SERVICE = "shm-rs-server.service"
DEFAULT_EMBED_SERVICE = "shm-embed.service"
DEFAULT_BASE_URL = "http://127.0.0.1:8000"
FLIP_REPORT_NAME = "flip_report.json"
SMOKE_GET_PATHS = ("/health", "/api/health", "/api/version")
LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")


def default_root() -> Path:
    return Path(__file__).resolve().parent.parent


def json_bytes(obj) -> bytes:
    return (json.dumps(obj, indent=2, sort_keys=True) + "\n").encode("utf-8")


def systemctl_argv(action: str, unit: str) -> list:
    return ["systemctl", "--user", action, unit]


def systemctl_line(action: str, unit: str) -> str:
    return " ".join(systemctl_argv(action, unit))


class LoopbackError(ValueError):
    """冒烟 URL 不是 loopback → 拒绝（不触网）。"""


def is_loopback_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
    except ValueError:
        return False
    if parsed.scheme not in ("http", "https"):
        return False
    return parsed.hostname in LOOPBACK_HOSTS


def validate_loopback_url(url: str) -> None:
    if not is_loopback_url(url):
        raise LoopbackError(
            "拒绝：冒烟 URL 必须为 loopback（127.0.0.1 / localhost / ::1），got=" + str(url)
        )


class SystemctlRunner:
    """systemctl 调用抽象；run 返回 (exit, stdout, stderr)。"""

    def run(self, action: str, unit: str) -> tuple:
        raise NotImplementedError


class RealSystemctlRunner(SystemctlRunner):
    def run(self, action, unit):
        argv = systemctl_argv(action, unit)
        try:
            proc = subprocess.run(argv, capture_output=True, text=True)
        except OSError as e:
            return 127, "", f"systemctl 不可用: {e}"
        return proc.returncode, proc.stdout or "", proc.stderr or ""


def run_detail(code: int, stdout: str = "", stderr: str = "") -> str:
    """确定性 detail：成功仅 "exit=0"；失败带 exit + 首行 stderr（或 stdout）。"""
    if code == 0:
        return "exit=0"
    tail = (stderr or "").strip() or (stdout or "").strip()
    if tail:
        return f"exit={code}: {tail.splitlines()[0]}"
    return f"exit={code}"


def missing_required_keys(payload, required_keys) -> list:
    """返回 required_keys 中不在 payload 顶层的键（保序）；payload 非 dict 视为全缺。"""
    keys = [k for k in (required_keys or ()) if k]
    if not keys:
        return []
    if not isinstance(payload, dict):
        return list(keys)
    return [k for k in keys if k not in payload]


class SmokeChecker:
    """冒烟抽象；check 返回 {"health": bool, "mcp_hermes": str, "detail": str}。"""

    def check(self, required_keys=()) -> dict:
        raise NotImplementedError


class HttpSmokeChecker(SmokeChecker):
    """默认 HTTP 冒烟：GET /health、/api/health、/api/version 均 200（仅 loopback）。

    --smoke-require-key 只断言 /health 顶层 JSON 键；MCP/Hermes 不自动探测，
    恒报 mcp_hermes="manual"（由 flip_cutover.py --smoke-cmd 承载）。
    """

    def __init__(self, base_url: str = DEFAULT_BASE_URL, timeout: float = 5.0):
        validate_loopback_url(base_url)
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    @staticmethod
    def health_payload_ok(payload, required_keys=()) -> tuple:
        missing = missing_required_keys(payload, required_keys)
        if missing:
            return False, "missing keys: " + ",".join(missing)
        return True, "ok"

    def _get(self, path: str):
        return http_get(self.base_url, path, self.timeout)

    def check(self, required_keys=()) -> dict:
        details = []
        health = True
        status, body, err = self._get("/health")
        if status != 200:
            health = False
            details.append(f"GET /health: {err or ('HTTP ' + str(status))}")
        else:
            payload = None
            try:
                payload = json.loads(body)
            except (json.JSONDecodeError, TypeError):
                payload = None
            ok, why = self.health_payload_ok(payload, required_keys)
            if not ok:
                health = False
                details.append(f"GET /health: {why}")
        for path in SMOKE_GET_PATHS[1:]:
            status, _body, err = self._get(path)
            if status != 200:
                health = False
                details.append(f"GET {path}: {err or ('HTTP ' + str(status))}")
        return {"health": health, "mcp_hermes": "manual", "detail": "; ".join(details)}


def http_get(base_url: str, path: str, timeout: float = 5.0):
    """单发 GET（stdlib urllib）；返回 (status, body, err) 三态。

    - 2xx/3xx/4xx：status 为实际 HTTP 码（4xx/3xx 由 HTTPError 返回 ``e.code``，err="HTTP <code>"）。
    - 连接拒绝 / 超时 / URLError / OSError / ValueError：``(0, "", str(e))``。
    """
    url = base_url.rstrip("/") + path
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            status = getattr(resp, "status", None) or resp.getcode()
            body = resp.read().decode("utf-8", "replace")
            return status, body, ""
    except urllib.error.HTTPError as e:
        return e.code, "", f"HTTP {e.code}"
    except (urllib.error.URLError, OSError, ValueError) as e:
        return 0, "", str(e)


def wait_http_ready(base_url: str, paths=SMOKE_GET_PATHS, timeout: float = 30.0,
                    interval: float = 0.5, sleep_fn=time.sleep, now_fn=time.monotonic):
    """等待 base_url 上所有 paths 返回 HTTP 200（flip_cutover 的 wait_ready 步骤）。

    返回 ``(ready: bool, detail: str)``。
    - status == 200 → 该 path 就绪（后续不再探测它）。
    - status == 0（连接拒绝/超时/URLError/OSError/ValueError）→ 重试（尚未 bind）。
    - status >= 500 → 重试（服务已起但未就绪）。
    - 其余（1xx/3xx/4xx，含 400/422/404）→ 确定性失败，立即返回，不 sleep、不重试。
    - deadline（``now_fn() + timeout``，含已耗时）过后仍未全 200 → (False, "timeout after ...")。
    """
    path_list = tuple(paths) if paths else SMOKE_GET_PATHS
    deadline = now_fn() + timeout
    ready = set()
    while True:
        pending = []
        for path in path_list:
            if path in ready:
                continue
            status, _body, err = http_get(base_url, path)
            if status == 200:
                ready.add(path)
                continue
            if status == 0 or status >= 500:
                pending.append(f"GET {path}: {err or ('HTTP ' + str(status))}")
                continue
            return False, f"GET {path}: HTTP {status} (deterministic failure)"
        if len(ready) == len(path_list):
            return True, "ready: all paths 200"
        if now_fn() >= deadline:
            return False, f"timeout after {timeout}s: " + "; ".join(pending)
        sleep_fn(interval)


# ---- 确定性报告 ----

def step(step_id: str, ok, detail: str) -> dict:
    return {"id": step_id, "ok": ok, "detail": detail}


def rollback_not_run() -> dict:
    return {"executed": False, "ok": None, "detail": None}


def build_report(active_service: str, new_service: str, backup_dir: str,
                 backup_manifest_sha256, steps: list, smoke: dict,
                 rollback: dict, status: str) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "generated_at": None,
        "active_service": active_service,
        "new_service": new_service,
        "backup_dir": backup_dir,
        "backup_manifest_sha256": backup_manifest_sha256,
        "steps": steps,
        "smoke": smoke,
        "rollback": rollback,
        "status": status,
    }


def write_flip_report(root: Path, report: dict) -> Path:
    """写 <root>/ops/flip_report.json（确定性 bytes）。"""
    ops_dir = Path(root) / "ops"
    ops_dir.mkdir(parents=True, exist_ok=True)
    path = ops_dir / FLIP_REPORT_NAME
    path.write_bytes(json_bytes(report))
    return path
