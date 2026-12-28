#!/usr/bin/env python3
"""SHM-RS M0 契约 golden 录制器（静态离线主模式）。

从 Python SHM 仓（只读）静态抽 schema，产出 golden/*.json：
HTTP 路由清单 / 核心端点契约 / MCP v1+v2 / A2A / ACP / CLI / SDK /
/health 键 / 漂移清单 / manifest / schema。

- 只读 Python 仓：不 import 其模块（stdlib-only AST），不写它、不切它分支、
  不依赖起服务。--offline 必可跑，产出确定性（逐字节一致）字段集合。
- 只录「结构」不录墙钟：字段键名、状态码、错误体形状；易变值不录。
- --server URL 保留为实时录制入口；本任务未接 live server，传入时回落到
  offline-static 并置 manifest.source.mode。

用法:
  python3 scripts/capture_contracts.py --offline --surface all
"""

from __future__ import annotations

import argparse
import ast
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GOLDEN = ROOT / "golden"
PY_REPO = Path(
    __import__("os").environ.get(
        "SHM_PYTHON_REPO", "/home/user/self-evolving-hypergraph-memory"
    )
)

# ─── 核心端点契约（SDD 3.1 所列 12 条，冻结） ───────────────────────────
CORE_CONTRACTS: list[dict] = [
    {
        "method": "POST", "path": "/memories/episodes",
        "summary": "直接创建情节节点 (Layer2)",
        "request_fields": ["content", "source", "source_type", "metadata",
                           "force_promote", "namespace", "visibility"],
        "response_fields": ["episode_id", "content", "tau_initial",
                            "tau_decay_seconds", "created_at", "source",
                            "status", "error"],
        "status_codes": [200, 401, 403, 413, 429, 503, 422],
        "error_bodies": ["{\"error\"}", "{\"detail\"}"],
        "live_captured": False,
    },
    {
        "method": "POST", "path": "/memories/retrieve",
        "summary": "粗到精三级检索（带降级）",
        "request_fields": ["query", "top_k", "strategy", "include_shared",
                           "include_archived", "namespace", "session_ts",
                           "include_audit"],
        "response_fields": ["results", "degraded", "strategy", "query"],
        "status_codes": [200, 401, 429, 503, 422],
        "error_bodies": ["{\"error\"}", "{\"detail\"}"],
        "live_captured": False,
    },
    {
        "method": "POST", "path": "/search/vector",
        "summary": "纯向量检索（直通 FAISS）",
        "request_fields": ["query", "limit", "namespace"],
        "response_fields": ["results", "faiss_id"],
        "status_codes": [200, 503, 422],
        "error_bodies": ["{\"error\"}", "{\"detail\"}"],
        "live_captured": False,
    },
    {
        "method": "GET", "path": "/health",
        "summary": "深度健康检查",
        "request_fields": [],
        "response_fields": ["status", "graph_connected", "faiss_loaded",
                            "dream_scheduler_running", "stats", "timestamp"],
        "status_codes": [200, 503],
        "error_bodies": ["{\"detail\"}"],
        "live_captured": False,
    },
    {
        "method": "POST", "path": "/memories/sensory",
        "summary": "写入感觉缓冲区 (Layer1)",
        "request_fields": ["content", "source", "namespace", "metadata",
                           "visibility", "force_promote"],
        "response_fields": ["episode_id", "content", "source", "status", "error"],
        "status_codes": [200, 403, 503, 422],
        "error_bodies": ["{\"error\"}", "{\"detail\"}"],
        "live_captured": False,
    },
    {
        "method": "POST", "path": "/memories/episodes/batch",
        "summary": "批量创建情节节点 (Layer2)",
        "request_fields": ["episodes"],
        "response_fields": ["created", "results", "errors"],
        "status_codes": [200, 403, 503, 422],
        "error_bodies": ["{\"error\"}", "{\"detail\"}"],
        "live_captured": False,
    },
    {
        "method": "POST", "path": "/episodes/{episode_id}/restore",
        "summary": "恢复已归档情节节点",
        "request_fields": [],
        "response_fields": ["episode_id", "status", "error"],
        "status_codes": [200, 404, 503],
        "error_bodies": ["{\"error\"}", "{\"detail\"}"],
        "live_captured": False,
    },
    {
        "method": "POST", "path": "/memories/promote",
        "summary": "Layer1 → Layer2 提升",
        "request_fields": ["episode_id", "force"],
        "response_fields": ["episode_id", "status", "error"],
        "status_codes": [200, 404, 503, 422],
        "error_bodies": ["{\"error\"}", "{\"detail\"}"],
        "live_captured": False,
    },
    {
        # 2026-12-28 由孔明批准按 Python AuditTrace 修正（api/models.py:306-312；
        # 原 ["node_id","chain","blocks"] + 404 是早期 Rust 占位的 M0-01 手写错误）。
        "method": "GET", "path": "/memories/audit/{node_id}",
        "summary": "查询节点溯源链",
        "request_fields": [],
        "response_fields": ["node_id", "operations", "chain_verified",
                            "total_blocks"],
        "status_codes": [200, 503],
        "error_bodies": ["{\"error\"}", "{\"detail\"}"],
        "live_captured": False,
    },
    {
        "method": "POST", "path": "/query",
        "summary": "执行 Cypher 查询（只读代理）",
        "request_fields": ["query", "params"],
        "response_fields": ["rows", "count"],
        "status_codes": [200, 400, 503],
        "error_bodies": ["{\"detail\"}"],
        "live_captured": False,
    },
    {
        "method": "POST", "path": "/memories/dream/trigger",
        "summary": "显式触发梦境",
        "request_fields": [],
        "response_fields": ["dream_id", "status", "error"],
        "status_codes": [200, 503, 422],
        "error_bodies": ["{\"error\"}", "{\"detail\"}"],
        "live_captured": False,
    },
    {
        "method": "POST", "path": "/dream/notify",
        "summary": "通知调度器有新节点创建",
        "request_fields": ["node_ids", "source"],
        "response_fields": ["status", "error"],
        "status_codes": [200, 503, 422],
        "error_bodies": ["{\"error\"}", "{\"detail\"}"],
        "live_captured": False,
    },
]

# ─── /health 键（含 record-if-present 标注） ─────────────────────────────
HEALTH_KEYS = [
    "status", "graph_connected", "faiss_loaded", "dream_scheduler_running",
    "timestamp",
    "stats.version", "stats.version_name", "stats.uptime_seconds",
    "stats.vector_index_size", "stats.faiss_index_size", "stats.chain_verified",
    "stats.node_count", "stats.hyperedge_count", "stats.last_dream_time",
    "stats.dream_run_count", "stats.circuit_breaker",
    "stats.memory.memory_status", "stats.write_queue",
    "community_metrics.total", "community_metrics.placeholder_summary_ratio",
    "community_metrics.single_node_ratio",
]
HEALTH_RECORD_IF_PRESENT = ["community_metrics.*"]

# ─── 冻结漂移清单（SDD 3.2 已知 + 录制时发现的，冻结不修） ──────────────
DRIFT: list[dict] = [
    {"id": "drift-01", "surface": "sdk", "frozen": True,
     "desc": "SDK search_vector 发 top_k，而 /search/vector 要 limit"},
    {"id": "drift-02", "surface": "sdk", "frozen": True,
     "desc": "SDK query_cypher 读 results，而 /query 返回 rows"},
    {"id": "drift-03", "surface": "sdk", "frozen": True,
     "desc": "SDK create_hyperedge 发 node_ids/name，而 /hyperedges 要 member_ids(min 2)+type"},
    {"id": "drift-04", "surface": "sdk", "frozen": True,
     "desc": "SDK add_episode/add_sensory 不发 source_type/metadata/visibility，API 全字段"},
    {"id": "drift-05", "surface": "sdk", "frozen": True,
     "desc": "SDK search 默认 top_k=5，API RetrieveRequest top_k 上限/默认不同"},
    {"id": "drift-06", "surface": "sdk", "frozen": True,
     "desc": "SDK trigger_dream 只调 /memories/dream/trigger，缺 /dream/notify 方法（Hermes 协议）"},
    {"id": "drift-07", "surface": "a2a", "frozen": True,
     "desc": "A2A /memory/search 请求 SearchVectorRequest(limit)，客户端侧仍可能发 top_k"},
    {"id": "drift-08", "surface": "mcp_v1", "frozen": True,
     "desc": "MCP v1 四工具走 gateway pipeline_*，返回键与 v2 六工具 JSON 不一致"},
    {"id": "drift-09", "surface": "cli", "frozen": True,
     "desc": "CLI search --top-k 映射 top_k，打 /search/vector 时 API 要 limit"},
    {"id": "drift-10", "surface": "sdk", "frozen": True,
     "desc": "SDK stats() 依赖 health().stats 键，API 无独立 /stats 端点"},
]

# ─── AST 静态解析 ───────────────────────────────────────────────────────


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _parse(path: Path) -> ast.AST:
    return ast.parse(_read(path))


def _str_literal(node: ast.AST | None) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _decorator_path(d: ast.AST) -> tuple[str, str, str | None] | None:
    """@router.post('/p', summary='...') → (method, path, summary)。"""
    if not isinstance(d, ast.Call) or not isinstance(d.func, ast.Attribute):
        return None
    method = d.func.attr  # get/post/put/delete/patch
    if method not in ("get", "post", "put", "delete", "patch"):
        return None
    if not d.args:
        return None
    path = _str_literal(d.args[0])
    if path is None:
        return None
    summary = None
    for kw in d.keywords:
        if kw.arg == "summary":
            summary = _str_literal(kw.value)
    return method.upper(), path, summary


def capture_http() -> list[dict]:
    """67 路由：api/routes/*.py 的 @router.* + app.py /api/health /api/version。"""
    routes: list[dict] = []
    routes_dir = PY_REPO / "api" / "routes"
    for f in sorted(routes_dir.glob("*.py")):
        tree = _parse(f)
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for d in node.decorator_list:
                hit = _decorator_path(d)
                if hit:
                    method, path, summary = hit
                    routes.append({
                        "method": method, "path": path, "summary": summary or "",
                    })
    # app.py 内免认证探活/版本
    app_tree = _parse(PY_REPO / "api" / "app.py")
    for node in ast.walk(app_tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for d in node.decorator_list:
            if (isinstance(d, ast.Call) and isinstance(d.func, ast.Attribute)
                    and d.func.attr in ("get", "post", "put", "delete", "patch")
                    and d.args):
                path = _str_literal(d.args[0])
                if path in ("/api/health", "/api/version"):
                    summary = None
                    for kw in d.keywords:
                        if kw.arg == "summary":
                            summary = _str_literal(kw.value)
                    routes.append({
                        "method": d.func.attr.upper(), "path": path,
                        "summary": summary or "",
                    })
    # 去重（同 path+method），保持发现顺序
    seen: set[tuple[str, str]] = set()
    out: list[dict] = []
    for r in routes:
        k = (r["method"], r["path"])
        if k in seen:
            continue
        seen.add(k)
        out.append(r)
    return out


def _tool_decorator(d: ast.AST) -> dict | None:
    """@mcp.tool(name=..., description=...) → {name, description}。"""
    if not isinstance(d, ast.Call):
        return None
    name = description = None
    if d.args:
        name = _str_literal(d.args[0])
    for kw in d.keywords:
        if kw.arg == "name":
            name = _str_literal(kw.value)
        elif kw.arg == "description":
            description = _str_literal(kw.value)
    return {"name": name, "description": description}


def _func_params(node: ast.FunctionDef | ast.AsyncFunctionDef) -> list[str]:
    args = list(node.args.args)
    # 去掉 self/cls
    params = []
    for a in args:
        params.append(a.arg)
    return params


def capture_mcp_v2() -> list[dict]:
    tools: list[dict] = []
    tree = _parse(PY_REPO / "shm" / "mcp_server_v2.py")
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for d in node.decorator_list:
            if (isinstance(d, ast.Call) and isinstance(d.func, ast.Attribute)
                    and d.func.attr == "tool"):
                name = node.name
                params = _func_params(node)
                tools.append({
                    "name": name, "parameters": params,
                    "returns": "str",
                })
    return tools


def capture_mcp_v1() -> list[dict]:
    tools: list[dict] = []
    tree = _parse(PY_REPO / "gateway" / "mcp_server.py")
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for d in node.decorator_list:
            if not isinstance(d, ast.Call):
                continue
            is_tool = (isinstance(d.func, ast.Attribute)
                       and d.func.attr == "tool")
            if not is_tool:
                continue
            name = None
            for kw in d.keywords:
                if kw.arg == "name":
                    name = _str_literal(kw.value)
            tools.append({
                "name": name or node.name,
                "parameters": _func_params(node),
                "returns": "str",
            })
    return tools


def capture_a2a() -> list[dict]:
    eps: list[dict] = []
    tree = _parse(PY_REPO / "gateway" / "a2a_server.py")
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for d in node.decorator_list:
            hit = _decorator_path(d)
            if hit:
                method, path, summary = hit
                eps.append({
                    "method": method, "path": path, "summary": summary or "",
                })
    return eps


def capture_acp() -> list[dict]:
    actions: list[dict] = []
    tree = _parse(PY_REPO / "gateway" / "acp_adapter.py")
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        # register("shm:write", self._handle_write)
        if (isinstance(node.func, ast.Name) and node.func.id == "register"
                and node.args):
            name = _str_literal(node.args[0])
            if name:
                actions.append({"action": name, "method": "POST",
                                "path": f"/action/{name}"})
    return actions


def capture_cli() -> list[dict]:
    subs: list[dict] = []
    tree = _parse(PY_REPO / "gateway" / "cli.py")
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        if (isinstance(node.func, ast.Attribute)
                and node.func.attr == "add_parser" and node.args):
            name = _str_literal(node.args[0])
            if name:
                help_ = None
                for kw in node.keywords:
                    if kw.arg == "help":
                        help_ = _str_literal(kw.value)
                subs.append({"subcommand": name, "help": help_ or ""})
    return subs


def capture_sdk() -> list[dict]:
    methods: list[dict] = []
    tree = _parse(PY_REPO / "shm" / "client.py")
    seen: set[str] = set()
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if node.name.startswith("_") or node.name == "__init__":
            continue
        if node.name in seen:
            continue
        seen.add(node.name)
        methods.append({
            "method": node.name,
            "parameters": _func_params(node),
        })
    return methods


def _git_commit() -> str:
    import subprocess
    try:
        out = subprocess.run(
            ["git", "-C", str(PY_REPO), "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, timeout=10,
        )
        return out.stdout.strip()
    except Exception:
        return "unknown"


# ─── golden/schema.json（golden 数据自身的结构契约，validate 用它） ─────
SCHEMA = {
    "$schema": "http://json-schema.org/draft-07/schema#",
    "title": "shm-rs contract golden",
    "type": "object",
    "required": ["manifest", "http_routes", "http_contracts", "mcp_v1",
                 "mcp_v2", "a2a", "acp", "cli", "sdk", "health", "drift"],
    "properties": {
        "manifest": {"type": "object", "required": ["schema_version", "counts"]},
        "http_routes": {"type": "array", "minItems": 1},
        "http_contracts": {"type": "array", "minItems": 1},
        "mcp_v1": {"type": "array"}, "mcp_v2": {"type": "array"},
        "a2a": {"type": "array"}, "acp": {"type": "array"},
        "cli": {"type": "array"}, "sdk": {"type": "array"},
        "health": {"type": "object", "required": ["keys"]},
        "drift": {"type": "array"},
    },
}


def write_json(name: str, data) -> None:
    path = GOLDEN / name
    path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print(f"wrote {path.relative_to(ROOT)}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--surface", default="all",
                    help="http|mcp_v1|mcp_v2|a2a|acp|cli|sdk|health|all")
    ap.add_argument("--offline", action="store_true", default=True,
                    help="静态抽 schema（默认，离线必可跑）")
    ap.add_argument("--server", default=None,
                    help="实时录制地址（本任务未接 live server，回落 offline-static）")
    args = ap.parse_args()

    surface = args.surface
    mode = "offline-static"
    if args.server:
        print("warning: --server 实时录制未接线，回落到 offline-static", file=sys.stderr)
        mode = "offline-static"

    want = lambda s: surface in ("all", s)  # noqa: E731

    routes = capture_http() if want("http") else []
    mcp_v1 = capture_mcp_v1() if want("mcp_v1") else []
    mcp_v2 = capture_mcp_v2() if want("mcp_v2") else []
    a2a = capture_a2a() if want("a2a") else []
    acp = capture_acp() if want("acp") else []
    cli = capture_cli() if want("cli") else []
    sdk = capture_sdk() if want("sdk") else []

    manifest = {
        "schema_version": 1,
        "source": {
            "repo": "Neocher/self-evolving-hypergraph-memory",
            "git_commit": _git_commit(),
            "generator": "scripts/capture_contracts.py",
            "captured_at": "2026-12-24",
            "mode": mode,
        },
        "counts": {
            "http_routes": len(routes),
            "http_contracts": len(CORE_CONTRACTS),
            "mcp_v1": len(mcp_v1), "mcp_v2": len(mcp_v2),
            "a2a": len(a2a), "acp": len(acp),
            "cli": len(cli), "sdk": len(sdk),
            "health_keys": len(HEALTH_KEYS), "drift": len(DRIFT),
        },
    }

    health = {"keys": HEALTH_KEYS, "record_if_present": HEALTH_RECORD_IF_PRESENT}

    write_json("manifest.json", manifest)
    write_json("schema.json", SCHEMA)
    write_json("http_routes.json", routes)
    write_json("http_contracts.json", CORE_CONTRACTS)
    write_json("mcp_v1.json", mcp_v1)
    write_json("mcp_v2.json", mcp_v2)
    write_json("a2a.json", a2a)
    write_json("acp.json", acp)
    write_json("cli.json", cli)
    write_json("sdk.json", sdk)
    write_json("health.json", health)
    write_json("drift.json", DRIFT)

    print(f"captured: http_routes={len(routes)} mcp_v1={len(mcp_v1)} "
          f"mcp_v2={len(mcp_v2)} a2a={len(a2a)} acp={len(acp)} "
          f"cli={len(cli)} sdk={len(sdk)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
