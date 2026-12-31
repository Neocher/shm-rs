#!/usr/bin/env python3
"""校验 golden/*.json 结构合法 + 核心端点与 /health 键覆盖（stdlib-only）。

退出 0 = golden 自洽（schema 字段齐、计数一致、核心端点与 /health 键覆盖）；
非 0 = 结构或覆盖不满足（打印差异，逼人工核对）。

用法:
  /home/user/.local/bin/python3.12 scripts/validate_golden.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GOLDEN = ROOT / "golden"

# SDD 3.1 核心端点（逐条覆盖断言）
CORE_ENDPOINTS = [
    ("POST", "/memories/episodes"),
    ("POST", "/memories/retrieve"),
    ("POST", "/search/vector"),
    ("GET", "/health"),
    ("POST", "/memories/sensory"),
    ("POST", "/memories/episodes/batch"),
    ("POST", "/episodes/{episode_id}/restore"),
    ("POST", "/memories/promote"),
    ("GET", "/memories/audit/{node_id}"),
    ("POST", "/query"),
    ("POST", "/memories/dream/trigger"),
    ("POST", "/dream/notify"),
    ("GET", "/communities"),
    ("GET", "/hyperedges"),
    ("GET", "/ontology/types"),
    ("GET", "/sessions/{session_id}/working-memory"),
    ("DELETE", "/memories/namespace/{namespace}"),
    ("GET", "/metrics"),
]

# /health 键覆盖断言（subset，非全量）
HEALTH_REQUIRED = [
    "status", "graph_connected", "faiss_loaded",
    "stats.vector_index_size", "stats.faiss_index_size",
    "stats.chain_verified", "stats.write_queue",
    "stats.circuit_breaker", "stats.memory.memory_status",
]

# 错误契约覆盖断言（http_contracts 汇总）
REQUIRED_STATUS = {401, 429, 413, 400, 503, 422}


def load(name: str):
    path = GOLDEN / name
    if not path.exists():
        print(f"missing golden/{name}", file=sys.stderr)
        sys.exit(1)
    with path.open(encoding="utf-8") as f:
        return json.load(f)


def main() -> int:
    manifest = load("manifest.json")
    schema = load("schema.json")
    routes = load("http_routes.json")
    contracts = load("http_contracts.json")
    mcp_v1 = load("mcp_v1.json")
    mcp_v2 = load("mcp_v2.json")
    a2a = load("a2a.json")
    acp = load("acp.json")
    cli = load("cli.json")
    sdk = load("sdk.json")
    health = load("health.json")
    drift = load("drift.json")
    live_responses = load("live_responses.json")

    errors: list[str] = []

    # 1. schema.json 基本结构
    for key in schema.get("required", []):
        if key not in ("manifest", "http_routes", "http_contracts", "mcp_v1",
                       "mcp_v2", "a2a", "acp", "cli", "sdk", "health", "drift"):
            errors.append(f"schema.required 出现未知键 {key}")

    # 2. manifest 计数与实际数组长度一致
    counts = manifest.get("counts", {})
    expected_counts = {
        "http_routes": len(routes),
        "http_contracts": len(contracts),
        "mcp_v1": len(mcp_v1),
        "mcp_v2": len(mcp_v2),
        "a2a": len(a2a),
        "acp": len(acp),
        "cli": len(cli),
        "sdk": len(sdk),
        "health_keys": len(health.get("keys", [])),
        "drift": len(drift),
        "live_responses": len(live_responses.get("endpoints", [])),
    }
    for k, v in expected_counts.items():
        if counts.get(k) != v:
            errors.append(f"manifest.counts.{k}={counts.get(k)} != 实际 {v}")

    # 3. http_routes 计数 gate：68（不符即失败）
    if len(routes) != 68:
        errors.append(f"http_routes 计数 {len(routes)} != 68")

    # 4. 核心端点覆盖（逐条）
    route_keys = {(r.get("method"), r.get("path")) for r in routes}
    for method, path in CORE_ENDPOINTS:
        if (method, path) not in route_keys:
            errors.append(f"缺失核心端点 {method} {path}")

    # 5. 每条路由结构完整
    for r in routes:
        if not r.get("method") or not r.get("path"):
            errors.append(f"路由缺 method/path: {r}")

    # 6. 错误契约覆盖：状态码 + 两种错误体形状
    statuses = {s for c in contracts for s in c.get("status_codes", [])}
    missing_status = REQUIRED_STATUS - statuses
    if missing_status:
        errors.append(f"错误状态码覆盖缺失: {sorted(missing_status)}")
    shapes = {s for c in contracts for s in c.get("error_bodies", [])}
    if "{\"error\"}" not in shapes:
        errors.append("错误体形状 {\"error\"} 无样本")
    if "{\"detail\"}" not in shapes:
        errors.append("错误体形状 {\"detail\"} 无样本")

    # 7. /health 键覆盖
    health_keys = set(health.get("keys", []))
    for k in HEALTH_REQUIRED:
        if k not in health_keys:
            errors.append(f"/health 缺失键 {k}")
    # community_metrics.* 标 record-if-present
    if "community_metrics.*" not in health.get("record_if_present", []):
        errors.append("health.record_if_present 缺 community_metrics.*")

    # 8. MCP/A2A/ACP/CLI/SDK 计数
    if len(mcp_v1) != 4:
        errors.append(f"mcp_v1 计数 {len(mcp_v1)} != 4")
    if len(mcp_v2) != 6:
        errors.append(f"mcp_v2 计数 {len(mcp_v2)} != 6")
    acp_names = {a.get("action") for a in acp}
    for need in ("shm:write", "shm:retrieve", "shm:health"):
        if need not in acp_names:
            errors.append(f"ACP 缺 action {need}")
    a2a_paths = {a.get("path") for a in a2a}
    if not any(p.startswith("/memory/") for p in a2a_paths if p):
        errors.append("A2A 缺 /memory/* 端点")
    if len(cli) != 9:
        errors.append(f"cli 计数 {len(cli)} != 9")
    sdk_names = {m.get("method") for m in sdk}
    for need in ("search_vector", "query_cypher", "add_episode", "add_sensory",
                 "health", "stats", "trigger_dream", "rebuild_index"):
        if need not in sdk_names:
            errors.append(f"SDK 缺方法 {need}")

    # 9. drift 冻结：非空且每条 frozen==true
    if not drift:
        errors.append("drift.json 为空")
    for d in drift:
        if d.get("frozen") is not True:
            errors.append(f"drift 条目未冻结: {d.get('id')}")

    if errors:
        for e in errors:
            print(f"FAIL: {e}", file=sys.stderr)
        return 1

    print(f"OK: golden 自洽 — http_routes={len(routes)} contracts={len(contracts)} "
          f"mcp_v1={len(mcp_v1)} mcp_v2={len(mcp_v2)} a2a={len(a2a)} "
          f"acp={len(acp)} cli={len(cli)} sdk={len(sdk)} "
          f"health_keys={len(health_keys)} drift={len(drift)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
