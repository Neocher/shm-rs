#!/usr/bin/env python3
"""SHM-RS R0 真实响应形状录制器（stdlib-only，默认离线，--live 才打生产）。

只录三端点（GET /health、POST /memories/retrieve、POST /search/vector）的
「字段名 → 类型 + volatile 归一化标记」，不录值、不录墙钟、不录用户隐私。

- volatile 值一律不落盘（只留 type + volatile 元信息），probe 固定、captured_at:null，
  保证重录逐字节一致。
- 类型一律按 live 实况归一化（int/float/bool/string/list/object/null 七值闭域），
  不照抄任何草案表格。
- 错误码按实际能否触发：422（坏 body）只读触发、录实际形状；401/429/503 无法确定性触发
  → not_captured（不伪造）；本机无 API Key，不带 auth 的 retrieve 返回 200，故 401 not_captured。

用法:
  python3 scripts/capture_live_responses.py --live
  python3 scripts/capture_live_responses.py --live --base-url http://127.0.0.1:8000
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request

# 七值类型闭域（§1.1）
CLOSED_TYPES = {"string", "int", "float", "bool", "list", "object", "null"}

DEFAULT_BASE_URL = "http://127.0.0.1:8000"
DEFAULT_OUT = "golden/live_responses.json"
DEFAULT_PROBE = "shape_probe"

# ---------------------------------------------------------------------------
# 类型归一化（bool 先于 int 判，float 判 is_integer 前先区分布尔）
# ---------------------------------------------------------------------------


def norm_type(value) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "list"
    if isinstance(value, dict):
        return "object"
    return "unknown"


def leaf(typ: str, volatile: bool) -> dict:
    return {"type": typ, "volatile": volatile}


# ---------------------------------------------------------------------------
# volatile 分类（语义判定：值随每次请求变化 → volatile）
# ---------------------------------------------------------------------------

# /health：顶层 + stats.* 的 volatile 字段集（其余为稳定契约字段）
HEALTH_VOLATILE = {
    "timestamp",
    "stats.uptime_seconds",
    "stats.vector_index_size",
    "stats.faiss_index_size",
    "stats.node_count",
    "stats.hyperedge_count",
    "stats.last_dream_time",
    "stats.dream_run_count",
    "stats.circuit_breaker",
    "stats.memory",
    "stats.write_queue",
}

# retrieve / vector 顶层 volatile 字段集
RETRIEVE_VOLATILE = {"results", "total_found", "latency_ms", "profile_context"}
VECTOR_VOLATILE = {"results", "total_found", "latency_ms"}


def classify(path: str, volatile_set: set[str]) -> bool:
    return path in volatile_set


# ---------------------------------------------------------------------------
# 请求工具
# ---------------------------------------------------------------------------


def http_json(base_url: str, method: str, path: str, body: dict | None, timeout: int = 30):
    """发起请求，返回 (status, json_value)。网络错误/超时抛异常由调用方处理。

    4xx/5xx 也返回（不抛 HTTPError），由调用方判断是否为预期错误码（如 422 形状确认）。
    """
    url = base_url.rstrip("/") + path
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            status = resp.status
    except urllib.error.HTTPError as exc:
        # 4xx/5xx：如实读回体（不伪造），供错误形状确认
        status = exc.code
        raw = exc.read()
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        # 非 JSON 体（理论上三端点都返回 JSON），如实记 unknown 体
        value = None
    return status, value


# ---------------------------------------------------------------------------
# 形状提取
# ---------------------------------------------------------------------------


def fields_from_object(obj: dict, volatile_set: set[str], prefix: str = "") -> dict:
    """把对象拍平成 name -> {type, volatile}；stats 二级拍平为 stats.*，其下嵌套对象留 object 叶子。"""
    out: dict[str, dict] = {}
    for key in sorted(obj.keys()):
        path = f"{prefix}.{key}" if prefix else key
        value = obj[key]
        if isinstance(value, dict) and prefix == "" and key == "stats":
            # stats 一级拍平，二级嵌套对象（circuit_breaker/memory/write_queue）留 object 叶子
            for skey in sorted(value.keys()):
                spath = f"{path}.{skey}"
                sval = value[skey]
                if isinstance(sval, dict):
                    out[spath] = leaf("object", classify(spath, volatile_set))
                else:
                    out[spath] = leaf(norm_type(sval), classify(spath, volatile_set))
        elif isinstance(value, dict):
            out[path] = leaf("object", classify(path, volatile_set))
        elif isinstance(value, list):
            item_fields = item_fields_from_list(value)
            entry = leaf("list", classify(path, volatile_set))
            entry["item_fields"] = item_fields
            out[path] = entry
        else:
            out[path] = leaf(norm_type(value), classify(path, volatile_set))
    return out


def item_fields_from_list(lst: list) -> dict:
    """列表取首元素推断元素字段名→类型（空列表 → {}）。"""
    if not lst:
        return {}
    first = lst[0]
    if not isinstance(first, dict):
        return {"*": {"type": norm_type(first)}}
    return {k: {"type": norm_type(v)} for k, v in sorted(first.items())}


# ---------------------------------------------------------------------------
# 各端点录制
# ---------------------------------------------------------------------------


def capture_health(base_url: str, probe: str) -> dict:
    status, value = http_json(base_url, "GET", "/health", None)
    if status != 200 or not isinstance(value, dict):
        raise RuntimeError(f"GET /health 期望 200，实得 {status}")
    fields = fields_from_object(value, HEALTH_VOLATILE)
    return {
        "method": "GET",
        "path": "/health",
        "success_status": 200,
        "fields": fields,
        # 503 无法确定性触发
        "error_shapes": {"503": {"not_captured": True}},
    }


def capture_retrieve(base_url: str, probe: str) -> dict:
    body = {"query": probe, "top_k": 3}
    status, value = http_json(base_url, "POST", "/memories/retrieve", body)
    if status != 200 or not isinstance(value, dict):
        raise RuntimeError(f"POST /memories/retrieve 期望 200，实得 {status}")
    fields = fields_from_object(value, RETRIEVE_VOLATILE)
    return {
        "method": "POST",
        "path": "/memories/retrieve",
        "success_status": 200,
        "fields": fields,
        "error_shapes": {
            # 本机无 API Key：不带 auth 也返回 200，401 无法确定性触发
            "401": {"not_captured": True, "reason": "no API key on this box; unauth request returns 200"},
            "422": capture_error_shape(base_url, "/memories/retrieve"),
            "429": {"not_captured": True},
            "503": {"not_captured": True},
        },
    }


def capture_vector(base_url: str, probe: str) -> dict:
    body = {"query": probe, "limit": 3}
    status, value = http_json(base_url, "POST", "/search/vector", body)
    if status != 200 or not isinstance(value, dict):
        raise RuntimeError(f"POST /search/vector 期望 200，实得 {status}")
    fields = fields_from_object(value, VECTOR_VOLATILE)
    return {
        "method": "POST",
        "path": "/search/vector",
        "success_status": 200,
        "fields": fields,
        "error_shapes": {
            "422": capture_error_shape(base_url, "/search/vector"),
            "503": {"not_captured": True},
        },
    }


def capture_error_shape(base_url: str, path: str) -> dict:
    """坏 body 触发 422，录实际返回体形状（不伪造）。"""
    try:
        status, value = http_json(base_url, "POST", path, {"bad": "body"})
    except (urllib.error.URLError, TimeoutError) as exc:
        # 无法触发 → not_captured（不伪造）
        return {"not_captured": True, "reason": f"probe failed: {exc!r}"}
    if status != 422:
        # 与契约不一致 → 如实记实得码，不伪造
        return {"not_captured": True, "reason": f"expected 422, got {status}"}
    if not isinstance(value, dict):
        return {"status": 422, "fields": {"*": {"type": norm_type(value)}}}
    fields = fields_from_object(value, set())
    return {"status": 422, "fields": fields}


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------


def build_golden(base_url: str, probe: str) -> dict:
    endpoints = [
        capture_health(base_url, probe),
        capture_retrieve(base_url, probe),
        capture_vector(base_url, probe),
    ]
    return {
        "schema_version": 1,
        "captured_at": None,
        "source": {"base_url": base_url, "mode": "live-record"},
        "endpoints": endpoints,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="录制三端点真实响应形状")
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL)
    parser.add_argument("--live", action="store_true", help="显式才打生产")
    parser.add_argument("--out", default=DEFAULT_OUT)
    parser.add_argument("--probe-query", default=DEFAULT_PROBE)
    args = parser.parse_args()

    if not args.live:
        print("需显式 --live 才打生产（避免误连/误写）", file=sys.stderr)
        return 2

    try:
        golden = build_golden(args.base_url, args.probe_query)
    except (urllib.error.URLError, TimeoutError, RuntimeError, json.JSONDecodeError) as exc:
        print(f"录制失败（不写半成品 golden）: {exc}", file=sys.stderr)
        return 1

    # 关键不变量：golden 内不得含任何 volatile 值 / 墙钟（captured_at 恒 null）
    payload = json.dumps(golden, sort_keys=True, indent=2, ensure_ascii=False) + "\n"
    with open(args.out, "w", encoding="utf-8") as f:
        f.write(payload)
    print(f"已写 {args.out}（{len(golden['endpoints'])} 端点，captured_at=null）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
