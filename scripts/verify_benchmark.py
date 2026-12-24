#!/usr/bin/env python3
"""SHM-RS M0 性能基线校验器（TASK-20261224-03）。

self-check（hermetic、stdlib-only）：校验 benchmarks/baseline.json 结构 + 值域
合法（五块指标齐、p50>0、p95>=p50、cache_hits==0、写 measured:false 时 source
==sdd-reference、参考值存在）。exit 0 = 通过。不跑压测、不读生产。

用法:
  /home/user/.local/bin/python3.12 scripts/verify_benchmark.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BENCHMARKS = ROOT / "benchmarks"


def _load(name: str):
    with (BENCHMARKS / name).open(encoding="utf-8") as f:
        return json.load(f)


def _fail(errs: list[str], msg: str) -> None:
    errs.append(msg)


def main() -> int:
    errs: list[str] = []
    try:
        b = _load("baseline.json")
    except FileNotFoundError:
        print("FAIL: benchmarks/baseline.json 缺失", file=sys.stderr)
        return 1
    except json.JSONDecodeError as e:
        print(f"FAIL: baseline.json JSON 解析失败 {e}", file=sys.stderr)
        return 1

    # 结构
    for k in ("schema_version", "env", "method", "retrieval", "write", "memory", "reference"):
        if k not in b:
            _fail(errs, f"baseline 缺键 {k}")
    if b.get("schema_version") != 1:
        _fail(errs, f"schema_version={b.get('schema_version')} != 1")

    method = b.get("method", {})
    if method.get("percentile") != "nearest-rank":
        _fail(errs, f"method.percentile={method.get('percentile')} != nearest-rank")
    if method.get("unit") != "ms":
        _fail(errs, f"method.unit={method.get('unit')} != ms")
    conc = method.get("concurrency", [])
    for need in (8, 12):
        if need not in conc:
            _fail(errs, f"method.concurrency 缺 {need}")

    # retrieval 五块中的三块
    retrieval = b.get("retrieval", {})
    for block in ("single", "concurrency_8", "concurrency_12"):
        if block not in retrieval:
            _fail(errs, f"retrieval 缺 {block}")
            continue
        r = retrieval[block]
        if r.get("measured") is True:
            if block == "single":
                p50 = r.get("p50_ms")
                p95 = r.get("p95_ms")
                if not isinstance(p50, (int, float)) or p50 <= 0:
                    _fail(errs, f"{block}.p50_ms 非法: {p50!r}")
                if not isinstance(p95, (int, float)) or p95 < p50:
                    _fail(errs, f"{block}.p95_ms({p95}) < p50_ms({p50})")
                if not isinstance(r.get("samples"), int) or r["samples"] < 100:
                    _fail(errs, f"{block}.samples={r.get('samples')} < 100")
            else:
                if not isinstance(r.get("req_per_s"), (int, float)) or r["req_per_s"] <= 0:
                    _fail(errs, f"{block}.req_per_s 非法: {r.get('req_per_s')!r}")
            # 无缓存污染
            if r.get("cache_hits") != 0:
                _fail(errs, f"{block}.cache_hits={r.get('cache_hits')} != 0")
        else:
            # measured:false 时 source 必须 sdd-reference
            if r.get("source") != "sdd-reference":
                _fail(errs, f"{block} measured:false 但 source={r.get('source')} != sdd-reference")

    # write：measured:false ↔ source=sdd-reference 自洽
    write = b.get("write", {})
    if write.get("measured") is False:
        if write.get("source") != "sdd-reference":
            _fail(errs, f"write measured:false 但 source={write.get('source')} != sdd-reference")
    elif write.get("measured") is True:
        if not isinstance(write.get("p50_ms"), (int, float)) or write["p50_ms"] is None:
            _fail(errs, "write measured:true 但 p50_ms 缺失")

    # memory
    memory = b.get("memory", {})
    if memory.get("measured") is True:
        if not isinstance(memory.get("rss_mb"), (int, float)) or memory["rss_mb"] <= 0:
            _fail(errs, f"memory.rss_mb 非法: {memory.get('rss_mb')!r}")
    if memory.get("volatile") is not True:
        _fail(errs, "memory.volatile != true")

    # reference 参考值
    ref = b.get("reference", {})
    if not ref.get("sd_retrieve_median_s"):
        _fail(errs, "reference.sd_retrieve_median_s 为空")
    if not ref.get("sd_rss_mb"):
        _fail(errs, "reference.sd_rss_mb 为空")

    if errs:
        for e in errs:
            print(f"FAIL: {e}", file=sys.stderr)
        return 1

    single = retrieval.get("single", {})
    c8 = retrieval.get("concurrency_8", {})
    c12 = retrieval.get("concurrency_12", {})
    print(
        "OK: 基线自洽 — "
        f"single p50={single.get('p50_ms')}ms p95={single.get('p95_ms')}ms samples={single.get('samples')} "
        f"conc8 req/s={c8.get('req_per_s')} conc12 req/s={c12.get('req_per_s')} "
        f"rss_mb={memory.get('rss_mb')} write.measured={write.get('measured')}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
