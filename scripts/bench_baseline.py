#!/usr/bin/env python3
"""SHM-RS M0 性能基线录制器（TASK-20261224-03）。

只读检索 + 并发 + 内存，打生产 :8000（已批准只读检索；绝不写库）。写基线默认
不实测（measured:false + source=sdd-reference，生产禁写、隔离实例缺 bge-m3）。

- 唯一 query 保证不撞 128 条结果缓存（固定 seed 词表 + 唯一后缀），cache_hits==0。
- 百分位 nearest-rank（对齐 stress_overgraph_lock_fairness.py::_pct）。
- 失败即停：任一请求非 200/超时 → 停止，写 measured:false 并如实标注失败原因。

用法:
  /home/user/.local/bin/python3.12 scripts/bench_baseline.py \
      --base-url http://127.0.0.1:8000 --seed 42
"""
from __future__ import annotations

import argparse
import asyncio
import json
import platform
import random
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
BENCHMARKS = ROOT / "benchmarks"

# ── 固定口径 ────────────────────────────────────────────────────────────
WARMUP_RETRIEVAL = 10
WARMUP_CONC_ROUNDS = 2
SINGLE_SAMPLES = 100
CONC_SAMPLES_PER_WORKER = 20          # 8×20 / 12×20
CONCURRENCIES = [8, 12]
CACHE_HIT_THRESHOLD_MS = 50.0         # 服务端 latency_ms 低于此判 cache hit
REQUEST_TIMEOUT_S = 30.0
TOP_K = 20

# 词表（固定 seed 生成唯一 query，内容只用于保证真实检索路径）
_WORDS = [
    "memory", "recall", "episode", "dream", "community", "entity", "fact",
    "session", "attention", "decay", "consolidation", "retrieval", "向量",
    "记忆", "检索", "时间", "上下文", "命名空间", "来源", "溯源",
]


def _unique_query(seed: int, i: int, j: int) -> str:
    """固定 seed 生成唯一 query 文本（词表 + 唯一后缀），保证 cache key 唯一。"""
    rng = random.Random(seed * 1000003 + i * 101 + j)
    a = _WORDS[rng.randrange(len(_WORDS))]
    b = _WORDS[rng.randrange(len(_WORDS))]
    return f"{a} {b} __bench_{seed}_{i}_{j}"


def _pct(sorted_vals: list[float], p: float) -> float | None:
    """nearest-rank 百分位（对齐 stress_overgraph_lock_fairness.py::_pct）。"""
    if not sorted_vals:
        return None
    idx = round((len(sorted_vals) - 1) * p)
    return sorted_vals[idx]


def _git_commit(repo: str) -> str:
    try:
        out = subprocess.run(
            ["git", "-C", repo, "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, timeout=15,
        )
        return out.stdout.strip()
    except Exception:
        return "unknown"


def _cpu_model() -> str:
    try:
        with open("/proc/cpuinfo") as f:
            for line in f:
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except Exception:
        pass
    return platform.machine() or "unknown"


def _load_1m() -> float | None:
    try:
        with open("/proc/loadavg") as f:
            return float(f.read().split()[0])
    except Exception:
        return None


def _request_payload(query: str) -> dict:
    return {
        "query": query,
        "top_k": TOP_K,
        "strategy": "auto",
        "include_audit": False,
        "namespace": "",
        "include_shared": True,
        "include_archived": False,
        "session_ts": None,
    }


class _Result:
    __slots__ = ("ok", "client_ms", "server_ms", "cache_hit", "error")

    def __init__(self, ok, client_ms, server_ms, cache_hit, error=None):
        self.ok = ok
        self.client_ms = client_ms
        self.server_ms = server_ms
        self.cache_hit = cache_hit
        self.error = error


async def _do_request(client: httpx.AsyncClient, base_url: str, query: str) -> _Result:
    t0 = time.perf_counter()
    try:
        r = await client.post(
            f"{base_url}/memories/retrieve", json=_request_payload(query),
            timeout=REQUEST_TIMEOUT_S,
        )
        client_ms = (time.perf_counter() - t0) * 1000.0
        if r.status_code != 200:
            return _Result(False, client_ms, 0.0, False, f"HTTP {r.status_code}")
        try:
            server_ms = float(r.json().get("latency_ms", 0.0))
        except Exception:
            server_ms = 0.0
        cache_hit = server_ms < CACHE_HIT_THRESHOLD_MS
        return _Result(True, client_ms, server_ms, cache_hit)
    except Exception as e:  # 超时/连接失败 → 失败即停
        client_ms = (time.perf_counter() - t0) * 1000.0
        return _Result(False, client_ms, 0.0, False, f"{type(e).__name__}")


async def _run_phase(
    client: httpx.AsyncClient, base_url: str, queries: list[str], concurrency: int
) -> tuple[list[float], int, float, list[str]]:
    """并发执行 queries（concurrency 路），返回 (client_ms 列表, cache_hits, wall_s, errors)。"""
    results: list[_Result] = []
    t0 = time.perf_counter()
    sem = asyncio.Semaphore(concurrency)

    async def work(q: str) -> None:
        async with sem:
            results.append(await _do_request(client, base_url, q))

    await asyncio.gather(*(work(q) for q in queries))
    wall_s = time.perf_counter() - t0
    lats = [r.client_ms for r in results if r.ok]
    cache_hits = sum(1 for r in results if r.ok and r.cache_hit)
    errors = [r.error for r in results if not r.ok]
    return lats, cache_hits, wall_s, errors


async def _run_retrieval(base_url: str, seed: int) -> dict:
    async with httpx.AsyncClient() as client:
        # warmup（丢弃，不计样本）
        wq = [_unique_query(seed, -1, w) for w in range(WARMUP_RETRIEVAL)]
        _, wcache, _, werr = await _run_phase(client, base_url, wq, 1)
        if werr:
            raise RuntimeError(f"warmup 失败即停: {werr[:3]}")

        # single（顺序，100 样本）
        sq = [_unique_query(seed, 0, i) for i in range(SINGLE_SAMPLES)]
        single_lats, single_cache, _, single_err = await _run_phase(client, base_url, sq, 1)
        if single_err:
            raise RuntimeError(f"single 失败即停: {single_err[:3]}")

        blocks = {}
        # 并发 8 / 12
        q_counter = 0
        for conc in CONCURRENCIES:
            conc_lats: list[float] = []
            conc_cache = 0
            conc_wall = 0.0
            conc_err: list[str] = []
            # warmup rounds（丢弃）
            for rnd in range(WARMUP_CONC_ROUNDS):
                qs = [_unique_query(seed, 10 + conc, rnd * 100 + w) for w in range(conc)]
                _, _, _, err = await _run_phase(client, base_url, qs, conc)
                if err:
                    raise RuntimeError(f"concurrency_{conc} warmup 失败即停: {err[:3]}")
            # measured rounds
            for rnd in range(CONC_SAMPLES_PER_WORKER):
                qs = [_unique_query(seed, 100 + conc, rnd * 100 + w) for w in range(conc)]
                lats, ch, wall, err = await _run_phase(client, base_url, qs, conc)
                conc_lats.extend(lats)
                conc_cache += ch
                conc_wall += wall
                conc_err.extend(err)
                q_counter += conc
                if err:
                    raise RuntimeError(f"concurrency_{conc} 失败即停: {err[:3]}")
            blocks[f"concurrency_{conc}"] = {
                "lats": conc_lats, "cache_hits": conc_cache,
                "wall_s": conc_wall,
            }

        single_lats.sort()
        single_stats = {
            "samples": len(single_lats),
            "cache_hits": single_cache,
            "p50_ms": round(_pct(single_lats, 0.50), 2),
            "p95_ms": round(_pct(single_lats, 0.95), 2),
            "min_ms": round(min(single_lats), 2),
            "max_ms": round(max(single_lats), 2),
            "measured": True,
            "source": "production-http",
        }

        retrieval = {"single": single_stats}
        for conc in CONCURRENCIES:
            b = blocks[f"concurrency_{conc}"]
            lats = sorted(b["lats"])
            n = len(lats)
            req_per_s = round(n / b["wall_s"], 2) if b["wall_s"] > 0 else None
            retrieval[f"concurrency_{conc}"] = {
                "samples": n,
                "cache_hits": b["cache_hits"],
                "p50_ms": round(_pct(lats, 0.50), 2) if lats else None,
                "p95_ms": round(_pct(lats, 0.95), 2) if lats else None,
                "req_per_s": req_per_s,
                "measured": True,
                "source": "production-http",
            }
        return retrieval


def _get_memory(base_url: str) -> dict:
    r = httpx.get(f"{base_url}/health", timeout=10.0)
    r.raise_for_status()
    mem = r.json().get("stats", {}).get("memory", {})
    return {
        "rss_mb": round(float(mem.get("rss_mb", 0.0)), 2),
        "vms_mb": round(float(mem.get("vms_mb", 0.0)), 2) if mem.get("vms_mb") else None,
        "sample_point": "steady_state",
        "via": "/health",
        "measured": True,
        "source": "production-http",
        "volatile": True,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8000")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--python-repo", default="/home/user/self-evolving-hypergraph-memory")
    ap.add_argument("--mode", default="retrieval", choices=["retrieval", "write"])
    args = ap.parse_args()

    captured_at = datetime.now(timezone.utc).isoformat()
    env = {
        "host": f"{platform.system().lower()} {platform.machine()}",
        "cpu_model": _cpu_model(),
        "load_1m": _load_1m(),
        "python_commit": _git_commit(args.python_repo),
        "captured_at": captured_at,
        "interpreter": platform.python_version(),
        "instance": "production-http",
    }

    if args.mode == "write":
        # 默认不实测写：生产禁写、隔离实例缺 bge-m3
        baseline = {
            "schema_version": 1,
            "env": env,
            "method": {"percentile": "nearest-rank", "unit": "ms",
                       "warmup_retrieval": WARMUP_RETRIEVAL, "warmup_write": 5,
                       "concurrency": CONCURRENCIES},
            "retrieval": {
                "single": {"samples": 0, "cache_hits": 0, "p50_ms": None,
                           "p95_ms": None, "min_ms": None, "max_ms": None,
                           "measured": False, "source": "sdd-reference"},
                "concurrency_8": {"samples": 0, "cache_hits": 0, "p50_ms": None,
                                  "p95_ms": None, "req_per_s": None,
                                  "measured": False, "source": "sdd-reference"},
                "concurrency_12": {"samples": 0, "cache_hits": 0, "p50_ms": None,
                                   "p95_ms": None, "req_per_s": None,
                                   "measured": False, "source": "sdd-reference"},
            },
            "write": {"samples": 0, "p50_ms": None, "p95_ms": None, "ops_per_s": None,
                      "measured": False, "source": "sdd-reference",
                      "reference_note": "production write forbidden; isolated instance lacks bge-m3"},
            "memory": {"rss_mb": None, "vms_mb": None, "sample_point": "steady_state",
                       "via": "/health", "measured": False, "source": "sdd-reference",
                       "volatile": True},
            "reference": {"sd_retrieve_median_s": "1.6-3.0", "sd_rss_mb": 1923,
                          "sd_reranker_s": 0.94, "sd_char_ngram_s": 0.53},
        }
    else:
        # retrieval 模式：只读打生产，失败即停
        try:
            retrieval = asyncio.run(_run_retrieval(args.base_url, args.seed))
        except Exception as e:
            print(f"FAIL: 录制失败（失败即停）: {e}", file=sys.stderr)
            # 如实汇报：写 measured:false + sdd-reference 基线
            baseline = {
                "schema_version": 1,
                "env": env,
                "method": {"percentile": "nearest-rank", "unit": "ms",
                           "warmup_retrieval": WARMUP_RETRIEVAL, "warmup_write": 5,
                           "concurrency": CONCURRENCIES},
                "retrieval": {
                    "single": {"samples": 0, "cache_hits": 0, "p50_ms": None,
                               "p95_ms": None, "min_ms": None, "max_ms": None,
                               "measured": False, "source": "sdd-reference"},
                    "concurrency_8": {"samples": 0, "cache_hits": 0, "p50_ms": None,
                                      "p95_ms": None, "req_per_s": None,
                                      "measured": False, "source": "sdd-reference"},
                    "concurrency_12": {"samples": 0, "cache_hits": 0, "p50_ms": None,
                                       "p95_ms": None, "req_per_s": None,
                                       "measured": False, "source": "sdd-reference"},
                },
                "write": {"samples": 0, "p50_ms": None, "p95_ms": None, "ops_per_s": None,
                          "measured": False, "source": "sdd-reference",
                          "reference_note": "production write forbidden; isolated instance lacks bge-m3"},
                "memory": {"rss_mb": None, "vms_mb": None, "sample_point": "steady_state",
                           "via": "/health", "measured": False, "source": "sdd-reference",
                           "volatile": True},
                "reference": {"sd_retrieve_median_s": "1.6-3.0", "sd_rss_mb": 1923,
                              "sd_reranker_s": 0.94, "sd_char_ngram_s": 0.53},
                "_capture_failure": str(e),
            }
            _write(baseline)
            return 1

        memory = _get_memory(args.base_url)
        baseline = {
            "schema_version": 1,
            "env": env,
            "method": {"percentile": "nearest-rank", "unit": "ms",
                       "warmup_retrieval": WARMUP_RETRIEVAL, "warmup_write": 5,
                       "concurrency": CONCURRENCIES},
            "retrieval": retrieval,
            "write": {"samples": 0, "p50_ms": None, "p95_ms": None, "ops_per_s": None,
                      "measured": False, "source": "sdd-reference",
                      "reference_note": "production write forbidden; isolated instance lacks bge-m3"},
            "memory": memory,
            "reference": {"sd_retrieve_median_s": "1.6-3.0", "sd_rss_mb": 1923,
                          "sd_reranker_s": 0.94, "sd_char_ngram_s": 0.53},
        }

    _write(baseline)
    print(
        "captured: "
        f"single p50={baseline['retrieval']['single'].get('p50_ms')}ms "
        f"p95={baseline['retrieval']['single'].get('p95_ms')}ms "
        f"samples={baseline['retrieval']['single'].get('samples')} "
        f"conc8 req/s={baseline['retrieval']['concurrency_8'].get('req_per_s')} "
        f"conc12 req/s={baseline['retrieval']['concurrency_12'].get('req_per_s')} "
        f"rss_mb={baseline['memory'].get('rss_mb')}"
    )
    return 0


def _write(baseline: dict) -> None:
    BENCHMARKS.mkdir(parents=True, exist_ok=True)
    path = BENCHMARKS / "baseline.json"
    path.write_text(
        json.dumps(baseline, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(f"wrote {path.relative_to(ROOT)}")


if __name__ == "__main__":
    sys.exit(main())
