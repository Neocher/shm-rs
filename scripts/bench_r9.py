#!/usr/bin/env python3
"""R9-6（TASK-20261229-13）并发化压测脚本（P6；不进 verify.sh）。

打**真实** `shm-server`（独立释放二进制 + 临时 data 目录副本），录：
- `/health` 命中延迟（sequential 100 次；去 10ms accept 轮询后应 <1ms）
- `/memories/retrieve` 单发 p50/p95（唯一 query，命中真检索路径）
- 并发 8 / 12 的 p50/p95/rps（每并发 20 轮 × 并发数，唯一 query）
- 写并发 8（`POST /memories/episodes` 唯一 content）的 p50/p95/rps + 错误数

stdout 输出 JSON 摘要；`--out` 把本次结果写入 `benchmarks/r9_worker_baseline.json`
（`before`/`after` 两段并存，二次运行按 `--label` 覆盖对应段）。

只用 stdlib（`http.client` + `threading` + `concurrent.futures`），零第三方依赖。
hermetic 口径：不碰生产 `data/`、不碰 :8000；用 `--spawn-bin` 起独立进程并退出时 kill；
`--check-safe` 硬拒绝生产 data 路径。
"""
from __future__ import annotations

import argparse
import concurrent.futures
import http.client
import json
import os
import platform
import random
import signal
import socket
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUT = ROOT / "benchmarks" / "r9_worker_baseline.json"

# ── 口径（固定，零随机失败）─────────────────────────────────────────────
HEALTH_WARMUP = 5
HEALTH_SAMPLES = 100
RETRIEVE_WARMUP = 5
RETRIEVE_SINGLE = 30
CONCURRENCIES = [8, 12]
CONC_ROUNDS = 20          # 每并发 20 轮 × 并发数（≥20 唯一 query）
WRITE_CONCURRENCY = 8
WRITE_ROUNDS = 5
TOP_K = 20
REQUEST_TIMEOUT_S = 30.0
POPULATE_WAIT_S = 60.0

_WORDS = [
    "memory", "recall", "episode", "dream", "community", "entity", "fact",
    "session", "attention", "decay", "consolidation", "retrieval", "向量",
    "记忆", "检索", "时间", "上下文", "命名空间", "来源", "溯源",
]


def _unique_query(seed: int, phase: int, i: int) -> str:
    rng = random.Random(seed * 1000003 + phase * 1009 + i)
    a = _WORDS[rng.randrange(len(_WORDS))]
    b = _WORDS[rng.randrange(len(_WORDS))]
    return f"{a} {b} __r9bench_{seed}_{phase}_{i}"


def _pct(sorted_vals: list[float], p: float) -> float | None:
    if not sorted_vals:
        return None
    idx = round((len(sorted_vals) - 1) * p)
    return sorted_vals[idx]


def _summary(lats_ms: list[float], wall_s: float) -> dict:
    s = sorted(lats_ms)
    n = len(s)
    return {
        "n": n,
        "p50_ms": round(_pct(s, 0.50), 3) if n else None,
        "p95_ms": round(_pct(s, 0.95), 3) if n else None,
        "p99_ms": round(_pct(s, 0.99), 3) if n else None,
        "max_ms": round(s[-1], 3) if n else None,
        "rps": round(n / wall_s, 2) if wall_s > 0 else None,
    }


def _http(host: str, port: int, method: str, path: str, body: dict | None = None):
    """单请求：返回 (status, body_text, elapsed_ms)。"""
    payload = json.dumps(body).encode() if body is not None else None
    headers = {"Connection": "close"}
    if payload is not None:
        headers["Content-Type"] = "application/json"
    conn = http.client.HTTPConnection(host, port, timeout=REQUEST_TIMEOUT_S)
    t0 = time.perf_counter()
    try:
        conn.request(method, path, body=payload, headers=headers)
        resp = conn.getresponse()
        data = resp.read().decode("utf-8", "replace")
        status = resp.status
    finally:
        conn.close()
    ms = (time.perf_counter() - t0) * 1000.0
    return status, data, ms


def _health(host: str, port: int) -> tuple[bool, float]:
    status, _, ms = _http(host, port, "GET", "/health")
    return status == 200, ms


def _retrieve(host: str, port: int, query: str) -> tuple[bool, float, str | None]:
    body = {
        "query": query,
        "top_k": TOP_K,
        "strategy": "auto",
        "include_audit": False,
        "include_shared": True,
        "include_archived": False,
        "session_ts": None,
    }
    status, data, ms = _http(host, port, "POST", "/memories/retrieve", body)
    if status != 200:
        return False, ms, f"HTTP {status}: {data[:120]}"
    return True, ms, None


def _write(host: str, port: int, label: str, i: int) -> tuple[bool, float, str | None]:
    body = {"content": f"r9 bench write {label} {i} {time.time_ns()}", "source": "user"}
    status, data, ms = _http(host, port, "POST", "/memories/episodes", body)
    if status not in (200, 201):
        return False, ms, f"HTTP {status}: {data[:120]}"
    return True, ms, None


def _run_concurrent(fn, n_workers: int, items: list) -> tuple[list[float], float, list[str]]:
    lats: list[float] = []
    errs: list[str] = []
    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=n_workers) as ex:
        futs = [ex.submit(fn, item) for item in items]
        for f in concurrent.futures.as_completed(futs):
            ok, ms, err = f.result()
            if ok:
                lats.append(ms)
            else:
                errs.append(err or "error")
    return lats, time.perf_counter() - t0, errs


def run_bench(host: str, port: int, seed: int, label: str) -> dict:
    out: dict = {
        "label": label,
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "target": f"http://{host}:{port}",
        "seed": seed,
        "top_k": TOP_K,
    }

    # 1) /health 命中延迟（sequential）
    for _ in range(HEALTH_WARMUP):
        ok, _ = _health(host, port)
        if not ok:
            raise RuntimeError("health warmup failed (non-200)")
    hl: list[float] = []
    for _ in range(HEALTH_SAMPLES):
        ok, ms = _health(host, port)
        if not ok:
            raise RuntimeError("health sample failed (non-200)")
        hl.append(ms)
    out["health_hit"] = _summary(hl, sum(hl) / 1000.0)

    # 2) retrieve 单发
    for i in range(RETRIEVE_WARMUP):
        ok, _, err = _retrieve(host, port, _unique_query(seed, 0, i))
        if not ok:
            raise RuntimeError(f"retrieve warmup failed: {err}")
    sl: list[float] = []
    t0 = time.perf_counter()
    for i in range(RETRIEVE_SINGLE):
        ok, ms, err = _retrieve(host, port, _unique_query(seed, 1, i))
        if not ok:
            raise RuntimeError(f"retrieve single failed: {err}")
        sl.append(ms)
    out["retrieve_single"] = _summary(sl, time.perf_counter() - t0)

    # 3) retrieve 并发 8 / 12
    retrieve_conc: dict = {}
    for conc in CONCURRENCIES:
        queries = [
            _unique_query(seed, 10 + conc, rnd * conc + w)
            for rnd in range(CONC_ROUNDS)
            for w in range(conc)
        ]
        lats, wall, errs = _run_concurrent(
            lambda q: _retrieve(host, port, q), conc, queries
        )
        if errs:
            raise RuntimeError(f"retrieve conc {conc} errors: {errs[:3]}")
        retrieve_conc[str(conc)] = _summary(lats, wall)
    out["retrieve_concurrency"] = retrieve_conc

    # 4) 写并发 8
    writes = [(label, i) for i in range(WRITE_CONCURRENCY * WRITE_ROUNDS)]
    wl, wwall, werrs = _run_concurrent(
        lambda x: _write(host, port, x[0], x[1]), WRITE_CONCURRENCY, writes
    )
    wsum = _summary(wl, wwall)
    wsum["errors"] = len(werrs)
    out["write_concurrency"] = wsum
    return out


def _check_safe_data_dir(data_dir: Path) -> None:
    """硬拒绝生产 data 目录（只允许 tmp 副本）。"""
    resolved = str(data_dir.resolve())
    prod = "/home/user/self-evolving-hypergraph-memory/data"
    if resolved == prod or resolved.startswith(prod + "/"):
        raise SystemExit(f"refuse production data dir: {resolved}")
    if not (data_dir / "shm_overgraph_db").exists():
        raise SystemExit(f"data dir missing shm_overgraph_db: {resolved}")


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def _wait_ready(host: str, port: int, timeout_s: float) -> None:
    deadline = time.time() + timeout_s
    last = ""
    while time.time() < deadline:
        try:
            status, data, _ = _http(host, port, "GET", "/health")
            if status == 200:
                return
            last = f"HTTP {status}: {data[:120]}"
        except Exception as e:  # noqa: BLE001
            last = f"{type(e).__name__}: {e}"
        time.sleep(0.25)
    raise SystemExit(f"server not ready on {host}:{port}: {last}")


def _populate(host: str, port: int, count: int) -> None:
    """预热写入若干 episode（写并发前的语料填充），失败即停。"""
    for i in range(count):
        ok, _, err = _write(host, port, "warmup", i)
        if not ok:
            raise SystemExit(f"populate write failed: {err}")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=18000)
    ap.add_argument("--label", choices=["before", "after"], default="after")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default=str(DEFAULT_OUT))
    ap.add_argument("--spawn-bin", default="", help="shm-server 二进制路径；空则假定服务已起")
    ap.add_argument("--data-dir", default="", help="临时 data 目录（与 --spawn-bin 合用）")
    ap.add_argument("--embed-url", default="127.0.0.1:18091")
    ap.add_argument("--populate", type=int, default=20)
    args = ap.parse_args()

    proc = None
    log = None
    try:
        host, port = args.host, args.port
        if args.spawn_bin:
            data_dir = Path(args.data_dir or "/tmp/r9_bench_data")
            _check_safe_data_dir(data_dir)
            if port == 18000 and args.port == 18000:
                port = _free_port()
            env = dict(os.environ)
            env.update(
                {
                    "SHM_DATA_DIR": str(data_dir),
                    "DEV_MODE": "true",
                    "SHM_API__HOST": host,
                    "SHM_API__PORT": str(port),
                    "SHM_EMBED_URL": args.embed_url,
                }
            )
            log_path = Path("/tmp/r9_bench_server.log")
            log = open(log_path, "wb")
            proc = subprocess.Popen(
                [args.spawn_bin], env=env, stdout=log, stderr=subprocess.STDOUT
            )
            _wait_ready(host, port, POPULATE_WAIT_S)
            _populate(host, port, args.populate)

        res = run_bench(host, port, args.seed, args.label)
        res["git_commit"] = _git(["rev-parse", "--short", "HEAD"], cwd=str(ROOT))
        res["cpu"] = _cpu_model()
        res["load_1m"] = _load_1m()

        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        doc = {}
        if out_path.exists():
            try:
                doc = json.loads(out_path.read_text())
            except Exception:
                doc = {}
        doc.setdefault("schema", "r9_worker_benchmark_v1")
        doc.setdefault("note", "P6 R9-6 worker pool benchmark (stdlib; not in verify.sh)")
        doc["environment"] = {"cpu": res["cpu"], "platform": platform.platform()}
        doc[args.label] = res
        out_path.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n")
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0
    finally:
        if proc is not None:
            try:
                proc.send_signal(signal.SIGTERM)
                proc.wait(timeout=15)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
        if log is not None:
            log.close()


def _git(argv: list[str], cwd: str) -> str:
    try:
        out = subprocess.run(
            ["git", "-C", cwd, *argv], capture_output=True, text=True, timeout=15
        )
        return out.stdout.strip() or "unknown"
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


if __name__ == "__main__":
    sys.exit(main())
