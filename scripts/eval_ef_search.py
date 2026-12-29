#!/usr/bin/env python3
"""R9-12 `ef_search` 召回/延迟评测（stdlib；**不进 verify.sh**，只做结构断言）。

口径（孔明 P4/P5）：
- 独立进程 + tmp 副本：每次 `--ef` 起一个**独立** `ef_search_eval` 进程（Rust example，
  `OverGraphStore::with_ef_search(n)` → `vector_search_dense`），跑在 tmp data 副本上；
- 不碰 :8000、不碰生产 `data/`：`--check-safe <path>` 命中生产 data 路径 → exit 2；
- 语料：`snapshots/vector_corpus.json`（64 条 512d 向量 = DB 内容，8 条 query），golden：
  `snapshots/vector_topk.json`（冻结 top-10）；
- 输出 JSON（`--out` 写 `benchmarks/ef_search_eval.json`，入仓）：每次 run 含
  `ef_search / recall_at_10 / cold_p50_ms / cold_p95_ms / hot_p50_ms / hot_p95_ms`（全非负）。

冷/热口径：每条 query 在**新进程**里首次调用 = 冷（1 次）；随后 `--hot`（默认 20）次 = 热。
"""
from __future__ import annotations

import argparse
import json
import math
import os
import platform
import shutil
import struct
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CORPUS = ROOT / "snapshots" / "vector_corpus.json"
TOPK = ROOT / "snapshots" / "vector_topk.json"
DEFAULT_OUT = ROOT / "benchmarks" / "ef_search_eval.json"
PROD_DATA = Path("/home/user/self-evolving-hypergraph-memory/data")

DEFAULT_EFS = [32, 48, 64]
DEFAULT_HOT = 20
DEFAULT_K = 10
DIM = 512

RUN_KEYS = (
    "ef_search",
    "recall_at_10",
    "cold_p50_ms",
    "cold_p95_ms",
    "hot_p50_ms",
    "hot_p95_ms",
)


# ─────────────────────────── 纯函数（hermetic 可测） ───────────────────────────


def is_production_path(path: str | Path) -> bool:
    """命中生产 `data/`（含自身/子孙）→ True。"""
    resolved = Path(path).resolve()
    prod = PROD_DATA.resolve()
    return resolved == prod or prod in resolved.parents


def check_safe(path: str | Path) -> int:
    """`--check-safe`：生产 data 路径 → 打印并返回 2；其它 → 返回 0。"""
    if is_production_path(path):
        print(f"refuse production data path: {Path(path).resolve()}", file=sys.stderr)
        return 2
    print(f"safe: {Path(path).resolve()}")
    return 0


def decode_f32le_hex(hex_str: str) -> list[float]:
    """hex（f32 little-endian）→ list[float]；长度非 8 倍数 → ValueError。"""
    s = hex_str.strip()
    if len(s) % 8 != 0:
        raise ValueError(f"hex length {len(s)} is not a multiple of 8")
    out: list[float] = []
    for i in range(0, len(s), 8):
        out.append(struct.unpack("<f", bytes.fromhex(s[i : i + 8]))[0])
    return out


def validate_output(doc: dict) -> None:
    """输出形状断言（T9）：`runs` 非空，每条 run 含必需键且数值有限、非负。"""
    if not isinstance(doc, dict):
        raise ValueError("output must be a JSON object")
    runs = doc.get("runs")
    if not isinstance(runs, list) or not runs:
        raise ValueError("output.runs must be a non-empty list")
    for idx, run in enumerate(runs):
        if not isinstance(run, dict):
            raise ValueError(f"runs[{idx}] must be an object")
        for key in RUN_KEYS:
            if key not in run:
                raise ValueError(f"runs[{idx}] missing key {key!r}")
            val = run[key]
            if isinstance(val, bool) or not isinstance(val, (int, float)):
                raise ValueError(f"runs[{idx}].{key} must be a number, got {val!r}")
            if not math.isfinite(float(val)) or float(val) < 0:
                raise ValueError(f"runs[{idx}].{key} must be finite and >= 0, got {val!r}")
        if int(run["ef_search"]) < 1:
            raise ValueError(f"runs[{idx}].ef_search must be >= 1")


def summarize_run(raw: dict) -> dict:
    """`ef_search_eval` 进程的 JSON → 入仓 run（保留 #8 要求的关键字段）。"""
    run = {
        "ef_search": int(raw["ef_search"]),
        "k": int(raw.get("k", DEFAULT_K)),
        "query_count": int(raw.get("query_count", 0)),
        "hot_iters": int(raw.get("hot_iters", 0)),
        "recall_at_10": float(raw["recall_at_10"]),
        "cold_p50_ms": float(raw["cold_p50_ms"]),
        "cold_p95_ms": float(raw["cold_p95_ms"]),
        "hot_p50_ms": float(raw["hot_p50_ms"]),
        "hot_p95_ms": float(raw["hot_p95_ms"]),
    }
    if "per_query" in raw:
        run["per_query"] = raw["per_query"]
    return run


# ─────────────────────────── 进程编排 ───────────────────────────


def _git(argv: list[str]) -> str:
    try:
        out = subprocess.run(
            ["git", "-C", str(ROOT), *argv], capture_output=True, text=True, timeout=15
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


def _resolve_bin(explicit: str) -> str:
    """解析 `ef_search_eval` 二进制：`--bin` 优先；否则 `cargo build --release --example` +
    `cargo metadata` 取共享 target 目录。"""
    if explicit:
        return explicit
    pkg = "shm-store-overgraph"
    subprocess.run(
        ["cargo", "build", "--release", "-p", pkg, "--example", "ef_search_eval"],
        cwd=str(ROOT),
        check=True,
    )
    meta = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--no-deps"],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        check=True,
    )
    target_dir = json.loads(meta.stdout)["target_directory"]
    bin_path = Path(target_dir) / "release" / "examples" / "ef_search_eval"
    if not bin_path.is_file():
        raise SystemExit(f"ef_search_eval binary not found: {bin_path}")
    return str(bin_path)


def _spawn_json(argv: list[str]) -> dict:
    proc = subprocess.run(argv, capture_output=True, text=True, timeout=600)
    if proc.returncode != 0:
        raise SystemExit(
            f"eval harness failed (exit {proc.returncode}): {' '.join(argv)}\n"
            f"stderr: {proc.stderr[-2000:]}"
        )
    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"eval harness bad JSON: {exc}\nstdout: {proc.stdout[:500]}") from exc


def run_eval(
    bin_path: str,
    efs: list[int],
    hot: int,
    k: int,
    work_dir: Path,
) -> list[dict]:
    """在 tmp 目录里建模板 DB → 每个 ef 拷一份 tmp 副本 → 起**独立进程**测量。"""
    if is_production_path(work_dir):
        raise SystemExit(f"refuse production data path: {work_dir.resolve()}")
    template = work_dir / "template_db"
    seeded = _spawn_json(
        [
            bin_path,
            "--seed",
            "--db",
            str(template),
            "--corpus",
            str(CORPUS),
        ]
    )
    if int(seeded.get("seeded", 0)) <= 0:
        raise SystemExit(f"seed produced no vectors: {seeded}")

    runs: list[dict] = []
    for ef in efs:
        copy = work_dir / f"db_ef{ef}"
        if copy.exists():
            shutil.rmtree(copy)
        shutil.copytree(template, copy)  # tmp 副本（每次 ef 独立一份，冷态互不污染）
        raw = _spawn_json(
            [
                bin_path,
                "--db",
                str(copy),
                "--corpus",
                str(CORPUS),
                "--topk",
                str(TOPK),
                "--ef",
                str(ef),
                "--k",
                str(k),
                "--hot",
                str(hot),
            ]
        )
        runs.append(summarize_run(raw))
    return runs


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--check-safe",
        default="",
        metavar="PATH",
        help="只做生产 data 路径安全检查：命中生产路径 → exit 2；否则 exit 0",
    )
    ap.add_argument("--ef", default=",".join(str(e) for e in DEFAULT_EFS))
    ap.add_argument("--hot", type=int, default=DEFAULT_HOT)
    ap.add_argument("--k", type=int, default=DEFAULT_K)
    ap.add_argument("--out", default=str(DEFAULT_OUT))
    ap.add_argument("--bin", default="", help="ef_search_eval 二进制路径（空则 cargo 构建）")
    ap.add_argument(
        "--data",
        default="",
        help="临时 data 目录（空 → mktemp；必须非生产路径，结束时删除）",
    )
    args = ap.parse_args(argv)

    if args.check_safe:
        return check_safe(args.check_safe)

    if args.data:
        if is_production_path(args.data):
            return check_safe(args.data)
        work_dir = Path(args.data)
        work_dir.mkdir(parents=True, exist_ok=True)
        cleanup = False
    else:
        work_dir = Path(tempfile.mkdtemp(prefix="shm_ef_eval_"))
        cleanup = True

    try:
        efs = [int(x) for x in args.ef.split(",") if x.strip()]
        if not efs or any(e < 1 for e in efs):
            raise SystemExit("--ef must be a comma-separated list of positive ints")
        bin_path = _resolve_bin(args.bin)
        runs = run_eval(bin_path, efs, args.hot, args.k, work_dir)
        doc = {
            "schema": "ef_search_eval_v1",
            "note": "R9-12 ef_search recall/latency eval (stdlib; not in verify.sh)",
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "command": " ".join(["python3", "scripts/eval_ef_search.py", *sys.argv[1:]]),
            "exit_code": 0,
            "git_commit": _git(["rev-parse", "--short", "HEAD"]),
            "cpu": _cpu_model(),
            "platform": platform.platform(),
            "corpus": str(CORPUS.relative_to(ROOT)),
            "golden_topk": str(TOPK.relative_to(ROOT)),
            "k": args.k,
            "hot_iters": args.hot,
            "runs": runs,
        }
        validate_output(doc)
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n")
        print(json.dumps(doc, ensure_ascii=False, indent=2))
        return 0
    finally:
        if cleanup:
            shutil.rmtree(work_dir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
