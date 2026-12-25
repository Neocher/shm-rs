#!/usr/bin/env python3.12
"""SHM-RS M4 检索性能门结构校验（TASK-20261224-21）。

stdlib-only（无 jsonschema）。默认校验 `benchmarks/retrieval_gate.json`：
schema + 值域断言（kind/schema_version/四块 p50>0 & p95>=p50/total>=子步/env 必填/method 约束）。
可选 `--regress <prev.json>`：同机 Rust 自比（p50/p95 相对上一条基线 ≤1.5×，宽松 margin）。

用法：
    python3.12 scripts/verify_retrieval_gate.py [--regress <prev.json>]
"""

import json
import os
import sys

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
GATE = os.path.join(REPO_ROOT, "benchmarks", "retrieval_gate.json")
REGRESS_RATIO = 1.5

STAGES = ["fuse", "rerank_head", "expansion", "total"]
ENV_REQ = ["host", "cpu_model", "rustc", "os", "commit", "captured_at", "instance"]


def load(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def fail(msg):
    print(f"FAIL: {msg}", file=sys.stderr)
    return 1


def check(g):
    if g.get("kind") != "retrieval-pipeline-micro":
        return fail(f"kind != retrieval-pipeline-micro: {g.get('kind')!r}")
    if g.get("schema_version") != 1:
        return fail(f"schema_version != 1: {g.get('schema_version')!r}")

    env = g.get("env")
    if not isinstance(env, dict):
        return fail("env 缺失或非对象")
    for f in ENV_REQ:
        if not isinstance(env.get(f), str):
            return fail(f"env.{f} 缺失或非字符串")
    if env.get("instance") != "rust-pure-pipeline":
        return fail(f"env.instance != rust-pure-pipeline: {env.get('instance')!r}")

    m = g.get("method")
    if not isinstance(m, dict):
        return fail("method 缺失或非对象")
    if m.get("unit") != "us":
        return fail(f"method.unit != us: {m.get('unit')!r}")
    if m.get("percentile") != "nearest-rank":
        return fail(f"method.percentile != nearest-rank: {m.get('percentile')!r}")
    if not isinstance(m.get("runs"), int) or m["runs"] < 100:
        return fail(f"method.runs < 100: {m.get('runs')!r}")
    if not isinstance(m.get("candidates_per_channel"), int) or m["candidates_per_channel"] <= 0:
        return fail(f"method.candidates_per_channel <= 0: {m.get('candidates_per_channel')!r}")

    p = g.get("pipeline")
    if not isinstance(p, dict):
        return fail("pipeline 缺失或非对象")
    for s in STAGES:
        st = p.get(s)
        if not isinstance(st, dict):
            return fail(f"pipeline.{s} 缺失或非对象")
        p50 = st.get("p50_us")
        p95 = st.get("p95_us")
        if not isinstance(p50, (int, float)) or p50 <= 0:
            return fail(f"pipeline.{s}.p50_us <= 0: {p50!r}")
        if not isinstance(p95, (int, float)) or p95 < p50:
            return fail(f"pipeline.{s}.p95_us < p50_us: {p95!r} < {p50!r}")

    total = p["total"]["p50_us"]
    if total < p["fuse"]["p50_us"]:
        return fail(f"total.p50_us {total} < fuse.p50_us {p['fuse']['p50_us']}")
    if total < p["expansion"]["p50_us"]:
        return fail(f"total.p50_us {total} < expansion.p50_us {p['expansion']['p50_us']}")
    return 0


def regress(g, prev):
    """同机自比：每块 p50/p95 ≤ 1.5× 上一条基线（吸收噪声/负载抖动）。"""
    if prev.get("env", {}).get("host") != g.get("env", {}).get("host"):
        return fail("跨机比较禁用：prev.host != current.host")
    for s in STAGES:
        for k in ("p50_us", "p95_us"):
            cur = g["pipeline"][s][k]
            base = prev["pipeline"][s][k]
            if cur > base * REGRESS_RATIO:
                return fail(
                    f"pipeline.{s}.{k} 劣化：{cur} > {base}×{REGRESS_RATIO}={base * REGRESS_RATIO:.3f}"
                )
    return 0


def main(argv):
    g = load(GATE)
    rc = check(g)
    if rc:
        return rc
    print(f"structure check OK: {GATE}")
    if "--regress" in argv:
        idx = argv.index("--regress")
        if idx + 1 >= len(argv):
            return fail("--regress 需要 <prev.json>")
        prev = load(os.path.join(REPO_ROOT, argv[idx + 1]))
        rc = regress(g, prev)
        if rc:
            return rc
        print("regress check OK (≤1.5×)")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
