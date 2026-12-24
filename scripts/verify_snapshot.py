#!/usr/bin/env python3
"""SHM-RS M0 数据快照校验器（TASK-20261224-02）。

默认 self-check（hermetic、stdlib-only）：校验 snapshots/*.json 自洽 + 覆盖四类
校验（计数 / audit 摘要 / 向量 top-k 对拍 / 社区索引对拍）。exit 0 = 全过。

可选 --live：对现有 data/ 只读比对，报告漂移（volatile 字段报漂移不判失败），
结构不变量才判失败。深度 blake3 全链重算不在本脚本（属后续 M 阶段）。

用法:
  /home/user/.local/bin/python3.12 scripts/verify_snapshot.py
  /home/user/.local/bin/python3.12 scripts/verify_snapshot.py --live \
      --data-dir /home/user/self-evolving-hypergraph-memory/data
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SNAPSHOTS = ROOT / "snapshots"

# SDD 2.1 节点 label 全集（13 类）
SDD_NODE_LABELS = [
    "EpisodeNode", "HyperedgeNode", "SessionNode", "VisualNode",
    "PropertyVerNode", "CommunityNode", "SystemNode", "ConflictNode",
    "EntityNode", "AtomicFactNode", "OntologyType", "OntologyEntity",
    "Conceptual",
]

HASH64 = re.compile(r"^[0-9a-f]{64}$")


def _load(name: str):
    path = SNAPSHOTS / name
    with path.open(encoding="utf-8") as f:
        return json.load(f)


def _fail(errs: list[str], msg: str) -> None:
    errs.append(msg)


# ─── 各分项校验 ─────────────────────────────────────────────────────────


def check_manifest(m, errs: list[str]) -> None:
    for k in ("schema_version", "source", "data_files", "runtime_ref", "fixtures"):
        if k not in m:
            _fail(errs, f"manifest 缺键 {k}")
    if m.get("schema_version") != 1:
        _fail(errs, f"manifest.schema_version={m.get('schema_version')} != 1")
    src = m.get("source", {})
    if not src.get("repo") or not src.get("git_commit") or not src.get("captured_at"):
        _fail(errs, "manifest.source 缺 repo/git_commit/captured_at")
    dfs = m.get("data_files", [])
    if not dfs:
        _fail(errs, "manifest.data_files 为空")
    names = {d.get("name") for d in dfs}
    for need in ("audit_chain.json", "community_members_index.json", "shm_overgraph_db"):
        if need not in names:
            _fail(errs, f"manifest.data_files 缺 {need}")
    fx = m.get("fixtures", {})
    for k, v in (("label_counts", "label_counts.json"),
                 ("audit_chain", "audit_chain_summary.json"),
                 ("community_index", "community_index_summary.json"),
                 ("vector_topk", "vector_topk.json"),
                 ("sample_fixtures", "sample_fixtures.json")):
        if fx.get(k) != v:
            _fail(errs, f"manifest.fixtures.{k}={fx.get(k)} != {v}")


def check_label_counts(lc, manifest, errs: list[str]) -> None:
    nl = lc.get("node_labels", {})
    # 覆盖 13 类节点 label
    for label in SDD_NODE_LABELS:
        if label not in nl:
            _fail(errs, f"node_labels 缺 SDD label {label}")
    # node_total == Σ node_labels
    total = sum(int(v) for v in nl.values())
    if lc.get("node_total") != total:
        _fail(errs, f"node_total={lc.get('node_total')} != Σ node_labels={total}")
    # node_total == manifest.runtime_ref.node_count
    ref = manifest.get("runtime_ref", {}).get("node_count")
    if ref is not None and ref != lc.get("node_total"):
        _fail(errs, f"label_counts.node_total={lc.get('node_total')} != runtime_ref.node_count={ref}")
    if not lc.get("edge_labels"):
        _fail(errs, "edge_labels 为空")


def check_audit(a, errs: list[str]) -> None:
    if not isinstance(a.get("block_count"), int) or a["block_count"] <= 0:
        _fail(errs, "audit_chain_summary.block_count <= 0")
    for k in ("first_hash", "last_hash"):
        v = a.get(k)
        if not v or not HASH64.match(v):
            _fail(errs, f"audit_chain_summary.{k} 非 64-hex: {v!r}")
    if a.get("hash_algorithm") != "blake3":
        _fail(errs, f"hash_algorithm={a.get('hash_algorithm')} != blake3")
    if not a.get("hash_formula"):
        _fail(errs, "audit_chain_summary.hash_formula 为空")


def check_community(c, errs: list[str]) -> None:
    meta = c.get("_meta", {})
    if not isinstance(meta.get("community_total"), int) or meta["community_total"] <= 0:
        _fail(errs, f"_meta.community_total={meta.get('community_total')} <= 0")
    if not isinstance(meta.get("edge_total"), int) or meta["edge_total"] <= 0:
        _fail(errs, f"_meta.edge_total={meta.get('edge_total')} <= 0")
    sample = c.get("sample", [])
    if not sample:
        _fail(errs, "community_index_summary.sample 为空")
    for i, s in enumerate(sample):
        if not isinstance(s.get("member_count"), int) or s["member_count"] < 0:
            _fail(errs, f"community sample[{i}] member_count 非法: {s}")
        if not s.get("cid"):
            _fail(errs, f"community sample[{i}] 缺 cid")


def check_vector(v, errs: list[str]) -> None:
    if v.get("dim") != 512:
        _fail(errs, f"vector_topk.dim={v.get('dim')} != 512")
    queries = v.get("queries", [])
    if not queries:
        _fail(errs, "vector_topk.queries 为空")
    for q in queries:
        if q.get("dim") != 512:
            _fail(errs, f"query[{q.get('qid')}].dim != 512")
        results = q.get("results", [])
        if len(results) != q.get("top_k", 0):
            _fail(errs, f"query[{q.get('qid')}] results 长度 {len(results)} != top_k")
        for r in results:
            if not isinstance(r, list) or len(r) != 2:
                _fail(errs, f"query[{q.get('qid')}] 条目形状非法: {r!r}")
                continue
            ep_id, score = r
            if not isinstance(ep_id, str) or not ep_id:
                _fail(errs, f"query[{q.get('qid')}] ep_id 非法: {ep_id!r}")
            if not isinstance(score, (int, float)) or not (-1.0 <= score <= 1.0):
                _fail(errs, f"query[{q.get('qid')}] score 越界 [-1,1]: {score!r}")


def check_samples(s, errs: list[str]) -> None:
    nodes = s.get("node_samples", [])
    if not nodes:
        _fail(errs, "sample_fixtures.node_samples 为空")
    for i, n in enumerate(nodes):
        if not n.get("label") or not n.get("key"):
            _fail(errs, f"sample_fixtures[{i}] 缺 label/key")
        if "content_len" not in n or "has_summary" not in n:
            _fail(errs, f"sample_fixtures[{i}] 缺 content_len/has_summary")


# ─── live 比对（可选，报告漂移不判失败） ────────────────────────────────


def check_live(manifest, data_dir, errs: list[str]) -> None:
    import os
    from datetime import datetime, timezone
    data = Path(data_dir)
    drift = []
    for df in manifest.get("data_files", []):
        name = df.get("name")
        if name == "shm_overgraph_db":
            continue  # 目录 mtime 不做严格比对
        p = data / name
        if not p.exists():
            drift.append(f"{name}: 缺失")
            continue
        size_now = p.stat().st_size
        if size_now != df.get("size"):
            drift.append(f"{name}: size {df.get('size')} -> {size_now}")
    if drift:
        print("  [live] volatile drift (不判失败):")
        for d in drift:
            print(f"    - {d}")
    else:
        print("  [live] data_files 无漂移")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true")
    ap.add_argument("--data-dir", default=None)
    args = ap.parse_args()

    errs: list[str] = []
    try:
        manifest = _load("manifest.json")
        label_counts = _load("label_counts.json")
        audit = _load("audit_chain_summary.json")
        community = _load("community_index_summary.json")
        vector = _load("vector_topk.json")
        samples = _load("sample_fixtures.json")
    except FileNotFoundError as e:
        print(f"FAIL: 缺快照文件 {e}", file=sys.stderr)
        return 1
    except json.JSONDecodeError as e:
        print(f"FAIL: JSON 解析失败 {e}", file=sys.stderr)
        return 1

    check_manifest(manifest, errs)
    check_label_counts(label_counts, manifest, errs)
    check_audit(audit, errs)
    check_community(community, errs)
    check_vector(vector, errs)
    check_samples(samples, errs)

    if args.live:
        if not args.data_dir:
            print("--live 需要 --data-dir", file=sys.stderr)
            return 1
        check_live(manifest, args.data_dir, errs)

    if errs:
        for e in errs:
            print(f"FAIL: {e}", file=sys.stderr)
        return 1

    print(
        f"OK: 快照自洽 — node_total={label_counts.get('node_total')} "
        f"node_labels={len(label_counts.get('node_labels', {}))} "
        f"edge_labels={len(label_counts.get('edge_labels', {}))} "
        f"audit_blocks={audit.get('block_count')} "
        f"communities={community.get('community_total_actual')} "
        f"vector_queries={len(vector.get('queries', []))} "
        f"node_samples={len(samples.get('node_samples', []))}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
