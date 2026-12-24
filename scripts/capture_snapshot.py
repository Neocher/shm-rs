#!/usr/bin/env python3
"""SHM-RS M0 只读数据快照录制器（TASK-20261224-02）。

从 Python SHM 的 data/（只读）录制时间点快照 → 产出 snapshots/*.json（<50KB）。
- sidecar（audit_chain.json / community_members_index.json）只读流式/整读，不写。
- OverGraph DB：默认 `cp -a` 到 /tmp 副本再 `OverGraph.open`（只读 SDK API），
  绕过 OverGraphStore.connect()（其 _ensure_indexes 会写索引）；绝不写回生产。
- 绝不提交 data/ 原件、DB segments/WAL、向量权重、audit_chain 原件。

用法:
  /home/user/.local/bin/python3.12 scripts/capture_snapshot.py \
      --data-dir /home/user/self-evolving-hypergraph-memory/data
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SNAPSHOTS = ROOT / "snapshots"

# SDD 2.1 节点 label 全集（13 类）。缺失者（当前 data/ 从未用过 → 0 计数）仍列全，
# 校验器据此断言「覆盖 13 类」。
SDD_NODE_LABELS = [
    "EpisodeNode", "HyperedgeNode", "SessionNode", "VisualNode",
    "PropertyVerNode", "CommunityNode", "SystemNode", "ConflictNode",
    "EntityNode", "AtomicFactNode", "OntologyType", "OntologyEntity",
    "Conceptual",
]

AUDIT_HASH_FORMULA = (
    "blake3(prev_hash + blake3(ops_sorted_json) + "
    "blake3(stats_sorted_json) + timestamp)"
)

VECTOR_SEEDS = [42, 43, 44, 45, 46, 47, 48, 49]
VECTOR_DIM = 512
VECTOR_TOPK = 10
SAMPLE_COMMUNITIES = 100
# 抽样节点数：设计 §1.1 写 M=200，但与 <20KB 预算矛盾（200 条含 UUID key 即便
# 紧凑也 >20KB）。取 M=100（与社区抽样 N=100 对齐），保持 <50KB 总预算。
SAMPLE_NODES = 100


def _iso_utc(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


def _git_commit(repo: str) -> str:
    try:
        out = subprocess.run(
            ["git", "-C", repo, "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, timeout=15,
        )
        return out.stdout.strip()
    except Exception:
        return "unknown"


# ─── sidecar：audit_chain.json（流式，只读） ─────────────────────────────


def _summarize_audit_chain(path: Path) -> dict:
    size = path.stat().st_size
    mtime = _iso_utc(path.stat().st_mtime)
    # block_count：`"prev_hash":` 每块恰出现一次（operations/stats 内无此键）。
    count = 0
    with open(path, "rb") as f:
        while True:
            chunk = f.read(1 << 20)
            if not chunk:
                break
            count += chunk.count(b'"prev_hash":')
    # head：首块 hash/timestamp
    with open(path, "rb") as f:
        head = f.read(65536).decode("utf-8", "replace")
    m = re.search(r'"hash":\s*"([0-9a-f]{64})"', head)
    first_hash = m.group(1) if m else None
    m = re.search(r'"timestamp":\s*"([^"]+)"', head)
    first_timestamp = m.group(1) if m else None
    # tail：末块 hash/timestamp
    with open(path, "rb") as f:
        f.seek(0, 2)
        sz = f.tell()
        f.seek(max(0, sz - 65536))
        tail = f.read(min(65536, sz)).decode("utf-8", "replace")
    ms = re.findall(r'"hash":\s*"([0-9a-f]{64})"', tail)
    last_hash = ms[-1] if ms else None
    ms = re.findall(r'"timestamp":\s*"([^"]+)"', tail)
    last_timestamp = ms[-1] if ms else None
    return {
        "block_count": count,
        "first_hash": first_hash,
        "last_hash": last_hash,
        "first_timestamp": first_timestamp,
        "last_timestamp": last_timestamp,
        "file_size_bytes": size,
        "file_mtime": mtime,
        "hash_algorithm": "blake3",
        "hash_formula": AUDIT_HASH_FORMULA,
    }


# ─── sidecar：community_members_index.json（整读，只读） ─────────────────


def _summarize_community_index(path: Path) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    meta = data.get("_meta", {})
    cids = sorted(k for k in data.keys() if k != "_meta")
    n = len(cids)
    if n == 0:
        sample_ids: list[str] = []
    else:
        # 确定性分层抽样 100 条（均匀取点）
        idxs = sorted({round(i * (n - 1) / (SAMPLE_COMMUNITIES - 1)) for i in range(SAMPLE_COMMUNITIES)})
        sample_ids = [cids[i] for i in idxs]
    sample = [
        {"cid": cid, "member_count": len(data.get(cid, []))}
        for cid in sample_ids
    ]
    return {
        "_meta": {
            "built_at": meta.get("built_at"),
            "edge_total": meta.get("edge_total"),
            "community_total": meta.get("community_total"),
        },
        "community_total_actual": n,
        "sample": sample,
        "sample_size": len(sample),
    }


# ─── DB：只读 API（对 /tmp 副本） ───────────────────────────────────────


def _capture_db(db_dir: Path) -> dict:
    import overgraph  # 仅 capture 需要（本机已装）；verify self-check 不依赖

    db = overgraph.OverGraph.open(
        str(db_dir),
        dense_vector_dimension=VECTOR_DIM,
        dense_vector_metric="cosine",
        edge_uniqueness=False,
    )
    try:
        actual_node_labels = [x.label for x in db.list_node_labels()]
        edge_labels = [x.label for x in db.list_edge_labels()]

        # 13 类全列（缺失补 0）
        node_labels: dict[str, int] = {}
        node_total = 0
        for label in SDD_NODE_LABELS:
            c = db.count_nodes_by_labels(label) if label in actual_node_labels else 0
            node_labels[label] = c
            node_total += c

        edge_counts = {lbl: db.count_edges_by_label(lbl) for lbl in edge_labels}
        hyperedge_count = node_labels.get("HyperedgeNode", 0)

        # vector_index_size 代理：EpisodeNode 中有 dense_vector 的节点数
        eps = db.get_nodes_by_labels("EpisodeNode")
        vector_index_size = sum(1 for n in eps if n.dense_vector is not None)

        # sample_fixtures：各 label 升序 key，取前 SAMPLE_NODES 条（跨 label）
        all_keys: list[tuple[str, str]] = []
        for label in SDD_NODE_LABELS:
            if label not in actual_node_labels:
                continue
            keys: list[str] = []
            page = db.get_nodes_by_labels_paged(label, limit=10000)
            while True:
                keys.extend(v.key for v in page.items)
                if page.next_cursor is None:
                    break
                page = db.get_nodes_by_labels_paged(label, limit=10000, after=page.next_cursor)
            all_keys.extend((label, k) for k in keys)
        all_keys.sort(key=lambda t: (t[1], t[0]))  # key 升序
        node_samples = []
        for label, key in all_keys[:SAMPLE_NODES]:
            nv = db.get_node_by_key(label, key)
            props = nv.props if nv is not None else {}
            content = props.get("content")
            node_samples.append({
                "label": label,
                "key": key,
                "content_len": len(str(content)) if content is not None else 0,
                "has_summary": bool(props.get("summary")),
            })

        # vector_topk：8 个 seeded 512d 单位向量
        queries = []
        for qid, seed in enumerate(VECTOR_SEEDS):
            rng = random.Random(seed)
            v = [rng.gauss(0, 1) for _ in range(VECTOR_DIM)]
            norm = sum(x * x for x in v) ** 0.5
            v = [x / norm for x in v]
            sha = hashlib.sha256(
                ",".join(f"{x:.8f}" for x in v).encode("ascii")
            ).hexdigest()
            hits = db.vector_search(
                "dense", VECTOR_TOPK, dense_query=v,
                label_filter={"labels": ["EpisodeNode"]},
            )
            results: list[list] = []
            if hits:
                views = db.get_nodes([int(h.node_id) for h in hits])
                keys = {int(vv.id): str(vv.key) for vv in views if vv is not None}
                results = [
                    [keys.get(int(h.node_id), str(h.node_id)), round(float(h.score), 4)]
                    for h in hits
                ]
            queries.append({
                "qid": qid, "seed": seed, "dim": VECTOR_DIM,
                "query_vec_sha256": sha, "top_k": VECTOR_TOPK, "results": results,
            })

        return {
            "node_labels": node_labels,
            "edge_labels": edge_counts,
            "node_total": node_total,
            "hyperedge_count": hyperedge_count,
            "vector_index_size": vector_index_size,
            "sample_fixtures": node_samples,
            "vector_queries": queries,
        }
    finally:
        db.close()


# ─── main ───────────────────────────────────────────────────────────────


def _write(name: str, data) -> None:
    path = SNAPSHOTS / name
    path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(f"wrote {path.relative_to(ROOT)}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--python-repo", default="/home/user/self-evolving-hypergraph-memory")
    args = ap.parse_args()

    data_dir = Path(args.data_dir)
    if not data_dir.is_dir():
        print(f"data-dir 不存在: {data_dir}", file=sys.stderr)
        return 1

    audit_path = data_dir / "audit_chain.json"
    community_path = data_dir / "community_members_index.json"
    db_path = data_dir / "shm_overgraph_db"

    captured_at = datetime.now(timezone.utc).isoformat()

    # sidecar 只读
    audit_summary = _summarize_audit_chain(audit_path) if audit_path.exists() else {}
    community_summary = _summarize_community_index(community_path) if community_path.exists() else {}

    # DB：cp -a 到 /tmp 副本再开（防写回生产；open 可能 replay WAL 只作用于副本）
    tmpdir = tempfile.mkdtemp(prefix="shm_snapshot_db.")
    db_copy = Path(tmpdir) / "shm_overgraph_db"
    try:
        shutil.copytree(db_path, db_copy, symlinks=True)
        db_data = _capture_db(db_copy)
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)

    # 组装
    manifest = {
        "schema_version": 1,
        "source": {
            "repo": "Neocher/self-evolving-hypergraph-memory",
            "git_commit": _git_commit(args.python_repo),
            "captured_at": captured_at,
            "note": "point-in-time; data/ is live-written",
        },
        "data_files": [
            {
                "name": "audit_chain.json",
                "size": audit_path.stat().st_size if audit_path.exists() else None,
                "mtime": _iso_utc(audit_path.stat().st_mtime) if audit_path.exists() else None,
            },
            {
                "name": "community_members_index.json",
                "size": community_path.stat().st_size if community_path.exists() else None,
                "mtime": _iso_utc(community_path.stat().st_mtime) if community_path.exists() else None,
            },
            {
                "name": "shm_overgraph_db",
                "size": sum(
                    p.stat().st_size for p in db_path.rglob("*") if p.is_file()
                ),
                "mtime": _iso_utc(db_path.stat().st_mtime),
                "note": "segments+WAL, not committed",
            },
        ],
        "runtime_ref": {
            "node_count": db_data["node_total"],
            "hyperedge_count": db_data["hyperedge_count"],
            "vector_index_size": db_data["vector_index_size"],
            "dream_run_count": audit_summary.get("block_count"),
            "write_queue": None,
        },
        "fixtures": {
            "label_counts": "label_counts.json",
            "audit_chain": "audit_chain_summary.json",
            "community_index": "community_index_summary.json",
            "vector_topk": "vector_topk.json",
            "sample_fixtures": "sample_fixtures.json",
        },
    }

    label_counts = {
        "node_labels": db_data["node_labels"],
        "edge_labels": db_data["edge_labels"],
        "node_total": db_data["node_total"],
        "hyperedge_count": db_data["hyperedge_count"],
    }

    sample_fixtures = {
        "node_samples": db_data["sample_fixtures"],
        "total_nodes": db_data["node_total"],
        "sample_size": len(db_data["sample_fixtures"]),
    }

    vector_topk = {
        "queries": db_data["vector_queries"],
        "dim": VECTOR_DIM,
        "top_k": VECTOR_TOPK,
    }

    SNAPSHOTS.mkdir(parents=True, exist_ok=True)
    _write("manifest.json", manifest)
    _write("label_counts.json", label_counts)
    _write("audit_chain_summary.json", audit_summary)
    _write("community_index_summary.json", community_summary)
    _write("sample_fixtures.json", sample_fixtures)
    _write("vector_topk.json", vector_topk)

    print(
        f"captured: node_total={db_data['node_total']} "
        f"hyperedge_count={db_data['hyperedge_count']} "
        f"vector_index_size={db_data['vector_index_size']} "
        f"audit_blocks={audit_summary.get('block_count')} "
        f"communities={community_summary.get('community_total_actual')}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
