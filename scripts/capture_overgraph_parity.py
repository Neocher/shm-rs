#!/usr/bin/env python3
"""SHM-RS R0 OverGraph Rust↔Python 读写对拍捕获器（TASK-20261228-03，design §D）。

用同一份生产库只读副本，分别经 Python `overgraph` SDK 与 Rust `overgraph` crate 各取数，
对拍三面（标签计数 / 抽样节点·边 / 向量 top-k），产出确定性 golden
`crates/shm-store/tests/fixtures/overgraph_parity.json`，并把差异打印到 stdout。

- 打开参数两侧对齐：Python `OverGraph.open(dense_vector_dimension=512, metric=cosine,
  edge_uniqueness=False)`；Rust `DbOptions::default()`（edge_uniqueness=false 默认，
  dense_vector: None 从 manifest 读回持久化配置）。
- 检索参数两侧显式锁定：mode=dense、k、dense_query(f32)、ef_search=128、label_filter 都不传。
- props 归一化：标量原样、非标量 → `{"non_scalar": true}`（design P3，不比嵌套内容）。
- 只开副本、零写生产 data/、不停生产服务。

用法:
  python3 scripts/capture_overgraph_parity.py                     # 默认 target/fixtures
  SHM_FIXTURE_DIR=/x python3 scripts/capture_overgraph_parity.py  # 覆盖夹具根
  python3 scripts/capture_overgraph_parity.py --skip              # 缺夹具静默跳过（CI）
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import random
import struct
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_FIXTURE_DIR = ROOT / "target" / "fixtures"
GOLDEN_PATH = (
    ROOT / "crates" / "shm-store" / "tests" / "fixtures" / "overgraph_parity.json"
)
DB_DIR_NAME = "shm_overgraph_db"
MANIFEST_NAME = "prod_fixture_manifest.json"

# 两侧显式锁定的检索参数（design P2 / 孔明核实事实 #4）。
EF_SEARCH = 128
SAMPLE_N = 100
K = 10
N_QUERIES = 3
QUERY_SEED = 20261228
QUERY_DIM = 512


def _ensure_overgraph():
    """系统 python3 无 overgraph → 用 /home/user/.local/bin/python3.12 重执行本脚本。"""
    try:
        import overgraph  # noqa: F401

        return
    except ImportError:
        pass
    py312 = Path("/home/user/.local/bin/python3.12")
    me = Path(__file__).resolve()
    if py312.is_file() and Path(sys.executable).resolve() != py312.resolve():
        os.execv(str(py312), [str(py312), str(me), *sys.argv[1:]])
    print(
        "FAIL: overgraph 模块只在 /home/user/.local/bin/python3.12 可用，"
        "系统 python3 没有；请用 /home/user/.local/bin/python3.12 运行本脚本。",
        file=sys.stderr,
    )
    sys.exit(2)


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _normalize_prop(v):
    """props 值归一化为 JSON 标量，或非标量存在性标记（design A.4 / P3）。"""
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    return {"non_scalar": True}


def _query_vectors() -> list[list[float]]:
    rng = random.Random(QUERY_SEED)
    qs = []
    for _ in range(N_QUERIES):
        v = [rng.uniform(-1.0, 1.0) for _ in range(QUERY_DIM)]
        norm = math.sqrt(sum(x * x for x in v))
        qs.append([x / norm for x in v])
    return qs


def _hex_f32(v: list[float]) -> str:
    return struct.pack(f"<{len(v)}f", *v).hex()


def _python_side(db_dir: Path, queries: list[list[float]]) -> tuple[dict, list[list[tuple[int, float]]]]:
    import overgraph

    db = overgraph.OverGraph.open(
        str(db_dir),
        dense_vector_dimension=512,
        dense_vector_metric="cosine",
        edge_uniqueness=False,
    )
    # 注意：不调 db.close()——Python 绑定 close() 会 flush memtable 改写副本（4→5 segments），
    # 破坏夹具 pristine；`del`/作用域退出走 Rust `drop` 不 flush（实测 4 segments 保持）。
    try:
        node_labels = sorted(x.label for x in db.list_node_labels())
        edge_labels = sorted(x.label for x in db.list_edge_labels())
        node_counts = {l: db.count_nodes_by_labels(l) for l in node_labels}
        edge_counts = {l: db.count_edges_by_label(l) for l in edge_labels}

        node_keys: dict[str, list[str]] = {}
        node_props: dict[str, dict[str, dict]] = {}
        for l in node_labels:
            page = db.get_nodes_by_labels_paged(l, limit=SAMPLE_N)
            keys = sorted(nv.key for nv in page.items)
            node_keys[l] = keys
            node_props[l] = {
                nv.key: {k: _normalize_prop(v) for k, v in (nv.props or {}).items()}
                for nv in page.items
            }

        edge_triples: dict[str, list[list[str]]] = {}
        edge_props: dict[str, list[list]] = {}
        for l in edge_labels:
            page = db.get_edges_by_label_paged(l, limit=SAMPLE_N)
            triples = []
            rows = []
            for ev in page.items:
                fn = db.get_node(ev.from_id)
                tn = db.get_node(ev.to_id)
                if fn is None or tn is None:
                    continue  # 端点缺失 → 跳过（两侧一致）
                fk, tk = fn.key, tn.key
                triples.append([fk, tk])
                rows.append(
                    [fk, tk, {k: _normalize_prop(v) for k, v in (ev.props or {}).items()}]
                )
            triples.sort()
            rows.sort(key=lambda r: (r[0], r[1]))
            edge_triples[l] = triples
            edge_props[l] = rows

        topk = []
        for qv in queries:
            hits = db.vector_search("dense", K, dense_query=qv, ef_search=EF_SEARCH)
            topk.append([(h.node_id, h.score) for h in hits])

        return {
            "node_labels": node_labels,
            "edge_labels": edge_labels,
            "node_counts": node_counts,
            "edge_counts": edge_counts,
            "node_keys": node_keys,
            "node_props": node_props,
            "edge_triples": edge_triples,
            "edge_props": edge_props,
        }, topk
    finally:
        del db  # 作用域退出走 Rust drop（不 flush），副本保持 pristine。


def _rust_side(fixture_db: Path, queries: list[list[float]]) -> list[dict]:
    """每个 query 调一次 Rust example；3 次调用的 counts/keys/triples/props 应逐位一致。"""
    results = []
    for qv in queries:
        hexq = _hex_f32(qv)
        proc = subprocess.run(
            [
                "cargo",
                "run",
                "--quiet",
                "--example",
                "overgraph_parity",
                "--",
                str(fixture_db),
                hexq,
                str(K),
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            print(
                f"FAIL: rust example 退出 {proc.returncode}：{proc.stderr.strip()}",
                file=sys.stderr,
            )
            sys.exit(3)
        try:
            results.append(json.loads(proc.stdout.strip()))
        except json.JSONDecodeError as e:
            print(f"FAIL: rust example 输出非 JSON：{e}\n{proc.stdout!r}", file=sys.stderr)
            sys.exit(3)

    # 确定性自检：3 次 open 的 counts/keys/triples/props 逐位一致（determinism）。
    for key in ("node_counts", "edge_counts", "node_keys", "edge_triples", "node_props", "edge_props"):
        if any(r.get(key) != results[0].get(key) for r in results):
            print(f"FAIL: 3 次 open 的 `{key}` 不一致（非确定性），中止", file=sys.stderr)
            sys.exit(3)
    return results


def _compare(pside: dict, rside: list[dict], ptopk: list[list[tuple[int, float]]]) -> dict:
    r0 = rside[0]

    # ── surface 1: label_counts ──
    node_lc = {}
    for l in pside["node_labels"]:
        node_lc[l] = {"rust": r0["node_counts"].get(l), "python": pside["node_counts"][l]}
    edge_lc = {}
    for l in pside["edge_labels"]:
        edge_lc[l] = {"rust": r0["edge_counts"].get(l), "python": pside["edge_counts"][l]}
    lc_ok = all(v["rust"] == v["python"] for v in list(node_lc.values()) + list(edge_lc.values()))

    # ── surface 2: sampled_nodes_edges ──
    keys_ok = r0["node_keys"] == pside["node_keys"]
    triples_ok = r0["edge_triples"] == pside["edge_triples"]
    node_props_ok = r0["node_props"] == pside["node_props"]
    edge_props_ok = r0["edge_props"] == pside["edge_props"]
    sne_ok = keys_ok and triples_ok and node_props_ok and edge_props_ok

    # ── surface 3: vector_topk ──
    results = []
    vt_ok = True
    for i, r in enumerate(rside):
        pids = [int(nid) for nid, _ in ptopk[i]]
        pscores = [float(s) for _, s in ptopk[i]]
        rids = [int(x) for x in r["topk"]["node_ids"]]
        rscores = [float(x) for x in r["topk"]["scores"]]
        ids_ok = rids == pids
        scores_ok = len(rscores) == len(pscores) and all(
            abs(a - b) <= 1e-6 for a, b in zip(rscores, pscores)
        )
        results.append(
            {"qid": f"q{i}", "k": K, "node_ids": pids, "scores": pscores}
        )
        if not (ids_ok and scores_ok):
            vt_ok = False

    return {
        "label_counts": {"verdict": "match" if lc_ok else "mismatch", "node_labels": node_lc, "edge_labels": edge_lc},
        "sampled_nodes_edges": {"verdict": "match" if sne_ok else "mismatch", "node_keys": pside["node_keys"], "edge_triples": pside["edge_triples"]},
        "vector_topk": {"verdict": "match" if vt_ok else "mismatch", "results": results},
    }




def main() -> int:
    _ensure_overgraph()

    ap = argparse.ArgumentParser()
    ap.add_argument("--skip", action="store_true", help="缺夹具时静默跳过（退出 0，仅 CI）")
    args = ap.parse_args()

    fixture_root = Path(os.environ.get("SHM_FIXTURE_DIR", str(DEFAULT_FIXTURE_DIR)))
    fixture_db = fixture_root / DB_DIR_NAME
    manifest_path = fixture_root / MANIFEST_NAME

    if not fixture_db.joinpath("manifest.current").is_file() or not manifest_path.is_file():
        if args.skip:
            print("skipped: 生产库副本夹具缺失，--skip 静默跳过", file=sys.stderr)
            return 0
        print(
            f"FAIL: 夹具缺失（{fixture_db} / {manifest_path}）。"
            "先跑 `python3 scripts/capture_prod_fixture.py` 或设 SHM_FIXTURE_DIR。",
            file=sys.stderr,
        )
        return 2

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    fingerprint = {
        "manifest_sha256": manifest["source_manifest_sha256"],
        "node_count_open": manifest["node_count_open"],
        "node_count_segments": manifest["node_count_segments"],
    }

    queries = _query_vectors()
    pside, ptopk = _python_side(fixture_db, queries)
    rside = _rust_side(fixture_db, queries)

    surfaces = _compare(pside, rside, ptopk)

    golden = {
        "schema_version": 1,
        "captured_at": None,
        "ef_search": EF_SEARCH,
        "fixture_fingerprint": fingerprint,
        "query_vectors": [
            {"qid": f"q{i}", "hex": _hex_f32(qv)} for i, qv in enumerate(queries)
        ],
        "surfaces": surfaces,
    }

    golden_text = json.dumps(golden, sort_keys=True, indent=2, ensure_ascii=False) + "\n"
    GOLDEN_PATH.parent.mkdir(parents=True, exist_ok=True)
    GOLDEN_PATH.write_text(golden_text, encoding="utf-8")

    # 人读报告
    print(f"golden 已写 {GOLDEN_PATH}")
    for name in ("label_counts", "sampled_nodes_edges", "vector_topk"):
        s = surfaces[name]
        print(f"  surface {name}: verdict={s['verdict']}")
    print(
        f"  node_labels={len(pside['node_labels'])} edge_labels={len(pside['edge_labels'])} "
        f"sampled_nodes={sum(len(v) for v in pside['node_keys'].values())} "
        f"sampled_edges={sum(len(v) for v in pside['edge_triples'].values())}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
