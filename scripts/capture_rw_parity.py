#!/usr/bin/env python3
"""SHM-RS R1 读写对拍捕获器（TASK-20261228-07，design §D）。

用同一份生产库只读夹具，`cp -a` 到 /tmp 两份独立副本（copyA=Python、copyB=Rust），
施加同一份确定性写集（节点/边/512d 向量），写后读回（计数 / 节点 key+props /
边三元组+props / 向量 top-k），两侧逐面 diff，产出确定性 golden
`crates/shm-store-overgraph/tests/fixtures/rw_parity.json`。

- Python 侧真值：raw `overgraph` 绑定，复刻 `overgraph_store.py` 的
  `_locked_upsert_node`（props 剔 None）+ `_ensure_edge`（MATCH-exists 守卫 + weight 1.0）+
  `vector_search_dense`（label_filter 默认 [EpisodeNode]、ef_search=64）语义。
- Rust 侧：`cargo run --example rw_parity -- <copyB> <write_set.json>`，走
  `Store::execute`（节点/边/计数）+ `vector_search_dense` helper（向量面，漂移 W5）。
- 夹具只读（cp -a 源）、只写 /tmp 一次性副本、零写生产 data/、不停服务。
- 幂等：写集确定性、captured_at:null、fingerprint 闸 → 重复运行逐字节一致。

用法:
  python3 scripts/capture_rw_parity.py                     # 默认 target/fixtures
  SHM_FIXTURE_DIR=/x python3 scripts/capture_rw_parity.py  # 覆盖夹具根
  python3 scripts/capture_rw_parity.py --skip              # 缺夹具静默跳过（CI）
"""
from __future__ import annotations

import argparse
import json
import math
import os
import random
import struct
import subprocess
import sys
import tempfile
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_FIXTURE_DIR = ROOT / "target" / "fixtures"
GOLDEN_PATH = (
    ROOT / "crates" / "shm-store-overgraph" / "tests" / "fixtures" / "rw_parity.json"
)
DB_DIR_NAME = "shm_overgraph_db"
MANIFEST_NAME = "prod_fixture_manifest.json"

# 两侧显式锁定参数（design §3.1 / 孔明 A）。
EF_SEARCH = 64
K = 10
N_QUERIES = 8
QUERY_SEED = 20261228
VECTOR_SEED = 2026122807
DIM = 512

# 12 节点 label（与 shm-store NodeLabel::ALL 一致；缺 label 计数 0）。
NODE_LABELS = [
    "EpisodeNode", "HyperedgeNode", "SessionNode", "VisualNode", "PropertyVerNode",
    "CommunityNode", "SystemNode", "ConflictNode", "EntityNode", "AtomicFactNode",
    "OntologyType", "OntologyEntity",
]


def _ensure_overgraph():
    try:
        import overgraph  # noqa: F401
        return
    except ImportError:
        pass
    py312 = Path("/home/user/.local/bin/python3.12")
    me = Path(__file__).resolve()
    if py312.is_file() and Path(sys.executable).resolve() != py312.resolve():
        os.execv(str(py312), [str(py312), str(me), *sys.argv[1:]])
    print("FAIL: overgraph 模块只在 /home/user/.local/bin/python3.12 可用", file=sys.stderr)
    sys.exit(2)


def _hard_refuse_write(path: Path) -> bool:
    """拒绝把生产 data/ 路径当写入目标（含其自身）。返回 True 表示应拒绝。"""
    resolved = path.resolve()
    prod_data = Path("/home/user/self-evolving-hypergraph-memory/data").resolve()
    return resolved == prod_data or prod_data in resolved.parents


def _require_tmp(path: Path) -> bool:
    """要求路径落在系统临时目录内。返回 True 表示应拒绝（不在 tmp 下）。"""
    resolved = path.resolve()
    tmp_root = Path(tempfile.gettempdir()).resolve()
    try:
        resolved.relative_to(tmp_root)
    except ValueError:
        return True
    return False


def _validate_golden_schema(golden: dict) -> list[str]:
    """golden 结构校验，返回错误列表（空 = 通过）。"""
    errs = []
    if golden.get("captured_at") is not None:
        errs.append("captured_at 必须为 null")
    fp = golden.get("fixture_fingerprint") or {}
    for k in ("manifest_sha256", "node_count_open", "node_count_segments"):
        if k not in fp:
            errs.append(f"fixture_fingerprint 缺 {k}")
    ws = golden.get("write_set") or {}
    for k in ("nodes", "edges", "queries"):
        if k not in ws:
            errs.append(f"write_set 缺 {k}")
    ps = golden.get("python_side") or {}
    for k in ("node_counts", "edge_count_total", "written_node_keys", "written_node_props",
              "written_edge_triples", "written_edge_props", "vector_topk"):
        if k not in ps:
            errs.append(f"python_side 缺 {k}")
    surfaces = golden.get("surfaces") or {}
    for k in ("node_counts", "edge_count_total", "written_nodes", "written_edges", "vector_topk"):
        if surfaces.get(k, {}).get("verdict") != "match":
            errs.append(f"surface {k} verdict != match")
    return errs


def _unit_vector(seed: int) -> tuple[list[float], str]:
    """固定种子 512d 单位向量，round-trip 到 f32（Python 侧与 Rust hex 侧逐位一致）。"""
    rng = random.Random(seed)
    v = [rng.uniform(-1.0, 1.0) for _ in range(DIM)]
    norm = math.sqrt(sum(x * x for x in v))
    v = [x / norm for x in v]
    packed = struct.pack(f"<{DIM}f", *v)
    v32 = list(struct.unpack(f"<{DIM}f", packed))
    return v32, packed.hex()


def _gen_write_set() -> dict:
    """确定性写集：3 label × 5 节点（EpisodeNode 带向量）+ 6 条边 + 8 条 query。

    注意（漂移 W6）：边 props 不含 None —— Python `_ensure_edge` 不剔 None（engine 存 None）、
    Rust `props_to_overgraph` 剔 Null，两者在「边 props 含 None」上发散；写集规避之。
    """
    nodes = []
    for label, prefix, with_vec in [
        ("EpisodeNode", "parity_ep", True),
        ("CommunityNode", "parity_cm", False),
        ("AtomicFactNode", "parity_af", False),
    ]:
        for i in range(5):
            key = f"{prefix}_{i:04d}"
            props = {
                "name": key,
                "rank": i,
                "frac": i * 0.25,
                "ok": (i % 2 == 0),
                "nil": None,  # 节点剔 None（两侧一致）
            }
            vector_hex = None
            if with_vec:
                _, vector_hex = _unit_vector(VECTOR_SEED + i)
            nodes.append({
                "label": label, "key": key, "props": props, "vector_hex": vector_hex,
            })
    edges = [
        ("EpisodeNode", "parity_ep_0000", "CommunityNode", "parity_cm_0000", "MENTIONS",
         {"note": "e0", "frag": 0.5}),
        ("EpisodeNode", "parity_ep_0001", "CommunityNode", "parity_cm_0001", "MENTIONS",
         {"note": "e1"}),
        ("EpisodeNode", "parity_ep_0002", "AtomicFactNode", "parity_af_0000", "MENTIONS",
         {"frag": 1.0}),
        ("CommunityNode", "parity_cm_0000", "EpisodeNode", "parity_ep_0003", "COMMUNITY_MEMBER",
         {"role": "member"}),
        ("CommunityNode", "parity_cm_0001", "AtomicFactNode", "parity_af_0001", "COMMUNITY_MEMBER",
         {}),
        ("AtomicFactNode", "parity_af_0000", "AtomicFactNode", "parity_af_0002", "MENTIONS",
         {"note": "af"}),
    ]
    queries = [_unit_vector(QUERY_SEED + j)[0] for j in range(N_QUERIES)]
    return {"nodes": nodes, "edges": edges, "queries": queries}


def _write_set_json(write_set: dict) -> str:
    """写集 → JSON（向量以 hex 传输；queries 转 hex 供 Rust 侧）。"""
    nodes = [
        {"label": n["label"], "key": n["key"], "props": n["props"],
         "vector_hex": n["vector_hex"]}
        for n in write_set["nodes"]
    ]
    edges = [
        {"from_label": e[0], "from_key": e[1], "to_label": e[2], "to_key": e[3],
         "label": e[4], "props": e[5]}
        for e in write_set["edges"]
    ]
    queries = [struct.pack(f"<{DIM}f", *q).hex() for q in write_set["queries"]]
    return json.dumps({"nodes": nodes, "edges": edges, "queries": queries},
                      sort_keys=True, ensure_ascii=False)


def _clean_props(props: dict) -> dict:
    """对齐 Python `_locked_upsert_node`：props 剔 None。"""
    return {k: v for k, v in props.items() if v is not None}


def _py_apply_and_read(copy_dir: Path, write_set: dict) -> dict:
    import overgraph

    db = overgraph.OverGraph.open(
        str(copy_dir),
        dense_vector_dimension=512,
        dense_vector_metric="cosine",
        edge_uniqueness=False,
    )
    try:
        # ── 写：节点（props 剔 None + 向量） ──
        for n in write_set["nodes"]:
            clean = _clean_props(n["props"])
            dense = None
            if n["vector_hex"] is not None:
                dense = list(struct.unpack(f"<{DIM}f", bytes.fromhex(n["vector_hex"])))
            db.upsert_node(n["label"], n["key"], props=clean, dense_vector=dense)

        # ── 写：边（_ensure_edge 语义：MATCH-exists 守卫 + weight 1.0） ──
        for (fl, fk, tl, tk, label, props) in write_set["edges"]:
            fn = db.get_node_by_key(fl, fk)
            tn = db.get_node_by_key(tl, tk)
            if fn is None or tn is None:
                continue
            if db.get_edge_by_triple(fn.id, tn.id, label) is not None:
                continue
            db.upsert_edge(fn.id, tn.id, label, props=props or {}, weight=1.0)

        # ── 读：全 label 节点计数 + 边总数 ──
        node_counts = {l: db.count_nodes_by_labels(l) for l in NODE_LABELS}
        edge_labels = sorted(x.label for x in db.list_edge_labels())
        edge_count_total = sum(db.count_edges_by_label(l) for l in edge_labels)

        # ── 读：写集节点 key + props ──
        written_node_keys = []
        written_node_props = {}
        for n in write_set["nodes"]:
            nv = db.get_node_by_key(n["label"], n["key"])
            if nv is None:
                continue
            written_node_keys.append(nv.key)
            written_node_props[nv.key] = dict(nv.props or {})
        written_node_keys.sort()

        # ── 读：写集边三元组 + props ──
        written_edge_triples = []
        written_edge_props = {}
        for (fl, fk, tl, tk, label, _props) in write_set["edges"]:
            fn = db.get_node_by_key(fl, fk)
            tn = db.get_node_by_key(tl, tk)
            if fn is None or tn is None:
                continue
            edge = db.get_edge_by_triple(fn.id, tn.id, label)
            if edge is None:
                continue
            triple = (fk, tk, label)
            written_edge_triples.append(list(triple))
            written_edge_props["|".join(triple)] = dict(edge.props or {})
        written_edge_triples.sort()

        # ── 读：向量 top-k（vector_search_dense 语义：label_filter [EpisodeNode], ef=64） ──
        vector_topk = []
        for qv in write_set["queries"]:
            hits = db.vector_search(
                "dense", K, dense_query=qv,
                label_filter={"labels": ["EpisodeNode"]}, ef_search=EF_SEARCH,
            )
            views = db.get_nodes([int(h.node_id) for h in hits])
            keys = {int(v.id): str(v.key) for v in views if v is not None}
            vector_topk.append({
                "keys": [keys.get(int(h.node_id), str(h.node_id)) for h in hits],
                "scores": [float(h.score) for h in hits],
            })

        return {
            "node_counts": node_counts,
            "edge_count_total": edge_count_total,
            "written_node_keys": written_node_keys,
            "written_node_props": written_node_props,
            "written_edge_triples": written_edge_triples,
            "written_edge_props": written_edge_props,
            "vector_topk": vector_topk,
        }
    finally:
        del db  # drop 不 flush，副本是 /tmp 一次性，写后即弃


def _rust_side(copy_dir: Path, write_set_json_path: Path) -> dict:
    proc = subprocess.run(
        [
            "cargo", "run", "--quiet", "--example", "rw_parity", "--",
            str(copy_dir), str(write_set_json_path),
        ],
        cwd=ROOT, capture_output=True, text=True,
    )
    if proc.returncode != 0:
        print(f"FAIL: rust example 退出 {proc.returncode}：{proc.stderr.strip()}", file=sys.stderr)
        sys.exit(3)
    try:
        return json.loads(proc.stdout.strip())
    except json.JSONDecodeError as e:
        print(f"FAIL: rust example 输出非 JSON：{e}\n{proc.stdout!r}", file=sys.stderr)
        sys.exit(3)


def _compare(pside: dict, rside: dict) -> dict:
    def _norm_scalar(v):
        if v is None or isinstance(v, (bool, int, float, str)):
            return v
        return {"non_scalar": True}

    # ── 面 1：节点计数 ──
    node_lc = {l: {"rust": rside["node_counts"].get(l), "python": pside["node_counts"].get(l)}
               for l in NODE_LABELS}
    lc_ok = all(v["rust"] == v["python"] for v in node_lc.values())

    # ── 面 1b：边总数（漂移 W7：仅总数，冻结 Query 无按 label 边计数） ──
    edge_total_ok = rside["edge_count_total"] == pside["edge_count_total"]

    # ── 面 2：写集节点 key + props ──
    keys_ok = rside["written_node_keys"] == pside["written_node_keys"]
    rn_props = {k: {kk: _norm_scalar(vv) for kk, vv in v.items()}
                for k, v in rside["written_node_props"].items()}
    pn_props = {k: {kk: _norm_scalar(vv) for kk, vv in v.items()}
                for k, v in pside["written_node_props"].items()}
    node_props_ok = rn_props == pn_props

    # ── 面 3：写集边三元组 + props ──
    triples_ok = rside["written_edge_triples"] == pside["written_edge_triples"]
    re_props = {k: {kk: _norm_scalar(vv) for kk, vv in v.items()}
                for k, v in rside["written_edge_props"].items()}
    pe_props = {k: {kk: _norm_scalar(vv) for kk, vv in v.items()}
                for k, v in pside["written_edge_props"].items()}
    edge_props_ok = re_props == pe_props

    # ── 面 4：向量 top-k ──
    vt_ok = True
    for i in range(N_QUERIES):
        r = rside["vector_topk"][i]
        p = pside["vector_topk"][i]
        keys_ok_i = r["keys"] == p["keys"]
        scores_ok_i = len(r["scores"]) == len(p["scores"]) and all(
            abs(a - b) <= 1e-6 for a, b in zip(r["scores"], p["scores"])
        )
        if not (keys_ok_i and scores_ok_i):
            vt_ok = False

    return {
        "node_counts": {"verdict": "match" if lc_ok else "mismatch", "per_label": node_lc},
        "edge_count_total": {"verdict": "match" if edge_total_ok else "mismatch",
                             "rust": rside["edge_count_total"], "python": pside["edge_count_total"]},
        "written_nodes": {"verdict": "match" if (keys_ok and node_props_ok) else "mismatch",
                          "keys_ok": keys_ok, "props_ok": node_props_ok},
        "written_edges": {"verdict": "match" if (triples_ok and edge_props_ok) else "mismatch",
                          "triples_ok": triples_ok, "props_ok": edge_props_ok},
        "vector_topk": {"verdict": "match" if vt_ok else "mismatch"},
    }


def main() -> int:
    _ensure_overgraph()

    ap = argparse.ArgumentParser()
    ap.add_argument("--skip", action="store_true", help="缺夹具时静默跳过（退出 0，仅 CI）")
    args = ap.parse_args()

    fixture_root = Path(os.environ.get("SHM_FIXTURE_DIR", str(DEFAULT_FIXTURE_DIR)))
    fixture_db = fixture_root / DB_DIR_NAME
    manifest_path = fixture_root / MANIFEST_NAME

    # 生产源硬拒绝（B2）：夹具源指向生产 data/ → 存在性检查前即拒（只读也不碰生产）。
    if _hard_refuse_write(fixture_db):
        print(f"FAIL: 夹具源 {fixture_db} 落在生产 data/ 下，拒绝读取", file=sys.stderr)
        return 2

    if not fixture_db.joinpath("manifest.current").is_file() or not manifest_path.is_file():
        if args.skip:
            print("skipped: 夹具缺失，--skip 静默跳过", file=sys.stderr)
            return 0
        print(f"FAIL: 夹具缺失（{fixture_db} / {manifest_path}）", file=sys.stderr)
        return 2

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    fingerprint = {
        "manifest_sha256": manifest["source_manifest_sha256"],
        "node_count_open": manifest["node_count_open"],
        "node_count_segments": manifest["node_count_segments"],
    }

    # 写目标硬拒绝（tmp 副本 + golden 都不得落在生产 data/ 下）。
    if _hard_refuse_write(GOLDEN_PATH):
        print(f"FAIL: golden 路径 {GOLDEN_PATH} 落在生产 data/ 下，拒绝写入", file=sys.stderr)
        return 2

    write_set = _gen_write_set()
    ws_json = _write_set_json(write_set)

    # cp -a 两份副本到 /tmp（copyA=Python，copyB=Rust；一次性，写后即弃）
    tmp_root = Path(tempfile.mkdtemp(prefix="rw_parity_"))
    if _require_tmp(tmp_root):
        print(f"FAIL: 副本目录 {tmp_root} 不在系统 tmp 下，拒绝写入", file=sys.stderr)
        shutil.rmtree(tmp_root, ignore_errors=True)
        return 2
    if _hard_refuse_write(tmp_root):
        print(f"FAIL: 副本目录 {tmp_root} 落在生产 data/ 下，拒绝写入", file=sys.stderr)
        shutil.rmtree(tmp_root, ignore_errors=True)
        return 2
    copy_a = tmp_root / "copyA"
    copy_b = tmp_root / "copyB"
    try:
        shutil.copytree(fixture_db, copy_a, symlinks=True)
        shutil.copytree(fixture_db, copy_b, symlinks=True)

        pside = _py_apply_and_read(copy_a, write_set)

        ws_path = tmp_root / "write_set.json"
        ws_path.write_text(ws_json, encoding="utf-8")
        rside = _rust_side(copy_b, ws_path)

        surfaces = _compare(pside, rside)

        golden = {
            "schema_version": 1,
            "captured_at": None,
            "ef_search": EF_SEARCH,
            "fixture_fingerprint": fingerprint,
            "write_set": json.loads(ws_json),
            "python_side": pside,
            "surfaces": surfaces,
        }
        # schema 校验（建议项 1）：errs 非空 → FAIL + 退出码 5，不写 golden。
        errs = _validate_golden_schema(golden)
        if errs:
            print("FAIL: golden schema 校验失败：", file=sys.stderr)
            for e in errs:
                print(f"  - {e}", file=sys.stderr)
            return 5
        GOLDEN_PATH.parent.mkdir(parents=True, exist_ok=True)
        GOLDEN_PATH.write_text(
            json.dumps(golden, sort_keys=True, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )

        print(f"golden 已写 {GOLDEN_PATH}")
        for name in ("node_counts", "edge_count_total", "written_nodes", "written_edges", "vector_topk"):
            s = surfaces[name]
            print(f"  surface {name}: verdict={s['verdict']}")
        # fail-loud：任一映射层分歧（mismatch）→ 非零退出，不静默、不伪绿。
        if any(s["verdict"] == "mismatch" for s in surfaces.values()):
            print("FAIL: 存在 mismatch 面，请排查映射层 bug 后重录", file=sys.stderr)
            return 4
        return 0
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
