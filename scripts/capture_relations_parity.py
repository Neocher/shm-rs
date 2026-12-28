#!/usr/bin/env python3
"""SHM-RS R5-03 `relations` / `relations/neighbors` 对拍捕获器（TASK-20261228-19，design §3）。

新建**合成夹具**（4 个 EntityNode + 6 条双向 REL 边；KB 级；不复用生产
`target/fixtures` 的 492 EntityNode——内容随生产漂移、无法确定性 golden）：
经真 Python `OverGraphStore`（`/home/user/self-evolving-hypergraph-memory`）在 `/tmp`
一次性 DB 上 `create_entity` ×4 + `create_rel_edge` ×6，读 `get_entity_relations` /
`get_rel_neighbors` 得 `python_side`；产出确定性 `write_set`（nodes+edges）供 Rust 侧
`crates/shm-store-overgraph/tests/relations_parity.rs` 经 `Store::execute` 复现对拍。

- 干系：只开 `/tmp` 一次性 DB（硬拒绝生产 `data/`），不写生产、不停服务。
- 幂等：`write_set` 确定性、`captured_at: null`、`fixture_fingerprint`
  （`manifest_sha256` = 规范化 `write_set` JSON 的 sha256；`node_count_open` = 4；
  `node_count_segments` = 1）——重跑逐字节一致。
- 缺 `overgraph` 模块 → 响亮失败（exit 2）+ 提示 `/home/user/.local/bin/python3.12`。

用法:
  python3 scripts/capture_relations_parity.py
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GOLDEN_PATH = (
    ROOT
    / "crates"
    / "shm-store-overgraph"
    / "tests"
    / "fixtures"
    / "relations_parity.json"
)
PY_REPO = Path("/home/user/self-evolving-hypergraph-memory")
PROD_DATA = PY_REPO / "data"

ENTITIES = ["Alice", "Bob", "Carol", "Dave"]
# (src, dst, predicate, confidence)
# 覆盖：出边 + 入边两向、2 谓词、同名谓词不同 dst、同 (pred,dst) 出/入重叠（Alice↔Bob LIKES）。
EDGES = [
    ("Alice", "Bob", "LIKES", 0.9),
    ("Bob", "Alice", "LIKES", 0.3),
    ("Alice", "Carol", "LIKES", 0.4),
    ("Carol", "Alice", "WORKS_WITH", 0.7),
    ("Dave", "Alice", "LIKES", 0.2),
    ("Bob", "Carol", "LIKES", 0.5),
]
UNKNOWN_ID = "ent_unknown"
# 相邻查询清单（predicates: None = 不过滤；list = 精确匹配）
NEIGHBOR_QUERIES = [
    ("Alice", None),
    ("Alice", ["LIKES"]),
    ("Alice", ["WORKS_WITH"]),
    ("Bob", None),
    (UNKNOWN_ID, None),
]


def _ensure_overgraph() -> None:
    try:
        import overgraph  # noqa: F401
    except ImportError:
        pass
    else:
        return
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


def _hard_refuse_write(path: Path) -> bool:
    """拒绝把生产 data/ 路径当写入目标（含其自身）。返回 True 表示应拒绝。"""
    resolved = path.resolve()
    prod = PROD_DATA.resolve()
    return resolved == prod or prod in resolved.parents


def _entity_id(name: str) -> str:
    """对齐 Python `create_entity`：`ent_<sha1(norm_name)[:16]>`（norm = strip().lower()）。"""
    norm = name.strip().lower()
    return "ent_" + hashlib.sha1(norm.encode("utf-8")).hexdigest()[:16]


def _canonical(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _gen_synthetic(tmp_root: Path) -> tuple[dict, dict, dict]:
    """在 /tmp 一次性 DB 上写合成夹具并读 Python 真值。返回 (write_set, python_side, fingerprint)。"""
    sys.path.insert(0, str(PY_REPO))
    from graph.overgraph_store import OverGraphStore  # noqa: E402

    db_dir = tmp_root / "synthetic_db"
    if _hard_refuse_write(db_dir):
        raise SystemExit(f"FAIL: 合成 DB 路径 {db_dir} 落在生产 data/ 下，拒绝写入")

    class Cfg:
        database_path = str(db_dir)
        dense_vector_dimension = 512
        dense_vector_metric = "cosine"

    st = OverGraphStore(config=Cfg())
    st.connect()
    ids: dict[str, str] = {}
    for name in ENTITIES:
        eid = st.create_entity(name, entity_type="Person", props={"created_at": 0.0})
        expect = _entity_id(name)
        if eid != expect:
            raise SystemExit(
                f"FAIL: create_entity({name!r}) 返回 {eid!r} != 复算 {expect!r}（引擎 key 规则 drift）"
            )
        ids[name] = eid

    for src, dst, pred, conf in EDGES:
        st.create_rel_edge(ids[src], ids[dst], pred, confidence=conf)

    # ── python_side：relations（4 实体 + 未知实体）+ neighbors（5 组 query） ──
    relations = {ids[n]: st.get_entity_relations(ids[n]) for n in ENTITIES}
    relations[UNKNOWN_ID] = st.get_entity_relations(UNKNOWN_ID)

    neighbors: list[dict] = []
    for name, preds in NEIGHBOR_QUERIES:
        eid = UNKNOWN_ID if name == UNKNOWN_ID else ids[name]
        rows = st.get_rel_neighbors(eid, preds)
        # D2：Python GQL 返回序非确定 → 两侧同排序（`(dst_id, predicate)` 升序）后比较。
        rows = sorted(rows, key=lambda r: (r["dst_id"], r["predicate"]))
        neighbors.append({"entity_id": eid, "predicates": preds, "neighbors": rows})

    st.close()

    manifest = json.loads((db_dir / "manifest.current").read_text(encoding="utf-8"))
    segs = manifest.get("segments", [])
    node_count_open = sum(int(s.get("node_count", 0)) for s in segs)
    node_count_segments = len(segs)
    if node_count_open != len(ENTITIES):
        raise SystemExit(
            f"FAIL: manifest segments node_count 和 {node_count_open} != {len(ENTITIES)}"
        )

    write_set = {
        "nodes": [
            {
                "label": "EntityNode",
                "key": ids[n],
                "props": {
                    "id": ids[n],
                    "name": n,
                    "norm_name": n.lower(),
                    "entity_type": "Person",
                    "archived": False,
                    "created_at": 0.0,
                },
            }
            for n in ENTITIES
        ],
        # 注：Python `create_rel_edge` 额外写 `rel_key` / `evidence_episode_ids`（list，Rust
        # `PropValue` 标量-only 不可表示）；relations/neighbors 只读 `predicate`/`confidence`，
        # 故 Rust 写集只含这两键。
        "edges": [
            {
                "from_label": "EntityNode",
                "from_key": ids[src],
                "to_label": "EntityNode",
                "to_key": ids[dst],
                "label": f"REL_{pred}",
                "props": {"predicate": pred, "confidence": conf},
            }
            for src, dst, pred, conf in EDGES
        ],
    }

    fingerprint = {
        # 合成夹具的 "manifest" = 规范化 write_set（Rust 测试复算同一 sha256 做漂移闸）。
        "manifest_sha256": hashlib.sha256(_canonical(write_set).encode("utf-8")).hexdigest(),
        "node_count_open": node_count_open,
        "node_count_segments": node_count_segments,
    }
    python_side = {"relations": relations, "neighbors": neighbors}
    return write_set, python_side, fingerprint


def main() -> int:
    _ensure_overgraph()

    if _hard_refuse_write(GOLDEN_PATH):
        print(f"FAIL: golden 路径 {GOLDEN_PATH} 落在生产 data/ 下，拒绝写入", file=sys.stderr)
        return 2

    tmp_root = Path(tempfile.mkdtemp(prefix="relations_parity_"))
    if _hard_refuse_write(tmp_root):
        print(f"FAIL: tmp 目录 {tmp_root} 落在生产 data/ 下，拒绝写入", file=sys.stderr)
        shutil.rmtree(tmp_root, ignore_errors=True)
        return 2
    try:
        write_set, python_side, fingerprint = _gen_synthetic(tmp_root)
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)

    golden = {
        "schema_version": 1,
        "captured_at": None,
        "fixture_fingerprint": fingerprint,
        "write_set": write_set,
        "python_side": python_side,
    }
    GOLDEN_PATH.parent.mkdir(parents=True, exist_ok=True)
    GOLDEN_PATH.write_text(
        json.dumps(golden, sort_keys=True, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )

    rel_entities = len(python_side["relations"])
    neigh_queries = len(python_side["neighbors"])
    print(f"golden 已写 {GOLDEN_PATH}")
    print(
        f"  fingerprint manifest_sha256={fingerprint['manifest_sha256'][:16]}… "
        f"node_count_open={fingerprint['node_count_open']} "
        f"node_count_segments={fingerprint['node_count_segments']}"
    )
    print(f"  python_side: relations entities={rel_entities}, neighbor queries={neigh_queries}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
