#!/usr/bin/env python3
"""SHM-RS M2 OverGraph 兼容只读导入器的采集桥（TASK-20261224-10，可选工具）。

经 Python `overgraph` SDK 以**只读**方式打开 `/tmp` 副本（**绝不开生产路径**），
导出与 `SnapshotReader` 同构的 typed intermediate：
  - `label_counts.json`      `{node_labels: {label: count}, edge_labels: {label: count}}`
  - `sample_nodes.jsonl`     每行 `{label, key, props}`
  - `sample_edges.jsonl`     每行 `{label, from, to, props}`（from/to 为节点 key）

只读保证：本脚本**不写回 DB**（`OverGraph.open` 可能 WAL replay，故必须先由调用方
`cp -a data/shm_overgraph_db /tmp/shm_overgraph_ro_<ts>` 再传副本路径；本脚本对
生产 `data/` 路径做硬拒绝）。**不进 `./verify.sh all`**（与 02 的 capture 工具同性质）。

用法：
  cp -a data/shm_overgraph_db /tmp/shm_overgraph_ro_x
  /home/user/.local/bin/python3.12 scripts/overgraph_bridge.py \
      --db /tmp/shm_overgraph_ro_x --out /tmp/shm_bridge_out
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

# 与 02 capture_snapshot.py 一致的打开参数（只读 SDK API）。
VECTOR_DIM = 512
# 每个 label 的抽样上限（采集工具，够构造校验用）。
SAMPLE_PER_LABEL = 50


def _json_safe(value):
    """把 overgraph props 值收敛为 JSON 可序列化的标量。"""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    return str(value)


def _node_props(node) -> dict:
    return {k: _json_safe(v) for k, v in (node.props or {}).items()}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True, help="OverGraph DB 目录（/tmp 副本）")
    ap.add_argument("--out", required=True, help="输出目录")
    ap.add_argument(
        "--max-per-label",
        type=int,
        default=SAMPLE_PER_LABEL,
        help="每个 label 抽样上限",
    )
    args = ap.parse_args()

    db_dir = Path(args.db).resolve()
    # 硬拒绝生产 data/ 路径：只允许 /tmp 下的副本。
    if "/tmp" not in db_dir.parts or any(p == "data" for p in db_dir.parts):
        print(
            f"refusing to open {db_dir}: not a /tmp copy (production data/ 只读保护)",
            file=sys.stderr,
        )
        return 2

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    import overgraph  # 仅采集需要；不进 verify.sh

    db = overgraph.OverGraph.open(
        str(db_dir),
        dense_vector_dimension=VECTOR_DIM,
        dense_vector_metric="cosine",
        edge_uniqueness=False,
    )
    try:
        node_labels = [x.label for x in db.list_node_labels()]
        edge_labels = [x.label for x in db.list_edge_labels()]

        # label_counts.json
        node_counts = {lbl: db.count_nodes_by_labels(lbl) for lbl in node_labels}
        edge_counts = {lbl: db.count_edges_by_label(lbl) for lbl in edge_labels}
        (out / "label_counts.json").write_text(
            json.dumps(
                {"node_labels": node_counts, "edge_labels": edge_counts},
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )

        # id -> key 映射（边 from/to 解析用）
        id_to_key: dict[int, str] = {}
        node_lines = []
        for label in node_labels:
            page = db.get_nodes_by_labels_paged(label, limit=args.max_per_label)
            collected = 0
            while page is not None:
                for nv in page.items:
                    id_to_key[nv.id] = nv.key
                    node_lines.append(
                        json.dumps(
                            {"label": label, "key": nv.key, "props": _node_props(nv)},
                            ensure_ascii=False,
                        )
                    )
                    collected += 1
                if page.next_cursor is None or collected >= args.max_per_label:
                    break
                page = db.get_nodes_by_labels_paged(
                    label, limit=args.max_per_label, after=page.next_cursor
                )
        (out / "sample_nodes.jsonl").write_text(
            "\n".join(node_lines) + ("\n" if node_lines else ""), encoding="utf-8"
        )

        # sample_edges.jsonl（from/to 解析为节点 key）
        edge_lines = []
        for label in edge_labels:
            page = db.get_edges_by_label_paged(label, limit=args.max_per_label)
            collected = 0
            while page is not None:
                for ev in page.items:
                    frm = id_to_key.get(ev.from_id)
                    to = id_to_key.get(ev.to_id)
                    if frm is None or to is None:
                        # 边端点在抽样窗口外：尽力用 get_node 解析
                        frm = frm or (db.get_node(ev.from_id).key if ev.from_id is not None else None)
                        to = to or (db.get_node(ev.to_id).key if ev.to_id is not None else None)
                    if frm is None or to is None:
                        continue
                    edge_lines.append(
                        json.dumps(
                            {
                                "label": label,
                                "from": frm,
                                "to": to,
                                "props": _node_props(ev),
                            },
                            ensure_ascii=False,
                        )
                    )
                    collected += 1
                if page.next_cursor is None or collected >= args.max_per_label:
                    break
                page = db.get_edges_by_label_paged(
                    label, limit=args.max_per_label, after=page.next_cursor
                )
        (out / "sample_edges.jsonl").write_text(
            "\n".join(edge_lines) + ("\n" if edge_lines else ""), encoding="utf-8"
        )

        print(
            f"wrote {len(node_lines)} node samples / {len(edge_lines)} edge samples "
            f"to {out}"
        )
        return 0
    finally:
        db.close()


if __name__ == "__main__":
    sys.exit(main())
