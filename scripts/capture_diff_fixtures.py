#!/usr/bin/env python3.12
"""SHM-RS M4 差分对拍 fixture 录制（TASK-20261224-20）。

按 design §1 规格复刻 Python 真值（query_router.py），跳过 `_apply_time_decay`（D1 漂移），
产出 `crates/shm-retrieval/tests/fixtures/diff_{fusion,rerank,expansion}.json`。

用法：
    python3.12 scripts/capture_diff_fixtures.py [--check] [--seed 42] [--live URL] [--tmp-copy]
  - 默认离线：用内嵌确定性候选生成 fixtures 并写盘。
  - --check：只读现有 fixtures，按规格重算 expected 与输入对拍（不写盘），有差异报错退出非零。
  - --live / --tmp-copy：预留（本 M4 默认关闭，见 design §2/§7-4）。

零外部依赖（仅 stdlib json/os/sys）。
"""

import json
import os
import sys

# ---------------- 确定性 PRNG（xorshift64，与 Rust 测试同风格） ----------------
def xorshift64(seed: int):
    x = seed & 0xFFFFFFFFFFFFFFFF
    while True:
        x ^= (x << 13) & 0xFFFFFFFFFFFFFFFF
        x ^= x >> 7
        x ^= (x << 17) & 0xFFFFFFFFFFFFFFFF
        x &= 0xFFFFFFFFFFFFFFFF
        yield x


# ---------------- 规格复刻（对齐 query_router.py 口径，跳过 τ 衰减） ----------------
WEIGHTS = {"vector": 0.35, "bm25": 0.40, "entity": 0.25}
SRC_BITS = {"vector": 1, "bm25": 2, "entity": 4}


def normalize(channel: str, s: float) -> float:
    if channel == "bm25":
        return s / (s + 1.0)
    # vector / entity: clamp [0,1]
    return max(0.0, min(1.0, s))


def src_str(bits: int) -> str:
    parts = []
    if bits & 1:
        parts.append("vector")
    if bits & 2:
        parts.append("bm25")
    if bits & 4:
        parts.append("entity")
    return "+".join(parts)


def fuse_spec(vector, bm25, entity):
    """归一 + 加权(0.35/0.40/0.25) + 按 node_id 合并 + score 降序/node_id 升序。无 τ 衰减。"""
    acc = {}  # node_id -> [score, bits]
    for channel, cands in (("vector", vector), ("bm25", bm25), ("entity", entity)):
        for c in cands:
            nid = c["node_id"]
            if not nid:
                continue
            norm = normalize(channel, c["score"])
            w = WEIGHTS[channel]
            if nid not in acc:
                acc[nid] = [0.0, 0]
            acc[nid][0] += norm * w
            acc[nid][1] |= SRC_BITS[channel]
    items = [
        {"node_id": nid, "score": round(score, 6), "sources": src_str(bits)}
        for nid, (score, bits) in acc.items()
    ]
    items.sort(key=lambda x: (-x["score"], x["node_id"]))
    return items


def rerank_spec(items, k=15):
    """结构复刻：头 k + 尾保序；IdentityReranker 不重排 → 输出 = 输入序。"""
    return list(items)


def expansion_score_spec(max_seed: float, boost: float) -> float:
    """max_seed × clamp(boost, 0, 0.9)。"""
    return round(max_seed * max(0.0, min(0.9, boost)), 6)


# ---------------- 确定性候选生成 ----------------
def _gen_fusion_entries() -> list:
    """手写 + 确定性候选，覆盖 §5 断言 1/2/3。"""
    return [
        {
            "id": "f-001",
            "input": {
                "vector": [{"node_id": "ep_1", "score": 0.82}],
                "bm25": [{"node_id": "ep_2", "score": 3.0}],
                "entity": [{"node_id": "ent_a", "score": 1.3}],
            },
            "expected": {
                "fused": [
                    {"node_id": "ep_2", "score": 0.3, "sources": "bm25"},
                    {"node_id": "ep_1", "score": 0.287, "sources": "vector"},
                    {"node_id": "ent_a", "score": 0.25, "sources": "entity"},
                ]
            },
        },
        {
            "id": "f-002",
            "input": {
                "vector": [{"node_id": "ep_1", "score": 0.8}],
                "bm25": [{"node_id": "ep_1", "score": 3.0}],
                "entity": [],
            },
            "expected": {
                "fused": [{"node_id": "ep_1", "score": 0.58, "sources": "vector+bm25"}]
            },
        },
        {
            "id": "f-003",
            "input": {
                "vector": [
                    {"node_id": "b", "score": 0.5},
                    {"node_id": "a", "score": 0.5},
                ],
                "bm25": [],
                "entity": [],
            },
            "expected": {
                "fused": [
                    {"node_id": "a", "score": 0.175, "sources": "vector"},
                    {"node_id": "b", "score": 0.175, "sources": "vector"},
                ]
            },
        },
        {
            "id": "f-004",
            "input": {
                "vector": [{"node_id": "ep_x", "score": 1.0}],
                "bm25": [{"node_id": "ep_x", "score": 1.0}],
                "entity": [{"node_id": "ep_x", "score": 1.0}],
            },
            "expected": {
                "fused": [
                    {"node_id": "ep_x", "score": 0.8, "sources": "vector+bm25+entity"}
                ]
            },
        },
        {
            "id": "f-005",
            "input": {
                "vector": [{"node_id": "v1", "score": 2.5}],
                "bm25": [],
                "entity": [{"node_id": "e1", "score": -0.5}],
            },
            "expected": {
                "fused": [
                    {"node_id": "v1", "score": 0.35, "sources": "vector"},
                    {"node_id": "e1", "score": 0.0, "sources": "entity"},
                ]
            },
        },
        {
            "id": "f-006",
            "input": {"vector": [], "bm25": [], "entity": []},
            "expected": {"fused": []},
        },
    ]


def _gen_rerank_entries() -> list:
    def mk(n):
        return [
            {"node_id": f"n{i:02d}", "score": round(1.0 - 0.05 * i, 6)}
            for i in range(n)
        ]

    return [
        {"id": "r-001", "input": mk(16), "expected": mk(16)},
        {"id": "r-002", "input": mk(14), "expected": mk(14)},
    ]


SRC_EXP = 8


def _src_bits(s: str) -> int:
    bits = 0
    for p in s.split("+"):
        if p == "vector":
            bits |= 1
        elif p == "bm25":
            bits |= 2
        elif p == "entity":
            bits |= 4
        elif p == "expansion":
            bits |= 8
    return bits


def _src_str_full(bits: int) -> str:
    parts = []
    if bits & 1:
        parts.append("vector")
    if bits & 2:
        parts.append("bm25")
    if bits & 4:
        parts.append("entity")
    if bits & 8:
        parts.append("expansion")
    return "+".join(parts)


def orchestrate_spec(seeds, entity, max_append=20):
    """expand_controlled 复刻：种子 + 扩展（截断 max_append）合并，去重保留最高分，OR 扩展位，score 降序/node_id 升序。"""
    merged = {}
    for s in seeds:
        merged[s["node_id"]] = [s["score"], _src_bits(s["sources"])]
    for c in entity[:max_append]:
        nid = c["node_id"]
        if nid in merged:
            merged[nid][0] = max(merged[nid][0], c["score"])
            merged[nid][1] |= SRC_EXP
        else:
            merged[nid] = [c["score"], SRC_EXP]
    items = [
        {"node_id": nid, "score": round(sc, 6), "sources": _src_str_full(bits)}
        for nid, (sc, bits) in merged.items()
    ]
    items.sort(key=lambda x: (-x["score"], x["node_id"]))
    return items


def _gen_expansion_entries() -> list:
    cases = [
        ("e-001", 0.9, 0.9, 0.81),
        ("e-002", 0.9, 1.5, 0.81),  # boost clamp 到 0.9
        ("e-003", 0.7, 0.85, 0.595),
        ("e-004", 0.5, 0.0, 0.0),
        ("e-005", 1.0, -1.0, 0.0),  # boost clamp 到 0.0
    ]
    score_entries = [
        {"id": cid, "input": {"max_seed": ms, "boost": b}, "expected": {"score": s}}
        for cid, ms, b, s in cases
    ]
    # orchestrate 条目：expand_controlled 全编排（合并+去重+OR 扩展位+排序）+ max_append 截断。
    orch_entries = [
        {
            "id": "e-006",
            "kind": "orchestrate",
            "input": {
                "seeds": [{"node_id": "ep_1", "score": 0.9, "sources": "vector"}],
                "entity": [
                    {"node_id": "ent_x", "score": 0.81},
                    {"node_id": "ent_y", "score": 0.5},
                    {"node_id": "ep_1", "score": 0.7},  # 与种子同 id，去重保留最高分
                ],
            },
            "expected": {
                "expanded": [
                    {"node_id": "ep_1", "score": 0.9, "sources": "vector+expansion"},
                    {"node_id": "ent_x", "score": 0.81, "sources": "expansion"},
                    {"node_id": "ent_y", "score": 0.5, "sources": "expansion"},
                ]
            },
        },
        {
            "id": "e-007",
            "kind": "orchestrate",
            "input": {
                "seeds": [],
                "entity": [
                    {"node_id": f"ent_{i:02d}", "score": round(0.90 - 0.01 * i, 6)}
                    for i in range(25)
                ],
            },
            "expected": {
                "expanded": [
                    {
                        "node_id": f"ent_{i:02d}",
                        "score": round(0.90 - 0.01 * i, 6),
                        "sources": "expansion",
                    }
                    for i in range(20)
                ]
            },
        },
    ]
    return score_entries + orch_entries


# ---------------- 生成 / 校验 ----------------
FIXTURES_DIR = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "..",
    "crates",
    "shm-retrieval",
    "tests",
    "fixtures",
)


def build_fixtures():
    fusion = _gen_fusion_entries()
    rerank = _gen_rerank_entries()
    expansion = _gen_expansion_entries()
    return {
        "diff_fusion.json": fusion,
        "diff_rerank.json": rerank,
        "diff_expansion.json": expansion,
    }


def write_fixtures(fixtures):
    os.makedirs(FIXTURES_DIR, exist_ok=True)
    for name, entries in fixtures.items():
        path = os.path.join(FIXTURES_DIR, name)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(entries, f, indent=2, ensure_ascii=False)
            f.write("\n")


def check_fixtures():
    """只读校验：按规格重算 expected 与现存 fixture 对拍，差异报错。"""
    failures = []
    for name, entries in build_fixtures().items():
        path = os.path.join(FIXTURES_DIR, name)
        if not os.path.exists(path):
            failures.append(f"{name}: missing")
            continue
        with open(path, encoding="utf-8") as f:
            stored = json.load(f)
        if len(stored) != len(entries):
            failures.append(f"{name}: entry count {len(stored)} != {len(entries)}")
            continue
        for want, have in zip(entries, stored):
            # 重算 expected（fixture 的 expected 即规格输出，此处校验 input 对拍 + schema）
            _check_entry(name, have, failures)
    return failures


def _check_entry(name, entry, failures):
    if "id" not in entry or "input" not in entry or "expected" not in entry:
        failures.append(f"{name}/{entry.get('id', '?')}: missing id/input/expected")
        return
    eid = entry["id"]
    inp = entry["input"]
    exp = entry["expected"]
    if name == "diff_fusion.json":
        got = fuse_spec(inp["vector"], inp["bm25"], inp["entity"])
        want = exp["fused"]
        if len(got) != len(want):
            failures.append(f"{name}/{eid}: fused len {len(got)} != {len(want)}")
            return
        for g, w in zip(got, want):
            if g["node_id"] != w["node_id"] or g["sources"] != w["sources"]:
                failures.append(f"{name}/{eid}: {g} != {w}")
                return
            if abs(g["score"] - w["score"]) > 1e-6:
                failures.append(f"{name}/{eid}: score {g['score']} != {w['score']}")
                return
    elif name == "diff_rerank.json":
        got = rerank_spec(inp)
        want = exp
        if got != want:
            failures.append(f"{name}/{eid}: rerank order mismatch")
    elif name == "diff_expansion.json":
        if entry.get("kind") == "orchestrate":
            got = orchestrate_spec(inp["seeds"], inp["entity"])
            want = exp["expanded"]
            if len(got) != len(want):
                failures.append(f"{name}/{eid}: expanded len {len(got)} != {len(want)}")
                return
            for g, w in zip(got, want):
                if g["node_id"] != w["node_id"] or g["sources"] != w["sources"]:
                    failures.append(f"{name}/{eid}: {g} != {w}")
                    return
                if abs(g["score"] - w["score"]) > 1e-6:
                    failures.append(f"{name}/{eid}: score {g['score']} != {w['score']}")
                    return
        else:
            got = expansion_score_spec(inp["max_seed"], inp["boost"])
            if abs(got - exp["score"]) > 1e-6:
                failures.append(f"{name}/{eid}: expansion {got} != {exp['score']}")


def main(argv):
    check_only = "--check" in argv
    if check_only:
        failures = check_fixtures()
        if failures:
            for f in failures:
                print(f"MISMATCH: {f}", file=sys.stderr)
            print(f"check FAILED: {len(failures)} mismatch(es)", file=sys.stderr)
            return 1
        print("check OK: fixtures consistent with spec reimplementation")
        return 0
    # 离线录制（--live/--tmp-copy 预留，M4 默认关闭）
    fixtures = build_fixtures()
    write_fixtures(fixtures)
    for name, entries in fixtures.items():
        print(f"wrote {name}: {len(entries)} entries")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
