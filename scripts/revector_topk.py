#!/usr/bin/env python3
"""重录 vector_topk 快照：合成语料 + 独立 Python oracle 精确余弦 top-k（TASK-20261226-03）。

- 幂等：两次运行产出 `snapshots/vector_corpus.json` 与 `snapshots/vector_topk.json`
  逐字节一致（纯确定性，无时钟/随机源注入；`python_version` 来自解释器，同一解释器不变）。
- query 向量照抄 `capture_snapshot.py:203-215`（`random.Random(seed).gauss(0,1)` 归一化，
  seed 42..49），sha256 断言 == 已提交值（硬编码），防止 query 向量漂移。
- 语料：`random.Random(20261203)` 64×512 高斯单位向量（row-major），无 bge-m3。
- oracle：单位向量即 cosine（f64 精确点积），`s>0` 过滤，`cos 降序 → id 字典序升序`
  确定性排序，取前 10，`score=round(cos,4)`；显式断言每条 query 命中数 >= top_k=10。

stdlib-only：random / struct / hashlib / json / sys。
"""
from __future__ import annotations

import hashlib
import json
import random
import struct
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SNAPSHOTS = ROOT / "snapshots"

DIM = 512
COUNT = 64
TOPK = 10
CORPUS_SEED = 20261203
GENERATOR = "gauss_unit_f32"
VECTOR_SEEDS = list(range(42, 50))  # 42..49

# 已提交的 8 条 query 向量的 sha256（capture_snapshot.py 生成，seed 42..49 不变则不变）。
COMMITTED_SHA256 = {
    42: "eba2580f93599fe6359d7004dee9259f5d4fe64fe4419c5b39eed8dc9ebbe31e",
    43: "0b4298b8855427613c01427da35ff1ff03cc50a5ede0523382bd6da850f2b235",
    44: "96fafc486f5230c706e4eadede7686d38acdfc417190a1e41095b959cc436af8",
    45: "4d3fb2d59caee66f815bd0418044b8ff73018e677405e12ea0919b4c0d25d21c",
    46: "83720284f66f0a2932a6fcf5f98f6d71f2f63621318937269e91b196900ee3f5",
    47: "34d26c7c1a3bcd2ce812da7a62946760a5543d12979b6df4cb185f05a0bfb0b6",
    48: "48a149234ac15985d703fa920fc867439917dfc61046b3225708749856119436",
    49: "e0488105fd2340be0aa4261dee25d4ca8c4e2c463fa96132501870f73337a429",
}


def gen_unit_f64(seed: int, dim: int = DIM) -> list[float]:
    """照抄 capture_snapshot.py 的 query/语料向量生成：gauss(0,1) 归一化（f64）。"""
    rng = random.Random(seed)
    v = [rng.gauss(0, 1) for _ in range(dim)]
    norm = sum(x * x for x in v) ** 0.5
    return [x / norm for x in v]


def to_f32le_hex(v: list[float]) -> str:
    """512 个 f32 小端编码为 hex（struct.pack('<512f').hex()）。"""
    return struct.pack("<%df" % len(v), *v).hex()


def query_sha256(v: list[float]) -> str:
    """照抄 capture_snapshot.py:212-215 的 sha256 口径（归一化 f64 向量 .8f ASCII）。"""
    return hashlib.sha256(
        ",".join(f"{x:.8f}" for x in v).encode("ascii")
    ).hexdigest()


def oracle_topk(corpus: list[list[float]], ids: list[str], q: list[float], k: int):
    """独立精确余弦 top-k：cos=dot（单位向量）、s>0 过滤、cos 降序 + id 升序、round4。"""
    pairs = []
    for cid, cv in zip(ids, corpus):
        cos = sum(a * b for a, b in zip(q, cv))
        if cos > 0.0:
            pairs.append((cid, cos))
    # 硬要求(1)：s>0 过滤后命中数必须 >= top_k，否则 validator 的 results.len()==top_k 会挂。
    assert len(pairs) >= k, (
        f"s>0 过滤后命中 {len(pairs)} < top_k={k}：corpus 过小或语义不一致，请调大 N 或回报 PM"
    )
    pairs.sort(key=lambda p: (-p[1], p[0]))
    return [[cid, round(cos, 4)] for cid, cos in pairs[:k]]


def main() -> int:
    # 语料：单流 seed 20261203，64×512 row-major。
    rng = random.Random(CORPUS_SEED)
    raw = [rng.gauss(0, 1) for _ in range(COUNT * DIM)]
    ids = [f"vec_{i:03d}" for i in range(COUNT)]
    corpus: list[list[float]] = []
    for i in range(COUNT):
        v = raw[i * DIM : (i + 1) * DIM]
        n = sum(x * x for x in v) ** 0.5
        corpus.append([x / n for x in v])

    # query 向量（f64 归一化，用于 sha256 与 oracle）+ f32 hex（用于 Rust 对拍）。
    query_entries = []  # 写入 vector_corpus.json 的 queries
    topk_queries = []  # 写入 vector_topk.json 的 queries
    for qid, seed in enumerate(VECTOR_SEEDS):
        v = gen_unit_f64(seed)
        sha = query_sha256(v)
        assert sha == COMMITTED_SHA256[seed], (
            f"query seed {seed} sha256 漂移：{sha} != 已提交 {COMMITTED_SHA256[seed]}"
        )
        results = oracle_topk(corpus, ids, v, TOPK)
        # 硬要求：s>0 过滤后命中数必须 >= top_k，否则 validator 的 results.len()==top_k 会挂。
        assert len(results) == TOPK, (
            f"query seed {seed} 命中 {len(results)} < top_k={TOPK}，corpus 过小或语义不一致"
        )
        query_entries.append({
            "qid": qid, "seed": seed, "vector": to_f32le_hex(v),
        })
        topk_queries.append({
            "qid": qid, "seed": seed, "dim": DIM,
            "query_vec_sha256": sha, "top_k": TOPK, "results": results,
        })

    pyver = sys.version.split()[0]

    corpus_doc = {
        "schema_version": 1, "dim": DIM, "count": COUNT,
        "corpus_seed": CORPUS_SEED, "generator": GENERATOR,
        "source": "synthetic", "python_version": pyver,
        "ids": ids,
        "vectors": [to_f32le_hex(cv) for cv in corpus],
        "queries": query_entries,
    }
    topk_doc = {
        "dim": DIM, "top_k": TOPK,
        "source": "synthetic-corpus", "corpus_seed": CORPUS_SEED,
        "generator": GENERATOR, "python_version": pyver,
        "queries": topk_queries,
    }

    (SNAPSHOTS / "vector_corpus.json").write_text(
        json.dumps(corpus_doc, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    )
    (SNAPSHOTS / "vector_topk.json").write_text(
        json.dumps(topk_doc, ensure_ascii=True, sort_keys=True, separators=(",", ":")) + "\n"
    )
    print(f"wrote {SNAPSHOTS / 'vector_corpus.json'} "
          f"({COUNT} corpus x {DIM}d) and {SNAPSHOTS / 'vector_topk.json'} "
          f"({len(VECTOR_SEEDS)} queries x top-{TOPK})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
