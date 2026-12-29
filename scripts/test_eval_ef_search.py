#!/usr/bin/env python3
"""`eval_ef_search.py` 的 hermetic unittest（T8 / T9 / T10；不真起二进制、不碰生产 data）。

- T8  `--check-safe` 对生产 data 路径硬拒 exit 2（CLI 子进程 + `check_safe` 直调）。
- T9  JSON 输出形状：`runs[*]` 含 `ef_search / recall_at_10 / cold_p50_ms / cold_p95_ms /
      hot_p50_ms / hot_p95_ms` 且数值有限、非负；缺键/负数/NaN → `validate_output` 抛错。
- T10 `snapshots/vector_corpus.json` 的 q0 hex 解码长度 == 512（全有限）。

被 `./verify.sh all` 的 `python3 -m unittest discover -s scripts` 收。
"""
from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import math
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "eval_ef_search.py"
ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("eval_ef_search", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)

PROD_DATA = "/home/user/self-evolving-hypergraph-memory/data"
PROD_DB = "/home/user/self-evolving-hypergraph-memory/data/shm_overgraph_db"


def _valid_doc() -> dict:
    return {
        "schema": "ef_search_eval_v1",
        "runs": [
            {
                "ef_search": 32,
                "k": 10,
                "query_count": 8,
                "hot_iters": 20,
                "recall_at_10": 1.0,
                "cold_p50_ms": 0.8,
                "cold_p95_ms": 1.1,
                "hot_p50_ms": 0.85,
                "hot_p95_ms": 0.9,
            }
        ],
    }


class EvalEfSearchTest(unittest.TestCase):
    # ── T8：--check-safe 硬拒生产 data 路径 exit 2 ──
    def test_t8_check_safe_production_exit_2(self):
        proc = subprocess.run(
            [sys.executable, str(SCRIPT), "--check-safe", PROD_DATA],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 2, f"stderr={proc.stderr}")
        self.assertIn("refuse production data path", proc.stderr)

    def test_t8_check_safe_production_child_path_exit_2(self):
        proc = subprocess.run(
            [sys.executable, str(SCRIPT), "--check-safe", PROD_DB],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 2)

    def test_t8_check_safe_tmp_ok(self):
        with tempfile.TemporaryDirectory() as tmp:
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                self.assertEqual(mod.check_safe(tmp), 0)
            self.assertIn("safe:", buf.getvalue())
            self.assertFalse(mod.is_production_path(tmp))

    def test_t8_is_production_path_boundary(self):
        self.assertTrue(mod.is_production_path(PROD_DATA))
        self.assertTrue(mod.is_production_path(PROD_DB))
        self.assertFalse(mod.is_production_path("/tmp/ef_eval_safe"))
        # 相近前缀但不是子路径 → 不算生产
        self.assertFalse(mod.is_production_path(PROD_DATA + "_backup"))

    # ── T9：输出形状（字段齐 / 非负 / 有限） ──
    def test_t9_valid_doc_passes(self):
        mod.validate_output(_valid_doc())  # 不抛错

    def test_t9_missing_key_rejected(self):
        doc = _valid_doc()
        del doc["runs"][0]["hot_p50_ms"]
        with self.assertRaises(ValueError) as ctx:
            mod.validate_output(doc)
        self.assertIn("hot_p50_ms", str(ctx.exception))

    def test_t9_negative_or_nonfinite_rejected(self):
        for key, bad in (
            ("cold_p50_ms", -0.1),
            ("recall_at_10", -1.0),
            ("hot_p95_ms", float("nan")),
            ("cold_p95_ms", float("inf")),
        ):
            doc = _valid_doc()
            doc["runs"][0][key] = bad
            with self.assertRaises(ValueError, msg=f"{key}={bad}"):
                mod.validate_output(doc)

    def test_t9_empty_runs_rejected(self):
        doc = _valid_doc()
        doc["runs"] = []
        with self.assertRaises(ValueError):
            mod.validate_output(doc)

    def test_t9_summarize_run_shape(self):
        raw = {
            "ef_search": 48,
            "k": 10,
            "query_count": 8,
            "hot_iters": 20,
            "recall_at_10": 1.0,
            "cold_p50_ms": 0.7,
            "cold_p95_ms": 1.0,
            "hot_p50_ms": 0.75,
            "hot_p95_ms": 0.88,
            "per_query": [{"qid": 0}],
        }
        run = mod.summarize_run(raw)
        for key in mod.RUN_KEYS:
            self.assertIn(key, run)
            self.assertIsInstance(run[key], (int, float))
            self.assertGreaterEqual(float(run[key]), 0.0)
        self.assertEqual(run["ef_search"], 48)
        self.assertEqual(run["per_query"], [{"qid": 0}])

    def test_t9_run_keys_contract(self):
        self.assertEqual(
            set(mod.RUN_KEYS),
            {
                "ef_search",
                "recall_at_10",
                "cold_p50_ms",
                "cold_p95_ms",
                "hot_p50_ms",
                "hot_p95_ms",
            },
        )

    # ── T10：vector_corpus q0 hex 解码长度 == 512 ──
    def test_t10_corpus_q0_decodes_to_512(self):
        corpus = json.loads((ROOT / "snapshots" / "vector_corpus.json").read_text())
        self.assertEqual(corpus["dim"], 512)
        q0 = corpus["queries"][0]
        vec = mod.decode_f32le_hex(q0["vector"])
        self.assertEqual(len(vec), 512)
        self.assertTrue(all(math.isfinite(x) for x in vec))
        self.assertGreater(sum(x * x for x in vec), 0.0)

    def test_t10_decode_rejects_bad_hex(self):
        with self.assertRaises(ValueError):
            mod.decode_f32le_hex("abc")  # 长度非 8 倍数
        with self.assertRaises(ValueError):
            mod.decode_f32le_hex("zzzzzzzz")  # 非十六进制

    def test_t10_all_queries_512(self):
        corpus = json.loads((ROOT / "snapshots" / "vector_corpus.json").read_text())
        self.assertEqual(len(corpus["queries"]), 8)
        for q in corpus["queries"]:
            self.assertEqual(len(mod.decode_f32le_hex(q["vector"])), 512)


if __name__ == "__main__":
    unittest.main()
