#!/usr/bin/env python3
"""capture_rw_parity.py 的 hermetic unittest（TASK-20261228-07 design §6 / 断言 #12）。

用 tmp 假夹具 + monkeypatch 测捕获器控制流，**不碰 295MB 生产库、不需 overgraph 模块**：
- 缺夹具退出码（非零 / --skip 零）
- 生产 data/ 路径硬拒绝（`_hard_refuse_write`）
- golden 结构校验（`_validate_golden_schema`：captured_at 必须 null、fingerprint 三键、
  write_set/python_side/surfaces 结构完整、verdict 全 match）

被 `./verify.sh all` 的 `python3 -m unittest discover -s scripts` 收。
"""
from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "capture_rw_parity.py"
_spec = importlib.util.spec_from_file_location("capture_rw_parity", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)

PROD_DATA = "/home/user/self-evolving-hypergraph-memory/data/shm_overgraph_db"


def _valid_golden() -> dict:
    return {
        "schema_version": 1,
        "captured_at": None,
        "ef_search": 64,
        "fixture_fingerprint": {
            "manifest_sha256": "abc", "node_count_open": 1, "node_count_segments": 1,
        },
        "write_set": {"nodes": [], "edges": [], "queries": []},
        "python_side": {
            "node_counts": {}, "edge_count_total": 0, "written_node_keys": [],
            "written_node_props": {}, "written_edge_triples": [], "written_edge_props": {},
            "vector_topk": [],
        },
        "surfaces": {
            "node_counts": {"verdict": "match"},
            "edge_count_total": {"verdict": "match"},
            "written_nodes": {"verdict": "match"},
            "written_edges": {"verdict": "match"},
            "vector_topk": {"verdict": "match"},
        },
    }


class CaptureRwParityTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self._old_env = os.environ.get("SHM_FIXTURE_DIR")
        self._old_ensure = mod._ensure_overgraph
        self._old_golden = mod.GOLDEN_PATH
        mod._ensure_overgraph = lambda: None  # hermetic：不 re-exec python3.12
        mod.GOLDEN_PATH = self.tmp / "rw_parity.json"

    def tearDown(self):
        mod._ensure_overgraph = self._old_ensure
        mod.GOLDEN_PATH = self._old_golden
        if self._old_env is None:
            os.environ.pop("SHM_FIXTURE_DIR", None)
        else:
            os.environ["SHM_FIXTURE_DIR"] = self._old_env
        self._tmp.cleanup()

    def _run(self, fixture_dir, *extra):
        os.environ["SHM_FIXTURE_DIR"] = str(fixture_dir)
        argv = ["capture_rw_parity.py", *extra]
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(io.StringIO()):
            code = _call_main(argv)
        return code, buf.getvalue()

    # ── 缺夹具退出码（design §6 / 断言 #10） ──
    def test_missing_fixture_fails(self):
        code, _ = self._run(self.tmp / "nonexistent")
        self.assertEqual(code, 2, "缺夹具应非零退出（2）")

    def test_missing_fixture_skip_exits_zero(self):
        code, _ = self._run(self.tmp / "nonexistent", "--skip")
        self.assertEqual(code, 0, "--skip 应 0 退出")

    # ── 生产 data/ 路径硬拒绝（断言 #12） ──
    def test_hard_refuse_write_production(self):
        self.assertTrue(mod._hard_refuse_write(Path(PROD_DATA)))
        self.assertTrue(mod._hard_refuse_write(Path(PROD_DATA) / "sub"))

    def test_hard_refuse_write_accepts_tmp(self):
        self.assertFalse(mod._hard_refuse_write(Path("/tmp/rw_parity_x")))
        self.assertFalse(mod._hard_refuse_write(self.tmp / "golden.json"))

    # ── golden 结构校验 ──
    def test_validate_golden_schema_ok(self):
        self.assertEqual(mod._validate_golden_schema(_valid_golden()), [])

    def test_validate_golden_schema_captured_at_must_be_null(self):
        g = _valid_golden()
        g["captured_at"] = "2026-12-28"
        self.assertTrue(any("captured_at" in e for e in mod._validate_golden_schema(g)))

    def test_validate_golden_schema_missing_fingerprint(self):
        g = _valid_golden()
        g["fixture_fingerprint"] = {"manifest_sha256": "abc"}
        errs = mod._validate_golden_schema(g)
        self.assertTrue(any("node_count_open" in e for e in errs))

    def test_validate_golden_schema_mismatch_surface(self):
        g = _valid_golden()
        g["surfaces"]["vector_topk"]["verdict"] = "mismatch"
        errs = mod._validate_golden_schema(g)
        self.assertTrue(any("vector_topk" in e for e in errs))


def _call_main(argv):
    old_argv = sys.argv
    sys.argv = argv
    try:
        return mod.main()
    finally:
        sys.argv = old_argv


if __name__ == "__main__":
    unittest.main()
