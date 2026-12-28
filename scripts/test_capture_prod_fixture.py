#!/usr/bin/env python3
"""capture_prod_fixture.py 的 hermetic unittest（TASK-20261228-01 design §7）。

用 tmp 极小假源目录（只有 manifest.current）测生成器行为，**不碰 295MB 生产库**。
Rust 侧 open 自检（`_measure`）用 monkeypatch 注入——它依赖真实 OverGraph DB，无法
hermetic；这里只测「生成器控制流」：幂等 / 缺库 / --skip / 源变更重录 / 自检失败重试。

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

SCRIPT = Path(__file__).resolve().parent / "capture_prod_fixture.py"
_spec = importlib.util.spec_from_file_location("capture_prod_fixture", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)

FAKE_MANIFEST = {"segments": [{"node_count": 40}, {"node_count": 60}]}


def _write_fake_source(d: Path) -> Path:
    d.mkdir(parents=True, exist_ok=True)
    (d / "manifest.current").write_text(json.dumps(FAKE_MANIFEST), encoding="utf-8")
    return d


class CaptureProdFixtureTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.source = self.tmp / "fake_src"
        self.fixture_root = self.tmp / "fixtures"
        _write_fake_source(self.source)
        self._old_measure = mod._measure
        self._old_env = os.environ.get("SHM_FIXTURE_DIR")

    def tearDown(self):
        mod._measure = self._old_measure
        if self._old_env is None:
            os.environ.pop("SHM_FIXTURE_DIR", None)
        else:
            os.environ["SHM_FIXTURE_DIR"] = self._old_env
        self._tmp.cleanup()

    def _run(self, *extra_args):
        os.environ["SHM_FIXTURE_DIR"] = str(self.fixture_root)
        argv = ["capture_prod_fixture.py", "--source", str(self.source), *extra_args]
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            with contextlib.redirect_stderr(io.StringIO()):
                code = _call_main(argv)
        return code, buf.getvalue()

    # ── #7 幂等：首次产出 manifest，二次 skipped 且 manifest 字节不变 ──
    def test_idempotent_second_run_skipped(self):
        mod._measure = lambda db: (123, 100)
        code1, out1 = self._run()
        self.assertEqual(code1, 0, out1)
        manifest = self.fixture_root / "prod_fixture_manifest.json"
        self.assertTrue(manifest.is_file(), "首次应产出 manifest")
        bytes1 = manifest.read_bytes()

        code2, out2 = self._run()
        self.assertEqual(code2, 0, out2)
        self.assertIn("skipped", out2, "二次同源应 skipped")
        self.assertEqual(manifest.read_bytes(), bytes1, "skipped 后 manifest 字节不变")

        # 内容断言：node_count_open/segments 记录正确
        data = json.loads(manifest.read_text(encoding="utf-8"))
        self.assertEqual(data["node_count_open"], 123)
        self.assertEqual(data["node_count_segments"], 100)
        self.assertIsNone(data["copied_at"], "copied_at 必须 null")

    # ── #8 缺库：非零退出；--skip → 0 ──
    def test_missing_source_fails_without_skip(self):
        os.environ["SHM_FIXTURE_DIR"] = str(self.fixture_root)
        argv = ["capture_prod_fixture.py", "--source", str(self.tmp / "nonexistent")]
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            code = _call_main(argv)
        self.assertNotEqual(code, 0, "缺库应非零退出")

    def test_missing_source_skip_exits_zero(self):
        os.environ["SHM_FIXTURE_DIR"] = str(self.fixture_root)
        argv = ["capture_prod_fixture.py", "--source", str(self.tmp / "nonexistent"), "--skip"]
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            code = _call_main(argv)
        self.assertEqual(code, 0, "--skip 应 0 退出")

    # ── #8b 源 manifest 变更 → 重录（manifest 字节变化） ──
    def test_source_change_triggers_recapture(self):
        mod._measure = lambda db: (123, 100)
        code1, _ = self._run()
        self.assertEqual(code1, 0)
        manifest = self.fixture_root / "prod_fixture_manifest.json"
        bytes1 = manifest.read_bytes()

        # 变更源 manifest.current（追加一个 segment）
        new_manifest = {"segments": [{"node_count": 40}, {"node_count": 60}, {"node_count": 5}]}
        (self.source / "manifest.current").write_text(
            json.dumps(new_manifest), encoding="utf-8"
        )

        code2, out2 = self._run()
        self.assertEqual(code2, 0)
        self.assertNotIn("skipped", out2, "源变更后不应 skipped")
        self.assertNotEqual(manifest.read_bytes(), bytes1, "源变更应重录 manifest")
        data = json.loads(manifest.read_text(encoding="utf-8"))
        self.assertEqual(data["node_count_segments"], 105, "重录后 node_count_segments 更新")

    # ── #8c 热拷贝自检失败 → 重试后仍失败 → 非零退出 ──
    def test_selfcheck_failure_retries_then_fails(self):
        calls = {"n": 0}

        def failing_measure(db):
            calls["n"] += 1
            return None

        mod._measure = failing_measure
        code, _ = self._run()
        self.assertNotEqual(code, 0, "自检持续失败应非零退出")
        self.assertEqual(calls["n"], 3, "应重试满 3 次")


def _call_main(argv):
    old_argv = sys.argv
    sys.argv = argv
    try:
        return mod.main()
    finally:
        sys.argv = old_argv


if __name__ == "__main__":
    unittest.main()
