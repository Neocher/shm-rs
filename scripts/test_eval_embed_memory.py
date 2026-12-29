#!/usr/bin/env python3
"""`eval_embed_memory.py` 的 hermetic unittest（T1–T14；不联网、不起真服务、不 import torch）。

- T1  `is_production_path` 命中生产 data（自身+子孙）→ True，else False（抓：绕过守卫写生产）。
- T2  `--check-safe` 生产路径 → exit 2（抓：守卫失效）。
- T3  报告 `schema_version==1 && captured_at is None`（抓：把易变墙钟写进确定性产物）。
- T4  `memory_breakdown` 键集白名单闭域、值非负（抓：漏桶/负值）。
- T5  `instance_count.recommendation` 枚举闭域（抓：拼写漂移）。
- T6  `ort_params[].verdict` 枚举闭域 + recommended 必须三门前置（抓：未实测却标 recommended）。
- T7  `memory_high` 未实测时 `recommended_bytes is None` 且 `soft_vs_hard=="soft"`（抓：软硬限混淆）。
- T8  `--mode` 非法 → 非零退出 + usage 提示（抓：静默走错模式）。
- T9  `parse_smaps_rollup` 样例文本 → Rss/Pss/Private 整数正确（抓：解析字段错位）。
- T10 `parse_status_vmrss` 样例 `VmRSS: 167116 kB` → 167116（抓：单位/正则错）。
- T11 measure 环境缺 python3.12/encoder → exit 4 不假报（抓：环境缺失却伪报测得值）。
- T12 `--max-mb` / timeout 触发 → 子进程被 kill → 归为 exit 3（抓：资源上界失效/泄漏子进程）。
- T13 端口冲突 → 非零退出不崩（exit 5）（抓：端口冲突静默）。
- T14 `list_onnx_weight_bytes` 只 `stat()` 不读内容、不 import torch（抓：误把模型加载进测试进程）。

被 `./verify.sh all` 的 `python3 -m unittest discover -s scripts` 收。
"""
from __future__ import annotations

import copy
import importlib.util
import json
import socket
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "eval_embed_memory.py"
ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("eval_embed_memory", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)

PROD_DATA = "/home/user/self-evolving-hypergraph-memory/data"
PROD_DB = "/home/user/self-evolving-hypergraph-memory/data/shm_overgraph_db"


def _valid_report() -> dict:
    """最小合法报告（schema 闭域；**不**含本机实测数字）。"""
    return {
        "schema": mod.SCHEMA,
        "schema_version": mod.SCHEMA_VERSION,
        "captured_at": None,
        "peak_is_lower_bound": True,
        "environment": {"os": "test", "nproc": 1, "mem_total_kb": 0, "mem_available_kb": 0},
        "device": {
            "running": {"device": "cpu", "cpu_rss_kb": 0, "cpu_hwm_kb": 0, "gpu": {"available": False}},
            "cpu_mode": {"measured": False, "vmrss_kb": None, "vmhwm_kb": None},
            "note": "test",
        },
        "memory_breakdown": {k: 0 for k in mod.MEMORY_BREAKDOWN_KEYS},
        "instance_count": {"recommendation": "single", "rationale": "test"},
        "ort_params": [
            {
                "name": "ORT_INTRA_THREADS",
                "default": 8,
                "hypothesis": "test",
                "measured_bytes": None,
                "output_identical": None,
                "recall_unchanged": None,
                "verdict": "needs_measure",
            }
        ],
        "memory_high": {
            "recommended_bytes": None,
            "soft_vs_hard": "soft",
            "measured": False,
            "rationale": "test",
            "risk": "test",
        },
        "risks": [],
    }


def _free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class EvalEmbedMemoryTest(unittest.TestCase):
    # ── T1：is_production_path ──
    def test_t1_is_production_path(self):
        self.assertTrue(mod.is_production_path(PROD_DATA))
        self.assertTrue(mod.is_production_path(PROD_DB))
        with tempfile.TemporaryDirectory() as tmp:
            self.assertFalse(mod.is_production_path(tmp))
        self.assertFalse(mod.is_production_path(ROOT / "benchmarks"))

    # ── T2：--check-safe 硬拒生产 data → exit 2 ──
    def test_t2_check_safe_production_exit_2(self):
        proc = subprocess.run(
            [sys.executable, str(SCRIPT), "--check-safe", PROD_DATA],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 2, f"stderr={proc.stderr}")
        self.assertIn("refuse production data path", proc.stderr)
        proc2 = subprocess.run(
            [sys.executable, str(SCRIPT), "--check-safe", PROD_DB],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc2.returncode, 2)

    def test_t2_check_safe_tmp_ok(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = subprocess.run(
                [sys.executable, str(SCRIPT), "--check-safe", tmp],
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(proc.returncode, 0, f"stderr={proc.stderr}")

    # ── T3：schema_version==1 && captured_at is None ──
    def test_t3_schema_version_and_captured_at_null(self):
        doc = _valid_report()
        mod.validate_report(doc)  # ok
        bad = copy.deepcopy(doc)
        bad["schema_version"] = 2
        with self.assertRaises(ValueError):
            mod.validate_report(bad)
        bad2 = copy.deepcopy(doc)
        bad2["captured_at"] = "2026-12-30T00:00:00Z"
        with self.assertRaises(ValueError):
            mod.validate_report(bad2)

    # ── T4：memory_breakdown 白名单闭域 + 非负 ──
    def test_t4_memory_breakdown_whitelist_non_negative(self):
        doc = _valid_report()
        mod.validate_report(doc)
        extra = copy.deepcopy(doc)
        extra["memory_breakdown"]["foo_kb"] = 1
        with self.assertRaises(ValueError):
            mod.validate_report(extra)
        neg = copy.deepcopy(doc)
        neg["memory_breakdown"]["vmrss_kb"] = -1
        with self.assertRaises(ValueError):
            mod.validate_report(neg)
        missing = copy.deepcopy(doc)
        missing["memory_breakdown"].pop("vmrss_kb")
        mod.validate_report(missing)  # 白名单子集合法（缺键不等于越界）

    # ── T5：instance_count.recommendation 枚举闭域 ──
    def test_t5_instance_recommendation_enum(self):
        doc = _valid_report()
        for rec in mod.INSTANCE_RECOMMENDATIONS:
            d = copy.deepcopy(doc)
            d["instance_count"]["recommendation"] = rec
            mod.validate_report(d)
        bad = copy.deepcopy(doc)
        bad["instance_count"]["recommendation"] = "single_instance"
        with self.assertRaises(ValueError):
            mod.validate_report(bad)

    # ── T6：ort verdict 枚举闭域 + recommended 三门前置 ──
    def test_t6_ort_verdict_enum(self):
        doc = _valid_report()
        for v in mod.ORT_VERDICTS:
            d = copy.deepcopy(doc)
            d["ort_params"][0]["verdict"] = v
            if v == "recommended":
                d["ort_params"][0].update(
                    {"measured_bytes": 100, "output_identical": True, "recall_unchanged": True}
                )
            mod.validate_report(d)
        bad = copy.deepcopy(doc)
        bad["ort_params"][0]["verdict"] = "probably_ok"
        with self.assertRaises(ValueError):
            mod.validate_report(bad)

    # ── T6b：未实测/缺项却标 recommended → 校验失败 ──
    def test_t6b_recommended_requires_three_gates(self):
        doc = _valid_report()
        doc["ort_params"][0]["verdict"] = "recommended"
        with self.assertRaises(ValueError):
            mod.validate_report(doc)
        # 缺任一门前置（如 output_identical）也不允许
        doc2 = _valid_report()
        doc2["ort_params"][0].update(
            {"measured_bytes": 100, "output_identical": None, "recall_unchanged": True, "verdict": "recommended"}
        )
        with self.assertRaises(ValueError):
            mod.validate_report(doc2)
        # 纯函数：缺项 → needs_measure；三项齐但没省内存 → not_recommended；有 meaningful 减少 → recommended
        self.assertEqual(mod.ort_verdict(None, True, True), "needs_measure")
        self.assertEqual(mod.ort_verdict(100, False, True), "not_recommended")
        self.assertEqual(mod.ort_verdict(100, True, True, 0, 1000), "not_recommended")
        self.assertEqual(mod.ort_verdict(100, True, True, -1, 1000), "not_recommended")
        self.assertEqual(mod.ort_verdict(100, True, True, -500, 1000), "recommended")

    # ── T7：memory_high 未实测 → recommended_bytes None + soft ──
    def test_t7_memory_high_unmeasured_null_and_soft(self):
        doc = _valid_report()
        self.assertIsNone(doc["memory_high"]["recommended_bytes"])
        self.assertEqual(doc["memory_high"]["soft_vs_hard"], "soft")
        mod.validate_report(doc)
        bad = copy.deepcopy(doc)
        bad["memory_high"]["recommended_bytes"] = 1024
        with self.assertRaises(ValueError):
            mod.validate_report(bad)
        hard = copy.deepcopy(doc)
        hard["memory_high"]["soft_vs_hard"] = "hard"
        with self.assertRaises(ValueError):
            mod.validate_report(hard)
        # measured=True 时允许给推荐值（非负 int）
        ok = copy.deepcopy(doc)
        ok["memory_high"].update({"measured": True, "recommended_bytes": 1024})
        mod.validate_report(ok)

    # ── T8：--mode 非法 → 非零 + usage ──
    def test_t8_invalid_mode_nonzero_with_usage(self):
        proc = subprocess.run(
            [sys.executable, str(SCRIPT), "--mode", "bogus"],
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("usage:", proc.stderr)

    # ── T9：parse_smaps_rollup 样例文本 ──
    def test_t9_parse_smaps_rollup(self):
        sample = (
            "55e0c0000000-7ffd00000000 ---p 00000000 00:00 0                          [rollup]\n"
            "Rss:               81428 kB\n"
            "Pss:               78106 kB\n"
            "Pss_Anon:           3916 kB\n"
            "Private_Clean:     66516 kB\n"
            "Private_Dirty:     11240 kB\n"
            "Swap:            1136292 kB\n"
        )
        got = mod.parse_smaps_rollup(sample)
        self.assertEqual(got["Rss"], 81428)
        self.assertEqual(got["Pss"], 78106)
        self.assertEqual(got["Private_Clean"], 66516)
        self.assertEqual(got["Private_Dirty"], 11240)
        self.assertEqual(got["Swap"], 1136292)
        with self.assertRaises(ValueError):
            mod.parse_smaps_rollup("no rss here\n")

    # ── T10：parse_status_vmrss 样例文本 ──
    def test_t10_parse_status_vmrss(self):
        sample = "Name:\tpython3.12\nVmHWM:\t  3497780 kB\nVmRSS:\t   167116 kB\nThreads:\t41\n"
        self.assertEqual(mod.parse_status_vmrss(sample), 167116)
        fields = mod.parse_status_fields(sample)
        self.assertEqual(fields["VmHWM"], 3497780)
        self.assertEqual(fields["Threads"], 41)
        with self.assertRaises(ValueError):
            mod.parse_status_vmrss("Name:\tfoo\n")

    # ── T11：measure 环境缺失 → exit 4 ──
    def test_t11_measure_env_missing_exit_4(self):
        port = _free_port()
        proc = subprocess.run(
            [
                sys.executable,
                str(SCRIPT),
                "--mode",
                "measure",
                "--port",
                str(port),
                "--python",
                "/nonexistent/python3.12",
                "--python-repo",
                "/nonexistent/repo",
                "--out",
                "/tmp/eval_embed_memory_should_not_exist.json",
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )
        self.assertEqual(proc.returncode, 4, f"stderr={proc.stderr}")
        self.assertIn("measure env missing", proc.stderr)

    # ── T12：--max-mb / timeout 触发 → 子进程被 kill → exit 3 语义 ──
    def test_t12_max_mb_or_timeout_is_limit_failure(self):
        # RLIMIT_AS 64MB 下分配 256MB → MemoryError/Cannot allocate（非 0 退出）
        rc, out, timed_out = mod.run_child_limited(
            [sys.executable, "-c", "x = bytearray(256 * 1024 * 1024); print(len(x))"],
            max_bytes=64 * 1024 * 1024,
            timeout=30,
        )
        self.assertNotEqual(rc, 0)
        self.assertFalse(timed_out)
        self.assertTrue(mod.is_limit_failure(out, timed_out), f"rc={rc} out={out[:300]}")
        # timeout → timed_out=True → limit failure
        rc2, out2, timed_out2 = mod.run_child_limited(
            [sys.executable, "-c", "import time; time.sleep(30)"],
            max_bytes=None,
            timeout=0.5,
        )
        self.assertTrue(timed_out2)
        self.assertTrue(mod.is_limit_failure(out2, timed_out2))

    # ── T13：端口冲突 → 非零退出不崩（exit 5） ──
    def test_t13_port_in_use_nonzero(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", 0))
        s.listen(1)
        port = s.getsockname()[1]
        try:
            self.assertTrue(mod.port_in_use("127.0.0.1", port))
            proc = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--mode",
                    "measure",
                    "--port",
                    str(port),
                    "--out",
                    "/tmp/eval_embed_memory_should_not_exist2.json",
                ],
                capture_output=True,
                text=True,
                timeout=60,
            )
            self.assertEqual(proc.returncode, 5, f"stderr={proc.stderr}")
            self.assertIn("already in use", proc.stderr)
        finally:
            s.close()
        self.assertFalse(mod.port_in_use("127.0.0.1", port))

    # ── T14：list_onnx_weight_bytes 只 stat、不 import torch ──
    def test_t14_list_onnx_weight_bytes_stat_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "model.onnx").write_bytes(b"x" * 10)
            (Path(tmp) / "model.onnx.data").write_bytes(b"y" * 20)
            got = mod.list_onnx_weight_bytes(tmp)
            self.assertEqual(got["onnx_model_bytes"], 10)
            self.assertEqual(got["onnx_data_bytes"], 20)
        self.assertNotIn("torch", sys.modules)
        self.assertNotIn("onnxruntime", sys.modules)

    # ── 附加：冻结 top-k 可复算（recall 不改的锚点） ──
    def test_recompute_frozen_topk_matches(self):
        corpus = json.loads((ROOT / "snapshots" / "vector_corpus.json").read_text(encoding="utf-8"))
        topk = json.loads((ROOT / "snapshots" / "vector_topk.json").read_text(encoding="utf-8"))
        self.assertTrue(mod.recompute_frozen_topk(corpus, topk))

    # ── 附加：只读路径纯函数（fake /proc + unit + 缓存） ──
    def test_readonly_pure_helpers(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc_root = Path(tmp) / "proc"
            pid_dir = proc_root / "1234"
            pid_dir.mkdir(parents=True)
            (pid_dir / "cmdline").write_bytes(b"python3.12\x00shm_embed.py\x00--port\x0018091\x00--device\x00cuda\x00")
            (pid_dir / "status").write_text("VmRSS:\t   100 kB\nVmHWM:\t   200 kB\nThreads:\t3\n", encoding="utf-8")
            (pid_dir / "smaps_rollup").write_text("Rss:  100 kB\nPss:  90 kB\n", encoding="utf-8")
            (pid_dir / "maps").write_text(
                "7f0000000000-7f0000001000 r--p 00000000 00:00 0\n"
                "7f0000001000-7f0000100000 r--s 00000000 fe:00 1 /x/model.onnx.data\n"
                "7f0000100000-7f0000200000 r-xp 00000000 fe:00 2 /usr/lib/libonnxruntime.so\n",
                encoding="utf-8",
            )
            (proc_root / "meminfo").write_text("MemTotal:  1000 kB\nMemAvailable:  500 kB\n", encoding="utf-8")
            unit = Path(tmp) / "unit"
            unit.write_text("[Service]\nExecStart=/bin/true\n", encoding="utf-8")
            self.assertEqual(mod.discover_embed_pids(proc_root), [1234])
            snap = mod.read_readonly_snapshot(pid=None, proc_root=proc_root, hf_cache=Path(tmp) / "hf", unit_path=unit)
            self.assertEqual(snap["cmdline_device"], "cuda")
            self.assertEqual(snap["status"]["VmRSS"], 100)
            self.assertEqual(snap["smaps"]["Pss"], 90)
            self.assertEqual(snap["maps_summary"]["model_onnx_data_mapped_segments"], 1)
            self.assertGreater(snap["maps_summary"]["model_onnx_data_mapped_bytes"], 0)
            self.assertEqual(snap["maps_summary"]["shared_lib_segments"], 1)
            self.assertFalse(snap["unit_limits"]["MemoryHigh"])
            report = mod.build_readonly_report(snap, gpu=None, nproc=2)
            mod.validate_report(report)
            self.assertIsNone(report["memory_high"]["recommended_bytes"])
            self.assertEqual(report["memory_high"]["soft_vs_hard"], "soft")

    # ── 附加：suggest_memory_high / check_measure_env / parse_unit_limits / build_expected_variants ──
    def test_misc_pure_helpers(self):
        self.assertIsNone(mod.suggest_memory_high(None, 100))
        self.assertIsNone(mod.suggest_memory_high(100, None))
        align = 64 * 1024 * 1024
        self.assertEqual(mod.suggest_memory_high(100, 200), align)
        self.assertEqual(mod.suggest_memory_high(10 * align, 12 * align), ((20 * align + align - 1) // align) * align)
        with tempfile.TemporaryDirectory() as tmp:
            os_repo = Path(tmp)
            (os_repo / "embedding").mkdir()
            (os_repo / "embedding" / "encoder.py").write_text("", encoding="utf-8")
            self.assertEqual(mod.check_measure_env(sys.executable, str(os_repo)), [])
            self.assertTrue(mod.check_measure_env("/nonexistent", str(os_repo)))
        lim = mod.parse_unit_limits("MemoryHigh=2G\nMemoryAccounting=yes\n")
        self.assertTrue(lim["MemoryHigh"])
        self.assertTrue(lim["MemoryAccounting"])
        self.assertFalse(lim["MemoryMax"])

    # ── 附加：入仓报告（若已生成）结构合法，不 pin 数字 ──
    def test_committed_report_schema(self):
        out = ROOT / "benchmarks" / "embed_memory_eval.json"
        if not out.is_file():
            self.skipTest("benchmarks/embed_memory_eval.json 尚未生成（measure 后提交）")
        doc = json.loads(out.read_text(encoding="utf-8"))
        mod.validate_report(doc)


if __name__ == "__main__":
    unittest.main()
