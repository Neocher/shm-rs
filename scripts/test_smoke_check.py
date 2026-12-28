#!/usr/bin/env python3
"""scripts/smoke_check.py 的 stdlib unittest（hermetic：FakeTransport 注入）。

S1–S11 对应 design §5，每条注明抓什么 bug；另含默认键派生自 golden 的断言、
--no-require-default、非法 timeout、运行时错误 exit 3。
不联网、不调 systemctl、不碰生产 data/、不占端口（全程 FakeTransport）。
被 `python3 -m unittest discover -s scripts` 自动收。
"""
import contextlib
import io
import json
import sys
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))
import smoke_check  # noqa: E402

GOLDEN_HEALTH = SCRIPTS_DIR.parent / "golden" / "health.json"
BASE = "http://127.0.0.1:8000"


def health_payload(with_community=True):
    payload = {
        "status": "ok",
        "graph_connected": True,
        "faiss_loaded": True,
        "dream_scheduler_running": False,
        "timestamp": 1700000000.0,
        "stats": {
            "version": "0.1.0",
            "version_name": "shm-rs",
            "uptime_seconds": 12.0,
            "vector_index_size": 10,
            "faiss_index_size": 10,
            "chain_verified": True,
            "node_count": 100,
            "hyperedge_count": 3,
            "last_dream_time": 0.0,
            "dream_run_count": 0,
            "circuit_breaker": False,
            "memory": {"memory_status": "ok"},
            "write_queue": {"depth": 0},
        },
    }
    if with_community:
        payload["community_metrics"] = {
            "total": 5,
            "placeholder_summary_ratio": 0.1,
            "single_node_ratio": 0.2,
        }
    return payload


class FakeTransport:
    """Canned 响应；记录被请求的 path（不触网、不起 server）。"""

    def __init__(self, responses):
        self.responses = dict(responses)
        self.paths = []

    def get(self, path):
        self.paths.append(path)
        return self.responses.get(path, (0, "", "connection refused"))


def healthy_responses(payload=None):
    if payload is None:
        payload = health_payload()
    return {
        "/health": (200, json.dumps(payload), ""),
        "/api/health": (200, '{"ok": true}', ""),
        "/api/version": (200, '{"version": "0.1.0"}', ""),
    }


def run_smoke(argv, transport):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(io.StringIO()):
        code = smoke_check.main(argv, transport=transport)
    return code, buf.getvalue()


class TestDefaultKeysDerivedFromGolden(unittest.TestCase):
    def test_golden_derivation_is_18_and_reads_golden(self):
        """硬要求 #2：默认 18 键从 golden/health.json 派生（去掉 record_if_present）。"""
        raw = json.loads(GOLDEN_HEALTH.read_text(encoding="utf-8"))
        self.assertEqual(len(raw["keys"]), 21)
        self.assertIn("community_metrics.*", raw["record_if_present"])
        keys = smoke_check.default_required_keys()
        self.assertEqual(len(keys), 18)
        self.assertFalse(any(k.startswith("community_metrics.") for k in keys))
        # 与真读 golden 的派生逐项一致（不硬编码）
        expected = [
            k for k in raw["keys"]
            if not any(_match(k, p) for p in raw["record_if_present"])
        ]
        self.assertEqual(keys, expected)


def _match(key, pattern):
    import fnmatch
    return fnmatch.fnmatchcase(key, pattern)


class TestSmokeChecks(unittest.TestCase):
    def test_s1_health_has_18_keys_exit_0(self):
        """S1：点号路径真遍历嵌套（stats.version 等）→ 18 键全在 → exit 0。"""
        t = FakeTransport(healthy_responses())
        code, out = run_smoke(["--base-url", BASE, "--json"], t)
        self.assertEqual(code, 0)
        report = json.loads(out)
        self.assertTrue(report["health"]["ok"])
        self.assertEqual(report["health"]["detail"], "ok")
        self.assertEqual(report["status"], "ok")
        self.assertEqual(t.paths, ["/health", "/api/health", "/api/version"])

    def test_s2_missing_one_key_exit_1(self):
        """S2：缺 1 个默认键被忽略会假绿 → exit 1 且 detail 点名缺键。"""
        payload = health_payload()
        del payload["stats"]["node_count"]
        t = FakeTransport(healthy_responses(payload))
        code, out = run_smoke(["--base-url", BASE, "--json"], t)
        self.assertEqual(code, 1)
        report = json.loads(out)
        self.assertFalse(report["health"]["ok"])
        self.assertIn("stats.node_count", report["health"]["detail"])
        self.assertEqual(report["status"], "failed")

    def test_s3_health_non_200_exit_1(self):
        """S3：/health 非 200 被旁路 → exit 1。"""
        responses = healthy_responses()
        responses["/health"] = (500, "{}", "")
        t = FakeTransport(responses)
        code, out = run_smoke(["--base-url", BASE, "--json"], t)
        self.assertEqual(code, 1)
        self.assertEqual(json.loads(out)["health"], {"ok": False, "detail": "status=500"})

    def test_s3b_health_non_json_exit_1(self):
        """硬要求 #4：/health 非 JSON → 失败（exit 1）。"""
        responses = healthy_responses()
        responses["/health"] = (200, "not json", "")
        t = FakeTransport(responses)
        code, out = run_smoke(["--base-url", BASE, "--json"], t)
        self.assertEqual(code, 1)
        self.assertEqual(json.loads(out)["health"], {"ok": False, "detail": "invalid json"})

    def test_s4_api_health_or_version_non_200_exit_1(self):
        """S4：只查 /health 漏查另两端 → 任一非 200 必须 exit 1。"""
        for path, field in (("/api/health", "api_health"), ("/api/version", "api_version")):
            responses = healthy_responses()
            responses[path] = (503, "", "")
            t = FakeTransport(responses)
            code, out = run_smoke(["--base-url", BASE, "--json"], t)
            self.assertEqual(code, 1, path)
            report = json.loads(out)
            self.assertTrue(report["health"]["ok"])
            self.assertEqual(report[field], {"ok": False, "detail": "status=503"})
            self.assertEqual(report["status"], "failed")

    def test_s5_no_community_metrics_exit_0(self):
        """S5：过度要求 record_if_present → 假红；无 community_metrics 仍 exit 0。"""
        payload = health_payload(with_community=False)
        self.assertNotIn("community_metrics", payload)
        t = FakeTransport(healthy_responses(payload))
        code, out = run_smoke(["--base-url", BASE, "--json"], t)
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out)["status"], "ok")

    def test_s6_require_key_enforced(self):
        """S6：--require-key 被忽略 → 假绿；缺键 exit 1，嵌套存在 exit 0。"""
        payload = health_payload()
        payload["extra"] = {"nested": {"key": 1}}
        t = FakeTransport(healthy_responses(payload))
        code, out = run_smoke(
            ["--base-url", BASE, "--require-key", "extra.nested.key", "--json"], t
        )
        self.assertEqual(code, 0, out)
        code, out = run_smoke(
            ["--base-url", BASE, "--require-key", "extra.missing.key", "--json"], t
        )
        self.assertEqual(code, 1)
        self.assertIn("extra.missing.key", json.loads(out)["health"]["detail"])

    def test_s7_non_loopback_rejected_exit_2(self):
        """S7：非 loopback 放行 → 触网；必须 exit 2 且不调用 transport。"""
        t = FakeTransport(healthy_responses())
        code, _ = run_smoke(["--base-url", "http://evil.example", "--json"], t)
        self.assertEqual(code, 2)
        self.assertEqual(t.paths, [])

    def test_s8_mcp_cmd_result_honored(self):
        """S8：注入命令结果被忽略 → mcp=passed/failed 必须跟随 exit code。"""
        t = FakeTransport(healthy_responses())
        code, out = run_smoke(["--base-url", BASE, "--mcp-cmd", "exit 1", "--json"], t)
        self.assertEqual(code, 1)
        self.assertEqual(json.loads(out)["mcp"], "failed")

        t = FakeTransport(healthy_responses())
        code, out = run_smoke(["--base-url", BASE, "--mcp-cmd", "exit 0", "--json"], t)
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out)["mcp"], "passed")

        t = FakeTransport(healthy_responses())
        code, out = run_smoke(["--base-url", BASE, "--hermes-cmd", "exit 2", "--json"], t)
        self.assertEqual(code, 1)
        self.assertEqual(json.loads(out)["hermes"], "failed")

    def test_s9_default_manual_not_failure(self):
        """S9：manual 被误判失败 → 无 cmd 时 mcp/hermes=manual 且 exit 0。"""
        t = FakeTransport(healthy_responses())
        code, out = run_smoke(["--base-url", BASE, "--json"], t)
        self.assertEqual(code, 0)
        report = json.loads(out)
        self.assertEqual(report["mcp"], "manual")
        self.assertEqual(report["hermes"], "manual")
        self.assertEqual(report["status"], "ok")

    def test_s10_json_deterministic(self):
        """S10：报告非确定性 → 无时间戳、generated_at=null、两次字节一致。"""
        t1 = FakeTransport(healthy_responses())
        t2 = FakeTransport(healthy_responses())
        code1, out1 = run_smoke(["--base-url", BASE, "--json"], t1)
        code2, out2 = run_smoke(["--base-url", BASE, "--json"], t2)
        self.assertEqual((code1, code2), (0, 0))
        self.assertEqual(out1, out2)
        report = json.loads(out1)
        self.assertIsNone(report["generated_at"])
        self.assertNotIn("timestamp", report)
        self.assertEqual(
            sorted(report.keys()),
            [
                "api_health", "api_version", "base_url", "generated_at",
                "health", "hermes", "mcp", "schema_version", "status",
            ],
        )

    def test_s11_url_transport_never_instantiated(self):
        """S11：测试偷偷联网/真副作用 → UrlTransport 必须一次都不实例化。"""
        t = FakeTransport(healthy_responses())
        with mock.patch.object(
            smoke_check, "UrlTransport", side_effect=AssertionError("must not instantiate")
        ) as patched:
            code, _ = run_smoke(["--base-url", BASE, "--json"], t)
        self.assertEqual(code, 0)
        self.assertEqual(patched.call_count, 0)
        self.assertEqual(t.paths, ["/health", "/api/health", "/api/version"])


class TestMisc(unittest.TestCase):
    def test_no_require_default(self):
        """--no-require-default：只保留显式 --require-key。"""
        payload = health_payload()
        payload["only"] = 1
        # 默认键全缺（只给 /health 最小 body）
        responses = healthy_responses({"only": 1})
        t = FakeTransport(responses)
        code, out = run_smoke(["--base-url", BASE, "--json"], t)
        self.assertEqual(code, 1)
        code, out = run_smoke(
            ["--base-url", BASE, "--no-require-default",
             "--require-key", "only", "--json"], t
        )
        self.assertEqual(code, 0, out)
        self.assertEqual(json.loads(out)["status"], "ok")

    def test_invalid_timeout_rejected_exit_2(self):
        t = FakeTransport(healthy_responses())
        code, _ = run_smoke(["--base-url", BASE, "--timeout", "0", "--json"], t)
        self.assertEqual(code, 2)
        self.assertEqual(t.paths, [])

    def test_runtime_error_exit_3(self):
        """运行时错误（golden 不可读）→ exit 3，不伪装 exit 1/2。"""
        t = FakeTransport(healthy_responses())
        with mock.patch.object(smoke_check, "GOLDEN_HEALTH_PATH", Path("/nonexistent/health.json")):
            code, _ = run_smoke(["--base-url", BASE, "--json"], t)
        self.assertEqual(code, 3)

    def test_transport_error_is_failure_exit_1(self):
        """传输错误（连接失败）→ 记为 health 失败 exit 1，不是 exit 3。"""
        t = FakeTransport({"/health": (0, "", "connection refused")})
        code, out = run_smoke(["--base-url", BASE, "--json"], t)
        self.assertEqual(code, 1)
        self.assertFalse(json.loads(out)["health"]["ok"])

    def test_human_output_is_deterministic(self):
        t = FakeTransport(healthy_responses())
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = smoke_check.main(["--base-url", BASE], transport=t)
        self.assertEqual(code, 0)
        text = buf.getvalue()
        self.assertIn("health: ok (ok)", text)
        self.assertIn("mcp: manual", text)
        self.assertIn("status: ok", text)


if __name__ == "__main__":
    unittest.main()
