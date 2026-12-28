#!/usr/bin/env python3
"""hermetic 校验 golden/live_responses.json 的结构（stdlib unittest，discover -s scripts 收）。

只读 golden 文件，不联网、不起服务、不依赖 live。每条断言都能因「录制器 bug」或
「实况形状漂移」而失败，非恒真。
"""

from __future__ import annotations

import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GOLDEN = ROOT / "golden" / "live_responses.json"

CLOSED_TYPES = {"string", "int", "float", "bool", "list", "object", "null"}


def load() -> dict:
    with open(GOLDEN, encoding="utf-8") as f:
        return json.load(f)


def endpoints(data: dict) -> dict[tuple[str, str], dict]:
    return {(e.get("method"), e.get("path")): e for e in data.get("endpoints", [])}


class TestLiveResponses(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = load()

    def test_01_file_exists_and_parses(self):
        # 文件存在且 JSON 可解析（此处已 load 成功即证明可解析）
        self.assertTrue(GOLDEN.is_file(), "golden/live_responses.json 缺失")
        self.assertIsInstance(self.data, dict)

    def test_02_schema_and_three_endpoints(self):
        self.assertEqual(self.data.get("schema_version"), 1)
        eps = endpoints(self.data)
        expected = {
            ("GET", "/health"),
            ("POST", "/memories/retrieve"),
            ("POST", "/search/vector"),
        }
        self.assertEqual(set(eps.keys()), expected)

    def test_03_field_types_closed_set_and_volatile_bool(self):
        for (method, path), ep in endpoints(self.data).items():
            fields = ep.get("fields", {})
            self.assertTrue(fields, f"{method} {path} fields 为空")
            for name, spec in fields.items():
                self.assertIn(
                    spec.get("type"), CLOSED_TYPES,
                    f"{method} {path} 字段 {name} type={spec.get('type')} 不在七值闭域",
                )
                self.assertIn(
                    spec.get("volatile"), (True, False),
                    f"{method} {path} 字段 {name} volatile={spec.get('volatile')} 非 bool",
                )

    def test_04_health_stable_types(self):
        ep = endpoints(self.data)[("GET", "/health")]
        fields = ep["fields"]
        self.assertEqual(fields["status"]["type"], "string")
        self.assertEqual(fields["graph_connected"]["type"], "bool")
        self.assertEqual(fields["faiss_loaded"]["type"], "bool")
        self.assertEqual(fields["dream_scheduler_running"]["type"], "bool")
        self.assertEqual(fields["stats.version"]["type"], "string")

    def test_05_health_volatile_flagged(self):
        # 只针对 golden 里实际录到的字段断言，不硬编码 live 缺失字段（如 community_metrics）
        ep = endpoints(self.data)[("GET", "/health")]
        fields = ep["fields"]
        volatile_expected = [
            "timestamp",
            "stats.uptime_seconds",
            "stats.vector_index_size",
            "stats.faiss_index_size",
            "stats.node_count",
            "stats.hyperedge_count",
            "stats.last_dream_time",
            "stats.dream_run_count",
            "stats.circuit_breaker",
            "stats.memory",
            "stats.write_queue",
        ]
        for name in volatile_expected:
            self.assertIn(name, fields, f"/health 缺字段 {name}（录到了才算）")
            self.assertTrue(fields[name]["volatile"], f"/health 字段 {name} 应 volatile")

    def test_06_retrieve_vector_results_list_with_item_fields(self):
        for path in ("/memories/retrieve", "/search/vector"):
            ep = endpoints(self.data)[("POST", path)]
            results = ep["fields"]["results"]
            self.assertEqual(results["type"], "list", f"{path} results 应为 list")
            item_fields = results.get("item_fields", {})
            self.assertTrue(item_fields, f"{path} results.item_fields 为空")
            # 元素字段至少含 node_id + score（或等价 id/score）
            self.assertIn("node_id", item_fields, f"{path} 缺 node_id")
            self.assertIn("score", item_fields, f"{path} 缺 score")

    def test_07_no_volatile_values_recorded(self):
        # golden 全文无任何 volatile 字段的具体值：captured_at 恒 null，
        # 且全文档不得出现 "value" 键（volatile 值唯一可能的落点）。
        # 字段规约只留 type/volatile/item_fields 元信息，具体值由 #3（type 闭域）
        # 与 #6（item_fields 结构）另行把关。
        self.assertIsNone(self.data.get("captured_at"), "captured_at 必须为 null")

        def walk(node, path: str):
            if isinstance(node, dict):
                self.assertNotIn("value", node, f"{path} 出现具体值键 value")
                for k, v in node.items():
                    walk(v, f"{path}.{k}")
            elif isinstance(node, list):
                for i, v in enumerate(node):
                    walk(v, f"{path}[{i}]")

        walk(self.data, "$")

    def test_08_captured_at_null_and_deterministic(self):
        self.assertIsNone(self.data.get("captured_at"))
        src = self.data.get("source", {})
        # source 无墙钟/随机字段
        self.assertEqual(set(src.keys()), {"base_url", "mode"})
        # 两次 load + sort_keys 序列化逐字节一致
        a = json.dumps(self.data, sort_keys=True)
        b = json.dumps(load(), sort_keys=True)
        self.assertEqual(a, b)

    def test_09_not_captured_errors_have_no_field_names(self):
        for ep in self.data.get("endpoints", []):
            for status, shape in ep.get("error_shapes", {}).items():
                if shape.get("not_captured"):
                    self.assertNotIn(
                        "fields", shape,
                        f"{ep['method']} {ep['path']} {status} not_captured 却含字段名",
                    )

    def test_10_success_status_is_200(self):
        for ep in self.data.get("endpoints", []):
            ss = ep.get("success_status")
            self.assertIsInstance(ss, int, f"{ep['method']} {ep['path']} success_status 非 int")
            self.assertEqual(ss, 200, f"{ep['method']} {ep['path']} success_status != 200")


if __name__ == "__main__":
    unittest.main()
