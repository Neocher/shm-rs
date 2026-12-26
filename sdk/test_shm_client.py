"""SHMClient 自检（stdlib unittest，离线、无网络、无 socket）。

- inspect.signature 断言 19 方法参数名（含 self）+ 默认值 == golden/sdk.json 与设计 §3。
- fake transport（monkeypatch `_request` 缝）断言 §3 drift 请求形状/默认值/返回提取。
  全程不调用 urllib.urlopen，不碰真实 socket/网络/环境变量。
"""

import inspect
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from shm.client import SHMClient  # noqa: E402

# ── golden/sdk.json 19 方法名 + 参数名列表（含 self） ──────────────
GOLDEN_METHODS = [
    ("add_sensory", ["self", "content", "source", "namespace"]),
    ("add_episode", ["self", "content", "source", "namespace", "force_promote"]),
    ("search", ["self", "query", "top_k", "namespace"]),
    ("search_vector", ["self", "query", "top_k"]),
    ("query_cypher", ["self", "cypher"]),
    ("delete_namespace", ["self", "namespace"]),
    ("register_entity_type", ["self", "name", "description", "parent", "attributes"]),
    ("list_entity_types", ["self"]),
    ("get_entity_type", ["self", "name"]),
    ("delete_entity_type", ["self", "name"]),
    ("register_edge_type", ["self", "name", "source_types", "target_types", "symmetry"]),
    ("list_edge_types", ["self"]),
    ("get_edge_type", ["self", "name"]),
    ("delete_edge_type", ["self", "name"]),
    ("create_hyperedge", ["self", "node_ids", "hyperedge_type", "name"]),
    ("health", ["self"]),
    ("stats", ["self"]),
    ("trigger_dream", ["self"]),
    ("rebuild_index", ["self"]),
]

# 设计 §3 的默认值（1:1 复刻 shm/client.py 真值）。
EXPECTED_DEFAULTS = {
    "add_sensory": {"source": "user", "namespace": ""},
    "add_episode": {"source": "user", "namespace": "", "force_promote": False},
    "search": {"top_k": 5, "namespace": ""},
    "search_vector": {"top_k": 10},
    "register_entity_type": {"description": "", "parent": None, "attributes": None},
    "register_edge_type": {"source_types": None, "target_types": None, "symmetry": False},
    "create_hyperedge": {"hyperedge_type": "episode", "name": ""},
}


class _RecordingTransport:
    """fake transport：捕获 (method, path, data)，返回 canned 响应。"""

    def __init__(self, responses=None):
        self.calls = []
        self.responses = responses or {}

    def __call__(self, method, path, data=None):
        self.calls.append((method, path, data))
        return self.responses.get(path, {})


def _client_with(responses=None):
    c = SHMClient()
    t = _RecordingTransport(responses)
    c._request = t  # 缝替换：绕过 urllib.urlopen，零 socket。
    return c, t


class TestSignatures(unittest.TestCase):
    def test_exactly_19_methods(self):
        # 公开方法（不含下划线私有）恰为 19。
        methods = sorted(
            m for m in SHMClient.__dict__
            if not m.startswith("_") and callable(getattr(SHMClient, m))
        )
        golden_names = sorted(m for m, _ in GOLDEN_METHODS)
        self.assertEqual(methods, golden_names)

    def test_param_names_include_self(self):
        for name, params in GOLDEN_METHODS:
            sig = inspect.signature(getattr(SHMClient, name))
            got = [p.name for p in sig.parameters.values()]
            self.assertEqual(got, params, f"{name} 参数名列表（含 self）不符")

    def test_defaults(self):
        for name, defaults in EXPECTED_DEFAULTS.items():
            sig = inspect.signature(getattr(SHMClient, name))
            for pname, expected in defaults.items():
                p = sig.parameters[pname]
                self.assertEqual(p.default, expected, f"{name}.{pname} 默认值不符")

    def test_init_defaults(self):
        c = SHMClient()
        self.assertEqual(c.base_url, "http://127.0.0.1:8000")
        self.assertEqual(c.timeout, 30)
        # rstrip("/")
        c2 = SHMClient(base_url="http://x:9/", timeout=5)
        self.assertEqual(c2.base_url, "http://x:9")
        self.assertEqual(c2.timeout, 5)


class TestDriftShapes(unittest.TestCase):
    def test_drift01_search_vector_sends_top_k(self):
        c, t = _client_with()
        c.search_vector("q")
        _, path, data = t.calls[0]
        self.assertEqual(path, "/search/vector")
        self.assertEqual(set(data), {"query", "top_k"})
        self.assertEqual(data["top_k"], 10)
        self.assertNotIn("limit", data)

    def test_drift02_query_cypher_reads_results_not_rows(self):
        # 返回 rows → 方法返回 []（API 返 rows 时 SDK 拿不到）。
        c, t = _client_with({"/query": {"rows": [{"a": 1}]}})
        self.assertEqual(c.query_cypher("MATCH (n) RETURN n"), [])
        # 返回 results → 返回 results。
        c2, _ = _client_with({"/query": {"results": [{"a": 2}]}})
        self.assertEqual(c2.query_cypher("x"), [{"a": 2}])

    def test_drift03_create_hyperedge_sends_node_ids_type_name(self):
        c, t = _client_with()
        c.create_hyperedge(["n1", "n2"])
        _, path, data = t.calls[0]
        self.assertEqual(path, "/hyperedges")
        self.assertEqual(set(data), {"node_ids", "type", "name"})
        self.assertEqual(data["type"], "episode")
        self.assertNotIn("member_ids", data)

    def test_drift04_episode_sensory_no_extra_keys(self):
        c, t = _client_with()
        c.add_sensory("s")
        _, _, d1 = t.calls[0]
        self.assertEqual(set(d1), {"content", "source", "namespace"})
        c.add_episode("e")
        _, _, d2 = t.calls[1]
        self.assertEqual(set(d2), {"content", "source", "namespace", "force_promote"})
        for bad in ("source_type", "metadata", "visibility"):
            self.assertNotIn(bad, d1)
            self.assertNotIn(bad, d2)

    def test_drift05_search_default_top_k_5(self):
        c, t = _client_with()
        c.search("q")
        _, _, data = t.calls[0]
        self.assertEqual(data["top_k"], 5)

    def test_drift06_trigger_dream_no_notify_method(self):
        # 无 /dream/notify 方法。
        self.assertFalse(hasattr(SHMClient, "notify_dream"))
        self.assertFalse(any("notify" in m for m in SHMClient.__dict__))
        c, t = _client_with()
        c.trigger_dream()
        method, path, data = t.calls[0]
        self.assertEqual(method, "POST")
        self.assertEqual(path, "/memories/dream/trigger")
        self.assertEqual(data, {})

    def test_drift10_stats_is_health_stats_fallback(self):
        # health 有 stats → 返回 stats 值。
        c, _ = _client_with({"/health": {"status": "ok", "stats": {"node_count": 7}}})
        self.assertEqual(c.stats(), {"node_count": 7})
        # 无 stats 键 → 返回整个 health。
        c2, _ = _client_with({"/health": {"status": "ok"}})
        self.assertEqual(c2.stats(), {"status": "ok"})

    def test_json_body_serialization(self):
        # 非 ASCII 中文经 json.dumps 原样（无 ensure_ascii 强制转义）。
        c, t = _client_with()
        c.add_sensory("今天天气")
        _, _, data = t.calls[0]
        self.assertEqual(data["content"], "今天天气")


if __name__ == "__main__":
    unittest.main()
