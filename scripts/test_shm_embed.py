#!/usr/bin/env python3
"""shm_embed.py 的 hermetic unittest（TASK-20261228-08 / design §5 断言 #1–#12）。

不 import torch / sentence_transformers / onnxruntime：编码器通过 `build_encoder`
注入点换成 fake（脚本本身也是懒加载 embedding.encoder）。

被 `./verify.sh all` 的 `python3 -m unittest discover -s scripts` 收。
"""
from __future__ import annotations

import importlib.util
import json
import math
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, List

SCRIPT = Path(__file__).resolve().parent / "shm_embed.py"
_spec = importlib.util.spec_from_file_location("shm_embed", SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)

GOLDEN = Path(__file__).resolve().parent.parent / "golden" / "embed_golden.json"


def _unit_vec(seed: int, dim: int = mod.DIMENSION) -> List[float]:
    raw = [((seed * 31 + i * 17) % 97) + 1.0 for i in range(dim)]
    norm = math.sqrt(sum(v * v for v in raw))
    return [v / norm for v in raw]


class FakeEncoder:
    """记录收到的 texts 并按规则产出向量。"""

    def __init__(self, mode: str = "ok") -> None:
        self.mode = mode
        self.seen: List[List[str]] = []

    def embed_batch(self, texts: List[str]) -> Any:
        self.seen.append(list(texts))
        if self.mode == "raise":
            raise RuntimeError("boom tier2 failed")
        n = len(texts)
        if self.mode == "dim384":
            return [_unit_vec(i, 384) for i in range(n)]
        if self.mode == "nan":
            v = _unit_vec(0)
            v[3] = float("nan")
            return [v for _ in range(n)]
        if self.mode == "badnorm":
            return [[2.0] + [0.0] * (mod.DIMENSION - 1) for _ in range(n)]
        return [_unit_vec(i + 1) for i in range(n)]


def _httpserver(app: mod.EmbedApp):
    server = mod.make_server("127.0.0.1", 0, app)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    return server


class _Client:
    def __init__(self, server) -> None:
        host, port = server.server_address[:2]
        self.base = f"http://{host}:{port}"

    def post_raw(self, path: str, body: bytes, headers: dict | None = None):
        req = urllib.request.Request(self.base + path, data=body, method="POST")
        for k, v in (headers or {}).items():
            req.add_header(k, v)
        return self._do(req)

    def post_json(self, path: str, payload: Any):
        return self.post_raw(
            path, json.dumps(payload).encode("utf-8"), {"Content-Type": "application/json"}
        )

    def request(self, path: str, method: str = "GET"):
        req = urllib.request.Request(self.base + path, method=method)
        return self._do(req)

    @staticmethod
    def _do(req):
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw = resp.read()
                return resp.status, json.loads(raw.decode("utf-8")) if raw else None
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            payload = json.loads(raw.decode("utf-8")) if raw else None
            return exc.code, payload


class FakeReranker:
    def __init__(self, scores) -> None:
        self.scores = scores
        self.seen: List[Any] = []

    def predict(self, pairs, show_progress_bar=True):
        self.seen.append(list(pairs))
        if self.scores is None:
            raise RuntimeError("cuda out of memory")
        return self.scores


class ShmRerankTest(unittest.TestCase):
    def _call(self, reranker, payload):
        cfg = mod.EmbedConfig(batch_limit=3, max_text_chars=64, reranker="fake")
        server = _httpserver(mod.EmbedApp(cfg, FakeEncoder(), reranker=reranker))
        try:
            client = _Client(server)
            code, body = client.post_json("/rerank", payload)
            # 重排无论成败，/embed 都要照常可用
            self.assertEqual(client.post_json("/embed", {"texts": ["a"]})[0], 200)
            return code, body
        finally:
            server.shutdown()
            server.server_close()

    def test_scores_keep_document_order(self) -> None:
        rr = FakeReranker([0.1, 0.9])
        code, body = self._call(rr, {"query": "q", "documents": ["a", "b"]})
        self.assertEqual((code, body), (200, {"scores": [0.1, 0.9]}))
        self.assertEqual(rr.seen, [[("q", "a"), ("q", "b")]])

    def test_not_loaded_is_503(self) -> None:
        self.assertEqual(self._call(None, {"query": "q", "documents": ["a"]})[0], 503)

    def test_failures_are_500(self) -> None:
        for scores in (None, [0.1], [0.1, float("nan")]):
            code, _ = self._call(
                FakeReranker(scores), {"query": "q", "documents": ["a", "b"]}
            )
            self.assertEqual(code, 500)

    def test_bad_input(self) -> None:
        rr = FakeReranker([1.0])
        self.assertEqual(self._call(rr, {"documents": ["a"]})[0], 400)
        self.assertEqual(self._call(rr, {"query": "q", "documents": "a"})[0], 400)
        self.assertEqual(self._call(rr, {"query": "q", "documents": ["a"] * 4})[0], 413)
        self.assertEqual(self._call(rr, {"query": "q", "documents": ["a" * 65]})[0], 413)
        self.assertEqual(rr.seen, [])

    def test_load_failure_keeps_embed(self) -> None:
        def boom(_cfg):
            raise RuntimeError("no model")

        app = mod.make_app(
            mod.EmbedConfig(reranker="x"), lambda _c: FakeEncoder(), boom
        )
        self.assertTrue(app.loaded)
        self.assertFalse(app.health_payload()["reranker_loaded"])


class ShmEmbedProtocolTest(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = mod.EmbedConfig(batch_limit=3, max_body=2048, max_text_chars=64)
        self.enc = FakeEncoder()
        self.app = mod.EmbedApp(self.cfg, self.enc)
        self.server = _httpserver(self.app)
        self.client = _Client(self.server)

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    # #1 契约形状
    def test_embed_shape(self) -> None:
        code, body = self.client.post_json("/embed", {"texts": ["a", "b"]})
        self.assertEqual(code, 200)
        self.assertEqual(len(body["vectors"]), 2)
        for vec in body["vectors"]:
            self.assertEqual(len(vec), 512)
            self.assertIsInstance(vec[0], float)

    # #2 空 texts
    def test_embed_empty_texts(self) -> None:
        code, body = self.client.post_json("/embed", {"texts": []})
        self.assertEqual(code, 200)
        self.assertEqual(body, {"vectors": []})

    # #3 非法 JSON
    def test_invalid_json(self) -> None:
        code, body = self.client.post_raw("/embed", b"{not json")
        self.assertEqual(code, 400)
        self.assertIn("detail", body)

    # #4 缺字段 / 类型错
    def test_texts_field_validation(self) -> None:
        self.assertEqual(self.client.post_json("/embed", {})[0], 400)
        self.assertEqual(self.client.post_json("/embed", {"texts": "abc"})[0], 400)
        self.assertEqual(self.client.post_json("/embed", {"texts": [1, 2]})[0], 400)
        self.assertEqual(self.client.post_json("/embed", ["a"])[0], 400)

    # #5 批量上限
    def test_batch_limit(self) -> None:
        code, body = self.client.post_json("/embed", {"texts": ["a", "b", "c", "d"]})
        self.assertEqual(code, 413)
        self.assertIn("detail", body)

    # body 上限 / 单条文本上限
    def test_body_and_text_limits(self) -> None:
        big = b'{"texts":["' + b"a" * 4096 + b'"]}'
        self.assertEqual(self.client.post_raw("/embed", big)[0], 413)
        self.assertEqual(self.client.post_json("/embed", {"texts": ["x" * 100]})[0], 413)

    # #6 方法 / 路径
    def test_method_and_path(self) -> None:
        self.assertEqual(self.client.request("/embed", method="GET")[0], 405)
        self.assertEqual(self.client.request("/embed", method="PUT")[0], 405)
        self.assertEqual(self.client.request("/nope", method="GET")[0], 404)
        self.assertEqual(self.client.post_json("/nope", {})[0], 404)

    # #7 encoder 未加载 → 503 fail-closed（不落 384d）
    def test_unloaded_fail_closed(self) -> None:
        cfg = mod.EmbedConfig()
        app = mod.EmbedApp(cfg, None, "encoder load failed: tier2 down")
        server = _httpserver(app)
        try:
            c = _Client(server)
            self.assertEqual(c.request("/health")[0], 503)
            code, body = c.post_json("/embed", {"texts": ["a"]})
            self.assertEqual(code, 503)
            self.assertIn("detail", body)
        finally:
            server.shutdown()
            server.server_close()

    # #7b make_app 在 encoder 工厂抛错时不崩，返回未加载 app
    def test_make_app_factory_failure(self) -> None:
        def boom(cfg):
            raise RuntimeError("tier2 down")

        app = mod.make_app(mod.EmbedConfig(), encoder_factory=boom)
        self.assertFalse(app.loaded)
        self.assertIn("tier2 down", app.load_error or "")

    # #8 输出防御校验：384d / NaN / 范数≠1 → 500
    def test_invalid_vectors_500(self) -> None:
        for mode in ("dim384", "nan", "badnorm"):
            with self.subTest(mode=mode):
                self.app.encoder = FakeEncoder(mode)
                code, body = self.client.post_json("/embed", {"texts": ["a"]})
                self.assertEqual(code, 500)
                self.assertIn("invalid vector", body["detail"])

    # encoder 抛异常 → 500
    def test_encoder_exception_500(self) -> None:
        self.app.encoder = FakeEncoder("raise")
        self.assertEqual(self.client.post_json("/embed", {"texts": ["a"]})[0], 500)

    # #9 非 loopback host 拒启
    def test_non_loopback_refused(self) -> None:
        self.assertEqual(mod.main(["--host", "0.0.0.0"]), 2)
        self.assertEqual(mod.main(["--host", "192.168.1.10"]), 2)
        with self.assertRaises(ValueError):
            mod.make_server("0.0.0.0", 0, self.app)
        # 允许 loopback 的判定
        self.assertTrue(mod.is_loopback_host("127.0.0.1"))
        self.assertFalse(mod.is_loopback_host("0.0.0.0"))

    # #10 透传：texts 逐条同序到达 encoder
    def test_texts_passthrough(self) -> None:
        texts = ["第一条", "second", "  spaced  "]
        code, _ = self.client.post_json("/embed", {"texts": texts})
        self.assertEqual(code, 200)
        self.assertEqual(self.enc.seen[-1], texts)

    # /health 正常形状
    def test_health_ok(self) -> None:
        code, body = self.client.request("/health")
        self.assertEqual(code, 200)
        self.assertEqual(body["status"], "ok")
        self.assertEqual(body["dimension"], 512)
        self.assertTrue(body["loaded"])
        self.assertEqual(body["model"], self.cfg.model)

    # #12 启动自检：import embedding.encoder 失败 → 非零退出
    def test_startup_import_failure(self) -> None:
        rc = mod.main(["--python-repo", "/nonexistent-shm-python-repo-xyz"])
        self.assertNotEqual(rc, 0)


class EmbedGoldenTest(unittest.TestCase):
    """#11 golden 结构校验；缺 golden 时 skip（verify.sh 环境无真模型）。"""

    def test_golden_schema(self) -> None:
        if not GOLDEN.exists():
            self.skipTest(f"golden 不存在（需 python3.12 + bge-m3 跑 capture_embed_golden.py）: {GOLDEN}")
        data = json.loads(GOLDEN.read_text(encoding="utf-8"))
        self.assertIsNone(data.get("captured_at"))
        self.assertEqual(data.get("dimension"), 512)
        texts = data["texts"]
        vectors = data["vectors"]
        self.assertGreater(len(texts), 0)
        self.assertEqual(len(texts), len(vectors))
        for vec in vectors:
            self.assertEqual(len(vec), 512)
            for v in vec:
                self.assertTrue(math.isfinite(v))
            norm = math.sqrt(sum(v * v for v in vec))
            self.assertAlmostEqual(norm, 1.0, delta=1e-3)


if __name__ == "__main__":
    unittest.main()
