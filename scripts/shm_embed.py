#!/usr/bin/env python3
"""shm-embed sidecar：本地 embedding HTTP 服务（TASK-20261228-08 / SDD-002 R2-01）。

纯 stdlib `http.server`（单线程串行，模型非线程安全），只 bind loopback。

    POST /embed  {"texts": ["...", ...]} -> 200 {"vectors": [[f32 x 512], ...]}
    POST /rerank {"query": "...", "documents": ["...", ...]} -> 200 {"scores": [f, ...]}
                 （需 `--reranker <模型>`；未启用或加载失败 → 503，不影响 /embed）
    GET  /health -> 200 {"status":"ok","model":...,"dimension":512,"loaded":true}
                 -> 503 {"status":"error","loaded":false}（编码器未加载）

契约（design §3）：
- 只接受 127.0.0.1 / ::1 / localhost；`--host` 给非 loopback 直接拒绝启动。
- 输出防御校验（不重算）：shape[-1]==512、全部分量 is_finite、范数 ≈1（容差 1e-3），
  违反 → 500 `{"detail": "encoder produced invalid vector"}`。
- Tier2 加载失败 → 503 fail-closed（不落 384d 的 TfidfEncoder）。
- 错误体形状 `{"detail": str}`。

真模型（bge-m3）需要 python3.12 + torch/sentence_transformers/onnxruntime；
本文件本身不 import torch —— `import embedding.encoder` 只在 `build_encoder` 内懒加载。
"""
from __future__ import annotations

import argparse
import json
import math
import os
import signal
import sys
import traceback
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, Callable, Optional, Sequence

DIMENSION = 512
NORM_TOL = 1e-3
DEFAULT_MODEL = "BAAI/bge-m3"
DEFAULT_PORT = 18091
DEFAULT_BATCH_LIMIT = 64
DEFAULT_MAX_BODY = 1024 * 1024
DEFAULT_MAX_TEXT_CHARS = 8192
DEFAULT_PYTHON_REPO = "/home/user/self-evolving-hypergraph-memory"
POST_PATHS = ("/embed", "/rerank")
LOOPBACK_HOSTS = {"127.0.0.1", "localhost", "::1"}


def is_loopback_host(host: str) -> bool:
    return host in LOOPBACK_HOSTS


def resolve_python_repo(explicit: Optional[str]) -> str:
    if explicit:
        return explicit
    env = os.environ.get("SHM_PYTHON_REPO")
    if env:
        return env
    return DEFAULT_PYTHON_REPO


class EmbedConfig:
    """sidecar 运行参数（encoder 加载 + 限额）。"""

    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = DEFAULT_PORT,
        model: str = DEFAULT_MODEL,
        device: str = "cpu",
        python_repo: Optional[str] = None,
        batch_limit: int = DEFAULT_BATCH_LIMIT,
        max_body: int = DEFAULT_MAX_BODY,
        max_text_chars: int = DEFAULT_MAX_TEXT_CHARS,
        reranker: str = "",
    ) -> None:
        self.host = host
        self.port = int(port)
        self.model = model
        self.device = device
        self.python_repo = resolve_python_repo(python_repo)
        self.batch_limit = int(batch_limit)
        self.max_body = int(max_body)
        self.max_text_chars = int(max_text_chars)
        self.reranker = reranker


def build_encoder(cfg: EmbedConfig) -> Any:
    """构造 encoder（懒加载 embedding.encoder）。

    返回的对象需提供 `.load()` 与 `.embed_batch(texts)`；测试通过 monkeypatch 本函数
    注入 fake encoder，因此被 verify.sh（python3.14，无 torch）收的测试不 import torch。
    """
    repo = cfg.python_repo
    if repo and repo not in sys.path:
        sys.path.insert(0, repo)
    from embedding.encoder import create_encoder  # noqa: PLC0415 — 懒加载，见上

    encoder = create_encoder(
        model_name=cfg.model, device=cfg.device, prefer_cloud=False
    )
    encoder.load()
    return encoder


def build_reranker(cfg: EmbedConfig) -> Any:
    """加载 CrossEncoder（懒加载，只读本地缓存）；返回对象需提供 `.predict(pairs)`。"""
    os.environ.setdefault("HF_HUB_OFFLINE", "1")
    import torch  # noqa: PLC0415
    from sentence_transformers import CrossEncoder  # noqa: PLC0415

    kwargs = {"torch_dtype": torch.float16} if cfg.device.startswith("cuda") else {}
    model = CrossEncoder(
        cfg.reranker, device=cfg.device, max_length=512, model_kwargs=kwargs
    )
    model.predict([("warmup", "warmup")], show_progress_bar=False)
    return model


class EmbedApp:
    """sidecar 状态：编码器 + 配置 + 加载状态。"""

    def __init__(
        self,
        cfg: EmbedConfig,
        encoder: Any = None,
        load_error: Optional[str] = None,
        reranker: Any = None,
    ) -> None:
        self.cfg = cfg
        self.encoder = encoder
        self.load_error = load_error
        self.reranker = reranker

    @property
    def loaded(self) -> bool:
        return self.encoder is not None

    def health_payload(self) -> dict:
        if self.loaded:
            payload = {
                "status": "ok",
                "model": self.cfg.model,
                "dimension": DIMENSION,
                "loaded": True,
            }
            if self.cfg.reranker:
                payload["reranker_loaded"] = self.reranker is not None
            return payload
        return {"status": "error", "loaded": False, "detail": self.load_error or "encoder not loaded"}

    def embed(self, texts: Sequence[str]) -> list:
        """调用编码器并把结果规整成 list[list[float]]（不做重归一，只校验）。"""
        if self.encoder is None:
            raise SidecarUnavailable(self.load_error or "encoder not loaded")
        raw = self.encoder.embed_batch(list(texts))
        return normalize_and_validate_vectors(raw)


    def rerank(self, query: str, documents: Sequence[str]) -> list:
        """逐条给 (query, document) 打相关性分；顺序与 documents 一致。"""
        if self.reranker is None:
            raise SidecarUnavailable("reranker not loaded")
        if not documents:
            return []
        raw = self.reranker.predict(
            [(query, d) for d in documents], show_progress_bar=False
        )
        scores = [float(s) for s in raw]
        if len(scores) != len(documents) or not all(math.isfinite(s) for s in scores):
            raise ValueError("reranker produced invalid scores")
        return scores


class SidecarUnavailable(Exception):
    """encoder 未加载（Tier2 失败）→ 503 fail-closed。"""


class InvalidVector(Exception):
    """encoder 输出违反 512d / 有限 / 单位范数契约 → 500。"""


def normalize_and_validate_vectors(raw: Any) -> list:
    """把 encoder 输出转成 JSON 可序列化的 list[list[float]] 并做防御校验。"""
    rows = []
    for row in raw:
        rows.append(row)
    out: list = []
    for row in rows:
        try:
            vals = [float(x) for x in row]
        except TypeError as exc:  # 标量/非可迭代
            raise InvalidVector(f"vector row is not iterable: {exc}") from exc
        if len(vals) != DIMENSION:
            raise InvalidVector(f"expected dimension {DIMENSION}, got {len(vals)}")
        for v in vals:
            if not math.isfinite(v):
                raise InvalidVector("vector contains non-finite component")
        norm = math.sqrt(sum(v * v for v in vals))
        if abs(norm - 1.0) > NORM_TOL:
            raise InvalidVector(f"vector norm {norm:.6f} is not ~1.0")
        out.append(vals)
    return out


class EmbedHandler(BaseHTTPRequestHandler):
    server_version = "shm-embed/1.0"
    protocol_version = "HTTP/1.1"

    @property
    def app(self) -> EmbedApp:
        return self.server.app  # type: ignore[attr-defined]

    # --- 响应工具 ---------------------------------------------------------
    def _send_json(self, code: int, payload: dict, extra_headers: Optional[dict] = None) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        for k, v in (extra_headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _send_detail(self, code: int, detail: str, extra_headers: Optional[dict] = None) -> None:
        self._send_json(code, {"detail": detail}, extra_headers)

    def log_message(self, fmt: str, *args: Any) -> None:  # 静默访问日志（避免污染 stderr）
        return

    # --- 路由 -------------------------------------------------------------
    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/health":
            payload = self.app.health_payload()
            code = 200 if self.app.loaded else 503
            self._send_json(code, payload)
            return
        if self.path in POST_PATHS:
            self._send_detail(405, "method not allowed", {"Allow": "POST"})
            return
        self._send_detail(404, "not found")

    def do_POST(self) -> None:  # noqa: N802
        if self.path not in POST_PATHS:
            self._send_detail(404, "not found")
            return
        cfg = self.app.cfg
        raw_len = self.headers.get("Content-Length")
        if raw_len is None:
            self._send_detail(400, "missing Content-Length")
            return
        try:
            length = int(raw_len)
        except ValueError:
            self._send_detail(400, "invalid Content-Length")
            return
        if length < 0 or length > cfg.max_body:
            # 不读超大 body，避免内存放大
            self.close_connection = True
            self._send_detail(413, f"body exceeds limit {cfg.max_body}")
            return
        body = self.rfile.read(length) if length else b""
        try:
            payload = json.loads(body.decode("utf-8"))
        except Exception:
            self._send_detail(400, "invalid JSON")
            return
        if not isinstance(payload, dict):
            self._send_detail(400, "request body must be a JSON object")
            return
        if self.path == "/rerank":
            self._rerank(payload)
            return
        texts = payload.get("texts")
        if "texts" not in payload:
            self._send_detail(400, "missing field: texts")
            return
        if not isinstance(texts, list) or any(not isinstance(t, str) for t in texts):
            self._send_detail(400, "texts must be a list of strings")
            return
        if len(texts) > cfg.batch_limit:
            self._send_detail(413, f"batch exceeds limit {cfg.batch_limit}")
            return
        for t in texts:
            if len(t) > cfg.max_text_chars:
                self._send_detail(413, f"text exceeds limit {cfg.max_text_chars} chars")
                return
        try:
            vectors = self.app.embed(texts)
        except SidecarUnavailable as exc:
            self._send_detail(503, str(exc))
            return
        except InvalidVector as exc:
            self._send_detail(500, f"encoder produced invalid vector: {exc}")
            return
        except Exception:
            traceback.print_exc(file=sys.stderr)
            self._send_detail(500, "encoder failed")
            return
        self._send_json(200, {"vectors": vectors})

    def _rerank(self, payload: dict) -> None:
        cfg = self.app.cfg
        query, docs = payload.get("query"), payload.get("documents")
        if not isinstance(query, str):
            self._send_detail(400, "query must be a string")
            return
        if not isinstance(docs, list) or any(not isinstance(d, str) for d in docs):
            self._send_detail(400, "documents must be a list of strings")
            return
        if len(docs) > cfg.batch_limit:
            self._send_detail(413, f"batch exceeds limit {cfg.batch_limit}")
            return
        if any(len(t) > cfg.max_text_chars for t in [query, *docs]):
            self._send_detail(413, f"text exceeds limit {cfg.max_text_chars} chars")
            return
        try:
            scores = self.app.rerank(query, docs)
        except SidecarUnavailable as exc:
            self._send_detail(503, str(exc))
            return
        except Exception:
            traceback.print_exc(file=sys.stderr)
            self._send_detail(500, "reranker failed")
            return
        self._send_json(200, {"scores": scores})

    def _method_not_allowed_or_404(self) -> None:
        if self.path in POST_PATHS:
            self._send_detail(405, "method not allowed", {"Allow": "POST"})
        elif self.path == "/health":
            self._send_detail(405, "method not allowed", {"Allow": "GET"})
        else:
            self._send_detail(404, "not found")

    def do_PUT(self) -> None:  # noqa: N802
        self._method_not_allowed_or_404()

    def do_DELETE(self) -> None:  # noqa: N802
        self._method_not_allowed_or_404()

    def do_PATCH(self) -> None:  # noqa: N802
        self._method_not_allowed_or_404()

    def do_HEAD(self) -> None:  # noqa: N802
        self._send_detail(405, "method not allowed", {"Allow": "GET, POST"})


def make_server(host: str, port: int, app: EmbedApp) -> HTTPServer:
    """构造单线程 HTTPServer（串行处理，模型非线程安全）。"""
    if not is_loopback_host(host):
        raise ValueError(f"refusing to bind non-loopback host: {host!r}")
    server = HTTPServer((host, port), EmbedHandler)
    server.app = app  # type: ignore[attr-defined]
    return server


def make_app(
    cfg: EmbedConfig,
    encoder_factory: Optional[Callable[[EmbedConfig], Any]] = None,
    reranker_factory: Optional[Callable[[EmbedConfig], Any]] = None,
) -> EmbedApp:
    """加载 encoder；Tier2 失败走 fail-closed（app 处于未加载态 → 503）。"""
    factory = encoder_factory or build_encoder
    try:
        encoder = factory(cfg)
    except Exception as exc:  # noqa: BLE001 — 加载失败由 sidecar 显式 503 暴露
        traceback.print_exc(file=sys.stderr)
        return EmbedApp(cfg, None, f"encoder load failed: {exc}")
    reranker = None
    if cfg.reranker:
        try:
            reranker = (reranker_factory or build_reranker)(cfg)
        except Exception:  # noqa: BLE001 — 重排是可选能力，失败不影响 /embed
            traceback.print_exc(file=sys.stderr)
    return EmbedApp(cfg, encoder, reranker=reranker)


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="shm-embed sidecar（本地 embedding HTTP 服务）")
    p.add_argument("--host", default="127.0.0.1", help="bind host（仅 loopback 允许）")
    p.add_argument("--port", type=int, default=DEFAULT_PORT)
    p.add_argument("--model", default=DEFAULT_MODEL)
    p.add_argument("--device", default="cpu")
    p.add_argument("--python-repo", default=None, help="含 embedding.encoder 的 Python 仓")
    p.add_argument("--batch-limit", type=int, default=DEFAULT_BATCH_LIMIT)
    p.add_argument("--max-body", type=int, default=DEFAULT_MAX_BODY)
    p.add_argument("--max-text-chars", type=int, default=DEFAULT_MAX_TEXT_CHARS)
    p.add_argument("--reranker", default="", help="重排模型（空 = 不启用 /rerank）")
    return p


def config_from_args(args: argparse.Namespace) -> EmbedConfig:
    return EmbedConfig(
        host=args.host,
        port=args.port,
        model=args.model,
        device=args.device,
        python_repo=args.python_repo,
        batch_limit=args.batch_limit,
        max_body=args.max_body,
        max_text_chars=args.max_text_chars,
        reranker=args.reranker,
    )


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    if not is_loopback_host(args.host):
        print(
            f"shm-embed: refusing to bind non-loopback host {args.host!r}; use 127.0.0.1",
            file=sys.stderr,
        )
        return 2
    cfg = config_from_args(args)

    # 启动自检：能否 import embedding.encoder（缺真模型环境 → 明确报错非零退出）
    repo = cfg.python_repo
    if repo and repo not in sys.path:
        sys.path.insert(0, repo)
    try:
        import embedding.encoder  # noqa: F401, PLC0415
    except Exception as exc:  # noqa: BLE001
        print(
            "shm-embed: cannot import embedding.encoder "
            f"(python_repo={repo!r}): {exc}\n"
            "hint: 用 /home/user/.local/bin/python3.12 启动并确认 --python-repo 指对",
            file=sys.stderr,
        )
        return 2

    app = make_app(cfg)
    if not app.loaded:
        print(f"shm-embed: encoder unavailable, serving 503: {app.load_error}", file=sys.stderr)
    try:
        server = make_server(cfg.host, cfg.port, app)
    except OSError as exc:
        print(f"shm-embed: cannot bind {cfg.host}:{cfg.port}: {exc}", file=sys.stderr)
        return 2

    def _shutdown(signum: int, _frame: Any) -> None:
        # 在另一线程里 shutdown，避免 serve_forever 内自锁
        import threading

        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)
    print(
        f"shm-embed: listening on http://{cfg.host}:{cfg.port} model={cfg.model} loaded={app.loaded}",
        flush=True,
    )
    try:
        server.serve_forever()
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
