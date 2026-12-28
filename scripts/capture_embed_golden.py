#!/usr/bin/env python3
"""录制 golden/embed_golden.json（TASK-20261228-08 / design §3.5）。

用真模型（python3.12 + bge-m3）跑两次同输入：
  1) 直接调 embedding.encoder（TextEncoder.embed_batch）
  2) 起 scripts/shm_embed.py sidecar 子进程，POST /embed
断言两边逐位 ≤1e-6、512d、范数 ≈1，然后写出 golden（**不含时间戳/模型版本**，重跑逐字节一致）。

用法（必须 python3.12，系统 python3 无 torch）：
    python3.12 scripts/capture_embed_golden.py \
        --python-repo /home/user/self-evolving-hypergraph-memory

模型加载失败时：默认非零退出（不伪造数字）；加 `--not-captured-reason "..."` 可写显式
not_captured 记录（仍非零退出）。
"""
from __future__ import annotations

import argparse
import json
import math
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import List, Optional, Sequence

DIMENSION = 512
TOL = 1e-6
DEFAULT_REPO = "/home/user/self-evolving-hypergraph-memory"
GOLDEN_REL = Path("golden") / "embed_golden.json"

# 固定输入（不含随机/时间）：中英混合、含空格与标点
TEXTS: List[str] = [
    "SHM 是一个自演化超图记忆系统。",
    "The quick brown fox jumps over the lazy dog.",
    "向量检索 top-k 与 BM25 融合。",
    "  leading and trailing spaces  ",
]


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _http_json(url: str, payload: Optional[dict] = None, timeout: float = 10.0):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def _wait_health(base: str, proc: subprocess.Popen, timeout: float = 300.0) -> dict:
    deadline = time.time() + timeout
    last_err: Optional[str] = None
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"sidecar 提前退出 rc={proc.returncode}")
        try:
            status, body = _http_json(base + "/health", timeout=2.0)
            return {"status": status, **body}
        except urllib.error.HTTPError as exc:
            # 503 = encoder 未加载 → fail-closed，继续等到超时（或直接判失败）
            body = json.loads(exc.read().decode("utf-8")) if exc.fp else {}
            if exc.code == 503:
                raise RuntimeError(f"sidecar 503（encoder 未加载）: {body}")
            last_err = f"HTTP {exc.code}"
        except Exception as exc:  # noqa: BLE001
            last_err = str(exc)
        time.sleep(1.0)
    raise RuntimeError(f"sidecar 未在 {timeout}s 内就绪: {last_err}")


def capture(python_repo: str, model: str, device: str, max_new_tokens: int = 0) -> dict:
    repo = python_repo
    if repo not in sys.path:
        sys.path.insert(0, repo)
    from embedding.encoder import create_encoder  # noqa: PLC0415

    encoder = create_encoder(model_name=model, device=device, prefer_cloud=False)
    encoder.load()
    direct_raw = encoder.embed_batch(list(TEXTS))
    direct = [[float(x) for x in row] for row in direct_raw]
    assert len(direct) == len(TEXTS), "direct 编码条数不符"
    assert all(len(v) == DIMENSION for v in direct), "direct 维度不符"

    script = Path(__file__).resolve().parent / "shm_embed.py"
    port = _free_port()
    env = dict(os.environ, TRANSFORMERS_OFFLINE="1", HF_HUB_OFFLINE="1")
    proc = subprocess.Popen(
        [
            sys.executable,
            str(script),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--model",
            model,
            "--device",
            device,
            "--python-repo",
            repo,
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        base = f"http://127.0.0.1:{port}"
        health = _wait_health(base, proc)
        if health.get("status") != "ok":
            raise RuntimeError(f"sidecar health 异常: {health}")
        status, body = _http_json(base + "/embed", {"texts": list(TEXTS)})
        if status != 200:
            raise RuntimeError(f"sidecar /embed 返回 {status}: {body}")
        sidecar = [[float(x) for x in row] for row in body["vectors"]]
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()

    assert len(sidecar) == len(TEXTS), "sidecar 编码条数不符"
    max_diff = 0.0
    for i, (d, s) in enumerate(zip(direct, sidecar)):
        assert len(s) == DIMENSION, f"sidecar 第 {i} 条维度 {len(s)} != 512"
        for a, b in zip(d, s):
            diff = abs(a - b)
            if diff > max_diff:
                max_diff = diff
        norm = math.sqrt(sum(v * v for v in s))
        assert abs(norm - 1.0) <= 1e-3, f"sidecar 第 {i} 条范数 {norm} 非 ~1"
    if max_diff > TOL:
        raise RuntimeError(f"direct vs sidecar 最大差 {max_diff:.3e} > {TOL}")

    return {
        "schema_version": 1,
        "captured_at": None,
        "model_name": model,
        "dimension": DIMENSION,
        "texts": list(TEXTS),
        "vectors": sidecar,
        "max_abs_diff": max_diff,
    }


def main(argv: Optional[Sequence[str]] = None) -> int:
    p = argparse.ArgumentParser(description="录制 golden/embed_golden.json（真模型）")
    p.add_argument("--python-repo", default=DEFAULT_REPO)
    p.add_argument("--model", default="BAAI/bge-m3")
    p.add_argument("--device", default="cpu")
    p.add_argument("--out", default=None, help="输出路径（默认 <repo>/golden/embed_golden.json）")
    p.add_argument("--not-captured-reason", default=None)
    args = p.parse_args(argv)

    out = Path(args.out) if args.out else (Path(__file__).resolve().parent.parent / GOLDEN_REL)
    try:
        golden = capture(args.python_repo, args.model, args.device)
    except Exception as exc:  # noqa: BLE001
        print(f"capture_embed_golden: 失败: {exc}", file=sys.stderr)
        if args.not_captured_reason:
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "captured_at": None,
                        "not_captured": True,
                        "reason": args.not_captured_reason,
                        "model_name": args.model,
                        "dimension": DIMENSION,
                    },
                    ensure_ascii=False,
                    indent=2,
                )
                + "\n",
                encoding="utf-8",
            )
            print(f"capture_embed_golden: 写 not_captured 记录到 {out}", file=sys.stderr)
        return 1

    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(
        json.dumps(golden, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(f"capture_embed_golden: 写出 {out}（{len(golden['texts'])} texts, max_abs_diff={golden['max_abs_diff']:.3e}）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
