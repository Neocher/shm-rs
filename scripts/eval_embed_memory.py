#!/usr/bin/env python3
"""R9-14 embed sidecar 内存只读评估（stdlib；**不进 verify.sh 数字断言**，只做结构断言）。

口径（孔明 P1–P5 + 6 条硬要求）：
- `--mode read-only`（默认）：只读 `/proc/<pid>/(status|smaps_rollup|maps|cmdline)`、systemd
  unit 文件、HF 模型缓存目录 `stat()`；**不** `systemctl`、**不**发信号、**不**写生产 data、
  **不** import torch/onnxruntime。pid 自动发现：扫 `/proc/*/cmdline` 含 `shm_embed.py`。
- `--mode measure`（可选）：在 tmp 里以临时端口起一份 **cpu 模式** sidecar 副本（只读模型
  缓存、`ORT_INTRA_THREADS` 用 env 注入、arena/pattern/graph-level 在加载前 monkeypatch
  `onnxruntime.SessionOptions`），子进程带 `RLIMIT_AS`（`--max-mb`，默认 >= 4GB）与
  `--timeout`，`finally` 必收子进程与 tmp；超限/超时 kill -> exit 3；端口占用 -> exit 5；
  环境缺 python3.12/embedding.encoder -> exit 4；`--check-safe` 命中生产 data -> exit 2。
- 输出 `benchmarks/embed_memory_eval.json`（`--out`）：`schema_version=1`、`captured_at=null`；
  所有易变数字只进报告、不进断言；`validate_report` 只做 schema 闭域校验。
- ORT 参数铁律：任何 `recommended` 必须同时满足 ① 输出与 `golden/embed_golden.json` 1e-6
  一致 ② top-k 召回与 `snapshots/vector_topk.json` 不变 ③ 内存实测；缺一项只能写
  `needs_measure` / `not_recommended`。不改模型/维度/量化；不改 unit。
"""
from __future__ import annotations

import argparse
import json
import math
import os
import platform
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUT = ROOT / "benchmarks" / "embed_memory_eval.json"
PROD_DATA = Path("/home/user/self-evolving-hypergraph-memory/data")
PROD_PYTHON_REPO = Path("/home/user/self-evolving-hypergraph-memory")
DEFAULT_PYTHON_BIN = "/home/user/.local/bin/python3.12"
EMBED_SCRIPT = ROOT / "scripts" / "shm_embed.py"
UNIT_PATH = ROOT / "deploy" / "systemd" / "shm-embed.service"
GOLDEN_PATH = ROOT / "golden" / "embed_golden.json"
TOPK_PATH = ROOT / "snapshots" / "vector_topk.json"
CORPUS_PATH = ROOT / "snapshots" / "vector_corpus.json"
HF_CACHE = Path(os.path.expanduser("~/.cache/huggingface/hub"))
ONNX_REPO_DIRNAME = "models--EmbeddedLLM--bge-m3-onnx-o2-cpu"
EMBED_NEEDLE = "shm_embed.py"

SCHEMA = "embed_memory_eval_v1"
SCHEMA_VERSION = 1

DEFAULT_PORT = 18100
DEFAULT_MAX_MB = 8192
DEFAULT_TIMEOUT_SECS = 300
DEFAULT_MEASURE_VARIANT_INTRA = 4
OUTPUT_TOL = 1e-6
TOP_K = 10
DIM = 512

# memory_breakdown 键集白名单（闭域；值必须是非负有限数，单位见键名）
MEMORY_BREAKDOWN_KEYS = (
    "vmrss_kb",
    "vmhwm_kb",
    "rss_anon_kb",
    "rss_file_kb",
    "rss_shmem_kb",
    "pss_kb",
    "private_clean_kb",
    "private_dirty_kb",
    "threads",
    "onnx_model_bytes",
    "onnx_data_bytes",
)

INSTANCE_RECOMMENDATIONS = ("single", "multi_2", "multi_4", "needs_measure")
ORT_VERDICTS = ("recommended", "needs_measure", "not_recommended")
SOFT_VS_HARD = ("soft", "hard")

REQUIRED_REPORT_KEYS = (
    "schema",
    "schema_version",
    "captured_at",
    "environment",
    "device",
    "memory_breakdown",
    "instance_count",
    "ort_params",
    "memory_high",
    "risks",
)


# ─────────────────────────── 纯函数（hermetic 可测） ───────────────────────────


def is_production_path(path: str | Path) -> bool:
    """命中生产 `data/`（含自身/子孙）→ True。"""
    resolved = Path(path).resolve()
    prod = PROD_DATA.resolve()
    return resolved == prod or prod in resolved.parents


def check_safe(path: str | Path) -> int:
    """`--check-safe`：生产 data 路径 → 打印并返回 2；其它 → 返回 0。"""
    if is_production_path(path):
        print(f"refuse production data path: {Path(path).resolve()}", file=sys.stderr)
        return 2
    print(f"safe: {Path(path).resolve()}")
    return 0


_STATUS_RE = re.compile(r"^([A-Za-z_()]+):\s+(-?\d+)(?:\s+kB)?\s*$")


def parse_status_fields(text: str) -> dict[str, int]:
    """解析 `/proc/<pid>/status` 的 `Key: <int> [kB]` 行 → {key: int}。

    VmRSS/VmHWM/RssAnon/... 都是 kB；`Threads` 是纯计数（无 kB）。
    """
    out: dict[str, int] = {}
    for line in text.splitlines():
        m = _STATUS_RE.match(line.strip())
        if not m:
            continue
        out[m.group(1)] = int(m.group(2))
    return out


def parse_status_vmrss(text: str) -> int:
    """解析 `VmRSS`（kB）；缺失 → ValueError。"""
    fields = parse_status_fields(text)
    if "VmRSS" not in fields:
        raise ValueError("VmRSS not found in status text")
    return fields["VmRSS"]


_SMAPS_RE = re.compile(r"^([A-Za-z_()]+):\s+(-?\d+)\s+kB\s*$")


def parse_smaps_rollup(text: str) -> dict[str, int]:
    """解析 `/proc/<pid>/smaps_rollup` 的 `Key: <int> kB` 行 → {key: int}（kB）。

    返回的键为：Rss / Pss / Private_Clean / Private_Dirty / Anonymous / Swap
    （连同其它出现的 `* kB` 行一起返回；使用方按键取用）。
    """
    out: dict[str, int] = {}
    for line in text.splitlines():
        m = _SMAPS_RE.match(line.strip())
        if not m:
            continue
        out[m.group(1)] = int(m.group(2))
    if "Rss" not in out:
        raise ValueError("Rss not found in smaps_rollup text")
    return out


def read_text_optional(path: str | Path) -> str | None:
    """只读一个文本文件；不存在/不可读 → None。"""
    try:
        return Path(path).read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None


def discover_embed_pids(proc_root: str | Path = "/proc", needle: str = EMBED_NEEDLE) -> list[int]:
    """只读扫 `/proc/*/cmdline`，返回含 `needle` 的 pid（升序）。"""
    root = Path(proc_root)
    pids: list[int] = []
    try:
        entries = list(root.iterdir())
    except OSError:
        return pids
    for entry in entries:
        if not entry.name.isdigit():
            continue
        raw = None
        try:
            raw = (entry / "cmdline").read_bytes()
        except OSError:
            continue
        if raw and needle.encode() in raw:
            pids.append(int(entry.name))
    return sorted(pids)


def parse_cmdline_device(cmdline: str) -> str | None:
    """从 `/proc/<pid>/cmdline`（NUL 或空格分隔）里取 `--device X` 的值。"""
    tokens = [t for t in cmdline.replace("\x00", " ").split() if t]
    for idx, tok in enumerate(tokens):
        if tok == "--device" and idx + 1 < len(tokens):
            return tokens[idx + 1]
        if tok.startswith("--device="):
            return tok.split("=", 1)[1]
    return None


def parse_unit_limits(text: str) -> dict[str, bool]:
    """unit 文件里是否有资源限制键（只读文本解析，不调 systemctl）。"""
    keys = ("MemoryHigh", "MemoryMax", "MemoryAccounting", "TasksMax")
    return {k: bool(re.search(rf"^\s*{k}\s*=", text, re.MULTILINE)) for k in keys}


def find_onnx_snapshot(hf_cache: str | Path = HF_CACHE) -> str | None:
    """定位 `EmbeddedLLM/bge-m3-onnx-o2-cpu` 的 snapshot 目录（只读枚举）。"""
    snapshots = Path(hf_cache) / ONNX_REPO_DIRNAME / "snapshots"
    try:
        dirs = sorted([p for p in snapshots.iterdir() if p.is_dir()], key=lambda p: p.stat().st_mtime)
    except OSError:
        return None
    return str(dirs[-1]) if dirs else None


def list_onnx_weight_bytes(snapshot_dir: str | Path) -> dict[str, int]:
    """只读 `stat()` 枚举模型权重磁盘大小（不读内容、不 import torch/onnxruntime）。"""
    snap = Path(snapshot_dir)
    out: dict[str, int] = {}
    for name, key in (("model.onnx", "onnx_model_bytes"), ("model.onnx.data", "onnx_data_bytes")):
        try:
            out[key] = int((snap / name).stat().st_size)
        except OSError:
            out[key] = 0
    return out


def gpu_memory_readonly() -> dict | None:
    """只读查 GPU 显存（`nvidia-smi --query-gpu=...`）；失败/无工具 → None。"""
    exe = shutil.which("nvidia-smi")
    if not exe:
        return None
    try:
        proc = subprocess.run(
            [exe, "--query-gpu=memory.used,memory.total", "--format=csv,noheader,nounits"],
            capture_output=True,
            text=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    line = proc.stdout.strip().splitlines()[0] if proc.stdout.strip() else ""
    parts = [p.strip() for p in line.split(",")]
    if len(parts) != 2:
        return None
    try:
        used, total = int(float(parts[0])), int(float(parts[1]))
    except ValueError:
        return None
    return {"memory_used_mib": used, "memory_total_mib": total}


MIN_DELTA_RATIO = 0.01  # 相对 baseline 至少省 1% 才算 meaningful reduction


def ort_verdict(
    measured_bytes: int | None,
    output_identical: bool | None,
    recall_unchanged: bool | None,
    delta_bytes: int | None = None,
    baseline_bytes: int | None = None,
) -> str:
    """ORT 参数铁律：三项齐全且都通过，才可能 recommended。

    - 缺任一实测项（内存 / 输出一致 / top-k 召回）→ needs_measure；
    - 输出不一致 / 召回变了 → not_recommended；
    - 内存实测没有 meaningful reduction（delta >= 0 或 |delta| < 1% baseline）→ not_recommended；
    - 以上全过 → recommended。
    """
    if measured_bytes is None or output_identical is None or recall_unchanged is None:
        return "needs_measure"
    if not (output_identical and recall_unchanged) or measured_bytes < 0:
        return "not_recommended"
    if delta_bytes is not None and delta_bytes >= 0:
        return "not_recommended"
    if delta_bytes is not None and baseline_bytes:
        if abs(delta_bytes) < int(baseline_bytes * MIN_DELTA_RATIO):
            return "not_recommended"
    return "recommended"


def default_ort_candidates() -> list[dict]:
    """ORT 参数候选清单（固定顺序，deterministic）。"""
    return [
        {
            "name": "ORT_INTRA_THREADS",
            "default": 8,
            "variant": "intra",
            "hypothesis": "线程栈/工作缓冲随线程数变化；降为 4 省少量（数值内核确定，需对拍）",
        },
        {
            "name": "enable_cpu_mem_arena",
            "default": True,
            "variant": "arena",
            "hypothesis": "关掉可省 arena 预留峰值，略增分配抖动（数值不变，需对拍）",
        },
        {
            "name": "enable_mem_pattern",
            "default": True,
            "variant": "pattern",
            "hypothesis": "关掉省内存规划缓存（数值不变，需对拍）",
        },
        {
            "name": "graph_optimization_level",
            "default": "all",
            "variant": "graph_level",
            "hypothesis": "调低省图优化缓存（可能影响精度，必须对拍）",
        },
    ]


def round_up_mib(value_bytes: int, align_mib: int = 64) -> int:
    """向上取整到 align_mib MiB 的整数倍（bytes）。"""
    align = align_mib * 1024 * 1024
    if value_bytes <= 0:
        return 0
    return ((value_bytes + align - 1) // align) * align


def suggest_memory_high(steady_bytes: int | None, peak_bytes: int | None) -> int | None:
    """软限建议：max(稳态*2, 加载峰值) 向上取整到 64 MiB；两项都缺 → None。"""
    if steady_bytes is None or peak_bytes is None:
        return None
    base = max(int(steady_bytes) * 2, int(peak_bytes))
    return round_up_mib(base)


def check_measure_env(python_bin: str, python_repo: str) -> list[str]:
    """measure 模式环境自检：缺 python3.12 或 embedding/encoder.py → 返回缺失项列表。"""
    missing: list[str] = []
    if not (python_bin and os.path.exists(python_bin)):
        missing.append(f"python_bin:{python_bin}")
    encoder = Path(python_repo) / "embedding" / "encoder.py"
    if not encoder.is_file():
        missing.append(f"encoder:{encoder}")
    return missing


def port_in_use(host: str, port: int) -> bool:
    """尝试 bind；被占用 → True。"""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        s.bind((host, port))
        return False
    except OSError:
        return True
    finally:
        s.close()


def is_limit_failure(output: str, timed_out: bool) -> bool:
    """子进程失败是否属资源上界/超时（→ exit 3）。"""
    if timed_out:
        return True
    needles = ("MemoryError", "Cannot allocate", "bad_alloc", "Out of memory", "std::bad_alloc")
    return any(n in (output or "") for n in needles)


def run_child_limited(
    argv: list[str],
    env: dict[str, str] | None = None,
    max_bytes: int | None = None,
    timeout: float | None = None,
) -> tuple[int, str, bool]:
    """以 RLIMIT_AS + 墙钟限时跑子进程（测试用；measure 真路径用 Popen）。返回 (rc, output, timed_out)。"""

    def _limit() -> None:
        if max_bytes:
            import resource

            resource.setrlimit(resource.RLIMIT_AS, (max_bytes, max_bytes))

    kwargs: dict = {}
    if max_bytes:
        kwargs["preexec_fn"] = _limit
    try:
        proc = subprocess.run(
            argv,
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
            **kwargs,
        )
        return proc.returncode, (proc.stdout or "") + (proc.stderr or ""), False
    except subprocess.TimeoutExpired as exc:
        out = exc.stdout or ""
        if isinstance(out, bytes):
            out = out.decode("utf-8", "replace")
        err = exc.stderr or ""
        if isinstance(err, bytes):
            err = err.decode("utf-8", "replace")
        return -signal.SIGKILL, out + err, True


def decode_hex_f32le(hex_str: str) -> list[float]:
    """hex（f32 little-endian）→ list[float]。"""
    import struct

    s = hex_str.strip()
    if len(s) % 8 != 0:
        raise ValueError(f"hex length {len(s)} is not a multiple of 8")
    return [struct.unpack("<f", bytes.fromhex(s[i : i + 8]))[0] for i in range(0, len(s), 8)]


def recompute_frozen_topk(corpus_doc: dict, topk_doc: dict, k: int = TOP_K) -> bool:
    """用向量语料独立重算 top-k，判断是否与冻结 `snapshots/vector_topk.json` 逐项一致。

    语料向量是合成确定性（`gauss_unit_f32`），与 embedding encoder 无关；因此「输出向量
    1e-6 一致 ⇒ 任何由 encoder 产出的向量检索 top-k 不变」+ 冻结 top-k 自身可复算 ⇒
    `recall_unchanged=true`。返回 False 表示冻结 top-k 与语料不自洽。
    """
    ids = list(corpus_doc.get("ids") or [])
    vecs_hex = list(corpus_doc.get("vectors") or [])
    if len(ids) != len(vecs_hex) or not ids:
        return False
    corpus = [decode_hex_f32le(v) for v in vecs_hex]
    q_by_qid = {q["qid"]: q for q in (corpus_doc.get("queries") or [])}
    for q in topk_doc.get("queries") or []:
        qid = q.get("qid")
        cq = q_by_qid.get(qid)
        if cq is None or "vector" not in cq:
            return False
        qv = decode_hex_f32le(cq["vector"])
        pairs = []
        for cid, cv in zip(ids, corpus):
            cos = sum(a * b for a, b in zip(qv, cv))
            if cos > 0.0:
                pairs.append((cid, cos))
        pairs.sort(key=lambda p: (-p[1], p[0]))
        got = [[cid, round(cos, 4)] for cid, cos in pairs[:k]]
        want = [[r[0], r[1]] for r in (q.get("results") or [])]
        if got != want:
            return False
    return True


def build_expected_variants(args: argparse.Namespace) -> list[dict]:
    """measure 模式的变体集：默认 = intra4 / arena off / pattern off（baseline 另测）。"""
    explicit = (
        args.ort_intra is not None
        or args.arena is not None
        or args.pattern is not None
        or args.graph_level is not None
    )
    if explicit:
        return [
            {
                "name": "explicit",
                "intra": args.ort_intra if args.ort_intra is not None else 8,
                "arena": (args.arena != "off") if args.arena is not None else True,
                "pattern": (args.pattern != "off") if args.pattern is not None else True,
                "graph_level": args.graph_level,
            }
        ]
    return [
        {"name": "intra4", "intra": DEFAULT_MEASURE_VARIANT_INTRA, "arena": True, "pattern": True, "graph_level": None},
        {"name": "arena_off", "intra": 8, "arena": False, "pattern": True, "graph_level": None},
        {"name": "pattern_off", "intra": 8, "arena": True, "pattern": False, "graph_level": None},
    ]


def validate_report(doc: dict) -> None:
    """报告 schema 闭域校验（hermetic；不 pin 易变数值）。"""
    if not isinstance(doc, dict):
        raise ValueError("report must be a JSON object")
    for key in REQUIRED_REPORT_KEYS:
        if key not in doc:
            raise ValueError(f"report missing required key {key!r}")
    if doc.get("schema_version") != SCHEMA_VERSION:
        raise ValueError(f"schema_version must be {SCHEMA_VERSION}")
    if doc.get("captured_at") is not None:
        raise ValueError("captured_at must be null (deterministic artifact)")
    breakdown = doc.get("memory_breakdown")
    if not isinstance(breakdown, dict) or not breakdown:
        raise ValueError("memory_breakdown must be a non-empty object")
    for k, v in breakdown.items():
        if k not in MEMORY_BREAKDOWN_KEYS:
            raise ValueError(f"memory_breakdown key {k!r} not in whitelist")
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            raise ValueError(f"memory_breakdown[{k!r}] must be numeric")
        if not math.isfinite(float(v)) or float(v) < 0:
            raise ValueError(f"memory_breakdown[{k!r}] must be finite and >= 0")
    inst = doc.get("instance_count")
    if not isinstance(inst, dict):
        raise ValueError("instance_count must be an object")
    if inst.get("recommendation") not in INSTANCE_RECOMMENDATIONS:
        raise ValueError(f"instance_count.recommendation must be in {INSTANCE_RECOMMENDATIONS}")
    if not isinstance(inst.get("rationale"), str) or not inst["rationale"]:
        raise ValueError("instance_count.rationale must be a non-empty string")
    params = doc.get("ort_params")
    if not isinstance(params, list) or not params:
        raise ValueError("ort_params must be a non-empty list")
    for idx, p in enumerate(params):
        if not isinstance(p, dict):
            raise ValueError(f"ort_params[{idx}] must be an object")
        for key in ("name", "default", "hypothesis", "verdict"):
            if key not in p:
                raise ValueError(f"ort_params[{idx}] missing key {key!r}")
        verdict = p.get("verdict")
        if verdict not in ORT_VERDICTS:
            raise ValueError(f"ort_params[{idx}].verdict must be in {ORT_VERDICTS}")
        if verdict == "recommended":
            if p.get("measured_bytes") is None or p.get("output_identical") is not True or p.get("recall_unchanged") is not True:
                raise ValueError(f"ort_params[{idx}] recommended requires measured_bytes + identical + recall")
    mh = doc.get("memory_high")
    if not isinstance(mh, dict):
        raise ValueError("memory_high must be an object")
    if mh.get("soft_vs_hard") not in SOFT_VS_HARD:
        raise ValueError(f"memory_high.soft_vs_hard must be in {SOFT_VS_HARD}")
    if mh.get("soft_vs_hard") != "soft":
        raise ValueError("memory_high.soft_vs_hard must be 'soft' (hard MemoryMax not recommended)")
    if mh.get("measured") is not True and mh.get("recommended_bytes") is not None:
        raise ValueError("memory_high.recommended_bytes must be null when not measured")
    if mh.get("recommended_bytes") is not None:
        rb = mh["recommended_bytes"]
        if isinstance(rb, bool) or not isinstance(rb, int) or rb < 0:
            raise ValueError("memory_high.recommended_bytes must be a non-negative int or null")
    dev = doc.get("device")
    if not isinstance(dev, dict) or "running" not in dev or "cpu_mode" not in dev:
        raise ValueError("device must contain running and cpu_mode")
    env = doc.get("environment")
    if not isinstance(env, dict) or not isinstance(env.get("nproc"), int):
        raise ValueError("environment must contain int nproc")
    if not isinstance(doc.get("risks"), list):
        raise ValueError("risks must be a list")


# ─────────────────────────── read-only 采集 ───────────────────────────


def parse_maps_summary(text: str) -> dict[str, int]:
    """只读 `/proc/<pid>/maps` 摘要：模型权重映射段/字节 + 共享库段 + 匿名段计数。"""
    model_segs = 0
    model_bytes = 0
    so_segs = 0
    anon_segs = 0
    for line in text.splitlines():
        parts = line.split()
        if len(parts) < 2:
            continue
        pathname = parts[-1] if len(parts) >= 6 else ""
        if "model.onnx.data" in line:
            model_segs += 1
            try:
                lo, hi = parts[0].split("-")
                model_bytes += int(hi, 16) - int(lo, 16)
            except (ValueError, IndexError):
                pass
        if pathname.endswith(".so") or ".so." in pathname:
            so_segs += 1
        if not pathname or pathname.startswith("[") and pathname not in ("[vdso]", "[vsyscall]"):
            if not pathname or pathname in ("[heap]", "[stack]"):
                anon_segs += 1
    return {
        "model_onnx_data_mapped_segments": model_segs,
        "model_onnx_data_mapped_bytes": model_bytes,
        "shared_lib_segments": so_segs,
        "anonymous_segments": anon_segs,
    }


def read_readonly_snapshot(
    pid: int | None = None,
    proc_root: str | Path = "/proc",
    hf_cache: str | Path = HF_CACHE,
    unit_path: str | Path = UNIT_PATH,
) -> dict:
    """只读采集：/proc/<pid>/(status|smaps_rollup|maps|cmdline) + unit 文本 + 模型缓存 stat。"""
    pids = [pid] if pid else discover_embed_pids(proc_root)
    target = pids[0] if pids else None
    status_text = read_text_optional(Path(proc_root) / str(target) / "status") if target else None
    smaps_text = read_text_optional(Path(proc_root) / str(target) / "smaps_rollup") if target else None
    maps_text = read_text_optional(Path(proc_root) / str(target) / "maps") if target else None
    cmd_text = read_text_optional(Path(proc_root) / str(target) / "cmdline") if target else None
    status = parse_status_fields(status_text) if status_text else {}
    smaps = {}
    if smaps_text:
        try:
            smaps = parse_smaps_rollup(smaps_text)
        except ValueError:
            smaps = {}
    snap = find_onnx_snapshot(hf_cache)
    weights = list_onnx_weight_bytes(snap) if snap else {"onnx_model_bytes": 0, "onnx_data_bytes": 0}
    unit_text = read_text_optional(unit_path) or ""
    meminfo = parse_meminfo(read_text_optional(Path(proc_root) / "meminfo") or "")
    return {
        "pid": target,
        "pids": pids,
        "cmdline_device": parse_cmdline_device(cmd_text) if cmd_text else None,
        "status": status,
        "smaps": smaps,
        "maps_summary": parse_maps_summary(maps_text) if maps_text else {},
        "weights": weights,
        "unit_limits": parse_unit_limits(unit_text),
        "meminfo": meminfo,
    }


def parse_meminfo(text: str) -> dict[str, int]:
    """解析 `/proc/meminfo` 的 `Key: <int> kB` 行 → {key: int}（只取需要的两个键时也可用）。"""
    out: dict[str, int] = {}
    for line in text.splitlines():
        m = re.match(r"^([A-Za-z_()]+):\s+(\d+)\s+kB", line.strip())
        if m:
            out[m.group(1)] = int(m.group(2))
    return out


def build_readonly_report(
    snap: dict,
    gpu: dict | None,
    nproc: int | None = None,
    mem_total_kb: int | None = None,
    mem_available_kb: int | None = None,
) -> dict:
    """把只读快照 → 报告（deterministic schema；数字为当时快照，不入断言）。"""
    status = snap.get("status") or {}
    smaps = snap.get("smaps") or {}
    weights = snap.get("weights") or {}
    meminfo = snap.get("meminfo") or {}
    mem_total = mem_total_kb if mem_total_kb is not None else int(meminfo.get("MemTotal", 0))
    mem_avail = mem_available_kb if mem_available_kb is not None else int(meminfo.get("MemAvailable", 0))
    nproc_val = nproc if nproc is not None else int(os.cpu_count() or 0)

    breakdown = {
        "vmrss_kb": int(status.get("VmRSS", 0)),
        "vmhwm_kb": int(status.get("VmHWM", 0)),
        "rss_anon_kb": int(status.get("RssAnon", 0)),
        "rss_file_kb": int(status.get("RssFile", 0)),
        "rss_shmem_kb": int(status.get("RssShmem", 0)),
        "pss_kb": int(smaps.get("Pss", 0)),
        "private_clean_kb": int(smaps.get("Private_Clean", 0)),
        "private_dirty_kb": int(smaps.get("Private_Dirty", 0)),
        "threads": int(status.get("Threads", 0)),
        "onnx_model_bytes": int(weights.get("onnx_model_bytes", 0)),
        "onnx_data_bytes": int(weights.get("onnx_data_bytes", 0)),
    }

    running_device = snap.get("cmdline_device") or "unknown"
    device = {
        "running": {
            "device": running_device,
            "cpu_rss_kb": breakdown["vmrss_kb"],
            "cpu_hwm_kb": breakdown["vmhwm_kb"],
            "gpu": gpu if gpu is not None else {"available": False},
        },
        "cpu_mode": {"measured": False, "vmrss_kb": None, "vmhwm_kb": None},
        "note": (
            "1.27GB 是 CPU 模式口径（ONNX 外置权重+arena 加载期峰值）；"
            "当前运行实例是 "
            f"{running_device} 模式：CPU RSS ≈{breakdown['vmrss_kb'] / 1024:.0f}MB"
            + (
                f" + GPU 显存约 {gpu['memory_used_mib']}/{gpu['memory_total_mib']} MiB"
                if gpu
                else "（nvidia-smi 不可用）"
            )
            + "。两种口径不可直接比较。"
        ),
    }

    params = []
    for cand in default_ort_candidates():
        params.append(
            {
                "name": cand["name"],
                "default": cand["default"],
                "hypothesis": cand["hypothesis"],
                "measured_bytes": None,
                "output_identical": None,
                "recall_unchanged": None,
                "verdict": ort_verdict(None, None, None),
            }
        )

    unit = snap.get("unit_limits") or {}
    risks = [
        {
            "id": "D-device",
            "detail": (
                f"生产运行实例 device={running_device}，与 unit 文件默认 (--device 未指定 → cpu) 不一致；"
                "内存口径须区分 cpu 模式与 cuda 模式。"
            ),
        },
        {
            "id": "D-unit-limits",
            "detail": (
                "deploy/systemd/shm-embed.service 当前无 MemoryHigh/MemoryMax/MemoryAccounting/TasksMax："
                + json.dumps(unit, ensure_ascii=False)
            ),
        },
        {
            "id": "D-peak-lower-bound",
            "detail": "VmHWM 是历史峰值，只能作为加载期峰值下界估计（peak_is_lower_bound=true）。",
        },
    ]

    return {
        "schema": SCHEMA,
        "schema_version": SCHEMA_VERSION,
        "captured_at": None,
        "peak_is_lower_bound": True,
        "environment": {
            "os": platform.platform(),
            "nproc": nproc_val,
            "mem_total_kb": mem_total,
            "mem_available_kb": mem_avail,
        },
        "device": device,
        "memory_breakdown": breakdown,
        "instance_count": {
            "recommendation": "single",
            "rationale": (
                "单实例单线程串行 sidecar；bge-m3 权重（model.onnx.data）常驻约 2.27GB，多实例每实例一份权重"
                "（仅只读页 page-cache 可部分共享），内存近似线性放大；吞吐受 ORT_INTRA_THREADS 与核数约束。"
                "优先单实例 + 提高 batch_limit / 调 ORT 参数，多实例前须先实测对比。"
            ),
        },
        "ort_params": params,
        "memory_high": {
            "recommended_bytes": None,
            "soft_vs_hard": "soft",
            "measured": False,
            "rationale": (
                "MemoryHigh 软限触发回收不 OOM-kill；MemoryMax 硬限在加载期峰值（权重+arena）易触发 OOM-kill，不推荐。"
                "未做 measure 时不给具体数值（recommended_bytes=null）。"
            ),
            "risk": "软限回收不改变输出；若回收导致编码延迟上升，须与输出一致/延迟实测同一门。",
        },
        "risks": risks,
        "maps_summary": snap.get("maps_summary") or {},
        "ort_rule": {
            "output_identical_tolerance": OUTPUT_TOL,
            "topk_reference": "snapshots/vector_topk.json",
            "require_memory_measure": True,
        },
        "note": "R9-14 embed sidecar memory read-only assessment (stdlib; structure-only assertions)",
    }


# ─────────────────────────── measure 模式 ───────────────────────────


_LAUNCHER_SRC = r'''
import os, runpy, sys
import onnxruntime as ort

_orig = ort.SessionOptions
_arena = os.environ.get("EVAL_ORT_ARENA")
_pattern = os.environ.get("EVAL_ORT_PATTERN")
_level = os.environ.get("EVAL_ORT_GRAPH_LEVEL")

def _patched(*a, **kw):
    so = _orig(*a, **kw)
    if _arena in ("0", "1"):
        so.enable_cpu_mem_arena = (_arena == "1")
    if _pattern in ("0", "1"):
        so.enable_mem_pattern = (_pattern == "1")
    if _level:
        lv = {
            "all": ort.GraphOptimizationLevel.ORT_ENABLE_ALL,
            "extended": ort.GraphOptimizationLevel.ORT_ENABLE_EXTENDED,
            "basic": ort.GraphOptimizationLevel.ORT_ENABLE_BASIC,
            "disable": ort.GraphOptimizationLevel.ORT_DISABLE_ALL,
        }[_level]
        so.graph_optimization_level = lv
    return so

ort.SessionOptions = _patched
target = sys.argv[1]
sys.argv = [target] + sys.argv[2:]
runpy.run_path(target, run_name="__main__")
'''


def _http_json(url: str, payload: dict | None, timeout: float = 10.0) -> tuple[int, dict | str]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"} if data else {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 — loopback only
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", "replace")
        try:
            return exc.code, json.loads(body)
        except ValueError:
            return exc.code, body


def wait_health(host: str, port: int, proc: subprocess.Popen, timeout_s: float) -> str:
    """轮询 /health 直到 200 / 进程退出 / 超时。返回 'ok' | 'exited' | 'timeout'。"""
    deadline = time.monotonic() + timeout_s
    url = f"http://{host}:{port}/health"
    while time.monotonic() < deadline:
        rc = proc.poll()
        if rc is not None:
            return "exited"
        try:
            code, _ = _http_json(url, None, timeout=1.5)
            if code == 200:
                return "ok"
        except (OSError, urllib.error.URLError, ValueError):
            pass
        time.sleep(0.4)
    return "timeout"


def kill_child(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        try:
            proc.terminate()
        except OSError:
            pass
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            try:
                proc.kill()
            except OSError:
                pass
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass


def measure_variant(
    args: argparse.Namespace,
    variant: dict,
    launcher_path: str,
    workdir: str,
    golden: dict,
    baseline: dict | None,
) -> dict:
    """起一份临时 cpu 模式 sidecar 副本，测稳态/峰值内存 + 输出一致 + 冻结 top-k 复算。"""
    import resource  # noqa: PLC0415

    port = args.port
    max_bytes = int(args.max_mb) * 1024 * 1024
    log_path = Path(workdir) / f"sidecar_{variant['name']}.log"

    def _limit() -> None:
        resource.setrlimit(resource.RLIMIT_AS, (max_bytes, max_bytes))

    env = dict(os.environ)
    env["ORT_INTRA_THREADS"] = str(variant["intra"])
    env["SHM_PYTHON_REPO"] = args.python_repo
    env["EVAL_ORT_ARENA"] = "1" if variant["arena"] else "0"
    env["EVAL_ORT_PATTERN"] = "1" if variant["pattern"] else "0"
    env["EVAL_ORT_GRAPH_LEVEL"] = variant["graph_level"] or ""
    env["HF_HUB_OFFLINE"] = "1"
    env["TRANSFORMERS_OFFLINE"] = "1"

    argv = [
        args.python,
        launcher_path,
        str(EMBED_SCRIPT),
        "--port",
        str(port),
        "--device",
        "cpu",
        "--python-repo",
        args.python_repo,
    ]
    with open(log_path, "wb") as log_fp:
        proc = subprocess.Popen(argv, stdout=log_fp, stderr=subprocess.STDOUT, env=env, preexec_fn=_limit)
    try:
        state = wait_health("127.0.0.1", port, proc, args.timeout)
        if state == "exited":
            rc = proc.returncode
            out = read_text_optional(log_path) or ""
            if is_limit_failure(out, False):
                raise SystemExit(3)
            raise SystemExit(4)
        if state == "timeout":
            raise SystemExit(3)

        status_text = read_text_optional(f"/proc/{proc.pid}/status") or ""
        smaps_text = read_text_optional(f"/proc/{proc.pid}/smaps_rollup") or ""
        status = parse_status_fields(status_text)
        smaps = parse_smaps_rollup(smaps_text) if smaps_text else {}

        texts = list(golden.get("texts") or [])
        code, body = _http_json(f"http://127.0.0.1:{port}/embed", {"texts": texts}, timeout=120.0)
        output_identical = False
        max_abs_diff = None
        if code == 200 and isinstance(body, dict) and isinstance(body.get("vectors"), list):
            got = body["vectors"]
            want = golden.get("vectors") or []
            if len(got) == len(want) and got:
                max_abs_diff = 0.0
                for row_g, row_w in zip(got, want):
                    if len(row_g) != len(row_w):
                        max_abs_diff = float("inf")
                        break
                    for a, b in zip(row_g, row_w):
                        max_abs_diff = max(max_abs_diff, abs(float(a) - float(b)))
                output_identical = bool(max_abs_diff is not None and max_abs_diff <= OUTPUT_TOL)

        # 稳态读一次 status；VmHWM 作为加载期峰值下界
        vmrss_kb = int(status.get("VmRSS", 0))
        vmhwm_kb = int(status.get("VmHWM", 0))
        res = {
            "name": variant["name"],
            "intra": int(variant["intra"]),
            "arena": bool(variant["arena"]),
            "pattern": bool(variant["pattern"]),
            "graph_level": variant["graph_level"],
            "vmrss_kb": vmrss_kb,
            "vmhwm_kb": vmhwm_kb,
            "rss_anon_kb": int(status.get("RssAnon", 0)),
            "rss_file_kb": int(status.get("RssFile", 0)),
            "rss_shmem_kb": int(status.get("RssShmem", 0)),
            "pss_kb": int(smaps.get("Pss", 0)),
            "private_clean_kb": int(smaps.get("Private_Clean", 0)),
            "private_dirty_kb": int(smaps.get("Private_Dirty", 0)),
            "threads": int(status.get("Threads", 0)),
            "measured_bytes": vmrss_kb * 1024,
            "peak_bytes": vmhwm_kb * 1024,
            "output_identical": output_identical,
            "max_abs_diff": max_abs_diff,
            "recall_unchanged": None,  # 由调用方填（冻结 top-k 复算结果）
        }
        if baseline is not None:
            res["delta_vs_baseline_bytes"] = int(res["measured_bytes"]) - int(baseline["measured_bytes"])
        return res
    finally:
        kill_child(proc)


def run_measure(args: argparse.Namespace) -> int:
    """measure 模式主流程；返回退出码。"""
    if port_in_use("127.0.0.1", args.port):
        print(f"port {args.port} is already in use", file=sys.stderr)
        return 5
    missing = check_measure_env(args.python, args.python_repo)
    if missing:
        print(f"measure env missing: {', '.join(missing)}", file=sys.stderr)
        return 4

    golden = json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))
    corpus_doc = json.loads(CORPUS_PATH.read_text(encoding="utf-8"))
    topk_doc = json.loads(TOPK_PATH.read_text(encoding="utf-8"))
    recall_ok = recompute_frozen_topk(corpus_doc, topk_doc)

    workdir = tempfile.mkdtemp(prefix="embed_mem_eval_")
    try:
        launcher_path = os.path.join(workdir, "launcher.py")
        with open(launcher_path, "w", encoding="utf-8") as fp:
            fp.write(_LAUNCHER_SRC)

        baseline_variant = {"name": "baseline", "intra": 8, "arena": True, "pattern": True, "graph_level": None}
        baseline = measure_variant(args, baseline_variant, launcher_path, workdir, golden, None)
        baseline_out_ok = bool(baseline["output_identical"])
        baseline["recall_unchanged"] = recall_ok and baseline_out_ok

        variants = build_expected_variants(args)
        measured: dict[str, dict] = {}
        for v in variants:
            res = measure_variant(args, v, launcher_path, workdir, golden, baseline)
            res["recall_unchanged"] = recall_ok and bool(res["output_identical"])
            measured[v["name"]] = res

        ro_snap = read_readonly_snapshot(proc_root=args.proc_root, hf_cache=args.hf_cache)
        report = build_measure_report(args, baseline, measured, golden, recall_ok, ro_snap)
        validate_report(report)
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n", encoding="utf-8")
        print(f"eval_embed_memory: wrote {out} (mode=measure, baseline_vmrss_kb={baseline['vmrss_kb']})")
        return 0
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


def _pick_variant(measured: dict[str, dict], key: str, explicit: bool) -> dict | None:
    """按变体名取实测结果（显式变体时按参数匹配）。"""
    if not explicit:
        mapping = {"intra": "intra4", "arena": "arena_off", "pattern": "pattern_off"}
        name = mapping.get(key)
        return measured.get(name) if name else None
    return measured.get("explicit")


def build_measure_report(
    args: argparse.Namespace,
    baseline: dict,
    measured: dict[str, dict],
    golden: dict,
    recall_ok: bool,
    ro_snap: dict | None = None,
) -> dict:
    """measure 结果 → 报告（schema 同 read-only，多实测字段）。"""
    explicit = bool(measured.get("explicit"))
    weights_snapshot = find_onnx_snapshot()
    weights = list_onnx_weight_bytes(weights_snapshot) if weights_snapshot else {"onnx_model_bytes": 0, "onnx_data_bytes": 0}
    meminfo = parse_meminfo(read_text_optional("/proc/meminfo") or "")

    breakdown = {
        "vmrss_kb": int(baseline["vmrss_kb"]),
        "vmhwm_kb": int(baseline["vmhwm_kb"]),
        "rss_anon_kb": int(baseline["rss_anon_kb"]),
        "rss_file_kb": int(baseline["rss_file_kb"]),
        "rss_shmem_kb": int(baseline["rss_shmem_kb"]),
        "pss_kb": int(baseline["pss_kb"]),
        "private_clean_kb": int(baseline["private_clean_kb"]),
        "private_dirty_kb": int(baseline["private_dirty_kb"]),
        "threads": int(baseline["threads"]),
        "onnx_model_bytes": int(weights.get("onnx_model_bytes", 0)),
        "onnx_data_bytes": int(weights.get("onnx_data_bytes", 0)),
    }

    params = []
    for cand in default_ort_candidates():
        key = cand["variant"]
        vres = _pick_variant(measured, key, explicit)
        entry = {
            "name": cand["name"],
            "default": cand["default"],
            "hypothesis": cand["hypothesis"],
            "measured_bytes": None,
            "output_identical": None,
            "recall_unchanged": None,
            "verdict": "needs_measure",
        }
        # 仅当该变体确实改了对应参数时才记 verdict（显式变体按参数是否与默认不同）
        applicable = False
        if vres is not None:
            if key == "intra":
                applicable = vres["intra"] != 8
            elif key == "arena":
                applicable = vres["arena"] is False
            elif key == "pattern":
                applicable = vres["pattern"] is False
            elif key == "graph_level":
                applicable = vres["graph_level"] is not None
        if applicable:
            entry["measured_bytes"] = int(vres["measured_bytes"])
            entry["output_identical"] = bool(vres["output_identical"])
            entry["recall_unchanged"] = bool(vres["recall_unchanged"])
            entry["delta_vs_baseline_bytes"] = int(vres.get("delta_vs_baseline_bytes", 0))
            entry["verdict"] = ort_verdict(
                entry["measured_bytes"],
                entry["output_identical"],
                entry["recall_unchanged"],
                entry["delta_vs_baseline_bytes"],
                int(baseline["measured_bytes"]),
            )
        params.append(entry)

    recommended_high = suggest_memory_high(int(baseline["measured_bytes"]), int(baseline["peak_bytes"]))
    gpu = gpu_memory_readonly()
    ro_status = (ro_snap or {}).get("status") or {}
    ro_device = (ro_snap or {}).get("cmdline_device") or "unknown"

    device = {
        "running": {
            "device": ro_device,
            "cpu_rss_kb": int(ro_status.get("VmRSS", 0)),
            "cpu_hwm_kb": int(ro_status.get("VmHWM", 0)),
            "gpu": gpu if gpu is not None else {"available": False},
            "note": "运行中生产 sidecar 只读快照（/proc/<pid>/status + nvidia-smi）；与 cpu 模式实测口径不同。",
        },
        "cpu_mode": {
            "measured": True,
            "vmrss_kb": int(baseline["vmrss_kb"]),
            "vmhwm_kb": int(baseline["vmhwm_kb"]),
            "threads": int(baseline["threads"]),
            "output_identical": bool(baseline["output_identical"]),
            "recall_unchanged": bool(baseline["recall_unchanged"]),
        },
        "note": (
            "cpu 模式实测（临时副本 sidecar，--device cpu，ONNX 外置权重）；"
            "1.27GB 为任务单口径的 CPU 模式量级，本报告以实测 VmRSS/VmHWM 为准；"
            "当前运行实例（device.cuda 口径）的 CPU RSS 与 GPU 显存另见 device.running。"
        ),
    }

    variants_public = {}
    for name, vres in measured.items():
        variants_public[name] = {
            "intra": int(vres["intra"]),
            "arena": bool(vres["arena"]),
            "pattern": bool(vres["pattern"]),
            "graph_level": vres["graph_level"],
            "vmrss_kb": int(vres["vmrss_kb"]),
            "vmhwm_kb": int(vres["vmhwm_kb"]),
            "measured_bytes": int(vres["measured_bytes"]),
            "peak_bytes": int(vres["peak_bytes"]),
            "output_identical": bool(vres["output_identical"]),
            "max_abs_diff": vres["max_abs_diff"],
            "recall_unchanged": bool(vres["recall_unchanged"]),
            "delta_vs_baseline_bytes": int(vres.get("delta_vs_baseline_bytes", 0)),
        }

    risks = [
        {
            "id": "D-device",
            "detail": "生产运行实例以 --device cuda 运行（与 unit 默认 cpu 不一致）；本报告 cpu 口径与 cuda 口径分开看待。",
        },
        {
            "id": "D-peak-lower-bound",
            "detail": "VmHWM 为历史峰值，仅作加载期峰值下界估计（peak_is_lower_bound=true）。",
        },
        {
            "id": "D-unit-limits",
            "detail": "未改 deploy/systemd/shm-embed.service；MemoryHigh/MemoryAccounting 另立任务。",
        },
    ]

    return {
        "schema": SCHEMA,
        "schema_version": SCHEMA_VERSION,
        "captured_at": None,
        "peak_is_lower_bound": True,
        "environment": {
            "os": platform.platform(),
            "nproc": int(os.cpu_count() or 0),
            "mem_total_kb": int(meminfo.get("MemTotal", 0)),
            "mem_available_kb": int(meminfo.get("MemAvailable", 0)),
        },
        "device": device,
        "measure_baseline": {
            "intra": 8,
            "arena": True,
            "pattern": True,
            "graph_level": None,
            "vmrss_kb": int(baseline["vmrss_kb"]),
            "vmhwm_kb": int(baseline["vmhwm_kb"]),
            "measured_bytes": int(baseline["measured_bytes"]),
            "peak_bytes": int(baseline["peak_bytes"]),
            "output_identical": bool(baseline["output_identical"]),
            "max_abs_diff": baseline["max_abs_diff"],
            "recall_unchanged": bool(baseline["recall_unchanged"]),
        },
        "measure_variants": variants_public,
        "memory_breakdown": breakdown,
        "instance_count": {
            "recommendation": "single",
            "rationale": (
                "单实例单线程串行 sidecar；bge-m3 ONNX 外置权重常驻约 2.27GB，多实例每实例一份权重"
                "（只读页 page-cache 部分共享），内存近似线性放大；优先单实例 + 提高 batch_limit / 调 ORT 参数，"
                "多实例前须先实测对比。"
            ),
        },
        "ort_params": params,
        "memory_high": {
            "recommended_bytes": recommended_high,
            "soft_vs_hard": "soft",
            "measured": True,
            "rationale": (
                "recommended_bytes = 向上取整 64MiB 的 max(2*稳态 VmRSS, 加载峰值 VmHWM)；"
                "MemoryHigh 软限触发回收不 OOM-kill；MemoryMax 硬限易在加载峰值 OOM-kill，不推荐。"
            ),
            "risk": "软限回收不改变输出；若回收导致编码延迟上升，须与输出一致/延迟实测同一门。",
        },
        "risks": risks,
        "maps_summary": (ro_snap or {}).get("maps_summary") or {},
        "ort_rule": {
            "output_identical_tolerance": OUTPUT_TOL,
            "topk_reference": "snapshots/vector_topk.json",
            "require_memory_measure": True,
        },
        "note": "R9-14 embed sidecar memory assessment (measure mode; stdlib; structure-only assertions)",
    }


# ─────────────────────────── CLI ───────────────────────────


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="R9-14 embed sidecar 内存只读评估")
    p.add_argument("--mode", choices=("read-only", "measure"), default="read-only")
    p.add_argument("--check-safe", default=None, metavar="PATH", help="检查路径是否生产 data（命中 → exit 2）")
    p.add_argument("--out", default=str(DEFAULT_OUT))
    p.add_argument("--pid", type=int, default=None, help="read-only 目标 pid（默认自动发现 shm_embed.py）")
    p.add_argument("--proc-root", default="/proc")
    p.add_argument("--hf-cache", default=str(HF_CACHE))
    p.add_argument("--port", type=int, default=DEFAULT_PORT, help="measure 临时端口（默认 18100）")
    p.add_argument("--python", default=DEFAULT_PYTHON_BIN)
    p.add_argument("--python-repo", default=str(PROD_PYTHON_REPO))
    p.add_argument("--max-mb", type=int, default=DEFAULT_MAX_MB, help="measure 子进程 RLIMIT_AS 上界（MiB）")
    p.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_SECS, help="measure 超时（秒）")
    p.add_argument("--ort-intra", type=int, default=None, help="仅 measure：显式测 ORT_INTRA_THREADS 变体")
    p.add_argument("--arena", choices=("on", "off"), default=None, help="仅 measure：显式测 arena 变体")
    p.add_argument("--pattern", choices=("on", "off"), default=None, help="仅 measure：显式测 mem_pattern 变体")
    p.add_argument("--graph-level", choices=("all", "extended", "basic", "disable"), default=None)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    if args.check_safe is not None:
        return check_safe(args.check_safe)
    if is_production_path(args.out):
        print(f"refuse production out path: {Path(args.out).resolve()}", file=sys.stderr)
        return 2
    if args.mode == "measure":
        return run_measure(args)
    snap = read_readonly_snapshot(pid=args.pid, proc_root=args.proc_root, hf_cache=args.hf_cache)
    report = build_readonly_report(snap, gpu_memory_readonly())
    validate_report(report)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n", encoding="utf-8")
    print(f"eval_embed_memory: wrote {out} (mode=read-only, pid={snap.get('pid')}, vmrss_kb={report['memory_breakdown']['vmrss_kb']})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
