#!/usr/bin/env python3
"""SHM-RS R0 生产库只读副本夹具生成器（TASK-20261228-01）。

把 295MB 生产 OverGraph 库 `cp -a` 到不入 git 的 `target/fixtures/shm_overgraph_db/`，
并写 `target/fixtures/prod_fixture_manifest.json`（copied_at:null 逐字节确定）。

诚实点：
- 生产 `data/shm_overgraph_db/` 只作 `cp -a` 源，**绝不** `DatabaseEngine::open` 生产路径、
  绝不写生产 data/。
- 拷完用 Rust 侧（`cargo run --example measure_overgraph`）open 副本自检 `node_count>0`
  并实测 `node_count_open`（含 WAL 重放，与 tests/prod_fixture.rs 同一口径）；
  失败有限重试 3 次重新 cp，仍失败非零报错。全程不 stop/改生产服务。
- `node_count_segments` 由副本 manifest.current 的 segments 求和（纯 JSON 解析，确定）。
- 幂等：源 manifest.current 的 mtime_ns + sha256 与已记录一致 → skipped 退出 0。
- 缺生产库 → 非零 FAIL；`--skip` 才静默 0（仅 CI）。

用法:
  python3 scripts/capture_prod_fixture.py                 # 默认生产路径 + target/fixtures
  SHM_FIXTURE_DIR=/x python3 scripts/capture_prod_fixture.py   # 覆盖夹具根目录
  python3 scripts/capture_prod_fixture.py --source /path/to/db   # 覆盖源（测试用假源）
  python3 scripts/capture_prod_fixture.py --skip          # 缺库静默跳过（CI）
"""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

DEFAULT_SOURCE = Path("/home/user/self-evolving-hypergraph-memory/data/shm_overgraph_db")
DEFAULT_FIXTURE_DIR = ROOT / "target" / "fixtures"

MANIFEST_NAME = "prod_fixture_manifest.json"
DB_DIR_NAME = "shm_overgraph_db"


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _manifest_id_key(source: Path) -> tuple[int, str] | None:
    """源 manifest.current 的 (mtime_ns, sha256)，作为幂等判定键。"""
    mc = source / "manifest.current"
    if not mc.is_file():
        return None
    return (mc.stat().st_mtime_ns, _sha256_file(mc))


def _measure(fixture_db: Path) -> tuple[int, int] | None:
    """Rust 侧 open 副本自检：返回 (node_count, readonly_sum)；失败 None。

    `cargo run --example measure_overgraph -- <db>` 用 drop（不 close）保证副本 pristine，
    且 node_count 口径与 tests/prod_fixture.rs 完全一致（含 WAL 重放）。
    """
    proc = subprocess.run(
        ["cargo", "run", "--quiet", "--example", "measure_overgraph", "--", str(fixture_db)],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        print(f"measure failed (exit {proc.returncode}): {proc.stderr.strip()}", file=sys.stderr)
        return None
    node_count = readonly_sum = None
    for line in proc.stdout.splitlines():
        line = line.strip()
        if line.startswith("node_count="):
            node_count = int(line.split("=", 1)[1])
        elif line.startswith("readonly_sum="):
            readonly_sum = int(line.split("=", 1)[1])
    if node_count is None or readonly_sum is None:
        print(f"measure output unparseable: {proc.stdout!r}", file=sys.stderr)
        return None
    return (node_count, readonly_sum)


def _hard_refuse_write(path: Path) -> bool:
    """拒绝把生产 data/ 路径当写入目标。返回 True 表示应拒绝。"""
    resolved = path.resolve()
    parts = set(resolved.parts)
    # 夹具目录绝不能落在生产 data/ 之下（含其本身）。
    prod_data = Path("/home/user/self-evolving-hypergraph-memory/data").resolve()
    if resolved == prod_data or prod_data in resolved.parents:
        return True
    return False


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", type=str, default=str(DEFAULT_SOURCE))
    ap.add_argument("--skip", action="store_true", help="缺源时静默跳过（退出 0，仅 CI）")
    ap.add_argument(
        "--retries",
        type=int,
        default=3,
        help="热拷贝自检失败后的最大 cp 重试次数",
    )
    args = ap.parse_args()

    source = Path(args.source)
    fixture_root = Path(__import__("os").environ.get("SHM_FIXTURE_DIR", str(DEFAULT_FIXTURE_DIR)))
    fixture_db = fixture_root / DB_DIR_NAME
    manifest_path = fixture_root / MANIFEST_NAME

    # 缺源处理
    mc = source / "manifest.current"
    if not mc.is_file():
        if args.skip:
            print(f"skipped: 生产库缺失（{source}），--skip 静默跳过", file=sys.stderr)
            return 0
        print(f"FAIL: 生产库缺失，无法生成夹具（{source}）", file=sys.stderr)
        return 2

    # 写目标硬拒绝（夹具根不能落在生产 data/ 下）
    if _hard_refuse_write(fixture_root):
        print(f"FAIL: 夹具目录 {fixture_root} 落在生产 data/ 下，拒绝写入", file=sys.stderr)
        return 2

    id_key = _manifest_id_key(source)

    # 幂等：已记录的 (mtime_ns, sha256) 与当前源一致 → 跳过重录
    if manifest_path.is_file():
        try:
            prev = json.loads(manifest_path.read_text(encoding="utf-8"))
            if (
                prev.get("source_manifest_mtime_ns") == id_key[0]
                and prev.get("source_manifest_sha256") == id_key[1]
            ):
                print(
                    f"skipped: 源 manifest 未变（mtime_ns={id_key[0]} "
                    f"sha256={id_key[1][:12]}…），复用现有夹具"
                )
                return 0
        except (json.JSONDecodeError, KeyError):
            pass  # 记录损坏 → 重录

    # 记录源 manifest sha256_before（证明 cp 不改生产）
    source_sha_before = id_key[1]

    # cp -a + 热拷贝自检（失败重试）
    last_err: str | None = None
    for attempt in range(1, args.retries + 1):
        # 重新 cp（先删旧副本）
        if fixture_db.exists():
            shutil.rmtree(fixture_db)
        fixture_db.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(source, fixture_db, symlinks=True)

        # 源 manifest sha256_after（cp 后源未被改动的佐证）
        source_sha_after = _manifest_id_key(source)[1]

        # 解析副本 manifest → node_count_segments（纯 JSON，确定）
        try:
            copied_manifest = json.loads(
                (fixture_db / "manifest.current").read_text(encoding="utf-8")
            )
            node_count_segments = sum(
                int(s["node_count"]) for s in copied_manifest.get("segments", [])
            )
            num_segments = len(copied_manifest.get("segments", []))
        except (json.JSONDecodeError, KeyError, TypeError) as e:
            last_err = f"副本 manifest.current 解析失败: {e}"
            print(f"attempt {attempt}: {last_err}", file=sys.stderr)
            continue

        # Rust 侧 open 自检（node_count_open + readonly_sum，含 WAL 重放）
        measured = _measure(fixture_db)
        if measured is None or measured[0] <= 0:
            last_err = f"open 自检失败或 node_count<=0: {measured}"
            print(f"attempt {attempt}: {last_err}", file=sys.stderr)
            continue

        node_count_open, readonly_sum = measured

        manifest = {
            "source_path": str(source),
            "copied_at": None,
            "source_manifest_mtime_ns": id_key[0],
            "source_manifest_sha256": source_sha_before,
            "source_manifest_sha256_after": source_sha_after,
            "node_count_open": node_count_open,
            "node_count_segments": node_count_segments,
            "node_count_readonly_sum": readonly_sum,
            "num_segments": num_segments,
        }
        manifest_path.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        print(
            f"ok: node_count_open={node_count_open} node_count_segments={node_count_segments} "
            f"readonly_sum={readonly_sum} num_segments={num_segments}"
        )
        return 0

    print(f"FAIL: 热拷贝自检 {args.retries} 次均失败（最后：{last_err}）", file=sys.stderr)
    return 3


if __name__ == "__main__":
    sys.exit(main())
