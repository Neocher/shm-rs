#!/usr/bin/env python3
"""SHM-RS R8 数据备份：data/（DB 目录 + JSON sidecar）→ 备份目录 + 确定性 manifest.json。

用法:
  backup_data.py --source <data_dir> --dest <backup_dir> [--apply] [--force] [--clean] [--json] [--exclude PATTERN ...]
  backup_data.py --verify-only --dest <backup_dir> [--json]

默认 **dry-run**（打印将复制的文件清单 + manifest 预览，零写入，exit 0）；
`--apply` 才真正复制，复制后逐文件重读并比对 sha256，不匹配 → exit 3。
`--force --clean` 才清空 dest 内全部条目后再复制（避免残留脏文件）；`--clean` 无 `--force` → 拒绝（exit 2）；
dry-run 不清理（零写入）。

manifest.json（`<dest>/manifest.json`，逐字节确定，无时间戳）:
  {"schema_version": 1, "generated_at": null, "source": "<绝对路径>",
   "files": [{"path": "...", "size": N, "sha256": "..."}, ...],
   "total_bytes": N, "file_count": M}
与 scripts/cutover.py G3（备份目录含 manifest.json）及 scripts/rollback.py
data_checksum（对 manifest.json 字节算 sha256）兼容。
files 按相对路径排序，同输入两次运行 byte-identical。

只读 --source：任何写只发生在 --dest；source == dest 或 dest 在 source 内 → 拒绝（exit 2）。

退出码:
  0  dry-run 预览完成（零写入）/ --apply 备份+校验成功 / --verify-only 校验通过
  2  拒绝: dest 存在且非空且无 --force；或 source == dest；或 dest 在 source 内；
     或 --clean 未配合 --force
  3  运行时错误: 必填参数缺失、source 缺失/不可读、IO 错误、
     复制后 sha256 不匹配、manifest 缺失/损坏/校验不匹配

stdlib only，无时钟、无网络、无随机（generated_at 恒 null）。
"""
import argparse
import fnmatch
import hashlib
import json
import os
import shutil
import sys
from pathlib import Path

MANIFEST_NAME = "manifest.json"
SCHEMA_VERSION = 1
_CHUNK = 1024 * 1024


def _json_bytes(obj) -> bytes:
    return (json.dumps(obj, indent=2, sort_keys=True) + "\n").encode("utf-8")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(_CHUNK)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def collect_files(source: Path, excludes) -> list:
    """递归收集 source 下全部文件（按相对 posix 路径排序），每项含 path/size/sha256。"""
    items = []
    for dirpath, dirnames, filenames in os.walk(source):
        dirnames.sort()
        for name in sorted(filenames):
            full = Path(dirpath) / name
            rel = full.relative_to(source).as_posix()
            if any(fnmatch.fnmatch(rel, pat) for pat in excludes):
                continue
            items.append({
                "path": rel,
                "size": full.stat().st_size,
                "sha256": sha256_file(full),
            })
    items.sort(key=lambda it: it["path"])
    return items


def build_manifest(source_abs: str, items: list) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "generated_at": None,
        "source": source_abs,
        "files": items,
        "total_bytes": sum(it["size"] for it in items),
        "file_count": len(items),
    }


def verify_dest(dest: Path, manifest: dict) -> list:
    """逐文件重读 dest 与 manifest 比对（size + sha256），并校核统计。返回问题列表。"""
    files = manifest.get("files")
    if not isinstance(files, list):
        return ["manifest.files 缺失或非列表"]
    problems = []
    total = 0
    for it in files:
        if not isinstance(it, dict) or not isinstance(it.get("path"), str) or not it["path"]:
            problems.append(f"manifest 条目缺 path: {it!r}")
            continue
        rel = it["path"]
        p = dest / rel
        if not p.is_file():
            problems.append(f"缺失文件: {rel}")
            continue
        actual_size = p.stat().st_size
        if actual_size != it.get("size"):
            problems.append(
                f"size 不匹配: {rel} expected={it.get('size')} actual={actual_size}"
            )
        total += it.get("size", 0)
        actual_sha = sha256_file(p)
        if actual_sha != it.get("sha256"):
            problems.append(
                f"sha256 不匹配: {rel} expected={it.get('sha256')} actual={actual_sha}"
            )
    if manifest.get("total_bytes") != total:
        problems.append(
            f"manifest.total_bytes 不匹配: manifest={manifest.get('total_bytes')} actual={total}"
        )
    if manifest.get("file_count") != len(files):
        problems.append(
            f"manifest.file_count 不匹配: manifest={manifest.get('file_count')} actual={len(files)}"
        )
    return problems


def copy_files(source: Path, dest: Path, items: list) -> None:
    for it in items:
        src = source / it["path"]
        dst = dest / it["path"]
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dst)


def clean_dest(dest: Path) -> None:
    """清空 dest 内全部条目（保留 dest 目录本身）；仅 --force --clean --apply 调用。"""
    for entry in sorted(dest.iterdir(), key=lambda p: p.name):
        if entry.is_dir() and not entry.is_symlink():
            shutil.rmtree(entry)
        else:
            entry.unlink()


def _emit(args, report: dict) -> None:
    if args.json:
        sys.stdout.write(json.dumps(report, indent=2, sort_keys=True) + "\n")
        return
    print(f"status: {report.get('status')}")
    print(f"mode: {report.get('mode')}")
    if report.get("source") is not None:
        print(f"source: {report['source']}")
    if report.get("dest") is not None:
        print(f"dest: {report['dest']}")
    if report.get("manifest_sha256") is not None:
        print(f"manifest_sha256: {report['manifest_sha256']}")
    manifest = report.get("manifest")
    if isinstance(manifest, dict):
        print(f"file_count: {manifest.get('file_count')}")
        print(f"total_bytes: {manifest.get('total_bytes')}")
        for it in manifest.get("files", []):
            print(f"  {it['path']}  size={it['size']}  sha256={it['sha256'][:16]}…")
    for prob in report.get("problems") or []:
        print(f"  [FAIL] {prob}")
    if report.get("reason"):
        print(f"reason: {report['reason']}")


def _report(mode: str, status: str, reason: str, **extra) -> dict:
    rpt = {
        "schema_version": SCHEMA_VERSION,
        "generated_at": None,
        "mode": mode,
        "status": status,
        "source": None,
        "dest": None,
        "file_count": 0,
        "total_bytes": 0,
        "manifest_sha256": None,
        "manifest": None,
        "problems": [],
        "reason": reason,
    }
    rpt.update(extra)
    return rpt


def _finish(args, rpt: dict, code: int) -> int:
    if code != 0 and rpt.get("status") == "error":
        sys.stderr.write(f"runtime error: {rpt.get('reason')}\n")
    _emit(args, rpt)
    return code


def _run_verify_only(args) -> int:
    mode = "verify-only"
    if not args.dest:
        return _finish(args, _report(mode, "error", "缺 --dest"), 3)
    dest = Path(args.dest).resolve()
    manifest_path = dest / MANIFEST_NAME
    if not manifest_path.is_file():
        return _finish(
            args,
            _report(mode, "error", f"manifest 缺失或不可读: {manifest_path}", dest=str(dest)),
            3,
        )
    try:
        manifest = json.loads(manifest_path.read_text())
    except (OSError, json.JSONDecodeError) as e:
        return _finish(
            args, _report(mode, "error", f"manifest 损坏: {e}", dest=str(dest)), 3
        )
    if not isinstance(manifest, dict):
        return _finish(
            args, _report(mode, "error", "manifest 非 JSON 对象", dest=str(dest)), 3
        )
    try:
        problems = verify_dest(dest, manifest)
    except OSError as e:
        return _finish(
            args, _report(mode, "error", f"校验 IO 错误: {e}", dest=str(dest)), 3
        )
    rpt = _report(
        mode,
        "ok" if not problems else "error",
        "验证通过（dest 文件与 manifest 一致）" if not problems else "校验失败：dest 文件与 manifest 不一致",
        dest=str(dest),
        file_count=manifest.get("file_count", 0),
        total_bytes=manifest.get("total_bytes", 0),
        manifest_sha256=hashlib.sha256(_json_bytes(manifest)).hexdigest(),
        problems=problems,
    )
    return _finish(args, rpt, 0 if not problems else 3)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(
        prog="backup_data.py",
        description="SHM-RS R8 数据备份（dry-run 默认，--apply 才写入；确定性 manifest.json）",
    )
    p.add_argument("--source", default=None, help="数据目录（备份模式必填；只读）")
    p.add_argument("--dest", default=None, help="备份目录（必填）")
    p.add_argument("--apply", action="store_true", help="真正复制并校验（默认 dry-run 零写入）")
    p.add_argument("--force", action="store_true", help="dest 存在且非空时覆盖")
    p.add_argument(
        "--clean", action="store_true",
        help="仅与 --force 连用：清空 dest 内全部旧条目后再复制（无 --clean 行为不变）",
    )
    p.add_argument("--json", action="store_true", help="机器可读报告打到 stdout")
    p.add_argument(
        "--exclude", action="append", default=[], metavar="PATTERN",
        help="排除相对路径 glob（可重复；默认不排除任何文件）",
    )
    p.add_argument(
        "--verify-only", action="store_true",
        help="只校验 dest/manifest.json 与 dest 文件的一致性（不复制、不写入）",
    )
    args = p.parse_args(argv)

    if args.verify_only:
        return _run_verify_only(args)

    mode = "apply" if args.apply else "dry-run"
    if not args.source:
        return _finish(args, _report(mode, "error", "缺必填参数 --source"), 3)
    if not args.dest:
        return _finish(args, _report(mode, "error", "缺必填参数 --dest"), 3)
    if args.clean and not args.force:
        return _finish(
            args,
            _report(
                mode, "refused",
                "拒绝：--clean 需要配合 --force（仅 --force --clean 才清 dest）",
            ),
            2,
        )

    source = Path(args.source).resolve()
    dest = Path(args.dest).resolve()

    # 1) source 必须存在、可读、是目录 → 否则运行时错误 exit 3
    if not source.is_dir():
        return _finish(
            args,
            _report(mode, "error", f"source 缺失或不是目录: {source}", source=str(source), dest=str(dest)),
            3,
        )
    try:
        os.listdir(source)
    except OSError as e:
        return _finish(
            args,
            _report(mode, "error", f"source 不可读: {e}", source=str(source), dest=str(dest)),
            3,
        )

    # 2) 源/目标重叠守卫（绝不把备份写回源）→ 拒绝 exit 2
    if dest == source:
        return _finish(
            args,
            _report(mode, "refused", "拒绝：source == dest", source=str(source), dest=str(dest)),
            2,
        )
    if dest.is_relative_to(source):
        return _finish(
            args,
            _report(mode, "refused", "拒绝：dest 在 source 内", source=str(source), dest=str(dest)),
            2,
        )

    # 3) dest 非法状态守卫
    if dest.exists() and not dest.is_dir():
        return _finish(
            args,
            _report(mode, "error", f"dest 已存在但不是目录: {dest}", source=str(source), dest=str(dest)),
            3,
        )
    if dest.is_dir() and any(dest.iterdir()) and not args.force:
        return _finish(
            args,
            _report(
                mode, "refused",
                "拒绝：dest 存在且非空（用 --force 覆盖）",
                source=str(source), dest=str(dest),
            ),
            2,
        )

    # 4) 收集源文件（只读）+ 确定性 manifest
    try:
        items = collect_files(source, args.exclude)
    except OSError as e:
        return _finish(
            args,
            _report(mode, "error", f"扫描 source 失败: {e}", source=str(source), dest=str(dest)),
            3,
        )
    manifest = build_manifest(str(source), items)
    manifest_bytes = _json_bytes(manifest)
    manifest_sha = hashlib.sha256(manifest_bytes).hexdigest()
    base = dict(
        source=str(source),
        dest=str(dest),
        file_count=manifest["file_count"],
        total_bytes=manifest["total_bytes"],
        manifest_sha256=manifest_sha,
        manifest=manifest,
    )

    if not args.apply:
        return _finish(
            args,
            _report(mode, "ok", "dry-run: 零写入", **base),
            0,
        )

    # 5) --apply: 复制 → 逐文件重读校验 → 写 manifest
    try:
        dest.mkdir(parents=True, exist_ok=True)
        if args.clean:
            clean_dest(dest)
        copy_files(source, dest, items)
    except OSError as e:
        return _finish(args, _report(mode, "error", f"复制失败: {e}", **base), 3)

    try:
        problems = verify_dest(dest, manifest)
    except OSError as e:
        return _finish(args, _report(mode, "error", f"复制后校验 IO 错误: {e}", **base), 3)
    if problems:
        return _finish(
            args,
            _report(mode, "error", "复制后 sha256 校验失败", problems=problems, **base),
            3,
        )

    try:
        (dest / MANIFEST_NAME).write_bytes(manifest_bytes)
    except OSError as e:
        return _finish(args, _report(mode, "error", f"写 manifest 失败: {e}", **base), 3)

    return _finish(
        args,
        _report(mode, "ok", f"备份完成并校验通过（{manifest['file_count']} 文件）", **base),
        0,
    )


if __name__ == "__main__":
    sys.exit(main())
