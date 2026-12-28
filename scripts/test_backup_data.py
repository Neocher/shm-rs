#!/usr/bin/env python3
"""scripts/backup_data.py 的 stdlib unittest（hermetic：tmp 假 data 树）。

B1–B10 逐条对应 design §4.2（抓什么 bug 见各 docstring），另含 cutover G3 /
rollback data_checksum 兼容断言。不碰生产 data/、不碰 systemd、不联网。
被 `./verify.sh all` 的 `python3 -m unittest discover -s scripts` 收。
"""
import hashlib
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
BACKUP = SCRIPTS_DIR / "backup_data.py"

if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))
import cutover  # noqa: E402
import rollback  # noqa: E402

MANIFEST = "manifest.json"


def run(args):
    return subprocess.run(
        [sys.executable, str(BACKUP)] + [str(a) for a in args],
        capture_output=True,
        text=True,
    )


def make_source(root: Path) -> Path:
    """假 data/ 树：伪 shm_overgraph_db/（两层）+ 若干 JSON sidecar。"""
    src = root / "data"
    (src / "shm_overgraph_db" / "segments").mkdir(parents=True)
    (src / "shm_overgraph_db" / "manifest.current").write_bytes(
        b'{"schema_version":1,"generation":3}\n'
    )
    (src / "shm_overgraph_db" / "manifest.prev").write_bytes(
        b'{"schema_version":1,"generation":2}\n'
    )
    (src / "shm_overgraph_db" / "segments" / "seg_0001.log").write_bytes(
        b"segment-0001\n" * 10
    )
    (src / "audit_chain.json").write_bytes(
        b'{"blocks":[{"idx":0}],"chain_verified":true}\n'
    )
    (src / "community_members_index.json").write_bytes(
        b'{"community:0":{"members":[]}}\n'
    )
    (src / "entity_aliases.json").write_bytes(b'{"aliases":{}}\n')
    return src


def tree_hashes(root: Path, skip=()) -> dict:
    out = {}
    for p in sorted(root.rglob("*")):
        if p.is_file():
            rel = p.relative_to(root).as_posix()
            if rel in skip:
                continue
            out[rel] = hashlib.sha256(p.read_bytes()).hexdigest()
    return out


class BackupDataTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="shm-backup-test-")
        self.tmp = Path(self._tmp.name)
        self.src = make_source(self.tmp)

    def tearDown(self):
        self._tmp.cleanup()

    # ---- B1–B10 ----

    def test_b1_apply_copies_all_source_files(self):
        """B1：--apply 后 dest 含全部源文件（逐相对路径 set-equal、内容一致）。
        抓：复制遗漏 sidecar 或 DB 子文件 → 备份不完整。"""
        dest = self.tmp / "backup"
        r = run(["--source", self.src, "--dest", dest, "--apply"])
        self.assertEqual(r.returncode, 0, r.stderr + r.stdout)
        src_set = {p.relative_to(self.src).as_posix() for p in self.src.rglob("*") if p.is_file()}
        dest_set = {p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file()}
        self.assertEqual(dest_set - {MANIFEST}, src_set)
        for rel in src_set:
            self.assertEqual((dest / rel).read_bytes(), (self.src / rel).read_bytes(), rel)

    def test_b2_manifest_sha256_matches_source(self):
        """B2：manifest files[].sha256 == 源文件真实 sha256（抓：哈希造假/未算）。"""
        dest = self.tmp / "backup"
        r = run(["--source", self.src, "--dest", dest, "--apply"])
        self.assertEqual(r.returncode, 0, r.stderr + r.stdout)
        manifest = json.loads((dest / MANIFEST).read_text())
        self.assertEqual(len(manifest["files"]), len(tree_hashes(self.src)))
        for it in manifest["files"]:
            actual = hashlib.sha256((self.src / it["path"]).read_bytes()).hexdigest()
            self.assertEqual(it["sha256"], actual, it["path"])
            self.assertEqual(it["size"], (self.src / it["path"]).stat().st_size, it["path"])

    def test_b3_manifest_is_byte_identical_across_runs(self):
        """B3：两次同输入运行 → manifest byte-identical（无时间戳）。
        抓：manifest 含时间戳 → data_checksum 漂移，rollback 校验必失败。"""
        dest1, dest2 = self.tmp / "backup1", self.tmp / "backup2"
        r1 = run(["--source", self.src, "--dest", dest1, "--apply"])
        r2 = run(["--source", self.src, "--dest", dest2, "--apply"])
        self.assertEqual(r1.returncode, 0, r1.stderr + r1.stdout)
        self.assertEqual(r2.returncode, 0, r2.stderr + r2.stdout)
        m1 = (dest1 / MANIFEST).read_bytes()
        m2 = (dest2 / MANIFEST).read_bytes()
        self.assertEqual(m1, m2)
        manifest = json.loads(m1)
        self.assertIsNone(manifest["generated_at"])
        # 同一 dest 重跑（--force）仍逐字节一致
        r3 = run(["--source", self.src, "--dest", dest1, "--apply", "--force"])
        self.assertEqual(r3.returncode, 0, r3.stderr + r3.stdout)
        self.assertEqual((dest1 / MANIFEST).read_bytes(), m1)

    def test_b4_dry_run_writes_nothing(self):
        """B4：dry-run（无 --apply）→ dest 不产生任何文件，exit 0（抓：dry-run 误写备份）。"""
        dest = self.tmp / "backup"
        before = tree_hashes(self.src)
        r = run(["--source", self.src, "--dest", dest, "--json"])
        self.assertEqual(r.returncode, 0, r.stderr + r.stdout)
        self.assertFalse(dest.exists(), "dry-run 不得创建 dest")
        self.assertEqual(tree_hashes(self.src), before, "dry-run 不得修改 source")
        report = json.loads(r.stdout)
        self.assertEqual(report["mode"], "dry-run")
        self.assertEqual(report["status"], "ok")
        self.assertEqual(report["file_count"], len(before))

    def test_b5_non_empty_dest_without_force_refused(self):
        """B5：dest 已存在且非空、无 --force → exit 2 且不覆盖（抓：覆盖策略缺失，误删旧备份）。"""
        dest = self.tmp / "backup"
        dest.mkdir()
        (dest / "stale.txt").write_bytes(b"old-backup\n")
        for extra in ([], ["--apply"]):
            r = run(["--source", self.src, "--dest", dest] + extra)
            self.assertEqual(r.returncode, 2, f"args={extra} out={r.stdout} err={r.stderr}")
        self.assertEqual((dest / "stale.txt").read_bytes(), b"old-backup\n")
        self.assertFalse((dest / MANIFEST).exists())

    def test_b6_force_overwrites(self):
        """B6：--force → 覆盖成功（抓：--force 失效）。"""
        dest = self.tmp / "backup"
        dest.mkdir()
        (dest / "stale.txt").write_bytes(b"old-backup\n")
        # 预置一个与源内容不同的同名文件，验证 --force 真覆盖
        (dest / "audit_chain.json").write_bytes(b"tampered-old\n")
        r = run(["--source", self.src, "--dest", dest, "--apply", "--force"])
        self.assertEqual(r.returncode, 0, r.stderr + r.stdout)
        self.assertTrue((dest / MANIFEST).is_file())
        self.assertEqual(
            (dest / "audit_chain.json").read_bytes(),
            (self.src / "audit_chain.json").read_bytes(),
        )
        self.assertEqual(run(["--verify-only", "--dest", dest]).returncode, 0)

    def test_b7_source_equals_dest_and_dest_inside_source_refused(self):
        """B7：source == dest、或 dest 在 source 内 → exit 2（抓：备份写回源，违反「绝不写生产」）。"""
        before = tree_hashes(self.src)
        r = run(["--source", self.src, "--dest", self.src, "--apply"])
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertEqual(tree_hashes(self.src), before)

        nested = self.src / "backup"
        r2 = run(["--source", self.src, "--dest", nested, "--apply"])
        self.assertEqual(r2.returncode, 2, r2.stdout + r2.stderr)
        self.assertFalse(nested.exists())
        self.assertEqual(tree_hashes(self.src), before)

    def test_b8_missing_source_is_runtime_error(self):
        """B8：--source 缺失 → exit 3（抓：缺源错误未报，静默假成功）。"""
        dest = self.tmp / "backup"
        r = run(["--source", self.tmp / "no-such-data", "--dest", dest, "--apply"])
        self.assertEqual(r.returncode, 3, r.stdout + r.stderr)
        self.assertFalse(dest.exists())
        # source 是文件而非目录同样 exit 3
        f = self.tmp / "not-a-dir"
        f.write_bytes(b"x")
        r2 = run(["--source", f, "--dest", dest, "--apply"])
        self.assertEqual(r2.returncode, 3, r2.stdout + r2.stderr)

    def test_b9_tamper_after_apply_detected(self):
        """B9：--apply 后篡改目标某文件 → 校验重跑 sha256 不匹配 → exit 3（抓：复制损坏未被捕获）。"""
        dest = self.tmp / "backup"
        r = run(["--source", self.src, "--dest", dest, "--apply"])
        self.assertEqual(r.returncode, 0, r.stderr + r.stdout)
        self.assertEqual(run(["--verify-only", "--dest", dest]).returncode, 0)

        target = dest / "audit_chain.json"
        target.write_bytes(target.read_bytes() + b"tampered")
        rv = run(["--verify-only", "--dest", dest, "--json"])
        self.assertEqual(rv.returncode, 3, rv.stdout + rv.stderr)
        report = json.loads(rv.stdout)
        self.assertEqual(report["status"], "error")
        self.assertTrue(any("audit_chain.json" in p for p in report["problems"]))

        # 缺失目标文件同样 exit 3
        (dest / "entity_aliases.json").unlink()
        rv2 = run(["--verify-only", "--dest", dest])
        self.assertEqual(rv2.returncode, 3, rv2.stdout + rv2.stderr)

    def test_b10_manifest_stats_match_actual(self):
        """B10：manifest total_bytes/file_count == 实际（抓：manifest 统计造假）。"""
        dest = self.tmp / "backup"
        r = run(["--source", self.src, "--dest", dest, "--apply"])
        self.assertEqual(r.returncode, 0, r.stderr + r.stdout)
        manifest = json.loads((dest / MANIFEST).read_text())
        files = manifest["files"]
        self.assertEqual(manifest["file_count"], len(files))
        self.assertEqual(manifest["total_bytes"], sum(it["size"] for it in files))
        actual_bytes = sum(p.stat().st_size for p in self.src.rglob("*") if p.is_file())
        actual_count = sum(1 for p in self.src.rglob("*") if p.is_file())
        self.assertEqual(manifest["total_bytes"], actual_bytes)
        self.assertEqual(manifest["file_count"], actual_count)
        # files 按相对路径排序（确定性）
        self.assertEqual([it["path"] for it in files], sorted(it["path"] for it in files))

    # ---- --clean（P3：--force --clean 清 dest 残留）----

    def test_clean_with_force_removes_stale_files(self):
        """P3：--force --clean 清空 dest 旧残留（含旧子目录）+ 复制后仅含源文件与 manifest。
        抓：--force 覆盖不清旧文件 → 备份目录残留脏文件，破坏「完整可恢复」。"""
        dest = self.tmp / "backup"
        dest.mkdir()
        (dest / "stale.txt").write_bytes(b"old-backup\n")
        (dest / "stale_dir").mkdir()
        (dest / "stale_dir" / "stale2.bin").write_bytes(b"stale2\n")
        r = run(["--source", self.src, "--dest", dest, "--apply", "--force", "--clean"])
        self.assertEqual(r.returncode, 0, r.stderr + r.stdout)
        self.assertFalse((dest / "stale.txt").exists(), "残留文件未清")
        self.assertFalse((dest / "stale_dir").exists(), "残留目录未清")
        dest_set = {p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file()}
        src_set = {p.relative_to(self.src).as_posix() for p in self.src.rglob("*") if p.is_file()}
        self.assertEqual(dest_set - {MANIFEST}, src_set)
        self.assertEqual(run(["--verify-only", "--dest", dest]).returncode, 0)

    def test_clean_requires_force_and_dry_run_does_not_clean(self):
        """P3：--clean 无 --force → exit 2 拒绝；dry-run（--force --clean 无 --apply）不清理、零写。
        抓：--clean 单独就清 dest（缺 --force 护栏）/ dry-run 误删。"""
        dest = self.tmp / "backup"
        dest.mkdir()
        (dest / "stale.txt").write_bytes(b"old-backup\n")
        r = run(["--source", self.src, "--dest", dest, "--apply", "--clean"])
        self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
        self.assertEqual((dest / "stale.txt").read_bytes(), b"old-backup\n")
        # 空 dest 下 --clean 无 --force 同样被拒（否则会被「dest 非空」守卫误盖过，测不到 --clean 护栏）
        empty_dest = self.tmp / "empty-backup"
        empty_dest.mkdir()
        r_empty = run(["--source", self.src, "--dest", empty_dest, "--apply", "--clean"])
        self.assertEqual(r_empty.returncode, 2, r_empty.stdout + r_empty.stderr)
        self.assertFalse(any(empty_dest.iterdir()), "被拒绝时不得写入 dest")
        r2 = run(["--source", self.src, "--dest", dest, "--force", "--clean"])
        self.assertEqual(r2.returncode, 0, r2.stdout + r2.stderr)
        self.assertEqual((dest / "stale.txt").read_bytes(), b"old-backup\n")
        self.assertFalse((dest / MANIFEST).exists())

    def test_force_without_clean_keeps_stale_files(self):
        """P3：无 --clean 时行为不变（--force 覆盖但不清 dest 残留）。"""
        dest = self.tmp / "backup"
        dest.mkdir()
        (dest / "stale.txt").write_bytes(b"old-backup\n")
        r = run(["--source", self.src, "--dest", dest, "--apply", "--force"])
        self.assertEqual(r.returncode, 0, r.stderr + r.stdout)
        self.assertEqual((dest / "stale.txt").read_bytes(), b"old-backup\n")
        self.assertEqual(run(["--verify-only", "--dest", dest]).returncode, 0)

    # ---- 兼容性（cutover G3 / rollback data_checksum）----

    def test_compat_with_cutover_g3_and_rollback_checksum(self):
        """manifest 结构满足 cutover.py check_g3（含 manifest.json）与 rollback.py
        backup_checksum（对 manifest.json 字节 sha256 = data_checksum）。"""
        dest = self.tmp / "backup"
        r = run(["--source", self.src, "--dest", dest, "--apply"])
        self.assertEqual(r.returncode, 0, r.stderr + r.stdout)
        ok, detail = cutover.check_g3(str(dest), "shm-python.service")
        self.assertTrue(ok, detail)
        manifest_bytes = (dest / MANIFEST).read_bytes()
        expected = hashlib.sha256(manifest_bytes).hexdigest()
        self.assertEqual(cutover.backup_checksum(str(dest)), expected)
        self.assertEqual(rollback.backup_checksum(str(dest)), expected)
        manifest = json.loads(manifest_bytes)
        self.assertEqual(manifest["schema_version"], 1)
        self.assertEqual(manifest["source"], str(self.src.resolve()))

    def test_json_report_apply(self):
        """--json 报告可解析且含 manifest_sha256；与 dest/manifest.json 字节哈希一致。"""
        dest = self.tmp / "backup"
        r = run(["--source", self.src, "--dest", dest, "--apply", "--json"])
        self.assertEqual(r.returncode, 0, r.stderr + r.stdout)
        report = json.loads(r.stdout)
        self.assertEqual(report["mode"], "apply")
        self.assertEqual(report["status"], "ok")
        actual = hashlib.sha256((dest / MANIFEST).read_bytes()).hexdigest()
        self.assertEqual(report["manifest_sha256"], actual)


if __name__ == "__main__":
    unittest.main()
