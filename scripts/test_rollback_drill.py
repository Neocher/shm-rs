#!/usr/bin/env python3
"""check_retention.py / cleanup_rollback.py / rollback_drill.py / cutover.py 的
stdlib unittest（hermetic：tmp root + fixture）。

10 条断言逐条对应 design §6（抓什么 bug 见各 docstring）。不碰生产 data/、
不联网、不碰 systemctl；全部在 tmp root 上跑，唯一例外是「真实 ops/ 不被演练改动」
的只读断言（§6 #9）。
"""
import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
CHECK = SCRIPTS_DIR / "check_retention.py"
CLEANUP = SCRIPTS_DIR / "cleanup_rollback.py"
DRILL = SCRIPTS_DIR / "rollback_drill.py"
CUTOVER = SCRIPTS_DIR / "cutover.py"
REAL_ROOT = SCRIPTS_DIR.parent


def run(script, args):
    return subprocess.run(
        [sys.executable, str(script)] + args,
        capture_output=True,
        text=True,
    )


def dir_tree_hash(root):
    root = Path(root)
    entries = []
    for p in sorted(root.rglob("*")):
        if p.is_file():
            entries.append((p.relative_to(root).as_posix(),
                            hashlib.sha256(p.read_bytes()).hexdigest()))
    return json.dumps(entries, sort_keys=True)


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def drill_fixture(root, release_cycle=3):
    """tmp root：backup 备份目录 + ops/cutover_report.json（含 rollback_point）。"""
    root = Path(root)
    (root / "backup").mkdir(parents=True, exist_ok=True)
    (root / "backup" / "manifest.json").write_text('{"backup": true}\n')
    (root / "ops").mkdir(parents=True, exist_ok=True)
    rp = {
        "backup_path": str((root / "backup").resolve()),
        "data_checksum": sha256(root / "backup" / "manifest.json"),
        "recorded_at": None,
        "release_cycle": release_cycle,
    }
    report = {"schema_version": 1, "status": "planned", "generated_at": None,
              "checks": [], "rollback_point": rp, "reason": "fixture"}
    (root / "ops" / "cutover_report.json").write_text(json.dumps(report, sort_keys=True))
    return root


def live_shadow(comparable=True, passed=True, rate=1.0):
    surf = lambda m, t: {"comparable": comparable, "matched": m, "total": t, "note": ""}
    return {
        "schema_version": 1,
        "mode": "live",
        "passed": passed,
        "rate": rate,
        "threshold": 0.98,
        "total": 8,
        "matched": 8 if comparable else 0,
        "generated_at": None,
        "diff_samples": [],
        "surfaces": {
            "/health": surf(1, 1),
            "/memories/retrieve": surf(1, 1),
            "/search/vector": surf(8, 8),
        },
        "reason": "",
    }


def write_cutover_fixture(root):
    """让 cutover.py G1/G2/G3 全过的最小 fixture。"""
    root = Path(root)
    (root / "ops").mkdir(parents=True, exist_ok=True)
    (root / "ops" / "shadow_report.json").write_text(
        json.dumps(live_shadow(), sort_keys=True))
    d = root / "crates" / "shm-http" / "src"
    d.mkdir(parents=True, exist_ok=True)
    (d / "main.rs").write_text("fn main() {}\n")
    (root / "backup").mkdir(parents=True, exist_ok=True)
    (root / "backup" / "manifest.json").write_text('{"backup": true}\n')
    return root


class RetentionDrillTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)

    # §6 #1 —— cycle==current → exit 0 + in_window
    def test_retention_in_window(self):
        root = drill_fixture(self.root, release_cycle=5)
        proc = run(CHECK, ["--root", str(root), "--current-cycle", "5", "--json"])
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(json.loads(proc.stdout)["status"], "in_window")

    # §6 #2 —— cycle < current → exit 2 + expired
    def test_retention_expired(self):
        root = drill_fixture(self.root, release_cycle=5)
        proc = run(CHECK, ["--root", str(root), "--current-cycle", "6", "--json"])
        self.assertEqual(proc.returncode, 2, proc.stderr)
        self.assertEqual(json.loads(proc.stdout)["status"], "expired")

    # §6 #3 —— 无 rollback_point → exit 3 + missing
    def test_retention_missing(self):
        root = Path(self.root)
        (root / "ops").mkdir(parents=True, exist_ok=True)  # 空 ops，无 rollback 文件
        proc = run(CHECK, ["--root", str(root), "--current-cycle", "5", "--json"])
        self.assertEqual(proc.returncode, 3, proc.stderr)
        self.assertEqual(json.loads(proc.stdout)["status"], "missing")

    # §6 #4 —— cleanup 无 --force → exit 2 且产物仍在
    def test_cleanup_no_force_refused(self):
        root = drill_fixture(self.root, release_cycle=5)
        proc = run(CLEANUP, ["--root", str(root)])
        self.assertEqual(proc.returncode, 2, proc.stderr)
        self.assertTrue((root / "ops" / "cutover_report.json").is_file(),
                        "无 --force 时产物必须仍在")

    # §6 #5 —— cleanup --force → 产物删除，随后 check_retention → missing
    def test_cleanup_force_removes(self):
        root = drill_fixture(self.root, release_cycle=5)
        proc = run(CLEANUP, ["--root", str(root), "--force"])
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertFalse((root / "ops" / "cutover_report.json").exists(),
                         "--force 后 cutover_report.json 必须删除")
        proc2 = run(CHECK, ["--root", str(root), "--current-cycle", "5", "--json"])
        self.assertEqual(proc2.returncode, 3, proc2.stderr)
        self.assertEqual(json.loads(proc2.stdout)["status"], "missing")

    # §6 #6 —— rollback_drill dry-run → tmp root 零新增/改动
    def test_drill_dry_run_zero_write(self):
        root = drill_fixture(self.root, release_cycle=3)
        before = dir_tree_hash(root)
        proc = run(DRILL, ["--root", str(root), "--json"])
        self.assertEqual(proc.returncode, 0, proc.stderr)
        after = dir_tree_hash(root)
        self.assertEqual(before, after, "dry-run 不得写/改任何文件")

    # §6 #7 —— rollback_drill --apply → drill_report.json rolled_back:true + 三项 checks 全 ok
    def test_drill_apply_rolled_back(self):
        root = drill_fixture(self.root, release_cycle=3)
        proc = run(DRILL, ["--root", str(root), "--apply", "--json"])
        self.assertEqual(proc.returncode, 0, proc.stderr)
        report = json.loads((root / "drill_report.json").read_text())
        self.assertTrue(report["rolled_back"])
        self.assertFalse(report["dry_run"])
        self.assertIsNone(report["generated_at"])
        for c in report["checks"]:
            self.assertTrue(c["ok"], f"check {c['id']} 必须 ok")
        # 复用 rollback：ops/cutover_report.json 状态应已置 rolled_back
        self.assertEqual(
            json.loads((root / "ops" / "cutover_report.json").read_text())["status"],
            "rolled_back")

    # §6 #8 —— drill 两次 run 逐字节一致（generated_at:null）
    def test_drill_deterministic(self):
        r1 = drill_fixture(self.root, release_cycle=3)
        proc1 = run(DRILL, ["--root", str(r1), "--apply", "--json"])
        self.assertEqual(proc1.returncode, 0, proc1.stderr)
        b1 = (r1 / "drill_report.json").read_bytes()

        tmp2 = tempfile.TemporaryDirectory()
        self.addCleanup(tmp2.cleanup)
        r2 = drill_fixture(Path(tmp2.name), release_cycle=3)
        proc2 = run(DRILL, ["--root", str(r2), "--apply", "--json"])
        self.assertEqual(proc2.returncode, 0, proc2.stderr)
        b2 = (r2 / "drill_report.json").read_bytes()
        self.assertEqual(b1, b2, "两次 --apply 的 drill_report.json 必须逐字节一致")

    # §6 #9 —— drill 全程只在 tmp root，真实 ops/ 与生产 data/ 不变
    def test_drill_tmp_root_only(self):
        root = drill_fixture(self.root, release_cycle=3)
        real_ops = REAL_ROOT / "ops"
        real_ops_before = dir_tree_hash(real_ops) if real_ops.exists() else None
        proc = run(DRILL, ["--root", str(root), "--apply", "--json"])
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertTrue((root / "drill_report.json").is_file())
        self.assertFalse((REAL_ROOT / "drill_report.json").exists(),
                         "演练不得在真实仓库写 drill_report.json")
        if real_ops_before is not None:
            self.assertEqual(real_ops_before, dir_tree_hash(real_ops),
                             "真实 ops/ 不得被演练改动")

    # §6 #10 —— cutover --apply --release-cycle 7 → rollback_point.release_cycle == 7
    def test_cutover_records_release_cycle(self):
        root = write_cutover_fixture(self.root)
        proc = run(CUTOVER, ["--root", str(root), "--apply", "--release-cycle", "7",
                             "--backup-path", str(root / "backup"),
                             "--active-service", "py-shm", "--json"])
        self.assertEqual(proc.returncode, 0, proc.stderr)
        rp = json.loads((root / "ops" / "cutover_report.json").read_text())["rollback_point"]
        self.assertEqual(rp["release_cycle"], 7)


if __name__ == "__main__":
    unittest.main(verbosity=2)
