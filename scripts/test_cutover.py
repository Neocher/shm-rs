#!/usr/bin/env python3
"""cutover.py / rollback.py 的 stdlib unittest（hermetic：tmp root + fixture）。

18 条断言逐条对应 design §6（抓什么 bug 见各 docstring）。不碰生产 data/、
不联网、不碰 systemctl；只读真实仓库 ops/shadow_report.json 做「当前状态 BLOCKED」断言。
"""
import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
CUTOVER = SCRIPTS_DIR / "cutover.py"
ROLLBACK = SCRIPTS_DIR / "rollback.py"
REAL_ROOT = SCRIPTS_DIR.parent


def run(script, args):
    return subprocess.run(
        [sys.executable, str(script)] + args,
        capture_output=True,
        text=True,
    )


def live_shadow(mode="live", comparable=True, passed=True, rate=1.0, threshold=0.98):
    surf = lambda m, t: {"comparable": comparable, "matched": m, "total": t, "note": ""}
    return {
        "schema_version": 1,
        "mode": mode,
        "passed": passed,
        "rate": rate,
        "threshold": threshold,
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


def write_fixture(root, shadow, with_bin="main_rs", with_backup=True):
    """with_bin: "main_rs" | "cargo_bin" | None"""
    root = Path(root)
    (root / "ops").mkdir(parents=True, exist_ok=True)
    (root / "ops" / "shadow_report.json").write_text(json.dumps(shadow, sort_keys=True))
    if with_bin == "main_rs":
        d = root / "crates" / "shm-http" / "src"
        d.mkdir(parents=True, exist_ok=True)
        (d / "main.rs").write_text("fn main() {}\n")
    elif with_bin == "cargo_bin":
        d = root / "crates" / "shm-http"
        d.mkdir(parents=True, exist_ok=True)
        (d / "Cargo.toml").write_text('[[bin]]\nname = "shm-http"\n')
    if with_backup:
        (root / "backup").mkdir(parents=True, exist_ok=True)
        (root / "backup" / "manifest.json").write_text('{"backup": true}\n')
    return root


def full_fixture(tmp, **kw):
    return write_fixture(tmp, live_shadow(**{k: v for k, v in kw.items() if k in
                                             ("mode", "comparable", "passed", "rate", "threshold")}),
                         with_bin=kw.get("with_bin", "main_rs"),
                         with_backup=kw.get("with_backup", True))


def dir_tree_hash(root):
    root = Path(root)
    entries = []
    for p in sorted(root.rglob("*")):
        if p.is_file():
            entries.append((p.relative_to(root).as_posix(),
                            hashlib.sha256(p.read_bytes()).hexdigest()))
    return json.dumps(entries, sort_keys=True)


class CutoverTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)

    def _backup_args(self):
        return ["--backup-path", str(self.root / "backup"), "--active-service", "py-shm"]

    def _json_report(self, proc):
        return json.loads(proc.stdout)

    # §6 #1 —— dry-run 零写：比目录树哈希
    def test_dry_run_zero_write(self):
        root = full_fixture(self.root)
        before = dir_tree_hash(root)
        proc = run(CUTOVER, ["--root", str(root)] + self._backup_args())
        self.assertEqual(proc.returncode, 0, proc.stderr)
        after = dir_tree_hash(root)
        self.assertEqual(before, after, "dry-run 不得写/改任何文件")

    # §6 #2 —— 当前真实状态必须 BLOCKED：G1 仍 False（offline shadow），G2 因 R3 引入
    # crates/shm-server [[bin]] 已转 True（TASK-20261228-11 同步更新）
    def test_real_state_blocked_g1(self):
        proc = run(CUTOVER, ["--root", str(REAL_ROOT), "--json"])
        self.assertEqual(proc.returncode, 2, proc.stderr)
        rpt = self._json_report(proc)
        self.assertEqual(rpt["status"], "blocked")
        by_id = {c["id"]: c for c in rpt["checks"]}
        self.assertFalse(by_id["G1"]["ok"])
        self.assertTrue(by_id["G2"]["ok"])
        self.assertIn("live", by_id["G1"]["detail"])  # offline 不能作切主闸

    # §6 #3a —— live + 全 comparable + passed + rate>=阈值 → G1 ok（exit 0）
    def test_g1_live_pass(self):
        root = full_fixture(self.root)
        proc = run(CUTOVER, ["--root", str(root), "--json"] + self._backup_args())
        self.assertEqual(proc.returncode, 0, proc.stderr)
        by_id = {c["id"]: c for c in self._json_report(proc)["checks"]}
        self.assertTrue(by_id["G1"]["ok"])

    # §6 #3b —— offline + 全 comparable → G1 fail（detail 写 offline）
    def test_g1_offline_fail(self):
        root = full_fixture(self.root, mode="offline")
        proc = run(CUTOVER, ["--root", str(root), "--json"] + self._backup_args())
        self.assertEqual(proc.returncode, 2, proc.stderr)
        by_id = {c["id"]: c for c in self._json_report(proc)["checks"]}
        self.assertFalse(by_id["G1"]["ok"])
        self.assertIn("offline", by_id["G1"]["detail"])

    # §6 #3c —— live + 一面 comparable=false → G1 fail
    def test_g1_one_incomparable_fail(self):
        shadow = live_shadow()
        shadow["surfaces"]["/health"]["comparable"] = False
        root = write_fixture(self.root, shadow)
        proc = run(CUTOVER, ["--root", str(root), "--json"] + self._backup_args())
        self.assertEqual(proc.returncode, 2, proc.stderr)
        by_id = {c["id"]: c for c in self._json_report(proc)["checks"]}
        self.assertFalse(by_id["G1"]["ok"])
        self.assertIn("comparable", by_id["G1"]["detail"])

    # §6 #3d —— live + 全 comparable + rate<阈值 → G1 fail
    def test_g1_rate_below_threshold_fail(self):
        root = full_fixture(self.root, rate=0.9)
        proc = run(CUTOVER, ["--root", str(root), "--json"] + self._backup_args())
        self.assertEqual(proc.returncode, 2, proc.stderr)
        by_id = {c["id"]: c for c in self._json_report(proc)["checks"]}
        self.assertFalse(by_id["G1"]["ok"])
        self.assertIn("rate", by_id["G1"]["detail"])

    # §6 #4a —— 存在 main.rs → G2 ok
    def test_g2_bin_main_rs_ok(self):
        root = full_fixture(self.root, with_bin="main_rs")
        proc = run(CUTOVER, ["--root", str(root), "--json"] + self._backup_args())
        self.assertEqual(proc.returncode, 0, proc.stderr)
        by_id = {c["id"]: c for c in self._json_report(proc)["checks"]}
        self.assertTrue(by_id["G2"]["ok"])

    # §6 #4b —— 存在 [[bin]] 目标 → G2 ok
    def test_g2_bin_cargo_toml_ok(self):
        root = full_fixture(self.root, with_bin="cargo_bin")
        proc = run(CUTOVER, ["--root", str(root), "--json"] + self._backup_args())
        self.assertEqual(proc.returncode, 0, proc.stderr)
        by_id = {c["id"]: c for c in self._json_report(proc)["checks"]}
        self.assertTrue(by_id["G2"]["ok"])

    # §6 #4c —— 不存在 bin → G2 fail
    def test_g2_no_bin_fail(self):
        root = full_fixture(self.root, with_bin=None)
        proc = run(CUTOVER, ["--root", str(root), "--json"] + self._backup_args())
        self.assertEqual(proc.returncode, 2, proc.stderr)
        by_id = {c["id"]: c for c in self._json_report(proc)["checks"]}
        self.assertFalse(by_id["G2"]["ok"])

    # §6 #5 —— --apply 写出的 report schema 合法
    def test_apply_report_schema_valid(self):
        root = full_fixture(self.root)
        proc = run(CUTOVER, ["--root", str(root), "--apply", "--json"] + self._backup_args())
        self.assertEqual(proc.returncode, 0, proc.stderr)
        report = json.loads((root / "ops" / "cutover_report.json").read_text())
        self.assertEqual(report["schema_version"], 1)
        self.assertEqual(report["status"], "planned")
        self.assertIsNone(report["generated_at"])
        self.assertIsInstance(report["checks"], list)
        self.assertEqual([c["id"] for c in report["checks"]], ["G1", "G2", "G3", "G4"])
        rp = report["rollback_point"]
        self.assertEqual(rp["active_service"], "py-shm")
        self.assertEqual(rp["backup_path"], str((root / "backup").resolve()))
        self.assertEqual(rp["recorded_at"], None)
        self.assertEqual(len(rp["data_checksum"]), 64)  # sha256 hex

    # §6 #6 —— 回滚幂等：跑两次均 exit 0 且状态不变
    def test_rollback_idempotent(self):
        root = full_fixture(self.root)
        a = run(CUTOVER, ["--root", str(root), "--apply"] + self._backup_args())
        self.assertEqual(a.returncode, 0, a.stderr)
        r1 = run(ROLLBACK, ["--root", str(root), "--json"])
        self.assertEqual(r1.returncode, 0, r1.stderr)
        first = json.loads(r1.stdout)
        self.assertEqual(first["status"], "rolled_back")
        r2 = run(ROLLBACK, ["--root", str(root), "--json"])
        self.assertEqual(r2.returncode, 0, r2.stderr)
        self.assertEqual(r1.stdout, r2.stdout, "第二次回滚必须逐字节一致（幂等）")

    # §6 #7 —— --apply 半途失败 → exit 1 + rollback_point 已落
    def test_apply_half_failure_exit1(self):
        root = full_fixture(self.root)
        (root / "ops").mkdir(parents=True, exist_ok=True)
        (root / "ops" / "cutover_plan.json").mkdir()  # 目录 → 写 plan 必失败
        proc = run(CUTOVER, ["--root", str(root), "--apply", "--json"] + self._backup_args())
        self.assertEqual(proc.returncode, 1, proc.stderr)
        self.assertTrue((root / "ops" / "cutover_rollback_point.json").is_file(),
                        "半途失败后 rollback_point 必须已落可回退")

    # §6 #8a —— 缺 backup-path → G3 fail（BLOCKED，不写 report）
    def test_g3_missing_backup_blocked(self):
        root = full_fixture(self.root)
        proc = run(CUTOVER, ["--root", str(root), "--apply", "--json"])
        self.assertEqual(proc.returncode, 2, proc.stderr)
        self.assertFalse((root / "ops" / "cutover_report.json").exists(),
                         "G3 不过时 --apply 不得写报告")

    # §6 #8a —— 备份目录不存在 → G3 fail
    def test_g3_nonexistent_backup_blocked(self):
        root = full_fixture(self.root)
        proc = run(CUTOVER, ["--root", str(root), "--json",
                             "--backup-path", str(root / "nope"),
                             "--active-service", "py-shm"])
        self.assertEqual(proc.returncode, 2, proc.stderr)
        by_id = {c["id"]: c for c in self._json_report(proc)["checks"]}
        self.assertFalse(by_id["G3"]["ok"])

    # §6 #8a —— 备份目录无 manifest → G3 fail
    def test_g3_empty_backup_blocked(self):
        root = full_fixture(self.root, with_backup=False)
        (root / "empty").mkdir(parents=True, exist_ok=True)
        proc = run(CUTOVER, ["--root", str(root), "--json",
                             "--backup-path", str(root / "empty"),
                             "--active-service", "py-shm"])
        self.assertEqual(proc.returncode, 2, proc.stderr)
        by_id = {c["id"]: c for c in self._json_report(proc)["checks"]}
        self.assertFalse(by_id["G3"]["ok"])

    # §6 #8b —— backup-path 有效 + active-service → G3 ok
    def test_g3_backup_ok(self):
        root = full_fixture(self.root)
        proc = run(CUTOVER, ["--root", str(root), "--json"] + self._backup_args())
        self.assertEqual(proc.returncode, 0, proc.stderr)
        by_id = {c["id"]: c for c in self._json_report(proc)["checks"]}
        self.assertTrue(by_id["G3"]["ok"])

    # §6 #9 —— 同输入两次 dry-run 输出逐字节一致（无时钟/随机/无序）
    def test_json_deterministic(self):
        root = full_fixture(self.root)
        args = ["--root", str(root), "--json"] + self._backup_args()
        p1 = run(CUTOVER, args)
        p2 = run(CUTOVER, args)
        self.assertEqual(p1.returncode, 0, p1.stderr)
        self.assertEqual(p1.stdout, p2.stdout, "两次 dry-run --json 输出必须逐字节一致")

    # P3 边界 —— --apply 不翻流量：status 为 planned 而非 applied
    def test_apply_does_not_flip_traffic(self):
        root = full_fixture(self.root)
        proc = run(CUTOVER, ["--root", str(root), "--apply", "--json"] + self._backup_args())
        self.assertEqual(proc.returncode, 0, proc.stderr)
        report = json.loads((root / "ops" / "cutover_report.json").read_text())
        self.assertEqual(report["status"], "planned")
        self.assertNotEqual(report["status"], "applied")


if __name__ == "__main__":
    unittest.main(verbosity=2)
