#!/usr/bin/env python3
"""scripts/flip_cutover.py 的 stdlib unittest（hermetic：fake runner / fake smoke / fake backup / tmp root）。

F1–F10 逐条对应 design §6.1（F5 按孔明裁定 B 口径：start new 失败 → 自动回滚 stop new + start old，
回滚成功 exit 1 / 失败 exit 3），另含 loopback 拒绝、--smoke-require-key、确定性、自定义服务名、
真实 backup_data 集成断言。不调 systemctl、不联网、不碰生产 data/。
被 `python3 -m unittest discover -s scripts` 自动收。
"""
import contextlib
import hashlib
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
FLIP_CUTOVER = SCRIPTS_DIR / "flip_cutover.py"
ACTIVE = "shm-server.service"
NEW = "shm-rs-server.service"

if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))
import flip_common  # noqa: E402
import flip_cutover  # noqa: E402


class FakeRunner:
    """记录调用序列的 systemctl runner；fail 可含 (action, unit) 元组或 action 字符串。"""

    def __init__(self, fail=()):
        self.fail = set(fail)
        self.calls = []

    def run(self, action, unit):
        self.calls.append((action, unit))
        if (action, unit) in self.fail or action in self.fail:
            return 1, "", f"{action} {unit} failed"
        return 0, "", ""


class FakeSmoke:
    """Fake SmokeChecker；给 payload 时用真实的 health_payload_ok 判 required_keys。"""

    def __init__(self, health=True, detail="ok", payload=None):
        self.health = health
        self.detail = detail
        self.payload = payload
        self.calls = []

    def check(self, required_keys=()):
        self.calls.append(tuple(required_keys))
        health = self.health
        detail = self.detail
        if self.payload is not None:
            ok, why = flip_common.HttpSmokeChecker.health_payload_ok(self.payload, required_keys)
            if not ok:
                health = False
                detail = why
        return {"health": health, "mcp_hermes": "manual", "detail": detail}


def make_backup_runner(code=0, sha="b" * 64, detail=None):
    calls = []

    def runner(source, backup_dir):
        calls.append((Path(source), Path(backup_dir)))
        if code != 0:
            return {"exit": code, "manifest_sha256": None, "detail": detail or f"exit={code}"}
        return {"exit": 0, "manifest_sha256": sha, "detail": detail or "exit=0"}

    runner.calls = calls
    return runner


def make_source(root: Path) -> Path:
    src = root / "data"
    (src / "shm_overgraph_db" / "segments").mkdir(parents=True)
    (src / "shm_overgraph_db" / "manifest.current").write_bytes(b'{"schema_version":1}\n')
    (src / "shm_overgraph_db" / "segments" / "seg_0001.log").write_bytes(b"seg\n")
    (src / "audit_chain.json").write_bytes(b'{"blocks":[],"chain_verified":true}\n')
    (src / "entity_aliases.json").write_bytes(b'{"aliases":{}}\n')
    return src


class FlipCutoverTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory(prefix="shm-flip-test-")
        self.tmp = Path(self._tmp.name)
        self.src = make_source(self.tmp)
        self.backup = self.tmp / "backup"
        self.root = self.tmp / "repo"
        self.root.mkdir()

    def tearDown(self):
        self._tmp.cleanup()

    def base_args(self, *extra):
        return [
            "--source", str(self.src),
            "--backup-dir", str(self.backup),
            "--root", str(self.root),
        ] + list(extra)

    def invoke(self, argv, runner=None, smoke=None, backup_runner=None):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = flip_cutover.main(
                argv, runner=runner, smoke=smoke, backup_runner=backup_runner
            )
        return code, buf.getvalue()

    def report(self):
        return json.loads((self.root / "ops" / "flip_report.json").read_text())

    # ---- F1–F10 ----

    def test_f1_dry_run_zero_side_effects(self):
        """F1：dry-run（无 --apply）→ runner 零调用、备份零写入、exit 0，打印计划命令。
        抓：dry-run 不是真的零副作用。"""
        runner = FakeRunner()
        b = make_backup_runner()
        smoke = FakeSmoke()
        code, out = self.invoke(
            self.base_args("--json"), runner=runner, smoke=smoke, backup_runner=b
        )
        self.assertEqual(code, 0, out)
        self.assertEqual(runner.calls, [])
        self.assertEqual(b.calls, [])
        self.assertEqual(smoke.calls, [])
        self.assertFalse(self.backup.exists(), "dry-run 不得创建 backup 目录")
        self.assertFalse((self.root / "ops").exists(), "dry-run 不得创建 ops/")
        payload = json.loads(out)
        self.assertEqual(payload["status"], "dry-run")
        plan = payload["plan"]
        self.assertTrue(plan[0].startswith("backup:"), plan[0])
        self.assertEqual(plan[1], f"stop old: systemctl --user stop {ACTIVE}")
        self.assertEqual(plan[2], f"start new: systemctl --user start {NEW}")
        self.assertTrue(plan[3].startswith("smoke:"), plan[3])
        self.assertIn("manual", plan[4])
        self.assertIn(f"stop {NEW}", plan[-1])
        self.assertIn(f"start {ACTIVE}", plan[-1])

    def test_f1b_dry_run_cli_subprocess_zero_write(self):
        """F1b：CLI 子进程 dry-run → exit 0、零副作用（不建 backup/ops）、--json 可解析。"""
        r = subprocess.run(
            [sys.executable, str(FLIP_CUTOVER)]
            + self.base_args("--json"),
            capture_output=True,
            text=True,
        )
        self.assertEqual(r.returncode, 0, r.stderr + r.stdout)
        payload = json.loads(r.stdout)
        self.assertEqual(payload["status"], "dry-run")
        self.assertEqual(payload["plan"][1], f"stop old: systemctl --user stop {ACTIVE}")
        self.assertEqual(payload["plan"][2], f"start new: systemctl --user start {NEW}")
        self.assertFalse(self.backup.exists())
        self.assertFalse((self.root / "ops").exists())

    def test_f2_apply_success_order_and_report(self):
        """F2：--apply 成功 → runner 序 = [stop old, start new]，exit 0，report.status=flipped。
        抓：stop/start 顺序颠倒（先起 new 再停 old → 双 bind）。"""
        runner = FakeRunner()
        b = make_backup_runner(sha="c" * 64)
        smoke = FakeSmoke(health=True, detail="ok")
        code, out = self.invoke(
            self.base_args("--apply", "--json"),
            runner=runner, smoke=smoke, backup_runner=b,
        )
        self.assertEqual(code, 0, out)
        self.assertEqual(runner.calls, [("stop", ACTIVE), ("start", NEW)])
        self.assertEqual(len(b.calls), 1)
        rep = self.report()
        self.assertEqual(rep["status"], "flipped")
        self.assertEqual(rep["schema_version"], 1)
        self.assertIsNone(rep["generated_at"])
        self.assertEqual(rep["active_service"], ACTIVE)
        self.assertEqual(rep["new_service"], NEW)
        self.assertEqual(rep["backup_dir"], str(self.backup.resolve()))
        self.assertEqual([s["id"] for s in rep["steps"]], ["backup", "stop_old", "start_new", "smoke"])
        self.assertTrue(all(s["ok"] for s in rep["steps"]))
        self.assertEqual(rep["smoke"], {"health": True, "mcp_hermes": "manual"})
        self.assertEqual(rep["rollback"], {"executed": False, "ok": None, "detail": None})
        self.assertEqual(json.loads(out), rep, "stdout --json 报告应与文件一致")

    def test_f3_backup_failure_no_systemctl(self):
        """F3：备份失败（fake backup_data 非 0）→ exit 3，runner 零调用（不 flip）。
        抓：备份失败仍继续 flip，缺回滚依据。"""
        runner = FakeRunner()
        b = make_backup_runner(code=3, detail="exit=3: backup boom")
        code, out = self.invoke(
            self.base_args("--apply", "--json"),
            runner=runner, smoke=FakeSmoke(), backup_runner=b,
        )
        self.assertEqual(code, 3, out)
        self.assertEqual(runner.calls, [])
        rep = self.report()
        self.assertEqual(rep["status"], "failed")
        self.assertEqual(rep["steps"], [
            {"id": "backup", "ok": False, "detail": "exit=3: backup boom"}
        ])
        self.assertEqual(rep["rollback"], {"executed": False, "ok": None, "detail": None})

    def test_f3b_real_backup_failure_no_systemctl(self):
        """F3b：真实 backup_data 失败（dest 是文件 → exit 3）→ flip exit 3，runner 零调用。"""
        bad_dest = self.tmp / "dest_is_a_file"
        bad_dest.write_bytes(b"x")
        runner = FakeRunner()
        code, out = self.invoke(
            ["--source", str(self.src), "--backup-dir", str(bad_dest),
             "--root", str(self.root), "--apply", "--json"],
            runner=runner, smoke=FakeSmoke(),
        )
        self.assertEqual(code, 3, out)
        self.assertEqual(runner.calls, [])
        rep = self.report()
        self.assertEqual(rep["status"], "failed")
        self.assertFalse(rep["steps"][0]["ok"])

    def test_f4_stop_old_failure_no_start_new(self):
        """F4：stop old 失败 → exit 3，不 start new（仅调 [stop old]）。
        抓：old 未停就起 new → 双进程共写 DB。"""
        runner = FakeRunner(fail={("stop", ACTIVE)})
        code, out = self.invoke(
            self.base_args("--apply", "--json"),
            runner=runner, smoke=FakeSmoke(), backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 3, out)
        self.assertEqual(runner.calls, [("stop", ACTIVE)])
        rep = self.report()
        self.assertEqual(rep["status"], "failed")
        self.assertEqual([s["id"] for s in rep["steps"]], ["backup", "stop_old"])
        self.assertTrue(rep["steps"][0]["ok"])
        self.assertFalse(rep["steps"][1]["ok"])
        self.assertEqual(rep["rollback"], {"executed": False, "ok": None, "detail": None})

    def test_f5_start_new_failure_auto_rolls_back_exit_1(self):
        """F5（孔明裁定 B 口径）：start new 失败 → 自动回滚 stop new + start old → 成功 exit 1。
        抓：start new 失败后不清理半起的 new / 不回滚 old。
        （design 原 F5「exit 3 无需回滚」一条已被孔明裁定作废，见 design 修订说明。）"""
        runner = FakeRunner(fail={("start", NEW)})
        code, out = self.invoke(
            self.base_args("--apply", "--json"),
            runner=runner, smoke=FakeSmoke(), backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 1, out)
        self.assertEqual(runner.calls, [
            ("stop", ACTIVE),
            ("start", NEW),
            ("stop", NEW),
            ("start", ACTIVE),
        ])
        rep = self.report()
        self.assertEqual(rep["status"], "rolled_back")
        self.assertEqual([s["id"] for s in rep["steps"]], ["backup", "stop_old", "start_new"])
        self.assertEqual([s["ok"] for s in rep["steps"]], [True, True, False])
        self.assertTrue(rep["rollback"]["executed"])
        self.assertTrue(rep["rollback"]["ok"])

    def test_f5b_start_new_failure_rollback_failure_exit_3(self):
        """F5b（B 口径）：start new 失败且回滚 stop new 也失败 → 不再 start old，exit 3，executed=false。"""
        runner = FakeRunner(fail={("start", NEW), ("stop", NEW)})
        code, out = self.invoke(
            self.base_args("--apply", "--json"),
            runner=runner, smoke=FakeSmoke(), backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 3, out)
        self.assertEqual(runner.calls, [
            ("stop", ACTIVE),
            ("start", NEW),
            ("stop", NEW),
        ])
        rep = self.report()
        self.assertEqual(rep["status"], "failed")
        self.assertFalse(rep["rollback"]["executed"])
        self.assertFalse(rep["rollback"]["ok"])

    def test_f6_smoke_failure_rolls_back_exit_1(self):
        """F6：冒烟失败 → 回滚执行 [stop new, start old]，exit 1，report.rollback.executed=true。
        抓：冒烟失败不回滚（最关键的失败路径）。"""
        runner = FakeRunner()
        smoke = FakeSmoke(health=False, detail="GET /health: HTTP 503")
        code, out = self.invoke(
            self.base_args("--apply", "--json"),
            runner=runner, smoke=smoke, backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 1, out)
        self.assertEqual(runner.calls, [
            ("stop", ACTIVE),
            ("start", NEW),
            ("stop", NEW),
            ("start", ACTIVE),
        ])
        rep = self.report()
        self.assertEqual(rep["status"], "rolled_back")
        self.assertEqual([s["id"] for s in rep["steps"]], ["backup", "stop_old", "start_new", "smoke"])
        self.assertFalse(rep["steps"][-1]["ok"])
        self.assertEqual(rep["smoke"], {"health": False, "mcp_hermes": "manual"})
        self.assertEqual(rep["rollback"]["executed"], True)
        self.assertEqual(rep["rollback"]["ok"], True)

    def test_f7_rollback_self_failure_executed_false_exit_3(self):
        """F7：回滚自身失败（stop new 失败）→ exit 3，report.rollback.executed=false，不 start old。
        抓：回滚失败被静默吞掉。"""
        runner = FakeRunner(fail={("stop", NEW)})
        smoke = FakeSmoke(health=False)
        code, out = self.invoke(
            self.base_args("--apply", "--json"),
            runner=runner, smoke=smoke, backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 3, out)
        self.assertEqual(runner.calls, [
            ("stop", ACTIVE),
            ("start", NEW),
            ("stop", NEW),
        ])
        rep = self.report()
        self.assertEqual(rep["status"], "failed")
        self.assertEqual(rep["rollback"]["executed"], False)
        self.assertEqual(rep["rollback"]["ok"], False)

    def test_f7b_rollback_start_old_failure_exit_3(self):
        """F7b：回滚 stop new 成功但 start old 失败 → exit 3，rollback.executed=false。"""
        runner = FakeRunner(fail={("start", ACTIVE)})
        smoke = FakeSmoke(health=False)
        code, out = self.invoke(
            self.base_args("--apply", "--json"),
            runner=runner, smoke=smoke, backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 3, out)
        self.assertEqual(runner.calls, [
            ("stop", ACTIVE),
            ("start", NEW),
            ("stop", NEW),
            ("start", ACTIVE),
        ])
        rep = self.report()
        self.assertEqual(rep["status"], "failed")
        self.assertEqual(rep["rollback"]["executed"], False)
        self.assertEqual(rep["rollback"]["ok"], False)

    def test_f8_backup_dir_overlap_refused_exit_2(self):
        """F8：backup-dir == source 或 backup-dir ⊂ source → exit 2，零副作用。
        抓：备份写回生产 data/。"""
        runner = FakeRunner()
        b = make_backup_runner()
        code, out = self.invoke(
            ["--source", str(self.src), "--backup-dir", str(self.src),
             "--root", str(self.root), "--apply", "--json"],
            runner=runner, smoke=FakeSmoke(), backup_runner=b,
        )
        self.assertEqual(code, 2, out)
        self.assertEqual(runner.calls, [])
        self.assertEqual(b.calls, [])
        self.assertFalse((self.root / "ops").exists())
        self.assertEqual(json.loads(out)["status"], "refused")

        nested = self.src / "backup"
        code2, out2 = self.invoke(
            ["--source", str(self.src), "--backup-dir", str(nested),
             "--root", str(self.root), "--apply", "--json"],
            runner=runner, smoke=FakeSmoke(), backup_runner=b,
        )
        self.assertEqual(code2, 2, out2)
        self.assertFalse(nested.exists(), "被拒绝时不得创建 backup 目录")
        self.assertEqual(runner.calls, [])
        self.assertEqual(b.calls, [])

    def test_f8b_missing_args_or_source_refused_exit_2(self):
        """F8b：缺 --source / 缺 --backup-dir / source 不存在 → 拒绝 exit 2（不调用任何东西）。"""
        for argv in (
            ["--backup-dir", str(self.backup)],
            ["--source", str(self.src)],
            ["--source", str(self.tmp / "no-such-data"), "--backup-dir", str(self.backup)],
        ):
            runner = FakeRunner()
            b = make_backup_runner()
            code, out = self.invoke(
                argv + ["--root", str(self.root), "--apply", "--json"],
                runner=runner, smoke=FakeSmoke(), backup_runner=b,
            )
            self.assertEqual(code, 2, f"argv={argv} out={out}")
            self.assertEqual(runner.calls, [])
            self.assertEqual(b.calls, [])
            self.assertFalse((self.root / "ops").exists())

    def test_f9_report_contains_backup_manifest_sha256(self):
        """F9：report 含 backup_manifest_sha256 == backup_data 报告的 manifest_sha256。
        抓：无回滚证据，无法事后校验备份。"""
        sha = "9f" * 32
        code, out = self.invoke(
            self.base_args("--apply", "--json"),
            runner=FakeRunner(), smoke=FakeSmoke(),
            backup_runner=make_backup_runner(sha=sha),
        )
        self.assertEqual(code, 0, out)
        rep = self.report()
        self.assertEqual(rep["backup_manifest_sha256"], sha)
        self.assertEqual(json.loads(out)["backup_manifest_sha256"], sha)

    def test_f9b_real_backup_manifest_sha_matches_file(self):
        """F9b：真实 backup_data.py 路径 → report.backup_manifest_sha256 == sha256(backup/manifest.json)。"""
        code, out = self.invoke(
            self.base_args("--apply", "--json"),
            runner=FakeRunner(), smoke=FakeSmoke(),
        )
        self.assertEqual(code, 0, out)
        rep = self.report()
        manifest = self.backup / "manifest.json"
        self.assertTrue(manifest.is_file(), "真实 backup_data 应产出 manifest.json")
        actual = hashlib.sha256(manifest.read_bytes()).hexdigest()
        self.assertEqual(rep["backup_manifest_sha256"], actual)

    def test_f10_smoke_cmd_pass_and_fail(self):
        """F10：--smoke-cmd exit 0 → smoke 通过；exit 非 0 → smoke 失败 → 回滚 exit 1。
        抓：smoke-cmd 结果被忽略。"""
        runner = FakeRunner()
        code, out = self.invoke(
            self.base_args("--apply", "--json", "--smoke-cmd", "true"),
            runner=runner, smoke=FakeSmoke(health=True), backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 0, out)
        rep = self.report()
        self.assertEqual(rep["status"], "flipped")
        self.assertEqual(rep["smoke"], {"health": True, "mcp_hermes": "passed"})
        self.assertTrue(rep["steps"][-1]["ok"])

        runner2 = FakeRunner()
        code2, out2 = self.invoke(
            self.base_args("--apply", "--json", "--smoke-cmd", "false"),
            runner=runner2, smoke=FakeSmoke(health=True), backup_runner=make_backup_runner(),
        )
        self.assertEqual(code2, 1, out2)
        self.assertEqual(runner2.calls, [
            ("stop", ACTIVE),
            ("start", NEW),
            ("stop", NEW),
            ("start", ACTIVE),
        ])
        rep2 = self.report()
        self.assertEqual(rep2["status"], "rolled_back")
        self.assertEqual(rep2["smoke"], {"health": True, "mcp_hermes": "failed"})
        self.assertFalse(rep2["steps"][-1]["ok"])

    # ---- 硬要求 5 / 4 附加断言 ----

    def test_f11_non_loopback_base_url_refused(self):
        """硬要求 5：HttpSmokeChecker 仅允许 loopback；非 loopback 冒烟 URL → 拒绝 exit 2（不触网）。"""
        runner = FakeRunner()
        b = make_backup_runner()
        code, out = self.invoke(
            self.base_args("--apply", "--json", "--base-url", "http://10.0.0.1:8000"),
            runner=runner, smoke=FakeSmoke(), backup_runner=b,
        )
        self.assertEqual(code, 2, out)
        self.assertEqual(runner.calls, [])
        self.assertEqual(b.calls, [])
        self.assertFalse((self.root / "ops").exists())
        self.assertTrue(flip_common.is_loopback_url("http://127.0.0.1:8000/health"))
        self.assertTrue(flip_common.is_loopback_url("http://localhost:8000"))
        self.assertTrue(flip_common.is_loopback_url("http://[::1]:8000"))
        self.assertFalse(flip_common.is_loopback_url("http://10.0.0.1:8000"))
        self.assertFalse(flip_common.is_loopback_url("https://example.com"))
        self.assertFalse(flip_common.is_loopback_url("ftp://127.0.0.1:8000"))
        with self.assertRaises(flip_common.LoopbackError):
            flip_common.HttpSmokeChecker("http://10.0.0.1:8000")

    def test_f12_smoke_require_key_missing_fails(self):
        """硬要求 5：--smoke-require-key 缺键 → 冒烟失败（回滚 exit 1）；含键 → 通过；键名透传给 checker。"""
        runner = FakeRunner()
        smoke = FakeSmoke(payload={"status": "ok"})
        code, out = self.invoke(
            self.base_args("--apply", "--json", "--smoke-require-key", "episode_count"),
            runner=runner, smoke=smoke, backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 1, out)
        self.assertEqual(smoke.calls, [("episode_count",)])
        rep = self.report()
        self.assertEqual(rep["smoke"]["health"], False)
        self.assertEqual(rep["status"], "rolled_back")

        smoke2 = FakeSmoke(payload={"status": "ok", "episode_count": 3})
        runner2 = FakeRunner()
        code2, out2 = self.invoke(
            self.base_args("--apply", "--json", "--smoke-require-key", "episode_count"),
            runner=runner2, smoke=smoke2, backup_runner=make_backup_runner(),
        )
        self.assertEqual(code2, 0, out2)
        self.assertEqual(self.report()["smoke"], {"health": True, "mcp_hermes": "manual"})
        self.assertEqual(smoke2.calls, [("episode_count",)])

        # 纯函数
        self.assertEqual(
            flip_common.missing_required_keys({"status": "ok"}, ["status", "episode_count"]),
            ["episode_count"],
        )
        self.assertEqual(flip_common.missing_required_keys({"status": "ok"}, []), [])
        ok, _ = flip_common.HttpSmokeChecker.health_payload_ok(
            {"status": "ok"}, ["episode_count"]
        )
        self.assertFalse(ok)
        ok2, _ = flip_common.HttpSmokeChecker.health_payload_ok(
            {"status": "ok", "episode_count": 1}, ["episode_count"]
        )
        self.assertTrue(ok2)

    def test_f13_report_is_deterministic_across_runs(self):
        """硬要求 4：报告确定性（无时间戳、固定顺序）—— 同输入两次运行 flip_report.json 逐字节一致。"""
        args = self.base_args("--apply", "--json")
        code1, _ = self.invoke(
            args, runner=FakeRunner(), smoke=FakeSmoke(),
            backup_runner=make_backup_runner(sha="d" * 64),
        )
        self.assertEqual(code1, 0)
        bytes1 = (self.root / "ops" / "flip_report.json").read_bytes()
        code2, _ = self.invoke(
            args, runner=FakeRunner(), smoke=FakeSmoke(),
            backup_runner=make_backup_runner(sha="d" * 64),
        )
        self.assertEqual(code2, 0)
        bytes2 = (self.root / "ops" / "flip_report.json").read_bytes()
        self.assertEqual(bytes1, bytes2)
        rep = json.loads(bytes1)
        self.assertIsNone(rep["generated_at"])
        self.assertIn(b'"generated_at": null', bytes1)

    def test_f14_custom_service_names(self):
        """自定义 --active-service/--new-service 透传 systemctl 与报告。"""
        runner = FakeRunner()
        code, out = self.invoke(
            ["--source", str(self.src), "--backup-dir", str(self.backup),
             "--root", str(self.root), "--active-service", "old.svc",
             "--new-service", "new.svc", "--apply", "--json"],
            runner=runner, smoke=FakeSmoke(), backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 0, out)
        self.assertEqual(runner.calls, [("stop", "old.svc"), ("start", "new.svc")])
        rep = self.report()
        self.assertEqual(rep["active_service"], "old.svc")
        self.assertEqual(rep["new_service"], "new.svc")


    # ---- R8W-2：--manage-embed（默认 off 零回归；on 时 start/stop embed） ----

    def test_embed_off_plan_and_report_have_no_embed_steps(self):
        """断言 #14：--manage-embed 缺省（off）→ 计划/报告无 start_embed（-27 既有行为不变）。"""
        runner = FakeRunner()
        code, out = self.invoke(
            self.base_args("--json"), runner=runner, smoke=FakeSmoke(), backup_runner=make_backup_runner()
        )
        self.assertEqual(code, 0, out)
        self.assertFalse(any("embed" in line for line in json.loads(out)["plan"]))
        self.assertNotIn("start_embed", out)

        code2, _ = self.invoke(
            self.base_args("--apply", "--json"),
            runner=runner,
            smoke=FakeSmoke(),
            backup_runner=make_backup_runner(),
        )
        self.assertEqual(code2, 0)
        rep = self.report()
        self.assertNotIn("start_embed", [st["id"] for st in rep["steps"]])
        self.assertNotIn(("start", "shm-embed.service"), runner.calls)

    def test_embed_on_dry_run_plan_order(self):
        """on + dry-run：计划 = backup → start embed → stop old → start new → smoke；回滚含 stop embed。"""
        runner = FakeRunner()
        code, out = self.invoke(
            self.base_args("--json", "--manage-embed"),
            runner=runner,
            smoke=FakeSmoke(),
            backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 0, out)
        self.assertEqual(runner.calls, [])
        plan = json.loads(out)["plan"]
        self.assertTrue(plan[0].startswith("backup:"))
        self.assertEqual(plan[1], "start embed: systemctl --user start shm-embed.service")
        self.assertEqual(plan[2], f"stop old: systemctl --user stop {ACTIVE}")
        self.assertEqual(plan[3], f"start new: systemctl --user start {NEW}")
        self.assertIn("stop shm-embed.service", plan[-1])

    def test_embed_on_apply_start_embed_first(self):
        """on + --apply：runner 序 = [start embed, stop old, start new]；steps 含 start_embed。"""
        runner = FakeRunner()
        code, out = self.invoke(
            self.base_args("--apply", "--json", "--manage-embed"),
            runner=runner,
            smoke=FakeSmoke(),
            backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 0, out)
        self.assertEqual(
            runner.calls,
            [("start", "shm-embed.service"), ("stop", ACTIVE), ("start", NEW)],
        )
        rep = self.report()
        self.assertEqual(
            [s["id"] for s in rep["steps"]],
            ["backup", "start_embed", "stop_old", "start_new", "smoke"],
        )
        self.assertTrue(all(s["ok"] for s in rep["steps"]))

    def test_embed_on_start_embed_failure_stops_before_flip(self):
        """on + start embed 失败 → exit 3，不 stop old/start new，steps=[backup,start_embed]。"""
        runner = FakeRunner(fail={("start", "shm-embed.service")})
        code, out = self.invoke(
            self.base_args("--apply", "--json", "--manage-embed"),
            runner=runner,
            smoke=FakeSmoke(),
            backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 3, out)
        self.assertEqual(runner.calls, [("start", "shm-embed.service")])
        rep = self.report()
        self.assertEqual(rep["status"], "failed")
        self.assertEqual([s["id"] for s in rep["steps"]], ["backup", "start_embed"])
        self.assertFalse(rep["steps"][-1]["ok"])

    def test_embed_on_rollback_stops_embed(self):
        """断言 #15：on + start new 失败 → 回滚 stop new → start old → stop embed；executed/ok=true。"""
        runner = FakeRunner(fail={("start", NEW)})
        code, out = self.invoke(
            self.base_args("--apply", "--json", "--manage-embed"),
            runner=runner,
            smoke=FakeSmoke(),
            backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 1, out)
        self.assertEqual(
            runner.calls,
            [
                ("start", "shm-embed.service"),
                ("stop", ACTIVE),
                ("start", NEW),
                ("stop", NEW),
                ("start", ACTIVE),
                ("stop", "shm-embed.service"),
            ],
        )
        rep = self.report()
        self.assertEqual(rep["status"], "rolled_back")
        self.assertTrue(rep["rollback"]["executed"])
        self.assertTrue(rep["rollback"]["ok"])
        self.assertIn("stop shm-embed.service", rep["rollback"]["detail"])

    def test_embed_on_stop_embed_failure_does_not_fail_rollback(self):
        """on + 回滚 stop embed 失败 → 仍 rolled_back / exit 1 / executed=true（只记 detail）。"""
        runner = FakeRunner(fail={("start", NEW), ("stop", "shm-embed.service")})
        code, out = self.invoke(
            self.base_args("--apply", "--json", "--manage-embed"),
            runner=runner,
            smoke=FakeSmoke(),
            backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 1, out)
        rep = self.report()
        self.assertEqual(rep["status"], "rolled_back")
        self.assertTrue(rep["rollback"]["executed"])
        self.assertTrue(rep["rollback"]["ok"])
        self.assertIn("stop shm-embed.service", rep["rollback"]["detail"])

    def test_embed_on_custom_embed_service_name(self):
        """on + --embed-service 透传到 systemctl 调用。"""
        runner = FakeRunner()
        code, out = self.invoke(
            self.base_args("--apply", "--json", "--manage-embed", "--embed-service", "emb.svc"),
            runner=runner,
            smoke=FakeSmoke(),
            backup_runner=make_backup_runner(),
        )
        self.assertEqual(code, 0, out)
        self.assertEqual(
            runner.calls,
            [("start", "emb.svc"), ("stop", ACTIVE), ("start", NEW)],
        )



if __name__ == "__main__":
    unittest.main()
