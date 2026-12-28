#!/usr/bin/env python3
"""scripts/flip_rollback.py 的 stdlib unittest（hermetic：fake runner，不调 systemctl、不联网）。

R1–R4 逐条对应 design §6.2（抓什么 bug 见各 docstring），另含自定义服务名 / 空服务名 /
start old 失败 / CLI dry-run 零写断言。被 `python3 -m unittest discover -s scripts` 自动收。
"""
import contextlib
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
FLIP_ROLLBACK = SCRIPTS_DIR / "flip_rollback.py"
ACTIVE = "shm-server.service"
NEW = "shm-rs-server.service"

if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))
import flip_rollback  # noqa: E402


def run_cli(args):
    return subprocess.run(
        [sys.executable, str(FLIP_ROLLBACK)] + [str(a) for a in args],
        capture_output=True,
        text=True,
    )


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


def invoke(argv, runner):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        code = flip_rollback.main(argv, runner=runner)
    return code, buf.getvalue()


class FlipRollbackTest(unittest.TestCase):
    def test_r1_dry_run_zero_calls(self):
        """R1：dry-run → runner 零调用，exit 0，打印 stop new + start old 计划。
        抓：回滚 dry-run 有副作用（真调 systemctl）。"""
        runner = FakeRunner()
        code, out = invoke(["--active-service", ACTIVE, "--new-service", NEW, "--json"], runner)
        self.assertEqual(code, 0, out)
        self.assertEqual(runner.calls, [])
        payload = json.loads(out)
        self.assertEqual(payload["status"], "dry-run")
        self.assertEqual(
            payload["plan"],
            [f"systemctl --user stop {NEW}", f"systemctl --user start {ACTIVE}"],
        )

    def test_r1b_dry_run_cli_zero_side_effect(self):
        """R1b：CLI 子进程 dry-run → exit 0、零副作用（不创建 ops/）。"""
        with tempfile.TemporaryDirectory(prefix="shm-flip-rb-") as td:
            r = run_cli(["--root", td, "--json"])
            self.assertEqual(r.returncode, 0, r.stderr + r.stdout)
            payload = json.loads(r.stdout)
            self.assertEqual(payload["status"], "dry-run")
            self.assertFalse((Path(td) / "ops").exists(), "dry-run 不得创建 ops/")
            self.assertEqual(
                payload["plan"],
                [f"systemctl --user stop {NEW}", f"systemctl --user start {ACTIVE}"],
            )

    def test_r2_apply_order(self):
        """R2：--apply → runner 序 = [stop new, start old]，exit 0，status=rolled_back。
        抓：顺序颠倒 → new 未停就起 old，双 bind。"""
        runner = FakeRunner()
        code, out = invoke(["--apply", "--json"], runner)
        self.assertEqual(code, 0, out)
        self.assertEqual(runner.calls, [("stop", NEW), ("start", ACTIVE)])
        payload = json.loads(out)
        self.assertEqual(payload["status"], "rolled_back")
        self.assertEqual([s["id"] for s in payload["steps"]], ["stop_new", "start_old"])
        self.assertTrue(all(s["ok"] for s in payload["steps"]))

    def test_r3_apply_is_idempotent(self):
        """R3：幂等 —— 连续两次 --apply 均 exit 0，第二次仍执行同样两步。
        抓：回滚非幂等（第二次拒绝或跳过）。"""
        runner = FakeRunner()
        code1, out1 = invoke(["--apply", "--json"], runner)
        code2, out2 = invoke(["--apply", "--json"], runner)
        self.assertEqual(code1, 0, out1)
        self.assertEqual(code2, 0, out2)
        expected = [("stop", NEW), ("start", ACTIVE)]
        self.assertEqual(runner.calls, expected + expected)
        self.assertEqual(json.loads(out1)["status"], "rolled_back")
        self.assertEqual(json.loads(out2)["status"], "rolled_back")

    def test_r4_stop_new_failure_no_start_old(self):
        """R4：stop new 失败 → exit 3 且不 start old（避免双 bind）。
        抓：new 未停就起 old。"""
        runner = FakeRunner(fail={("stop", NEW)})
        code, out = invoke(["--apply", "--json"], runner)
        self.assertEqual(code, 3, out)
        self.assertEqual(runner.calls, [("stop", NEW)])
        payload = json.loads(out)
        self.assertEqual(payload["status"], "failed")
        self.assertEqual([s["id"] for s in payload["steps"]], ["stop_new"])
        self.assertFalse(payload["steps"][0]["ok"])

    def test_r5_start_old_failure_exit_3(self):
        """R5：stop new 成功但 start old 失败 → exit 3，两调用都在。"""
        runner = FakeRunner(fail={("start", ACTIVE)})
        code, out = invoke(["--apply", "--json"], runner)
        self.assertEqual(code, 3, out)
        self.assertEqual(runner.calls, [("stop", NEW), ("start", ACTIVE)])
        payload = json.loads(out)
        self.assertEqual(payload["status"], "failed")
        self.assertEqual([s["id"] for s in payload["steps"]], ["stop_new", "start_old"])
        self.assertFalse(payload["steps"][1]["ok"])

    def test_r6_custom_service_names(self):
        """R6：自定义 --active-service/--new-service 透传到 systemctl 调用与输出。"""
        runner = FakeRunner()
        code, out = invoke(
            ["--apply", "--json", "--active-service", "old.svc", "--new-service", "new.svc"],
            runner,
        )
        self.assertEqual(code, 0, out)
        self.assertEqual(runner.calls, [("stop", "new.svc"), ("start", "old.svc")])
        payload = json.loads(out)
        self.assertEqual(payload["active_service"], "old.svc")
        self.assertEqual(payload["new_service"], "new.svc")

    def test_r7_empty_service_name_refused(self):
        """R7：服务名为空 → 拒绝 exit 2，runner 零调用。"""
        for argv in (
            ["--apply", "--json", "--active-service", ""],
            ["--apply", "--json", "--new-service", ""],
        ):
            runner = FakeRunner()
            code, out = invoke(argv, runner)
            self.assertEqual(code, 2, out)
            self.assertEqual(runner.calls, [])
            self.assertEqual(json.loads(out)["status"], "refused")


    def test_r8_manage_embed_off_keeps_two_step_plan(self):
        """断言 #14（rollback 侧）：--manage-embed 缺省 off → 计划/调用只有 stop new + start old。"""
        runner = FakeRunner()
        code, out = invoke(["--apply", "--json"], runner)
        self.assertEqual(code, 0, out)
        self.assertEqual(runner.calls, [("stop", NEW), ("start", ACTIVE)])

    def test_r9_manage_embed_on_stops_embed_last(self):
        """on → 计划/调用序列 stop new → start old → stop embed（幂等）。"""
        runner = FakeRunner()
        code, out = invoke(["--apply", "--json", "--manage-embed"], runner)
        self.assertEqual(code, 0, out)
        self.assertEqual(
            runner.calls,
            [("stop", NEW), ("start", ACTIVE), ("stop", "shm-embed.service")],
        )
        payload = json.loads(out)
        self.assertEqual([s["id"] for s in payload["steps"]], ["stop_new", "start_old", "stop_embed"])

        runner2 = FakeRunner()
        code2, out2 = invoke(["--json", "--manage-embed"], runner2)
        self.assertEqual(code2, 0, out2)
        self.assertEqual(
            json.loads(out2)["plan"],
            [
                f"systemctl --user stop {NEW}",
                f"systemctl --user start {ACTIVE}",
                "systemctl --user stop shm-embed.service",
            ],
        )

    def test_r10_manage_embed_stop_embed_failure_still_ok(self):
        """on + stop embed 失败 → 回滚仍 exit 0（sidecar 残留无害，只记 detail）。"""
        runner = FakeRunner(fail={("stop", "shm-embed.service")})
        code, out = invoke(["--apply", "--json", "--manage-embed"], runner)
        self.assertEqual(code, 0, out)
        payload = json.loads(out)
        self.assertEqual(payload["status"], "rolled_back")
        self.assertFalse(payload["steps"][-1]["ok"])
        self.assertEqual(payload["steps"][-1]["id"], "stop_embed")



if __name__ == "__main__":
    unittest.main()
