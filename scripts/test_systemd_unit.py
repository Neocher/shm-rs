#!/usr/bin/env python3
"""deploy/systemd/shm-rs-server.service 的静态断言（stdlib unittest，hermetic）。

不碰 systemd、不联网、不依赖 cwd（unit 路径按 __file__ 解析）。
7 条断言 U1–U7 逐条对应 design §4.1（抓什么 bug 见各 docstring）。
被 `./verify.sh all` 的 `python3 -m unittest discover -s scripts` 收。
"""
import unittest
from pathlib import Path

UNIT_PATH = (
    Path(__file__).resolve().parent.parent / "deploy" / "systemd" / "shm-rs-server.service"
)


class SystemdUnitTest(unittest.TestCase):
    def setUp(self):
        self.assertTrue(UNIT_PATH.is_file(), f"unit 文件不存在: {UNIT_PATH}")
        self.text = UNIT_PATH.read_text(encoding="utf-8")
        self.lines = [ln.strip() for ln in self.text.splitlines()]

    def _section_lines(self, section):
        """返回 [section] 段内的非空、非注释行（不含段头）。"""
        out, in_sec = [], False
        for raw in self.text.splitlines():
            ln = raw.strip()
            if ln.startswith("[") and ln.endswith("]"):
                in_sec = ln[1:-1].strip() == section
                continue
            if in_sec and ln and not ln.startswith("#"):
                out.append(ln)
        return out

    def test_u1_unit_file_exists_and_non_empty(self):
        """U1：unit 文件存在且非空（抓：漏提交/空文件）。"""
        self.assertTrue(UNIT_PATH.is_file())
        self.assertGreater(len(self.text.strip()), 0)

    def test_u2_execstart_points_to_rust_shm_server_bin(self):
        """U2：ExecStart 含 shm-server（Rust [[bin]] 产物），非 Python 入口（抓：误指 run_server.py）。"""
        exec_lines = [ln for ln in self.lines if ln.startswith("ExecStart=")]
        self.assertEqual(len(exec_lines), 1, "ExecStart 必须且只有一行")
        exec_start = exec_lines[0]
        self.assertIn("shm-server", exec_start)
        self.assertNotIn("run_server.py", exec_start)
        self.assertNotIn("python", exec_start)

    def test_u3_same_host_and_port_as_python_service(self):
        """U3：SHM_API__HOST=127.0.0.1 且 SHM_API__PORT=8000（抓：端口/地址漂移，消费者 :8000 失联）。"""
        env_values = [ln.split("=", 1)[1] for ln in self.lines if ln.startswith("Environment=")]
        self.assertIn("SHM_API__HOST=127.0.0.1", env_values)
        self.assertIn("SHM_API__PORT=8000", env_values)

    def test_u4_working_directory_set(self):
        """U4：WorkingDirectory= 非空（抓：漏设 → ./data/ 相对路径落错目录，读到空库）。"""
        wd = [ln for ln in self.lines if ln.startswith("WorkingDirectory=")]
        self.assertEqual(len(wd), 1, "必须且只有一行 WorkingDirectory=")
        value = wd[0].split("=", 1)[1].strip()
        self.assertNotEqual(value, "")
        self.assertTrue(value.startswith("/"), f"WorkingDirectory 应为绝对路径: {value!r}")

    def test_u5_dev_mode_env_present(self):
        """U5：Environment=DEV_MODE 存在（抓：漏 DEV_MODE → 鉴权默认开启，消费者全 401）。"""
        env_lines = [ln for ln in self.lines if ln.startswith("Environment=")]
        self.assertTrue(
            any(ln.split("=", 1)[1].startswith("DEV_MODE=") for ln in env_lines),
            "unit 缺 DEV_MODE 环境变量",
        )

    def test_u6_no_conflicts_directive(self):
        """U6：无 Conflicts= 行（抓：误加 Conflicts → 静默停旧服务，绕过备份/冒烟序列）。"""
        conflicts = [ln for ln in self.lines if ln.startswith("Conflicts=")]
        self.assertEqual(conflicts, [], "unit 不得含 Conflicts=（互斥靠文档化停旧启新 + 同端口 bind 冲突兜底）")

    def test_u7_install_wantedby_present(self):
        """U7：[Install] 段有 WantedBy=（抓：漏 enable 目标 → systemctl --user enable 失败）。"""
        install = self._section_lines("Install")
        self.assertTrue(
            any(ln.startswith("WantedBy=") and ln.split("=", 1)[1].strip() for ln in install),
            f"[Install] 段缺 WantedBy=: {install!r}",
        )


if __name__ == "__main__":
    unittest.main()
