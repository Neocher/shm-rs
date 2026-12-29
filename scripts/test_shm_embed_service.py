#!/usr/bin/env python3
"""deploy/systemd/shm-embed.service 的静态断言（stdlib unittest，hermetic）。

不碰 systemd（不 systemctl、不起真 sidecar）、不联网、不依赖 cwd（按 __file__ 解析）。
逐条对应 design §4 与硬要求 13（抓什么 bug 见各 docstring）。
被 `python3 -m unittest discover -s scripts` 自动收。
"""
import unittest
from pathlib import Path

UNIT_PATH = Path(__file__).resolve().parent.parent / "deploy" / "systemd" / "shm-embed.service"


class ShmEmbedServiceTest(unittest.TestCase):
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

    def test_u2_execstart_points_to_python_shm_embed_with_port_18091(self):
        """U2：ExecStart 指向 python3.12 shm_embed.py --port 18091 --device cuda（抓：入口/端口/device 漂移）。"""
        exec_lines = [ln for ln in self.lines if ln.startswith("ExecStart=")]
        self.assertEqual(len(exec_lines), 1, "ExecStart 必须且只有一行")
        exec_start = exec_lines[0]
        self.assertIn("python3.12", exec_start)
        self.assertIn("shm_embed.py", exec_start)
        self.assertIn("--port 18091", exec_start)
        self.assertNotIn("run_server.py", exec_start)
        self.assertIn("--device cuda", exec_start)   # 新增：抓「缺 --device cuda / 回退 cpu」
        self.assertNotIn("--device cpu", exec_start) # 新增：抓「显式写了 cpu」（防回归）

    def test_u3_working_directory_is_python_repo(self):
        """U3：WorkingDirectory 含 Python 仓（抓：cwd 错 → 找不到 embedding.encoder）。"""
        wd = [ln for ln in self.lines if ln.startswith("WorkingDirectory=")]
        self.assertEqual(len(wd), 1, "必须且只有一行 WorkingDirectory=")
        value = wd[0].split("=", 1)[1].strip()
        self.assertTrue(value.startswith("/"), f"WorkingDirectory 应为绝对路径: {value!r}")
        self.assertIn("self-evolving-hypergraph-memory", value)

    def test_u4_shm_python_repo_env_present(self):
        """U4：Environment=SHM_PYTHON_REPO=... 存在（shm_embed.py resolve_python_repo 读它）。"""
        env_lines = [ln for ln in self.lines if ln.startswith("Environment=")]
        values = [ln.split("=", 1)[1] for ln in env_lines]
        self.assertTrue(
            any(v.startswith("SHM_PYTHON_REPO=/") for v in values),
            f"缺 SHM_PYTHON_REPO=/...: {values!r}",
        )

    def test_u5_restart_on_failure(self):
        """U5：Restart=on-failure（抓：sidecar 崩后不拉起）。"""
        self.assertIn("Restart=on-failure", self.lines)

    def test_u6_independent_unit_no_requires_or_after_shm_rs_server(self):
        """U6：独立 unit，不含 Requires= 也不 After=shm-rs-server（抓：强绑定拖垮 server 启动）。"""
        self.assertEqual(
            [ln for ln in self.lines if ln.startswith("Requires=")], [], "不得含 Requires="
        )
        after = [ln for ln in self.lines if ln.startswith("After=")]
        for ln in after:
            self.assertNotIn("shm-rs-server", ln, "After= 不得引用 shm-rs-server")
        self.assertTrue(
            any(ln == "After=network.target" for ln in after), f"缺 After=network.target: {after!r}"
        )

    def test_u7_install_section_wantedby_present(self):
        """U7：[Install] 段有 WantedBy=（抓：漏 enable 目标 → systemctl --user enable 失败）。"""
        install = self._section_lines("Install")
        self.assertTrue(
            any(ln.startswith("WantedBy=") and ln.split("=", 1)[1].strip() for ln in install),
            f"[Install] 段缺 WantedBy=: {install!r}",
        )


if __name__ == "__main__":
    unittest.main()
