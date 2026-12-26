# SHM-RS M8 切主操作手册

> 本手册是「真实流量切到 Rust 主服务」的宿主机操作步骤 + 回滚步骤。
> `scripts/cutover.py` / `scripts/rollback.py` **只编排**（闸 + 计划 + 回滚点），**不翻流量**；
> 真正翻转流量的是本手册的宿主机 systemd 步骤，须由 operator 手工执行并确认健康。

## 前提

- 前置闸全过（`cutover.py` exit 0）才可执行真实 flip。当前仓库状态（offline shadow + 无 Rust 可运行单元）→ 脚本天然 BLOCKED，**不得假成功**。
- 已准备可回滚备份：`--backup-path <dir>`（含 `manifest.json` 或 checksum 文件）+ `--active-service <name>`（原 Python 主服务单元名，例如 `shm-python.service`）。

## 一个发布周期内的切主步骤

1. **干跑检查（零副作用）**
   ```bash
   python3 scripts/cutover.py \
     --backup-path /srv/shm/backup \
     --active-service shm-python.service
   ```
   退出码必须为 `0`（前置全过）。任何 `2`（BLOCKED）都不得继续。

2. **落计划与回滚点（仍不翻流量）**
   ```bash
   python3 scripts/cutover.py --apply \
     --backup-path /srv/shm/backup \
     --active-service shm-python.service
   ```
   产出 `ops/cutover_rollback_point.json`、`ops/cutover_plan.json`、`ops/cutover_report.json`。

3. **真实翻转流量（宿主机，operator 手工）**
   - 部署 Rust 主服务二进制 + systemd unit（本仓库边界内不含部署单元，由运维侧提供）。
   - `systemctl stop shm-python.service`
   - `systemctl start shm-rust.service`
   - 确认 Rust 服务健康（真实端点冒烟、日志无致命错误）。

4. **观察窗口**：保持回滚点可用一个发布周期，期间可随时执行第 5 步回滚。

## 回滚步骤（一个发布周期内可执行，幂等）

```bash
python3 scripts/rollback.py   # 幂等：重复跑 exit 0 且状态不变
```

- `rollback.py` 只做本地可判定检查（备份存在 + checksum 匹配 + 状态置 `rolled_back`）；
  **不伪造真实服务健康**。健康确认由 operator 手工：
  ```bash
  systemctl stop shm-rust.service
  systemctl start shm-python.service   # 恢复原活动服务单元
  # 校验数据目录备份已回填、端点健康
  ```

## 退出码（cutover.py）

| 码 | 含义 |
|---|---|
| 0 | dry-run 前置全过（可切）/ `--apply` 编排完成 |
| 2 | BLOCKED（前置不满足，未切、未写） |
| 3 | 运行时错误（文件缺失 / JSON 损坏 / 意外异常） |
| 1 | `--apply` 中途失败（rollback_point 已落，可回退） |
