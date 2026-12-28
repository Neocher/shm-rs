# SHM-RS R8 真机演练 Runbook（切 → 冒烟 → 回滚 → 再切）

> **声明（强制）**：本 runbook **仅文档**，不含任何可执行脚本、不绑定任何自动化调度。
> 本文所有步骤**禁止由本仓脚本或自动化任务执行**；必须由 **operator 在宿主机手工**逐步执行，
> 每一步都要核对命令原文与退出码后再进入下一步。任何 `systemctl`、`flip_cutover.py --apply`、
> `flip_rollback.py --apply` 均为宿主机真实操作，直接影响生产流量与 `data/`。
>
> 配套脚本（只编排，不替你决定是否继续）：
> - `scripts/flip_cutover.py`（备份 → stop old → start new → 等待就绪 → 冒烟 → 失败自动回滚；默认 dry-run）
> - `scripts/flip_rollback.py`（stop new → start old；幂等；默认 dry-run）
> - `scripts/smoke_check.py`（独立冒烟：`/health` 18 键 + `/api/health` + `/api/version`；MCP/Hermes `manual`）
> - `scripts/cutover.py` / `scripts/rollback.py` / `scripts/check_retention.py` / `scripts/cleanup_rollback.py`
>
> 服务名：原活动服务 `shm-server.service`，新 Rust 服务 `shm-rs-server.service`（`deploy/systemd/shm-rs-server.service`）。
> 本文约定：`<data_dir>` = 生产数据目录；`<backup_dir>` = 本次演练专用备份目录（建议带日期后缀，勿复用旧备份）。

---

## 0. 前置检查（任一不满足即停止，不进入阶段 1）

```bash
# 0.1 前置闸（offline shadow + 可运行单元）；退出码必须为 0，任何 2（BLOCKED）都不得继续
python3 scripts/cutover.py --backup-path <backup_dir> --active-service shm-server.service

# 0.2 运行时状态记录（观察窗口对比基线，手工保存输出）
systemctl --user is-active shm-server.service
systemctl --user is-active shm-rs-server.service
curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8000/health

# 0.3 确认 Rust 二进制与 unit 已就位（路径与 unit 内 ExecStart/WorkingDirectory 一致）
ls -l /home/user/shm-rs/target/release/shm-server
ls -l ~/.config/systemd/user/shm-rs-server.service
systemctl --user daemon-reload
```

期望：0.1 exit `0`；0.2 当前活动服务为 `shm-server.service`（`active`），`shm-rs-server.service` 为 `inactive`，`/health` 返回 `200`。
**失败处置**：0.1 exit `2` → 停在此处并把输出原样交 PM/孔明；0.1 exit `3` → 检查备份路径/JSON 损坏；0.2 非 `200` → 先恢复原服务健康再考虑演练。

---

## 1. 阶段 1：首次切流（old → new）

```bash
# 1.1 干跑预览（零副作用；核对将执行的备份/stop/start/等待就绪/冒烟/回滚命令）
python3 scripts/flip_cutover.py --source <data_dir> --backup-dir <backup_dir>

# 1.2 真实切流（--apply：备份 --force --clean → stop shm-server.service → start shm-rs-server.service → 等待就绪 → 冒烟）
python3 scripts/flip_cutover.py --apply \
  --source <data_dir> --backup-dir <backup_dir> \
  --active-service shm-server.service --new-service shm-rs-server.service
```
> `start new` 后自动等待 `:8000` 就绪（`/health`、`/api/health`、`/api/version` 全 200；仅连接错误/5xx 重试，默认上限 30s / interval 0.5s），就绪后再冒烟；
> 等待超时按冒烟失败处置（自动回滚）。如需复现旧行为（不等待、立即冒烟），加 `--smoke-wait-seconds 0`。

期望：
- 1.1 exit `0`（dry-run 预览，未执行 systemctl）。
- 1.2 exit `0`，`ops/flip_report.json` 中 `status="flipped"`（`rollback.executed=false`）。
- **非 0 处置**：
  - exit `1`：start new 失败后已自动回滚（`[stop new, start old]` 成功），`status="rolled_back"`、`rollback.executed=true`。**先核对 `systemctl --user is-active shm-server.service` 为 `active` 且阶段 2 冒烟通过**，再把 `ops/flip_report.json` 交 PM/孔明；不得重复 `--apply`。
  - exit `3`：运行时或回滚失败（`rollback.executed=false`）→ **立即手工恢复原服务**（见 §4 的 operator 兜底两步），确认 `/health` 200 后再汇报。
  - exit `2`：参数/loopback 拒绝，未做任何变更；修正参数后从 1.1 重来。

---

## 2. 阶段 2：冒烟（切流后、观察窗口前）

```bash
# 2.1 独立冒烟（默认 18 键自动检查；MCP/Hermes 缺省 manual，不判失败）
python3 scripts/smoke_check.py --base-url http://127.0.0.1:8000 --json

# 2.2 若要加查自定义键（点号路径，可重复）
python3 scripts/smoke_check.py --base-url http://127.0.0.1:8000 --require-key stats.node_count

# 2.3 MCP 4 工具 / Hermes memory 由 operator 注入只读探活命令（exit 0=passed，非 0=failed）
#     MCP v1 4 工具名（见 golden/mcp_v1.json）：shm_health / pipeline_dispatch / pipeline_trio / pipeline_status
python3 scripts/smoke_check.py --base-url http://127.0.0.1:8000 \
  --mcp-cmd '<operator 提供的 MCP 4 工具只读探活命令>' \
  --hermes-cmd '<operator 提供的 Hermes memory 只读探活命令>' \
  --json
```

冒烟退出码期望与处置：

| 码 | 含义 | 处置 |
|---|---|---|
| 0 | `/health` 18 键全在且 200、`/api/health` + `/api/version` 200；`mcp`/`hermes` 为 `passed` 或 `manual` | 进入阶段 3 |
| 1 | 任一自动项失败（缺键/非 200/非 JSON），或注入命令非 0 | 看 `--json` 的 `health.detail`/`api_*.detail`；**宁可回滚（阶段 4）也不要带病观察** |
| 2 | 拒绝（非 loopback URL、`--timeout` 非法） | 修正参数重跑，不改服务 |
| 3 | 运行时错误（如 golden 不可读） | 检查仓库/运行环境；不改服务 |

说明：
- `mcp="manual"` / `hermes="manual"` 表示**未自动验证**（本仓无可运行 MCP 端点、无 Hermes 读探活端点），按 `P4` 口径**不判失败、也不假报通过**；需要证据时用 `--mcp-cmd`/`--hermes-cmd` 注入只读命令（**禁止写探测**，避免污染数据）。
- 冒烟全程只读 `/health`、`/api/health`、`/api/version`，不写库。

---

## 3. 阶段 3：观察窗口（切流后保持）

建议观察窗口：**至少 10 分钟**（或一个完整的常规请求周期），期间保持回滚点可用。

```bash
# 3.1 周期采样（每 30s 一次，共 10 次；手工执行，输出保存为观察记录）
for i in $(seq 1 10); do
  date -u +%FT%TZ
  systemctl --user is-active shm-rs-server.service
  curl -sS -o /dev/null -w 'health=%{http_code}\n' http://127.0.0.1:8000/health
  sleep 30
done

# 3.2 查 Rust 服务日志无致命错误（关键字按实际日志调整）
journalctl --user -u shm-rs-server.service --since '15 min ago' --no-pager | tail -100
```

期望：`is-active` 持续 `active`；`/health` 持续 `200`；日志无 panic/致命错误。
**失败处置**：出现 `failed`/`inactive`、`/health` 非 200、日志出现致命错误 → 立即进入阶段 4 回滚，并保留采样输出与 `journalctl` 片段。

---

## 4. 阶段 4：回滚（new → old；幂等）

```bash
# 4.1 干跑预览（零副作用）
python3 scripts/flip_rollback.py

# 4.2 真实回滚（stop shm-rs-server.service → start shm-server.service；每次同样两步，可重复执行）
python3 scripts/flip_rollback.py --apply

# 4.3 回滚后冒烟（必须 exit 0）
python3 scripts/smoke_check.py --base-url http://127.0.0.1:8000 --json

# 4.4 本地回滚点校验（备份存在 + checksum 匹配 + 状态置 rolled_back；幂等）
python3 scripts/rollback.py
```

期望：4.1 exit `0`（仅预览）；4.2 exit `0`；4.3 exit `0`（原 `shm-server.service` 的 `/health` 18 键全在）；4.4 exit `0`。
**失败处置**：4.2 非 0 → 使用 operator 兜底手工两步：

```bash
systemctl --user stop shm-rs-server.service
systemctl --user start shm-server.service
```

再确认 `systemctl --user is-active shm-server.service` 为 `active` 且 4.3 冒烟 exit `0`；
若仍失败，保留现场输出并**立刻**汇报 PM/孔明，不得继续阶段 5。
4.4 非 0（checksum 不匹配/备份缺失）→ 停止并汇报，勿清理备份。

---

## 5. 阶段 5：再切（old → new 第二次）

确认阶段 4 回滚后原服务健康、备份完整，再做第二次切流（验证切流-回滚-再切的往返能力）：

```bash
# 5.1 再次干跑预览（使用新备份目录，避免覆盖回滚前备份）
python3 scripts/flip_cutover.py --source <data_dir> --backup-dir <backup_dir_2>

# 5.2 再次真实切流
python3 scripts/flip_cutover.py --apply \
  --source <data_dir> --backup-dir <backup_dir_2> \
  --active-service shm-server.service --new-service shm-rs-server.service

# 5.3 再次冒烟（与阶段 2 同口径；exit 0 才算通过）
python3 scripts/smoke_check.py --base-url http://127.0.0.1:8000 --json
```

期望：5.1 exit `0`；5.2 exit `0`（`ops/flip_report.json` 覆盖为本次演练的 `status="flipped"`）；5.3 exit `0`。
**失败处置**：同阶段 1（exit `1` → 已自动回滚，核对原服务 + 冒烟；exit `3` → 手工兜底恢复原服务后汇报）。

---

## 6. 阶段 6：收尾确认

```bash
# 6.1 最终状态：应停留在期望的最终服务（按演练目标选 new 或 old）
systemctl --user is-active shm-rs-server.service
systemctl --user is-active shm-server.service
python3 scripts/smoke_check.py --base-url http://127.0.0.1:8000 --json

# 6.2 保留策略/清理（只在确认不再需要回滚点后，超窗才可清理）
python3 scripts/check_retention.py --current-cycle <N>
# python3 scripts/cleanup_rollback.py --force   # 超窗清理（须人工确认）
```

期望：6.1 目标服务 `active`、冒烟 exit `0`；`ops/` 运行期产物不入仓（`git status --short` 应干净）。

---

## 7. 退出码速查（本次演练会遇到的脚本）

| 脚本 | 0 | 1 | 2 | 3 |
|---|---|---|---|---|
| `cutover.py` | dry-run 前置全过 / `--apply` 编排完成 | `--apply` 中途失败（回滚点已落，可回退） | BLOCKED（前置不满足，未切未写） | 运行时错误 |
| `flip_cutover.py` | 切流成功（`status=flipped`） | start new 失败后已自动回滚成功（`status=rolled_back`） | 参数/loopback 拒绝（未变更） | 运行时或回滚失败（`rollback.executed=false`） |
| `flip_rollback.py` | 回滚成功 / dry-run 预览 | 任一步骤失败 | 参数拒绝 | 运行时错误 |
| `smoke_check.py` | 自动项全过（manual 不判失败） | 自动项失败或注入命令非 0 | 拒绝（非 loopback / 参数非法） | 运行时错误 |
| `rollback.py` | 校验通过且置 `rolled_back`（幂等） | 校验失败 | — | 运行时错误 |

---

## 8. 一页失败处置速查

| 观察到的现象 | 立即动作 |
|---|---|
| `flip_cutover.py --apply` exit `1` | 已自动回滚；核对 `shm-server.service` `active` + 冒烟 exit `0`；汇报 report |
| `flip_cutover.py --apply` exit `3` | 手工 `stop shm-rs-server.service` → `start shm-server.service`；核对 `active` + 冒烟；汇报 |
| 冒烟 exit `1`（切流后） | 立刻阶段 4 回滚；保留 `--json` 报告；汇报 |
| `flip_rollback.py --apply` 非 0 | 手工兜底两步；仍失败 → 保留现场并立刻汇报，不继续 |
| 观察窗口内服务 `failed`/`/health` 非 200 | 立刻阶段 4 回滚；保留采样与日志 |
| 回滚点 checksum 不匹配 / 缺失 | 停止演练，勿清理/覆盖备份，立刻汇报 |

**再次声明**：本 runbook 仅文档；任何步骤都不得由本仓脚本、CI 或自动化任务执行。执行人必须是宿主机前的 operator，一切 `systemctl` 与 `--apply` 操作以人工核对为准。
