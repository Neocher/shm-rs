# SHM-RS M8 切主操作手册

> 本手册是「真实流量切到 Rust 主服务」的宿主机操作步骤 + 回滚步骤。
> `scripts/cutover.py` / `scripts/rollback.py` **只编排**（闸 + 计划 + 回滚点），**不翻流量**；
> 真实翻转由 `scripts/flip_cutover.py` / `scripts/flip_rollback.py` 编排（默认 dry-run，
> `--apply` 才调 `systemctl --user`），仍须由 operator 在宿主机执行并确认健康。

## 前提

- 前置闸全过（`cutover.py` exit 0）才可执行真实 flip。当前仓库状态（offline shadow + 无 Rust 可运行单元）→ 脚本天然 BLOCKED，**不得假成功**。
- 已准备可回滚备份：`--backup-path <dir>`（含 `manifest.json` 或 checksum 文件）+ `--active-service <name>`（原主服务单元名，例如 `shm-server.service`；新服务单元 `shm-rs-server.service`）。

## 一个发布周期内的切主步骤

1. **干跑检查（零副作用）**
   ```bash
   python3 scripts/cutover.py \
     --backup-path /srv/shm/backup \
     --active-service shm-server.service
   ```
   退出码必须为 `0`（前置全过）。任何 `2`（BLOCKED）都不得继续。

2. **落计划与回滚点（仍不翻流量）**
   ```bash
   python3 scripts/cutover.py --apply \
     --backup-path /srv/shm/backup \
     --active-service shm-server.service
   ```
   产出 `ops/cutover_rollback_point.json`、`ops/cutover_plan.json`、`ops/cutover_report.json`。

3. **真实翻转流量（宿主机，operator 执行 `flip_cutover.py`）**
   - 部署 Rust 主服务二进制（须在主仓 `/home/user/shm-rs` 执行 `cargo build --release --bin shm-server`）+ systemd `--user` unit `deploy/systemd/shm-rs-server.service`（`WorkingDirectory` 硬编码数据父级 `/home/user/self-evolving-hypergraph-memory`）。
   - 先 dry-run 预览（零副作用；打印备份 / stop / start / 等待就绪 / 冒烟 / 回滚命令）：
     ```bash
     python3 scripts/flip_cutover.py --source <data_dir> --backup-dir <backup_dir>
     ```
   - 真实切流（`--apply`：备份 `--force --clean` → stop `shm-server.service` → start `shm-rs-server.service` → 等待就绪（`/health`、`/api/health`、`/api/version` 全 200；仅连接错误/5xx 重试，默认 30s / interval 0.5s；`--smoke-wait-seconds N` 改上限，`0` = 关闭等待）→ 冒烟；失败（含等待超时）自动回滚；退出码 0=成功 / 1=已回滚 / 3=运行时或回滚失败）：
     ```bash
     python3 scripts/flip_cutover.py --apply --source <data_dir> --backup-dir <backup_dir> \
       --active-service shm-server.service --new-service shm-rs-server.service
     ```
     报告落 `ops/flip_report.json`（运行期产物，不入仓）；真实后端路径的 `steps` 为 `[backup, (start_embed), stop_old, start_new, wait_ready, smoke]`；`--smoke-cmd` 可注入 MCP/Hermes 探活（未提供时报告 `smoke.mcp_hermes="manual"`，不假报通过）；
     `--smoke-wait-seconds`（默认 `30.0`）只控制 `start new` 后的就绪等待上限（`0` = 关闭等待、立即冒烟；`--smoke-timeout` 仍为单请求超时，语义不变）。
   - operator 兜底（`flip_cutover.py` 不可用时的手工步骤）：
     ```bash
     systemctl --user stop shm-server.service
     systemctl --user start shm-rs-server.service
     ```
   - 确认 Rust 服务健康（真实端点冒烟、日志无致命错误）：用 `python3 scripts/smoke_check.py --json`（见下方「冒烟检查」一节；退出码 0 才算通过）。
   - **真机演练 runbook 见 `docs/R8-DRILL.md`**（切 → 冒烟 → 回滚 → 再切，仅 operator 在宿主机手工执行）。

4. **观察窗口**：保持回滚点可用一个发布周期，期间可随时执行第 5 步回滚。

> R9-1 持久性运维口径：优雅退出（SIGTERM → `flush_close`）保证落盘；强杀/断电存在 ≤50ms（引擎 WAL GroupCommit 默认）未 fsync 写丢失窗口；写后读取立即可见（读己写窗口 = 0），周期 flush 仅限崩溃丢失窗口与 memtable 大小。

## 回滚步骤（一个发布周期内可执行，幂等）

```bash
python3 scripts/rollback.py   # 幂等：重复跑 exit 0 且状态不变
```

- `rollback.py` 只做本地可判定检查（备份存在 + checksum 匹配 + 状态置 `rolled_back`）；
  **不伪造真实服务健康**。服务级回滚由 `flip_rollback.py` 编排（`stop new → start old`，幂等；默认 dry-run，`--apply` 才执行）：
  ```bash
  python3 scripts/flip_rollback.py                                  # dry-run 预览
  python3 scripts/flip_rollback.py --apply                          # stop shm-rs-server.service → start shm-server.service
  ```
  `flip_rollback.py` 不可用时的 operator 兜底（健康确认仍由 operator 手工）：
  ```bash
  systemctl --user stop shm-rs-server.service
  systemctl --user start shm-server.service   # 恢复原活动服务单元
  # 校验数据目录备份已回填、端点健康
  ```

## 冒烟检查（smoke_check.py）

独立冒烟脚本 `scripts/smoke_check.py`（stdlib only；仅 loopback；只读）：

```bash
python3 scripts/smoke_check.py --base-url http://127.0.0.1:8000 --json
```

- 自动检查：`/health` 200 且为 JSON 且「默认 18 个点号路径键」全在（默认键从 `golden/health.json`
  的 `keys` 派生、去掉 `record_if_present` 的 `community_metrics.*`；现网无该字段不判失败）；
  `/api/health`、`/api/version` 均 200。
- MCP 4 工具 / Hermes memory：本仓无可运行 MCP 端点、无 Hermes 读探活端点 → 缺省 `manual`
  （**不假报通过、也不判失败**）；由 operator 用 `--mcp-cmd` / `--hermes-cmd` 注入只读探活命令
  （exit 0 = `passed`，非 0 = `failed` → exit 1）。
- 参数：
  - `--base-url URL`：默认 `http://127.0.0.1:8000`；非 loopback 直接拒绝（exit 2）。
  - `--require-key KEY`：额外要求 `/health` 含该点号路径键（可重复，叠加默认键）。
  - `--no-require-default`：关闭默认 18 键，只查显式 `--require-key`。
  - `--mcp-cmd CMD` / `--hermes-cmd CMD`：operator 注入的只读探活 shell 命令（带超时）。
  - `--timeout SEC`：单次 HTTP 超时秒（默认 5）。
  - `--json`：机器可读结果打到 stdout（确定性：`generated_at: null`、无时间戳）。

退出码：

| 码 | 含义 |
|---|---|
| 0 | 全部自动检查通过（manual 不判失败） |
| 1 | 任一自动检查失败（`/health` 缺键/非 200/非 JSON、`/api/*` 非 200），或注入命令非 0 |
| 2 | 拒绝（非 loopback `--base-url`、`--timeout` 非法等参数错误） |
| 3 | 运行时错误（非传输异常，例如 golden 不可读） |

`manual` 语义：`mcp`/`hermes` 输出 `manual` 表示「**未自动验证**」——既不是 `passed` 也不是
`failed`；只有注入命令非 0 才置 `failed` 并 exit 1。

**真机演练 runbook 见 `docs/R8-DRILL.md`**（逐步命令、退出码期望、失败处置与观察窗口；仅文档，由 operator 在宿主机手工执行，禁止自动化执行）。

## 退出码（cutover.py）

| 码 | 含义 |
|---|---|
| 0 | dry-run 前置全过（可切）/ `--apply` 编排完成 |
| 2 | BLOCKED（前置不满足，未切、未写） |
| 3 | 运行时错误（文件缺失 / JSON 损坏 / 意外异常） |
| 1 | `--apply` 中途失败（rollback_point 已落，可回退） |

## 回滚保留（一个发布周期）+ 超窗清理 + 演练

`release_cycle` 为**逻辑整数计数**（非日历时间，保确定性）。operator 每次发布推进时，
`cutover.py --apply` 用 `--release-cycle N` 记录切主发生在哪个周期（默认 0）。

**保留检查**（回滚点是否在窗口内）：

```bash
python3 scripts/check_retention.py --current-cycle N
```

- `in_window`（exit 0）：`C <= N < C + window`（`window` 见 `ops/rollback_config.json`，
  默认 1 → 仅 `N == C`），可直接回滚。
- `expired`（exit 2）：`N >= C + window`，超窗。回滚技术上仍可，但须 operator 确认。
- `missing`（exit 3）：无 `rollback_point` 或旧点无 `release_cycle` 字段（36 及更早的点）。

**超窗清理**（须 `--force` 人工确认，否则拒绝）：

```bash
python3 scripts/cleanup_rollback.py            # 无 --force → exit 2，拒绝
python3 scripts/cleanup_rollback.py --force    # 只删运行期产物
```

只删运行期产物（`ops/cutover_report.json` / `ops/cutover_rollback_point.json` /
`ops/cutover_plan.json` / `drill_report.json`），**不删**只读配置
（`ops/rollback_config.json`、`ops/shadow_*.json`）。

**回滚演练**（在 tmp root 上复用 `rollback.py` 逻辑，不碰生产）：

```bash
python3 scripts/rollback_drill.py --root <tmp>            # dry-run 只读校验，零写入
python3 scripts/rollback_drill.py --apply --root <tmp>    # 演练还原 + 写 drill_report.json
```

演练只做本地可判定检查（备份存在 + checksum 匹配 + 状态置 `rolled_back`）；
**真实 Python 主服务健康由 operator 确认**（见上文回滚步骤的 systemd 手工步骤），
脚本不触网、不碰生产 `data/`、不碰 systemctl、不伪造「已切回」。

### sidecar embedding device（GPU）口径

1. 生产实际用 systemd `drop-in`（`~/.config/systemd/user/shm-embed.service.d/10-cuda.conf`，`ExecStart=... --device cuda`）；仓库 unit 已同步 `--device cuda`，与 drop-in 一致。运维过渡步骤（仅操作员执行，脚本不代跑）：把仓库 unit 拷到 `~/.config/systemd/user/shm-embed.service` → `rm` 该 drop-in → `systemctl --user daemon-reload` → 重启 sidecar 一次 → 验证 `systemctl --user cat shm-embed.service`、`curl -s 127.0.0.1:18091/health`、日志 `requested=cuda → cuda`、embed 单条延迟仍 ~7ms。
2. `--device cuda` 在 GPU 不可用 / 未编译 CUDA 时不会硬失败：`embedding/encoder.py::_resolve_device` 对 `"cuda"` 先看 `torch.cuda.is_available()`，为假则静默**降级 cpu**。
3. 验证 cuda 生效：`curl -s 127.0.0.1:18091/health`，并看 sidecar 日志 `Embedding device resolved: requested=cuda → cuda`；若日志出现 `requested=cuda → cpu` 即已回退 cpu（GPU 未生效）。
4. **单实例**：sidecar 恒 1 实例（权重常驻，多实例近似线性涨内存，见 R9-14 报告「实例数」结论），禁止手动再起第二个 sidecar。
5. 内存数字引用 R9-14 报告 `benchmarks/embed_memory_eval.json`（bge-m3 权重 + ORT arena + Python 基础；cuda 路径走 ST PyTorch fp16、跳过 CPU-only ONNX）。
6. `MemoryHigh`/`MemoryMax` 资源限制 **MemoryHigh 另立任务**，本任务不改 unit 任何资源字段。
