# Embed sidecar 内存评估（R9-14）

> 产物：`benchmarks/embed_memory_eval.json`（结构化数字与 schema）＋ `scripts/eval_embed_memory.py`
> （评估脚本，stdlib，**不进 verify.sh 数字断言**）＋ `scripts/test_eval_embed_memory.py`（hermetic 结构断言）。
> 本文只写口径、结论与建议；具体实测数字以 JSON 为准（易变值不入文档、不入断言）。

## 结论（TL;DR）

1. **单实例 + 单线程串行 sidecar 是当前正确形态**，不要按「多实例扩容」思路加内存。
   bge-m3 ONNX 外置权重（`model.onnx.data`，约 2.27 GB 磁盘）常驻进程；多实例每实例一份权重
   （只读页 page-cache 只能部分共享），内存近似线性放大。提高吞吐优先走 **单实例 + `batch_limit`**
   与延迟实测，多实例前必须先做同机 A/B 实测。
2. **口径必须按 `device` 分开看**：
   - **CPU 模式**（unit 默认 `--device` 缺省 → `cpu`，走 ONNX）：实测稳态 VmRSS 约 2.2 GB
     量级、加载峰值 VmHWM 约 2.3 GB 量级（临时副本 `--mode measure` 实测，精确值见 JSON）。
     任务单口径的「1.27 GB」是 CPU 模式量级，但本机当前权重与 arena/匿名内存实测显著高于该数，
     **以实测 VmRSS/VmHWM 为准**。
   - **CUDA 模式**（当前生产运行实例实际以 `--device cuda` 运行，与 unit 默认不一致，见风险 R1）：
     CPU RSS 约 0.16 GB 量级 + GPU 显存约 3.3 GB 量级（`nvidia-smi` 只读）。**两种口径不可直接比较**。
3. **ORT 参数（不改模型/维度/量化）**：在 `golden/embed_golden.json` 1e-6 对拍一致、冻结
   `snapshots/vector_topk.json` 可复算（recall 不变）两项都通过的前提下做了内存实测：
   - `ORT_INTRA_THREADS 4`、`enable_cpu_mem_arena=false`、`enable_mem_pattern=false`：
     实测差异均在 ±1% 以内（噪声级，详见 JSON 的 `delta_vs_baseline_bytes`），**不推荐改默认**。
   - `graph_optimization_level`：未实测 → `needs_measure`（可能影响精度，须对拍后才可评估）。
   - 结论：**保持当前默认参数**；任何「recommended」都必须同时满足三门前置（输出一致 + 召回不变 + 内存实测）
     且确有可测内存收益（脚本铁律）。本报告无 `recommended`。
4. **systemd 资源限制**：unit 当前**没有任何** `MemoryHigh`/`MemoryMax`/`MemoryAccounting`/`TasksMax`。
   建议另立任务加 `MemoryAccounting=yes` + `MemoryHigh`（**软限**，按实测稳态/峰值给建议值，见 JSON
   `memory_high.recommended_bytes`：`max(2×稳态 VmRSS, 加载峰值 VmHWM)` 向上取整到 64 MiB）。
   **不建议 `MemoryMax`**：加载期权重+arena 峰值会触发 OOM-kill。本任务**未改** unit（P1 裁定：另立任务；
   R9-15 负责 `--device cuda` 同步）。

## 口径与可复现测量方法

- **只读模式（默认）**：`python3 scripts/eval_embed_memory.py --mode read-only --out <file>`
  - 只读 `/proc/<pid>/(status|smaps_rollup|maps|cmdline)`、unit 文本、HF 模型缓存目录 `stat()`；
  - pid 自动发现：只读扫 `/proc/*/cmdline` 含 `shm_embed.py`（可用 `--pid` 指定）；
  - **不** `systemctl`、**不**发信号、**不**写生产 `data/`、**不** import torch/onnxruntime。
  - 输出 `device.running`（当前运行实例的 CPU RSS / GPU 显存）、`memory_breakdown`、
    `maps_summary`、`memory_high.recommended_bytes = null`（未做 CPU 模式实测）。
- **measure 模式（可选，P2 已批）**：`python3 scripts/eval_embed_memory.py --mode measure --out benchmarks/embed_memory_eval.json`
  - 在 tmp 里起**临时副本** cpu 模式 sidecar（临时端口 `--port` 默认 18100、只读模型缓存、
    `ORT_INTRA_THREADS` 用 env 注入、arena/pattern/graph-level 在加载前 monkeypatch
    `onnxruntime.SessionOptions`）；子进程 `RLIMIT_AS`（`--max-mb`，默认 8192 MiB ≥ 4 GB）+ `--timeout`，
    `finally` 必收子进程与 tmp；
  - 退出码：`0` 正常；`2` `--check-safe` 命中生产 data / `--out` 命中生产 data；
    `3` 资源上界/超时（kill 子进程）；`4` 环境缺 python3.12/`embedding/encoder.py`（不假报）；
    `5` 临时端口占用；
  - 每个变体：POST `golden/embed_golden.json` 的 texts 到 `/embed`，与 golden 逐位 1e-6 对拍；
    同时独立复算 `snapshots/vector_topk.json`（冻结语料 + 冻结 query 的精确余弦 top-10）确认一致；
    并读 `/proc/<pid>/status` + `smaps_rollup` 得稳态/峰值内存。
- `VmHWM` 是历史峰值，只能作为加载期峰值**下界**（`peak_is_lower_bound=true`）。

## 实例数建议

- `instance_count.recommendation = single`（枚举闭域 `single | multi_2 | multi_4 | needs_measure`）。
- 理由：单线程串行 sidecar；bge-m3 权重常驻、多实例内存近似线性放大；吞吐受 `ORT_INTRA_THREADS`
  与 CPU 核数共同约束（本机 `nproc=12`，见 `environment.nproc`；不是任务单口述的 16 核 —— D-nproc）。
- 需要更大吞吐时：先做「单实例 + `batch_limit` 调大」实测，再考虑多实例（多实例前先 `--mode measure`
  做同机对比）。

## 风险与漂移记录

| id | 事实 | 处理 |
|---|---|---|
| R1 / D-device | 生产运行实例 `--device cuda` 运行（`ps` 只读确认），与 unit 文件默认（`--device` 缺省 → cpu）不一致 | 本任务不改 unit；R9-15 负责同步 `--device cuda`；报告 `device` 维度分 cpu/cuda 口径并 `risks[]` 记录 |
| D-unit-limits | `deploy/systemd/shm-embed.service` 无 `MemoryHigh`/`MemoryMax`/`MemoryAccounting`/`TasksMax` | 本任务不改 unit；建议另立任务加 `MemoryHigh`（软限）+ `MemoryAccounting` |
| D-peak-lower-bound | `VmHWM` 为历史峰值，非精确加载峰值 | 报告标注 `peak_is_lower_bound=true` |
| D-nproc | 任务单口述 16 核，实测 `nproc=12` | 报告以实测 `environment.nproc` 为准 |
| D-1.27GB | 任务单口径 1.27 GB vs 实测 CPU 模式 ~2.2 GB（VmRSS）/~2.3 GB（VmHWM） | 报告以实测为准；1.27 GB 仅作历史口径说明 |
| D-device-vram | 1.27 GB / 2.2 GB 都是 CPU 口径；当前 CUDA 模式 CPU RSS ~0.16 GB + GPU 显存 ~3.3 GB | 报告 `device.running` 与 `device.cpu_mode` 分开列 |

## 不做的事

- 不改 `deploy/systemd/shm-embed.service`（P1：另立任务）；
- 不改模型 / 维度 / 量化，不改 `scripts/shm_embed.py`、`embedding/encoder.py`；
- 不 `systemctl` 启停、不切流、不碰生产 `data/`、不联网外网、不写模型缓存；
- 不改 `golden/`、`verify.sh`、根 `Cargo.toml`/`Cargo.lock`、`snapshots/`、任何 crate。
