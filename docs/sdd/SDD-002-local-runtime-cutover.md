# SDD-002：SHM-RS 本地运行时替换与切流（Spec）

- 状态：Approved for R0（待天工开物拆任务）
- 日期：2026-12-28
- 上级：SDD-001（M0–M8，43 PR / 48 任务，2026-12-26 完成）
- 目标仓：`Neocher/shm-rs`（本地 `/home/user/shm-rs`）；worktree 基目录 `/home/user/shm-rs-wt/<TASK-ID>`
- 目标：在本机用 Rust 服务替换正在运行的 Python SHM 服务（`shm-server.service`，127.0.0.1:8000），**同端口、同数据、同 HTTP 行为**，可回滚。

> 背景：SDD-001 交付的是**纯库 + 契约层**（11 crate、12 条契约 handler、占位 backend），**没有可运行二进制、没有真实存储后端、没有 embedding/LLM、没有后台调度**。本规格补齐「可运行的本地服务 + 切流」。

## 1. 事实（2026-12-28 实测）

### 1.1 现网 Python 服务
- systemd --user unit `~/.config/systemd/user/shm-server.service`：
  - `WorkingDirectory=/home/user/self-evolving-hypergraph-memory`，`ExecStart=/home/user/.local/bin/python3.12 run_server.py`
  - `Environment=DEV_MODE=true`（免 Bearer 鉴权；生产设 false）、`SHM_EMBEDDING__DEVICE=cuda`
  - drop-in `10-alloc.conf`：`PYTORCH_CUDA_ALLOC_CONF=expandable_segments:True`、`SHM_ENC_BATCH=8`
  - drop-in `20-rerank-off.conf`：关重排（`_level_from_strategy` 把 auto 映射回 HYPERGRAPH(L1)）
- 监听：`127.0.0.1:8000`（uvicorn/FastAPI）。
- 版本：`VERSION = 6.28.2`（StateRestore）。`/health` 现有键见 `golden/health.json`。

### 1.2 数据（`/home/user/self-evolving-hypergraph-memory/data/`）
- `shm_overgraph_db/` 295MB = OverGraph **0.18.2** 库（`manifest.current/prev` + `segments/` + `wal_97.wal`/`wal_98.wal`）；Rust `overgraph` crate 0.18.2 打开副本实测：`node_count=80294`、4 segments、WAL gen 98。
- JSON sidecar：`audit_chain.json`（247MB，BLAKE3 链）、`community_members_index.json`（26MB）、`ontology_extended.json`、`ontology_staging.json`、`ontology_rules.yaml`、`retrieval_evolved.json`、`evidence_tracker.json`、`entity_aliases.json`、`user_profile.json`、`dream_candidates/`（约 50 份）、`media/`、`failure_queries.json`、`r8/`。

### 1.3 模型与 LLM
- Embedding：`embedding/encoder.py`（Tier2 默认 bge-m3 ONNX/ST，MRL 截断 **512d**；Tier1 云 API 可选）。
- LLM：`core/llm_client.py`（DeepSeek；key 在 `~/.hermes/.env` 的 `DEEPSEEK_API_KEY`）。写路径 `extract_facts`（15s 超时、失败不阻塞写入）；dream `summarize_community`（fail-fast 3 次）。

### 1.4 现网消费者（全部只走 HTTP，改 Rust 服务后**不改它们**）
| 消费者 | 调用端点 |
|---|---|
| `~/shm-memory-mcp.py`（MCP 前端） | `POST /memories/episodes`、`POST /memories/retrieve`、`GET /health`、`POST /memories/dream/trigger` |
| `~/.hermes/plugins/shm_v5`（Hermes memory provider） | 同上 4 个 |
| `~/.dsh/profiles/memory-shm` | `GET /health`、`POST /memories/retrieve` |

### 1.5 Rust 现状（SDD-001 之后）
- 11 crate 纯库：`shm-core/model/store/retrieval/engine/governance/http/mcp/a2a/acp/cli`。
- `shm-http`：12 条契约 handler（`golden/http_contracts.json`），**backend 是占位**（`InMemoryStoreBackend` / `InMemoryRetrievalBackend` / 默认空 `WriterBackend`）。
- **无**：二进制/监听 socket、真实 `Store` 实现（只有 `InMemoryTx` + 只读 importer）、embedding、LLM、后台调度（dream/τ/Hebbian）、sidecar 文件读写、其余 55 条路由。

### 1.6 接口契约（已冻结）
- 67 条路由：`golden/http_routes.json`；12 条契约端点：`golden/http_contracts.json`；`/health` 键：`golden/health.json`；10 条漂移：`golden/drift.json`。
- 默认配置：`config/defaults.yaml`（τ、dream 间隔/阈值、retrieval top_k、embedding 512d、api.host/port…）+ `SHM_<SECTION>__<KEY>` env 覆盖。

## 2. 目标与非目标
### 2.1 目标
1. Rust 服务 `shm-server` 在本机 `127.0.0.1:8000` 提供与 Python 版兼容的 HTTP API（67 路由），直接读写同一 `data/`（OverGraph 库 + sidecar），行为对齐。
2. 内存/耗时/降级语义不劣于 Python 基线（`benchmarks/` 已有检索 p50/p95 基线）。
3. 切流到 Rust 服务并保留回滚（停 Rust → 起 Python）。

### 2.2 非目标
- 不重训/替换模型（embedding/rerank/CLIP/Whisper 可保留 **Python sidecar**，经本机 HTTP 边界；不复制业务逻辑到两侧）。
- 不迁移/改写磁盘数据格式（OverGraph 同版本直接打开；sidecar JSON 读写兼容）。
- 不新增产品功能；不改 Python 生产仓（除允许新增一个 embedding sidecar 启动脚本外）。
- 不做多实例/分布式；保持单写者（切流时 Python 必须停）。

## 3. 架构决定（本规格拍板）
- **A1 存储**：新增 `crates/shm-store-overgraph`，依赖 `overgraph = "0.18.2"`，直接 `DatabaseEngine::open(data/shm_overgraph_db)`；实现 `shm-store` 的 `Store`/`Transaction`/`SingleWriter`/`VectorIndex` trait 与写入操作（节点/边/属性/512d 向量/标签/搜索）。语义对齐 `graph/overgraph_store.py`。单进程打开（与 Python 互斥）。
- **A2 嵌入**：新增 Python sidecar `shm-embed`（本机 HTTP，默认 `127.0.0.1:18091`，`POST /embed` `{texts:[...]}` → `{vectors:[[f32;512]...]}`），复用 `embedding/encoder.py`（同模型 bge-m3、同 512 截断、同归一化）。Rust 的 `Embed` 实现走 HTTP；sidecar 不可用时行为对齐 Python（检索降级 / 写入无向量）。
- **A3 LLM**：Rust `shm-llm`（或 `shm-server` 内模块）HTTP 直连 DeepSeek（`DEEPSEEK_API_KEY`；读 `~/.hermes/.env` 或进程 env）；超时/失败语义对齐 `core/llm_client.py`（写不阻塞、dream fail-fast）。
- **A4 HTTP 服务**：新增二进制 crate `crates/shm-server`（bin `shm-server`）：监听地址取 `SHM_API__HOST`/`SHM_API__PORT`（默认 127.0.0.1:8000）；配置装载 `config/defaults.yaml` + `SHM_<SECTION>__<KEY>` 覆盖；中间件顺序 `BodySize → Auth → RateLimit → Router`（`DEV_MODE=true` 免鉴权）；67 路由分发到 `shm-http` handler；优雅退出（`SIGTERM` 关闭监听 + flush DB）。
  - 依赖策略：允许 `shm-server`（及新的 I/O crate）引入必要的外部 crate（如 HTTP server/client、TLS 不需要）；**不得给已被 Verus 验证的库 crate（shm-core/shm-model）新增外部依赖**，不得改其既有证明。
- **A5 后台任务**：dream 调度（`idle_timeout_seconds=300`、`accum_threshold=200`、`min_interval_seconds=600`，同 defaults.yaml）+ τ 衰减 + Hebbian；由 `shm-server` 启动的线程/任务循环；`/health` 暴露 `dream_scheduler_running`、`last_dream_time`、`dream_run_count`、`write_queue` 等键。
- **A6 Sidecar 文件**：与 Python 兼容读写（审计链 BLAKE3 流式追加/校验；community index；ontology；evidence；dream_candidates；user_profile；entity_aliases；retrieval_evolved）。路径统一走配置 `data_dir`（默认 `./data`）。
- **A7 消费者不变**：`~/shm-memory-mcp.py`、`~/.hermes/plugins/shm_v5`、`~/.dsh/profiles/memory-shm` 一行不改，靠 HTTP 兼容。
- **A8 切流**：新增 systemd unit `shm-rs-server.service`（与 `shm-server.service` 互斥、同端口）；切流流程：备份 `data/`（含 DB 目录 + sidecar）→ `systemctl --user stop shm-server.service` → `systemctl --user start shm-rs-server.service` → 冒烟（`/health` 键 + MCP 4 工具 + Hermes memory）→ 失败则 `stop shm-rs-server` + `start shm-server`。数据不迁移。

## 4. 里程碑（R0..R8）与任务切分
| 阶段 | 内容 | 验收 |
|---|---|---|
| **R0 基线** | 生产库只读副本夹具（测试用，不碰生产 `data/`）；真实响应录制（live `/health`、`/memories/retrieve`、`/search/vector` 的请求/响应形状）；OverGraph Rust ↔ Python 读写对拍 spike（标签计数、抽样节点/边、向量 top-k） | 夹具 + 对拍报告；`overgraph` crate 能读写 DB 副本 |
| **R1 存储后端** | `shm-store-overgraph`：open/close、节点/边 upsert/读/删、属性、标签、512d 向量 upsert/search（cosine）、flush；实现 `Store`/`Transaction`/`SingleWriter`/`VectorIndex` | 在 DB 副本上：读计数 = Python；写→读→搜闭环；重开持久；`./verify.sh all` 绿 |
| **R2 嵌入与 LLM 边界** | Python sidecar `shm-embed`（复用 encoder.py）；Rust `HttpEmbed`；`shm-llm` DeepSeek 客户端（超时/失败降级） | 同输入向量与 encoder.py 对拍；LLM stub 测超时/失败路径 |
| **R3 服务二进制** | `shm-server`：监听/配置加载/中间件/67 路由表/`/health`+`/api/health`+`/api/version`+`/metrics`/优雅退出 | 起服务可访问；`/health` 键 = `golden/health.json` |
| **R4 写入路径** | `/memories/episodes`（+batch）、`/memories/sensory`、`/memories/promote`、`/memories/visual`、`/memories/multimodal`、`DELETE /memories/namespace/{ns}`、`/batch/relations`、`/episodes/{id}/restore`、`/sessions/{id}/working-memory`（3 个） | 写→库→读一致；403/503/422 语义；audit 链追加 |
| **R5 检索路径** | `/memories/retrieve`（L1/L2/L3 FUSION + degraded）、`/search/vector`、`/query`（whitelist）、`/ontology/entity/{id}/relations/neighbors` | 与 Python 同库同查询 top-k 对拍；降级 200+degraded |
| **R6 梦境与调度** | `/memories/dream/trigger`、`/dream/reset`、`/dream/notify`、`/dream/candidates`（列表/详情/apply/discard）；后台调度线程（idle/accum/min_interval）+ τ 衰减 + Hebbian | trigger 后走 8 步；候选 JSON 兼容；`/health` 反映 dream/write_queue 状态 |
| **R7 其余路由** | `/ontology/*`（16）、`/communities`（2）、`/hyperedges`（5）、`/conflicts`（5）、`/sessions/{id}/memories`、`/evidence/stats`、`/index/rebuild`、`/procedural/patterns`、`/conceptual/*`（2）、`/memories/audit/{id}`、`/memories/visual/*` heatmap | 67 路由逐条对齐 `golden/http_routes.json`（无 404 漏网） |
| **R8 本地切流** | `shm-rs-server.service` unit；切流/回滚脚本；冒烟脚本（`/health` + MCP 4 工具 + Hermes memory）；备份；真机演练（切→冒烟→回滚→再切）；文档 | 切流后服务由 Rust 提供；回滚演练通过；冒烟全绿 |

拆任务原则：一个子任务半天~两天；每条必须带 `verify` 命令与 `expect`；scope 写清改动边界。
依赖顺序：**R0 → R1 → R2 → R3 →（R4 / R5 / R6 / R7 可并行但流水线串行做）→ R8**。

## 5. 验证（TDD + pdd-kit）
- 每任务 `./verify.sh all` 绿（fmt + clippy -D warnings + cargo test + Verus trust gate）。
- **对拍**：同库副本、同查询，Python vs Rust 的响应（字段/状态码/排序/score 容差）diff。
- **可证伪断言**：每条 golden/契约/对拍测试必须能因实现错误而挂。
- **hermetic 测试**：测试用 DB 副本 + tmp data_dir 注入；不写生产 `data/`、不联网、不依赖 systemd。
- **切流冒烟**：`/health` 键对齐；MCP `shm_write/shm_retrieve/shm_stats/shm_dream` 实测；Hermes 插件探活。

## 6. 风险与缓解（摘）
| 风险 | 缓解 |
|---|---|
| OverGraph Rust API 与 Python 绑定语义差异（标签/属性/向量名、HNSW 参数） | R0/R1 对拍；同版本 crate；差异写进 design 漂移表 |
| 双进程同开 DB（Python 与 Rust）损坏数据 | 切流脚本强制先停 Python；R1 单进程锁；测试只在副本上 |
| 模型推理（bge-m3 / rerank / CLIP / Whisper） | Python sidecar（A2），不复制逻辑 |
| 247MB audit_chain.json | 流式追加/校验（SDD-001 M6 已实现 blake3 链逻辑） |
| 67 路由语义面大 | R4–R7 拆分子任务；先 R3 路由表骨架 + 4 个消费者端点，再逐步补齐 |
| 写路径依赖 LLM（`extract_facts`）异步/超时 | LLM 调用可失败不阻塞（同 Python 15s 超时） |
| 性能回退 | 用 `benchmarks/` 基线做验收门 |

### 6.1 R1 读写对拍漂移（W1–W7）

来源：`crates/shm-store-overgraph/tests/rw_parity.rs` + `scripts/capture_rw_parity.py` 的 Python↔Rust 读写对拍（TASK-20261228-07；返修 TASK-20261229-07 补可证伪断言与本节记录）。口径与 `tasks/TASK-20261229-07/design.md` §9 一致。

| ID | 漂移 | 裁定 |
|---|---|---|
| W1 | `CountNodes{None}` = `node_count()`（近似 live）≠ per-label 求和 | 只进漂移表，不判 fail（R0-03 已定；返修 TASK-20261229-07 起加 `assert_ne!` 可证伪断言） |
| W2 | 非标量 props（Bytes/Array/Map）shm-store 无变体 | 写集不含；读侧跳过 |
| W3 | HNSW tie 序近似、不保证 id 字典序 | 写集向量互异分离规避 |
| W4 | `str(node_id)` 兜底 key 竞态 | 副本不并发，不触发 |
| W5 | `VectorSearch` 的 `label_filter`：Python 默认 `[EpisodeNode]`，`Query::VectorSearch` 无 label 字段 | 孔明拍板 A：Rust 侧经 `OverGraphStore::vector_search_dense` helper 显式传 `label_filter=[EpisodeNode]` |
| W6 | 边 props 含 `None`：Python `_ensure_edge` 不剔 None（engine 存 None）、Rust `props_to_overgraph` 剔 Null | 写集边 props 不含 None 规避；Rust 侧行为以注释记录 |
| W7 | 冻结 `Query` 无「按 label 边计数」变体（仅 `CountNodes`） | 边计数只比总数 `stats().edge_count`（Python 侧 sum(count_edges_by_label)） |
| W8 | R9-1 去逐写 flush 后的读己写可见性（D1） | 实测 overgraph 0.18.2 `UpsertNode`（不 flush）后 `GetNode` / `get_nodes_by_label_paged` / `vector_search_dense` 立即可见：读己写窗口 = 0（design §5 原静态分析作废）；周期/quiet flush 仅用于持久化与 memtable 控制 |
| W9 | R9-1 崩溃持久性（D2） | 真 `abort()` 写后立即崩溃 → 未 fsync 写丢失；等 >150ms（引擎 WAL GroupCommit 默认 50ms）再崩溃 → WAL 追回可见；plain drop 走引擎 shutdown（不算崩溃）。故强杀/断电最多丢 ~50ms 未 fsync 写，非丢到上次 flush |
