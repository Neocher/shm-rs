# SDD-001：SHM Rust 重构 — 规格说明（Spec）

- 状态：Approved for M0（待天工开物拆任务）
- 日期：2026-12-24
- 性质：SDD（Spec-Driven Development）顶级规格。先规格 → 再设计（每任务 design.md）→ 再代码。
- 来源（研究已交付，Obsidian Vault）：
  - `wiki/syntheses/SHM-思想与架构-2026-12.md`（达摩院）
  - `wiki/syntheses/SHM-外部对标情报-2026-12.md`（锦衣卫）
  - `wiki/syntheses/SHM-工程事实与迁移边界-2026-12.md`（马斯克）
- 被重写对象：`/home/user/self-evolving-hypergraph-memory`，`VERSION = 6.28.2`（StateRestore，2026-12-10）；281 `.py` / 86,666 行 / 514 commits。
- 目标仓：`Neocher/shm-rs`（本地 `/home/user/shm-rs`）；worktree 基目录 `/home/user/shm-rs-wt/<TASK-ID>`。
- 方法论：**SDD**（本规格 + 每任务 design.md 为唯一真相源）+ **TDD**（验收即测试，先写测试再实现）+ **pdd-kit**（prove-driven：`shm-model` 关键纯函数 Verus 证明；写队列/调度状态机 TLA+；契约/golden/差分测试；`verify.sh all` 的 Verus trust gate 必须绿）。

## 1. 目标与非目标

### 1.1 问题
Python 版 SHM 功能完整但工程债重：巨型模块（`retrieval/query_router.py` 5048 行、`core/dream_pipeline.py` 2419 行、`graph/overgraph_store.py` 2821 行）、手拼 GQL 翻译层、四条并行的「事实真值」通道（PropertyVerNode / AtomicFactNode / `state_projection` / `_fact_retrieve`）、一批未接线/半接线子系统（Conceptual/Procedural、TransactionManager、DualGate、WriteReconciler）、9 个 JSON sidecar（`audit_chain.json` 247MB 单文件）、文档与版本漂移、静默降级。

### 1.2 目标
用 Rust 重写 SHM 的核心（领域模型/存储与索引/写入管线/认知引擎/检索/治理）与接口层，**保持外部可观察行为与磁盘数据兼容**，同时按上文研究结论清理债务、显式化演化与失败。

### 1.3 非目标（本期不做）
- 不新增对外产品功能（除对标借鉴清单中经批准的项，需走单独规格）。
- 不做多实例/分布式（Python 版是单写线程 + 进程内锁；新实现保持单写者语义，但接口可扩展）。
- 不重训/替换 embedding、rerank 模型（模型推理可保留 Python sidecar 过渡，边界用进程内或 HTTP，不复制业务逻辑）。
- 不改既有外部 SDK/协议的「现状行为」——发现漂移先冻结现状、再走兼容修复。

### 1.4 成功判据
1. 所有 7.1 节契约（HTTP/MCP/A2A/ACP/CLI/SDK 字段、状态码、错误体、`/health` 键）通过 golden 测试。
2. 现有 `data/`（51,572 节点 / 7,421 向量 / 93 段 / 247MB 审计链 / 50 个 dream 候选）可读、可校验、可继续写；检索 top-k/score 与 Python 基线的对拍在容差内。
3. 每个任务 `./verify.sh all`（fmt + clippy -D warnings + cargo test + Verus + trust gate）绿。
4. 性能门：检索 p50/p95、并发 8/12、写入吞吐、内存不劣于 Python 基线（见 §7）。

## 2. 领域模型与不变量（Spec 核心）

### 2.1 结构（必须保留的分层超图）
- 节点 label（13）：EpisodeNode、EntityNode、HyperedgeNode、CommunityNode、AtomicFactNode、PropertyVerNode、ConflictNode、SessionNode、VisualNode、SystemNode、OntologyType、OntologyEntity、Conceptual（`Conceptual` 目前休眠，见 §4）。
- 边 label（11 类 + 动态）：`MENTIONS`、`FACT_MENTIONS`、`HYPEREDGE_MEMBER`、`COMMUNITY_MEMBER`、`SUPERSEDES`、`HEBBIAN_CONNECTION`、`ALIAS_OF`、`REL_<PRED>`（动态谓词）等。
- 语义要点：超边成员 ≥ 2；社区中每个 Episode 只保留最大社区；实体去重 `ent_<sha1>`；AtomicFact 双时态取代（`supersedes/superseded_at/superseded_by`）；PropertyVer 版本链保留 8 版；Hebbian 共激活边权更新。

### 2.2 确定性语义不变量（**先移植、用 Verus 证明**）
必须是纯函数、零 IO、不取系统时钟：
1. **时点裁决** `state_projection`：latest-wins + 否定行。
2. **实例 key**：`sha1(entity | type | iso_week | obj | obj_desc)`。
3. **模态五值闭域**：`actual / planned / wish / inferred / in_talks`。
4. **槽位全量闭包** `slot_facts`。

### 2.3 生命周期与门控
- **τ 衰减**：`tau_initial`、`tau_decay_seconds`；τ 形态 `exp | pow | frac`（默认 `exp`）。
- `force_promote=true` 绕过 SSM/RPE 且 `protected=true`；`archived` / `quarantine` 的保留与恢复语义。
- 来源信任：非 `user` 的 `direct` 降级为 `inferred`；`source_type` 信任梯度。
- `namespace` 隔离 + `include_shared` + `visibility`；默认检索排除 `archived`。

### 2.4 写入管线（12 步，语义顺序必须保持）
双门控 → RPE 门控（默认关）→ 防御 `pre_check`（超时 fail-closed，拦截返回 **403** `{"error":"blocked_by_defense","reason":...}`）→ 本体校验 → `WriteQueue` 单写线程 → 冲突撤销 → 抽取/消歧/版本链 → 异步 embedding → 超边创建。
- 写队列满/超时 → **503** `write queue busy`。
- 写优先公平锁 + 单写线程 + 有界探活（历史 v6.27 前全局锁饿死 → /health 23s + 写 503，是必须避免的回归）。
- 写入响应 `status` 值域：`created | filtered | rpe_filtered | rejected_credential | error`。

### 2.5 检索
- **FUSION** 三路融合权重：`vector 0.35 / BM25 0.40 / entity 0.25`；固定尺度归一融合（弃 min-max 膨胀）。
- rerank 候选池（融合头 8 + 向量高分补满 15）；受控扩展通道（社区→实体→作用域→事实/属性），**扩展分 ≤ 0.9 × 种子分**。
- 预算 3 秒 + 卸载；**超时降级仍返回 200 + `degraded=true`**（不得改 5xx）。
- 响应字段：`strategy_used / results[] / total_found / latency_ms / degraded`；`EpisodicResult`: `node_id, content, score∈[0,1], tau_value, source, hyperedge_id, community_id, created_at, retrieval_level, risk_level, modality`。

### 2.6 Dream（夜间巩固，8 步）
`GATHER → CLUSTER`（Leiden → Louvain → 连通分量，三级回退）`→ SYNTHESIZE → 本体演化 → PRUNE → RESOLVE → PERSIST → AUDIT`；调度：idle 300s / 累积 200 / 间隔 600s。
- 社区检测：Leiden 为主，失败回退 Louvain，再回退连通分量。
- 冲突裁决：分区计票 + 迟滞；信心 `conf × source_weight × exp(-0.15 × consolidations)`。
- 演化门：`EvolutionGuard`（0.15 回滚阈值）+ bootstrap CI 门；演化参数集须版本化、可回滚、可审计。

### 2.7 治理与审计
- `source_type` 信任梯度、`quarantine`、`protected`、候选审批。
- BLAKE3 审计链（block hash / `prev_hash` / `chain_verified`）；`/memories/audit/{node_id}` 返回结构。

## 3. 必须行为兼容的外部契约（冻结）

### 3.1 HTTP（:8000，约 67 路由）核心端点
- `POST /memories/episodes`：请求 `content/source/source_type/metadata/force_promote/namespace/visibility`；响应 `episode_id/content/tau_initial/tau_decay_seconds/created_at/source/status/error`；`content` 截断 200；`force_promote=true` 绕过 SSM/RPE 且 `protected=true`；防御 403；写队列 503。
- `POST /memories/retrieve`：`RetrieveRequest` 全字段（`top_k` 1..200、`strategy`、`include_shared` 默认 true、`include_archived` 默认 false、`namespace`、`session_ts`、`include_audit`）；响应字段见 2.5。
- `POST /search/vector`：字段是 `limit`（**不是** `top_k`）；返回含 `faiss_id`。
- `GET /health`：键名稳定——`status:"ok"|"degraded"|"error"`、`graph_connected`、`faiss_loaded`、`stats.vector_index_size`（兼容旧键 `faiss_index_size`）、`chain_verified`、`write_queue{...}`、`circuit_breaker`、`memory.memory_status`。
- 其余稳定端点：`/memories/sensory`、`/memories/episodes/batch`、`/episodes/{id}/restore`、`/memories/promote`、`/memories/audit/{node_id}`、`/query`（只读白名单，400）、`/memories/dream/trigger`、`/dream/notify`、`/communities`、`/hyperedges`、`/ontology/*`、`/sessions/*/working-memory`、`DELETE /memories/namespace/{ns}`、`/metrics`（Prometheus 文本）。
- 认证/错误/限流：Bearer token `~/.shm/auth.tokens`（SHA-256 哈希）；免认证白名单 `/health,/metrics,/api/health,/api/version`；`DEV_MODE=true` 跳过；`401 {"error":"unauthorized"}`、`429 {"error":"rate_limit_exceeded"}` + `Retry-After:60`、`413`、`400 bad_request`、`503 circuit_open`、Pydantic 校验 **422**；历史 error body 两种形状（`{"error"}` / `{"detail"}`）——先录制现状。

### 3.2 协议集成
- **MCP v2** 六个工具名/参数/返回 JSON：`shm_add_memory / shm_search_memory / shm_get_stats / shm_trigger_dream / shm_list_ontology / shm_audit_node`；**MCP v1** 四个工具名；本机 `/home/user/shm-memory-mcp.py` 四个工具及 `SHM_BASE_URL`。
- **A2A**（:8001）`/memory/*` 路径与响应。
- **ACP**（:8770）`shm:write / shm:retrieve / shm:health`。
- **CLI** 子命令与 `--json`；**Python SDK** `shm/client.py`。
- Hermes 插件：`Authorization` 头调 `/memories/retrieve`（字段 `top_k`），写后调 `/dream/notify`。
- 已知 10 条 SDK/协议漂移（如 SDK `search_vector` 发 `top_k` 而 API 要 `limit`；`query_cypher` 读 `results` 而 API 返回 `rows`）——**先冻结现状，不静默修**。

### 3.3 磁盘数据兼容（不可丢）
- 现有 `data/`：713MB；`shm_overgraph_db` 359MB（93 segments + WAL）；`audit_chain.json` 247MB；`community_members_index.json` 16MB；`dream_candidates/` 50 文件；`ontology_staging.json`、`retrieval_evolved.json`。
- 至少一版**兼容只读导入器 + 校验器**：节点/边 label 计数、抽样点查、audit chain 校验、向量 top-k 对拍、社区索引对拍。
- JSON sidecar 的文件名/字段结构视为外部格式（脚本/单测会读）。
- 运行时现状参考：`/health` → `node_count 51,572`、`hyperedge_count 83`、`vector_index_size 7,421`、`RSS 1,923MB`、`dream_run_count 523`、`write_queue 0/100`。

### 3.4 默认配置
`config/defaults.yaml` 默认值须对齐（τ、dream 间隔/阈值、retrieval top_k、rerank 开关、load shedding、embedding 512d 等）；env 覆盖语法 `SHM_<SECTION>__<KEY>` 保留；配置严格 schema 校验。

## 4. 明确丢弃 / 简化的债务（不搬进 Rust）

1. 手拼 GQL 字符串 + `_translate_gql` 等 6 函数白名单翻译层 → 用类型化查询/存储 trait。
2. 多头事实真值通道（PropertyVerNode vs AtomicFactNode vs state_projection vs _fact_retrieve）→ **统一为单一带版本、带 valid_time、带否定行的事实模型**；`state_projection` 语义作为规格。
3. 未接线/半成品子系统：`ConceptualMemoryEngine / ProceduralMemoryEngine / TransactionManager / DualGate 预算段 / WriteReconciler` → 要么正式接主线，要么删。
4. 9 个 JSON sidecar 拼装（含 247MB 审计链单文件全量加载风险）→ 进库或独立存储，不再靠文件同步；审计链需可流式/可分块校验。
5. 文档与元数据漂移、静默降级：`_version.py` 1365 行 VERSION_SUMMARY 不当运行时数据；错误用 `Result`/错误分级，不吞异常。
6. 旧库残留（graphlite/kuzu/ryugraph 备份、`*.bak.*`、`scripts/bench_locomo_v67..v72*`）。

## 5. 外部对标可借鉴清单（按价值，原样进设计）

1. **Graphiti 双时态 + episode 溯源** → 统一四条事实真值通道（valid_at/invalid_at + 溯源）。
2. **HippoRAG 2 `index_manifest` + fail-closed** → 替换静默降级：配置/索引身份不符直接拒绝，成本不可核算不缓存。
3. **Mem0 单遍 ADD-only + 三路融合**。
4. **Letta memory blocks**（核心记忆可读可编辑）+ sleep-time 子代理。
5. **Hindsight reflect**（跨记忆推理原语）。
6. **Cognee 四动词 API**：`remember / recall / forget / improve`（可作对外概念层/文档口径）。
7. **MemOS memory cubes**（显式隔离/共享域，替换散落 namespace/session 过滤）。
8. **LightRAG 删文档重建 + Global 社区摘要路径**。
   - 应避免：照 Microsoft GraphRAG（已维护模式/批量静态）、学 MemOS 组件膨胀、学 A-MEM 原地覆盖（SHM 版本链是对的）、拿跨口径 benchmark 分数对比、把默认关的能力当已验证。
   - 评测：SHM 的遗忘/冲突裁决/存储正确性需**自建 store-level 评测**（业界榜单测不到；见 arXiv:2610.22209 / 2610.18052）。

## 6. 架构边界（Rust crate 分层）

```
shm-model      纯类型 + 确定性函数（state_projection / instance_key / modality / slot_facts）；无 IO；Verus 对象
shm-store      存储 trait（事务、单写者队列、索引/HNSW）；后端实现（OverGraph 兼容或自研）
shm-engine     τ / Hebbian / Dream 调度器（TLA+ 状态机）
shm-retrieval  融合 + 扩展 + 预算 + 降级
shm-governance source 信任 / quarantine / 审计链 / 演化门（版本化参数集 + 证据快照 + 回滚）
shm-http / shm-mcp / shm-a2a / shm-acp / shm-cli   薄适配层，协议逻辑不进 core
```
- **自演化显式化**：每次演化产出「参数集版本 + 证据快照 + 门控裁决」；回滚 = 配置切换。
- **先做确定性语义核心**，再叠检索扩展。
- 失败显式：写队列背压、Dream 降级、防御超时都有可观察状态（`/health` 指标面照搬）。
- 模型推理（embedding/rerank）可先留 Python sidecar，经进程内/HTTP 边界调用；不得复制业务逻辑到两侧。

## 7. 验证与证明（TDD + pdd-kit）

- **TDD**：每个任务先落测试（失败）再实现；验收断言必须是一条可执行命令。
- **Verus**（`shm-model`）：§2.2 四个纯函数模块 + 关键排序/投影函数的 `requires/ensures`；`// TRUSTED:` 必须写理由；trust gate 必须绿。
- **TLA+**：写队列/单写线程/锁公平、Dream 调度、演化门状态机。
- **契约/golden**：§3 端点录制 golden 请求/响应 + 状态码 + error body，重构后 diff。
- **差分**：同库同查询对比 Python 版 top-k/score；数据校验器（计数/audit verify/向量对拍）。
- **压力**：8 读 + 50 写 并发验收锁公平；检索超时降级=200+degraded。
- **性能门**：检索 p50/p95、并发 8/12、写 p50/吞吐、内存（对照基线：检索中位 1.6–3.0s、RSS 1.9GB；注意 reranker ~0.94s、char-ngram ~530ms 的既有成本）。
- CI：`./verify.sh all`（fmt + clippy -D warnings + cargo test + Verus + trust gate）+ `.github/workflows/ci.yml` rust-verify。

## 8. 里程碑（M0..M8）与任务切分

| 阶段 | 内容 | 交付/验收 |
|---|---|---|
| **M0 冻结** | 录制契约 golden（HTTP/MCP/A2A/CLI/SDK 字段+状态码+错误体）与 `/health`；只读数据快照 + 校验器（计数/audit/向量对拍）；性能基线 | 可执行的 golden 测试骨架 + 校验器脚本 + 基线数据文件 |
| **M1 语义核心** | `shm-model`：确定性语义四件套 + 核心类型（Episode/Entity/Hyperedge/Community/AtomicFact/PropertyVer/Conflict 等） | Verus 证明 + property tests；`./verify.sh all` 绿 |
| **M2 存储** | `shm-store` trait；OverGraph 兼容只读导入器 + 校验器；单写者队列 | 读入现有 data/ 并校验通过；写入事务测试 |
| **M3 写入管线** | 12 步管线 + 门控 + 冲突撤销 + 版本链；503/403 语义 | 契约测试 + TLA+ 写队列 |
| **M4 检索** | FUSION 三路 + 扩展 + 预算/卸载 + 200+degraded 降级 | 差分对拍 + 性能门 |
| **M5 引擎** | τ 衰减 / Hebbian / Dream 8 步 | TLA+ 调度 + 行为测试 |
| **M6 治理** | 信任/quarantine/审计链 BLAKE3/演化门与回滚 | 审计链校验 + 回滚测试 |
| **M7 接口层** | HTTP(:8000)/MCP v1+v2/A2A(:8001)/ACP(:8770)/CLI/SDK 兼容 | golden 全绿 |
| **M8 切流** | 阴影双读 → 切主 → 保留回滚一个发布周期 | 双读一致率达标 + 可回滚 |

拆任务原则：一个子任务半天~两天；每条必须带 `verify` 命令与 `expect`；改动边界写清（`scope`）。M0 优先，M1 次之（确定性语义核心最便宜、保真最高）。

## 9. 风险与缓解（摘）
| 风险 | 缓解 |
|---|---|
| 数据/不可逆迁移（OverGraph 段/HNSW/manifest/WAL；247MB 审计链） | 只读导入器 + 全量校验 + 备份 + 双写/影子读 + 可回滚 |
| 降级/超时语义（200+degraded、503 write queue busy、锁公平） | 契约测试 + 并发/超时模拟 + 保留 `/health` 字段 |
| 状态字符串/错误码/错误体漂移 | golden 响应录制 + diff |
| 配置/yaml 双层 | 配置契约测试 + 严格 schema + 保留 env 覆盖 |
| 嵌入/重排模型与阈值 | 同库同查询 recall/排序对拍；先旁路验证 |
| 硬编码 sidecar 路径 | 统一 `data_dir` 可配置 + 兼容旧路径读取；测试 tmp 隔离 |
| 性能回退 | 同机同数据基准作为验收门；保留 budget/卸载语义 |
| 文档漂移 | 以 `_version.py`、现网 `/health`、三份研究为准；同步清理 |
