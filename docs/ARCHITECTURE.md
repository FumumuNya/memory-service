# 架构概览与模块图（Architecture）

外置记忆服务的核心目标是：**把「存什么」与「渲染什么」彻底拆开**。在编码 harness 的消息与工具边界上同步落库原始事件，上下文压缩只影响对话窗口渲染，不丢失历史原文；在此之上分层构建检索、核心线、叙事、主动回忆与离线批处理抽取。

---

## 核心约束与运行形态

- **Append-only 原始事实账本**：`event_log` 由数据库触发器 `ev_no_update` / `ev_no_delete` 保护，业务代码无物理删改路径（唯一旁路为登记在 `entrypoints.yaml` 的离线运维脚本 `ops-purge`）。
- **热路径零 LLM**：M0 采集（F1）、M3 主动探测（F8）与安全投影（F10）均为纯本地确定性逻辑，不发起任何外部 LLM 调用。
- **单机单模型常驻架构**：`memservice.daemon` 独占本机 SQLite WAL 与 `BAAI/bge-small-zh-v1.5` ONNX 模型；每个会话进程仅通过 `memservice.mcp_serve` 做轻量 stdio→HTTP 转发，避免多会话重复占用内存与锁竞争。
- **生产库与测试库硬隔离**：`db_config.py` 在测试进程内硬拦截对生产库的写入，确保测试与小样本实验永不污染主库。

---

## 数据流总览

```text
Claude Code Hooks                                   Claude Code / MCP Client
  ├─ SessionStart / PreCompact ──► cc_hook_bridge.py        │ (stdio JSON-RPC 2.0)
  └─ Prompt / Tool / Stop ──────► HTTP Bearer Token         ▼
                                        │           memservice.mcp_serve (thin proxy)
                                        ▼                   │ (HTTP /mcp/call)
                       ┌────────────────────────────────────┴────────────────────┐
                       │          memservice.daemon (127.0.0.1:7717)             │
                       │  /health  /ingest  /status  /mcp/tools  /mcp/call       │
                       ├──────────────────────────┬──────────────────────────────┤
                       │ M0: adapters + ingest    │ M1: tools + retrieval (RRF)  │
                       │     (sync, zero-LLM)     │ M2b: narrative (FactSet/F5)  │
                       │                          │ M3: probe + safety (zero-LLM)│
                       └─────────────┬────────────┴──────────────┬───────────────┘
                                     ▼                           ▲
                     ┌───────────────────────────────────────────┴───────────────┐
                     │          SQLite WAL (~/.memory-service/memory.db)         │
                     │  event_log · event_fts · event_vec · hook_delivery        │
                     │  core_node · node_alias · open_loop · satellite · claim   │
                     │  conflict_shadow · tag* · extraction_job · probe_mention  │
                     └───────────────────────────┬───────────────────────────────┘
                                                 │ (offline / async jobs)
                                                 ▼
                       E2 Async Worker: jobs.py → embeddings.py / extractor.py
                       ├─ quota.py (4-tier daily budget + reactive 429 degrade)
                       └─ scripts/backup_db.py (VACUUM INTO, 14-day retention)
```

---

## 模块地图（Module Map）

### 基础层与运行配置

| 模块 | 职责 | 对应规格 |
|---|---|---|
| `memservice/schema.py` | 11 张表、`visible_event` 视图、`event_fts`/`event_vec` 索引及 F2/F3/F9/F10/F12 触发器初始化 | [10-SCHEMA.md](spec/10-SCHEMA.md) |
| `memservice/models.py` | 跨模块数据结构与协议类型定义 | [00-CONTRACT.md](spec/00-CONTRACT.md) |
| `memservice/runtime_config.py` | `~/.memory-service/config.json` 与随机鉴权 token 管理（纯 stdlib，满足 F1） | [20-M0-INGEST.md](spec/20-M0-INGEST.md) |
| `memservice/db_config.py` | 生产库 / 测试库路径解析与测试进程写保护 | [20-M0-INGEST.md](spec/20-M0-INGEST.md) |
| `memservice/status.py` | `setup` / `status` 单机 CLI（建库、预热模型、拉起 daemon、健康输出） | [QUICKSTART.md](QUICKSTART.md) |
| `memservice/importers.py` | 历史对话冷启动导入（独立命名空间与幂等去重） | [20-M0-INGEST.md](spec/20-M0-INGEST.md) |

### M0：采集与常驻守护（Ingest & Daemon）

| 模块 | 职责 | 关键机制 |
|---|---|---|
| `memservice/adapters.py` | 将 harness 原生 hook payload 归一化为标准 M0 事件 | 纯确定性转换，零 LLM |
| `memservice/ingest.py` | 同步写入 `event_log`、`hook_delivery` 幂等去重与 `extraction_job` 入队 | 事务化落盘，保证边界不丢 |
| `memservice/daemon.py` | 常驻 HTTP 服务（`/health`, `/ingest`, `/status`, `/mcp/tools`, `/mcp/call`）、Bearer 鉴权、模型预热与每日自动备份 | 单进程持有模型与 SQLite 连接 |
| `memservice/daemon_client.py` | 客户端健康探测、文件锁防并发双启 detached daemon、鉴权 HTTP 请求 | 供 `cc_hook_bridge.py` / `mcp_serve.py` / `status.py` 复用 |
| `memory-service-plugin/` | Claude Code 本地插件：command hooks（`SessionStart` + `PreCompact` 不可达时返回 `exit 2` 阻断压缩）与 HTTP hooks | [20-M0-INGEST.md](spec/20-M0-INGEST.md) |

### M1：四路检索与 MCP 工具面（Retrieval & MCP）

| 模块 | 职责 | 关键机制 |
|---|---|---|
| `memservice/embeddings.py` | 本地 ONNX 向量后端（`fastembed` + `BAAI/bge-small-zh-v1.5`，512 维） | 严格隔离在 M0 采集热路径之外（F1） |
| `memservice/retrieval.py` | 四路召回（FTS5 BM25 + 向量相似度 + 标签/别名 + 核心线/时间近因）→ RRF 融合 → 全序 tie-break → token 预算装填 | [30-M1-RETRIEVAL.md](spec/30-M1-RETRIEVAL.md) |
| `memservice/tools.py` | 暴露 5 个 M1 工具：`memory_recall`、`memory_current`、`memory_drill`、`memory_open_loops`、`memory_note` | F4 / F11 契约约束 |
| `memservice/mcp_server.py` | JSON-RPC 2.0 MCP 工具分发器（M1 工具 + M3 `memory_probe` / `memory_probe_response`） | 支持直连或被 daemon 托管 |
| `memservice/mcp_serve.py` | 轻量 stdio→HTTP 代理，所有 MCP 调用转发到常驻 daemon | 零 ONNX、零直连 DB |

### M2：核心线结构与叙事（Coreline & Narrative）

| 模块 | 职责 | 关键机制 |
|---|---|---|
| `memservice/coreline.py` | M2a 核心线维护：确定性 `anchor_key` 身份、Curator、上浮/下沉迟滞（sink/float hysteresis）、`claim` 与 `open_loop` 规则 | 触发器防 `core_node` 物理删除与复用（`cn_no_delete` / `cn_no_reuse`） |
| `memservice/narrative.py` | M2b 叙事句生成：确定性 `FactSet` 投影、可验证 token 核对与 F5 渲染器 | 防止叙事编造未落库事实 |

### M3：主动回忆与安全投影（Proactive Recall & Safety）

| 模块 | 职责 | 关键机制 |
|---|---|---|
| `memservice/probe.py` | 轮次起始低成本主动探测（`memory_probe` / `memory_probe_response`）、冷却与时间衰减、F6/F8/F14 防护 | 零 LLM 探测，记录 `probe_mention` 防重复打扰 |
| `memservice/safety.py` | 确定性词表 + 正则安全投影与写入期标记 | 零 LLM、零 NER，隔离敏感内容进入主动注入 |

### M4：记忆版本管理（Memory Versioning — 刻意未实现）

| 模块 | 职责 | 关键机制 |
|---|---|---|
| `memservice/governance.py` | 按 [60-M4-GOVERNANCE.md](spec/60-M4-GOVERNANCE.md) §1/§6，仅保留 6 个接口存根（`snapshot`、`seal`、`shadow_eval`、`rollback`、`revive`、`migrations`），调用一律 `raise NotImplementedError` | E2 闭环前禁止提前实现治理机制；kill switches K1–K4 由 `scripts/report_e2_metrics.py` 只读监控 |

**为什么不做**：它值不值得做，取决于真实数据里「情境分叉」的占比。
- 只读影子跑 2–4 周，冲突样本累计 ≥ 30 后再看
- **≥ 10%** → 值得实现（说明默认并存的矛盾真实存在）
- **< 10%** → K2 触发，**永不实现**（这套版本机制在为不存在的需求造）

我的测试时间太短（pilot 464 事件里仅 2 个冲突、0 个替换），测不出真实占比。

**如果你用了一两周**：导一下自己的库，看看这个比例，再决定要不要补 M4。

**没有 M4 会怎样**

不影响正常使用：冲突默认「并存」，`fact` 替换只标 `invalidated_by`、不删行。
M4 只是在此之上多了**版本、快照与回滚**——没有它，记忆会一直累积、不会被封存。

### E2：异步批处理抽取、配额降级与备份

| 模块 / 脚本 | 职责 | 关键机制 |
|---|---|---|
| `memservice/jobs.py` | `extraction_job` 异步队列、重试与死信引擎（F7），统一调度 `embed` 向量回填与 M2/E2 抽取任务 | 与查询热路径解耦 |
| `memservice/extractor.py` | 跨会话 50 事件批处理抽取、短 `claim.object` 归一化、只读 `conflict_shadow` 冲突队列与 K4 成本审计 | 仅通过 `MEMSERVICE_LLM_*` 环境变量调用外部模型 |
| `memservice/quota.py` | 每日本地 token 预算四级降级 + 被动 429 熔断：`<80%` 全量（`tier_full`）→ `80–95%` 停卫星摘要（`tier_no_satellite`）→ `95–100%` 仅路由但 E2 保护 `claim` 不降级（`tier_route_only`）→ `≥100%/429` 暂停调用并将任务置 `deferred`（`tier_exhausted`） | 保障 E2 冲突数据不因配额抖动丢失 |
| `scripts/backup_db.py` | SQLite 在线备份（`VACUUM INTO`，自动保留最近 14 天） | 避免直接复制热 WAL 文件导致损坏 |

---

## 运维与验收脚本速查

- **全套测试**：`run_checks.py`、`check_f_coverage.py`、`scripts/run_continuity_and_stress.py`
- **E1 采集对账**：`scripts/run_e1_experiment.py`、`scripts/reconcile_hooks.py`
- **M1 / M2b / E2 评估**：`scripts/eval_recall_m1.py`、`scripts/eval_narrate_m2b.py`、`scripts/run_e2_pilot.py`、`scripts/report_e2_metrics.py`
- **离线运维旁路**：`scripts/ops_purge.py`（详见 [README.md](../README.md#旁路与运维入口) 与 `entrypoints.yaml`）
- **完整规格书**：[docs/spec/README.md](spec/README.md)（八册分卷 + `check_spec.py` 自检）
