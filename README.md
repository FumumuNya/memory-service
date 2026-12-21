## 不接 PR · Issues 已关闭
高中生，两周一休实在没时间，有想法请fork，提 PR 大概不会有人看

运行时数据在 `data/`，里面有你的真实对话原文，别提交进 git

## 本人的话

测试用插件，用以验证架构，但由于测试需要至少两周的活跃数据，而本人还在上高中没时间攒数据，故传至github看看有没有人想折腾。由于代码部分全部由gemini4neon编写，所以代码的可读性没啥保证，建议看看得了，不保证实现正确，只保证测试能跑

哦对了下面的内容都是ai写的(自己小改了一下)，依旧可读性没啥保证(反正我没大看懂)

## 贡献者

gemini4neon（代码）
deepseek1017 、 deepseek1214（理论指导）

## 怎么读

- 想用 → [docs/QUICKSTART.md](docs/QUICKSTART.md)（三步本地单机安装）
- 想懂设计 → [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)（一页架构与模块图）
- 想较真 → [docs/spec/](docs/spec/)（施工图分册，给编码模型与审阅者看）：
  - [docs/spec/README.md](docs/spec/README.md) — 分册索引、阅读方式与自检脚本说明
  - [docs/spec/00-CONTRACT.md](docs/spec/00-CONTRACT.md) — 判据、效力分层、F1–F14、旁路入口与接口签名
  - [docs/spec/10-SCHEMA.md](docs/spec/10-SCHEMA.md) — 全部 DDL、字段语义、触发器与关系图
  - [docs/spec/20-M0-INGEST.md](docs/spec/20-M0-INGEST.md) — M0 hook 采集、事件 schema、幂等与 E1 对账
  - [docs/spec/30-M1-RETRIEVAL.md](docs/spec/30-M1-RETRIEVAL.md) — M1 四路召回、RRF、预算装填与 MCP 工具面
  - [docs/spec/40-M2-CORELINE.md](docs/spec/40-M2-CORELINE.md) — M2 核心线维护、矛盾处理与叙事句生成
  - [docs/spec/50-M3-PROACTIVE.md](docs/spec/50-M3-PROACTIVE.md) — M3 主动探测、安全投影与时间衰减
  - [docs/spec/60-M4-GOVERNANCE.md](docs/spec/60-M4-GOVERNANCE.md) — M4 治理边界与 6 个刻意未实现的 stub
  - [docs/spec/90-RATIONALE.md](docs/spec/90-RATIONALE.md) — 设计理由、被撤回的主张、实验与风险（编码时不必读）
  - [docs/spec/CHANGELOG.md](docs/spec/CHANGELOG.md) / [docs/spec/CHANGES.md](docs/spec/CHANGES.md) / [docs/spec/QUESTIONS.md](docs/spec/QUESTIONS.md) — 修订史、变更日志与待决问题

## 已验证 / 未验证

| 项 | 状态 |
|---|---|
| 采集 / 检索 / 核心线 / 叙事 / 主动回忆 / E2 配额与备份 | 单元测试通过（14 组 66 项） |
| E1 采集对账 | 对抗性会话 34/34 通过 |
| 长期运行（>1 周） | **未验证** |
| 主动回忆「像不像人」 | **无人类评分** |
| Linux / macOS | **未验证** |
| Claude Code 以外的 harness | **未验证**（可直接挂 stdio MCP 调查询与 `memory_note`，但无自动 hook 采集） |

## 关于写法

代码、测试、文档与本仓库的搭建本身都由 AI 完成，人类负责定约束与验收。

- 代码可读性一般：能读懂每一行，但一眼看不出全貌。入口是 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) 的模块图，不是源码。
- 测试也是 AI 写的 → 除了全套 `14 组 66 项` 单测外，还配套了数据库层约束验证（`tests/test_constraints.py`）与 F1–F14 规则覆盖检查（`check_f_coverage.py`）。
- 不打算重构：能跑、能验证优先。

## 已知限制

- **自动采集目前只接了 Claude Code**：`memory-service-plugin/` 依赖 CC 的完整生命周期 hook（含 `PreCompact`）做无感旁路落库；底层服务本身与 harness 无关，其他支持 stdio MCP 的客户端（Cursor、Antigravity 等）可直接配置 `python -m memservice.mcp_serve` 调用检索、探针与显式 `memory_note`，只是缺少自动 hook 采集。
- 检索是暴力向量扫描，上万条后延迟线性上升。
- 没有 schema 迁移机制：升级可能破坏旧库。

## 旁路与运维入口

所有旁路/运维入口均登记在 `entrypoints.yaml` 中（遵循 `00-CONTRACT.md §5` 与 `F13`）：

- **`ops-purge`**：`scripts/ops_purge.py --db <db> --event-id <id> --operator <name>`
  - **凭据**：通过 `PURGE_AUTH_TOKEN` 与调用方传入的 `PURGE_PROVIDED_TOKEN`（环境变量，不走命令行参数）校验。
  - **留痕**：每次触发（含被禁用、鉴权失败、成功、异常）均自动写入 `event_log(kind='audit')`，记录 `trigger / scope / result`。
  - **可关**：设置 `PURGE_ENABLED=0` 即可立即禁用，无需重建服务。

## 注意

只在 Windows + Claude Code 2.1.x 上验证过。**不要日用**——它会读写你的 hook 配置和本地 SQLite，装前先备份

M4目前无法调用，需要跑一两周数据看情境分叉占比，看是否＞10%，＞10%才有调用的价值。由于本人的测试时间过短，没有测试出情境分叉占比，建议如果使用先看M4是否值得实现
