# 快速开始（单机部署）

> **实验性 beta**：目前仅在 **Windows + Claude Code 2.1.x** 上验证过。安装前请先备份你的 Claude Code hook 配置与本地数据，**暂不建议作为主力日用工具**。

本服务采用单机单进程常驻架构：本地 HTTP daemon（默认 `127.0.0.1:7717`）统一持有 SQLite WAL 数据库与 `BAAI/bge-small-zh-v1.5` 向量模型；每个 Claude Code 会话只启动一个轻量 stdio→HTTP 代理（`python -m memservice.mcp_serve`），不在会话进程里重复加载 ONNX 模型或直连数据库。

---

## 前置要求

- Python **3.12+**
- Claude Code **2.1.x**（如需完整生命周期自动采集）
- 可访问模型下载源（首次 `setup` 会通过 `fastembed` 拉取 `BAAI/bge-small-zh-v1.5`）

---

## 三步安装

### 第 1 步：安装 Python 包

在仓库根目录执行可编辑安装：

```bash
pip install -e .
```

### 第 2 步：初始化本机环境并启动 Daemon

```bash
python -m memservice.status setup
```

该命令会自动完成以下初始化：
1. 在 `~/.memory-service/config.json` 生成配置与随机鉴权令牌 `token`（默认端口 `7717`，可用 `--port` / `--home` / `--db` 覆盖）；
2. 初始化 `~/.memory-service/memory.db`（WAL 模式 + 全套 F2/F3/F9/F10/F12 数据库层防篡改触发器）；
3. 下载并预热 `BAAI/bge-small-zh-v1.5` 本地向量模型（如暂不下载可传 `--skip-model`）；
4. 以 detached 后台进程方式启动本地常驻 daemon（带文件锁防并发双启）。

命令结束时会打印 `MEMSERVICE_TOKEN=<随机令牌>`。请将其写入系统环境变量，或写入 `~/.claude/settings.json` 的 `"env"` 字段，供 Claude Code 的 HTTP hooks 鉴权使用：

```json
{
  "env": {
    "MEMSERVICE_TOKEN": "<setup 输出的令牌>"
  }
}
```

### 第 3 步：安装 `memory-service-plugin`

在仓库根目录将本地插件目录加入 Claude Code marketplace 并安装：

```bash
claude plugin marketplace add ./memory-service-plugin
claude plugin install memory-service@memory-service-local
```

安装完成后重启 Claude Code：
- 在会话内运行 `/memory-status`（或命令行执行 `python -m memservice.status status`），看到 `Daemon : ONLINE` 及事件/节点/claim 统计即表示就绪。
- 插件配置细节可参考 [memory-service-plugin/README.md](../memory-service-plugin/README.md)。

---

## 常用运维与自检命令

```bash
# 查看 daemon 状态与库内统计（加 --json 输出结构化结果）
python -m memservice.status status

# 运行全套单元测试与 F1–F14 约束覆盖检查
python run_checks.py
python check_f_coverage.py tests/ --milestone all

# 在线安全备份（使用 SQLite VACUUM INTO，自动保留最近 14 天；切勿直接 cp 正在写入的 WAL 库）
python scripts/backup_db.py --db ~/.memory-service/memory.db
```

如需运行 E2 异步批处理抽取（核心线路由 + claim 抽取 + 卫星摘要），需通过环境变量提供 OpenAI 兼容接口（服务热路径绝不调用 LLM）：

```bash
export MEMSERVICE_LLM_BASE_URL="http://127.0.0.1:8000"
export MEMSERVICE_LLM_API_KEY="<your-api-key>"
```

E2 阶段默认启用只读冲突影子模式（`MEMSERVICE_CONFLICT_SHADOW_ONLY=1`）：检测到潜在冲突时仅写入 `conflict_shadow`，不改写现有 `claim` 或回填 `valid_to`。

---

## 已知限制

1. **平台覆盖有限**：仅在 Windows + Claude Code 2.1.x 实测通过；Linux 与 macOS 未验证。
2. **自动采集目前只接了 Claude Code**：只有 CC 具备完整生命周期 hook（`SessionStart` / `PreCompact` 走 command bridge，`UserPromptSubmit` / `MessageDisplay` / 工具与子代理边界走 HTTP hook）。底层服务与 harness 无关，其他支持 stdio MCP 的客户端（Cursor、Antigravity 等）直接配置下方 MCP 条目即可调用查询、探针与显式 `memory_note`（仅无自动 hook 落库）：
   ```json
   {
     "mcpServers": {
       "memory-service": {
         "command": "python",
         "args": ["-m", "memservice.mcp_serve"]
       }
     }
   }
   ```
3. **暴力向量扫描**：检索层当前对向量表做线性扫描，事件规模超过上万条后延迟会线性上升。
4. **无 Schema 迁移机制**：目前没有自动 migration；升级数据结构可能不兼容旧库，请先运行 `scripts/backup_db.py` 备份。
5. **长期运行与主观体验未验证**：超过 1 周的持续运行稳定性、以及主动回忆是否「自然像人」尚未经过人工评测。
