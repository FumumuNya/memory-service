# memory-service-plugin（Claude Code 本地插件）

单机部署的外置记忆服务插件：常驻 HTTP daemon + SQLite WAL + 本地 `BAAI/bge-small-zh-v1.5` 均运行在本机单一进程内；每个 Claude Code 会话只起一个轻量 stdio→HTTP 代理（`python -m memservice.mcp_serve`），不在会话进程里重复加载 ONNX 模型或直连数据库。

## 三步安装

### 第 1 步：安装 Python 包并初始化本机环境

在 `memory-service` 仓库根目录运行：

```bash
pip install -e .
python -m memservice.status setup
```

该命令会自动：
- 在 `~/.memory-service/config.json` 生成随机鉴权 `token`（默认端口 `7717`，可改 `port`）；
- 创建 `~/.memory-service/memory.db`（WAL 模式 + 全套 F2/F3/F9/F10/F12 触发器）；
- 下载并预热 `BAAI/bge-small-zh-v1.5` 向量模型；
- 以 detached 后台方式拉起常驻 daemon（带文件锁防并发双启）。

### 第 2 步：导出令牌给 HTTP hooks

将第 1 步输出的 `MEMSERVICE_TOKEN` 写入环境变量（或 `~/.claude/settings.json` 的 `"env": { "MEMSERVICE_TOKEN": "..." }`）。

### 第 3 步：从本地 marketplace 安装插件

```bash
claude plugin marketplace add ./memory-service-plugin
claude plugin install memory-service@memory-service-local
```

安装完成后重启 Claude Code，运行 `/memory-status` 即可看到实时事件、节点、claim 与最近 probe 记录。

## 已知限制

- **仅 Claude Code 具备完整生命周期 hook 采集**（`UserPromptSubmit` / `MessageDisplay` / `PreToolUse` / `PostToolUse` / `PostToolUseFailure` / `SubagentStart` / `SubagentStop` / `Stop` / `SessionStart` / `PreCompact`）。
- **其他支持 stdio MCP 的 harness（如 Cursor、Antigravity 等）**也可直接配置 `python -m memservice.mcp_serve` 调用检索、探针与显式 `memory_note`，只是缺少自动 hook 采集（无法自动捕获对话与工具边界事件）。
- E2 实盘期间默认开启只读冲突影子模式（`MEMSERVICE_CONFLICT_SHADOW_ONLY=1`）：冲突只记录到 `conflict_shadow`，不改写现有 `claim` 或写 `valid_to`。
