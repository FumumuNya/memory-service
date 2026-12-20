---
description: 初始化本机 memory-service（安装包、下载 bge-small-zh 模型、建库至 ~/.memory-service/memory.db 并启动 daemon）
---

按顺序执行以下单机初始化步骤，并将结果汇报给用户：

1. 安装 Python 包（在 `memory-service` 源码仓库根目录执行）：
   ```bash
   pip install -e .
   ```
2. 初始化 `~/.memory-service/memory.db`、随机生成认证 token 写入 `~/.memory-service/config.json`、下载并预热 `BAAI/bge-small-zh-v1.5` 模型、拉起本地常驻 daemon：
   ```bash
   python -m memservice.status setup
   ```
3. 提醒用户将输出的 `MEMSERVICE_TOKEN` 写入环境或 `~/.claude/settings.json` 的 `env` 字段，使 HTTP hooks 携带鉴权令牌。
4. 最后执行 `python -m memservice.status status` 确认 daemon 在线且数据库就绪。
