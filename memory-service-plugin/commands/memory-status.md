---
description: 查看本机 memory-service 状态（事件数、核心线节点、claim、conflict_shadow 与最近主动回忆探针记录）
---

执行以下命令并以清晰表格或要点输出当前记忆服务状态（事件数、核心线 active/sunk 节点数、claim 与 conflict_shadow 数、open_loop 状态分布、任务队列状态、最近 5 条 probe 记录）：

```bash
python -m memservice.status status
```
