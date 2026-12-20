# 20 · M0 · 采集

> 前置：`00`、`10`。产出：一个能证明「一条不漏」的采集链路。
> 版本：v1.0-spec（2026-12-05）。

**这一册只做一件事：让每个消息和工具边界都变成 `event_log` 里的一行。**

不做检索、不做抽取、不做节点。M0 结束时你可能只有一屋子原始事件，那是对的。

---

## 1 开工前必须拍板的两件事

这两件事在 M0 定型，之后改要动已落库的数据。

### 1.1 `event_id` 的命名空间

```
event_id = sha256(harness | session_id | turn | role | kind | raw)[:32]
```

比「只用 session」多一个 `harness` 字段。理由：多 harness 共享还没定，但**哈希公式 M0 就锁死**。现在多一个字段，以后接第二个 harness 不用重算历史哈希；不现在加，以后只能重建整张表。

配套：`session_id` 必须全局唯一（建议 `harness:uuid`），否则两个 harness 撞 session 会静默合并成一条时间线。

### 1.2 删除权的三条通道

| 场景 | 走哪条 | 实现 |
|---|---|---|
| 常规运行 | 不可改 | F2 / F3 触发器，UPDATE / DELETE 直接 `RAISE(ABORT)` |
| 用户行使删除权 | **墓碑遮蔽** | 写一条 `kind='tombstone'` 的事件，`meta.target_event_id` 指向目标；检索、导出、渲染层统一过滤被遮蔽的 id。**原始行保留** |
| 真·物理清除 | 离线运维通道 | 专用 CLI（`purge --event-id`）：临时移除触发器 → 删除 → 恢复，全程写 `kind='audit'`。**不得出现在服务代码里**，只存在于 ops 脚本，且必须人工执行 |

第二条是关键：墓碑让「不可变」和「删除权」同时成立——物理层没动，但所有出口上都等同于不存在。

**过滤不许各写各的。** 统一用 `visible_event` 视图（`10 §12`），检索、抽取、叙事、导出全部从它读。漏一个调用方，被删的东西就会从那条路径复活，而它复活的痕迹不在任何日志里。

---

## 2 采集通道：hook 推，不走 MCP

**MCP 是 pull。**模型不调用就没有写入，而压缩最先吃掉的正是「该调记忆工具」这个意图。所以写入必须由 harness 的生命周期 hook 触发。

Claude Code 的 hook 可以直接是 **HTTP 端点**——这意味着**不 spawn 任何进程**，直接 POST 到 daemon：

```json
{
  "hooks": {
    "PostToolUse": [{ "matcher": "*", "hooks": [
      { "type": "http", "url": "http://127.0.0.1:7717/ingest" }
    ]}]
  }
}
```

必须覆盖的 hook：

| hook | 为什么必须 | 漏掉的后果 |
|---|---|---|
| `UserPromptSubmit` | 用户输入是理解一切的起点 | 后续行为无法解释 |
| `PreToolUse` / `PostToolUse` | 决策点的意图证据 + 外部世界的事实 | 不知道为什么走了这条路，结论无据可查 |
| `PreCompact` | 压缩发生的时点，**唯一可控的边界** | 无法判断哪段历史被丢过 |
| `SessionStart` / `SessionEnd` | 会话边界 | 跨会话连续性断裂 |

`PreCompact` 支持 exit 2 **阻止压缩**——如果落库失败（daemon 没响应），可以让压缩停下来，而不是眼睁睁看着历史被吃掉。这是 M0 唯一需要「阻断」的 hook。

---

## 3 事件 schema

适配器的目标结构。字段命名刻意与具体 harness 无关，映射逻辑放 adapter 层。

```json
{
  "event_id":  "sha256(harness|session|turn|role|kind|raw)[:32]",
  "harness":   "cc",
  "session_id":"cc:9f2a…",
  "turn":      12,
  "ts":        "2026-12-01T22:34:44+08:00",
  "role":      "user | assistant | tool | system",
  "kind":      "prompt | message | tool_call | tool_result | note | audit
                | tombstone | compaction | session_start | session_end",
  "workspace": "/path/to/repo",
  "raw":       "原始文本，逐字不改",
  "meta": {
    "tool_name": "read_file",
    "agent_type": "agy-rescue",
    "model_id": "…",
    "compaction_strategy": "…"
  },
  "ingest_lag_ms": 37
}
```

适配器的最小职责：

1. 把 harness 原生事件映射到 `kind`；**映射不上的一律记为 `message`，不要丢**。
2. `raw` 必须是逐字原文，不做清洗、截断、摘要。
3. `ts` 用 harness 侧时间，不用入库时间（入库时间另存 `ingest_lag_ms`）。
4. `meta.agent_type` 必须记——子代理里发生的调用也要能区分来源，否则成本无法归属。

---

## 4 幂等

```
插入 event_log；UNIQUE(event_id) 冲突 => 写 hook_delivery(status=duplicate) 后丢弃
```

**为什么用内容哈希而不是投递 id**：harness 的重试、多端同时消费、我们自己的 worker 崩溃后重放，都会让同一条语义事件被投递多次。哈希是唯一与「投递路径」无关的标识。

---

## 5 性能预算

- 全过程**不调用任何 LLM**（F1），目标 p99 < 50ms，同步返回，不阻塞 harness。
- 必须是**常驻 daemon**，不是每条事件起一个进程。Python 解释器启动 30–80ms，一轮几十次工具调用就是几秒的纯开销。
- 收到事件只做「规范化 + 插入」，抽取另起异步任务（`40 §3`）。

---

## 6 对账（E1）：证明一条不漏

**这是 M0 的验收本体，不是可选项。**

做法：接上 hooks，同时导出一份完整 transcript，逐条对账。

| 项 | 通过条件 |
|---|---|
| 覆盖率 | ≥ 99% |
| 重复投递 | ≈ 0（`hook_delivery.status='duplicate'` 应几乎不出现） |
| 漏事件 | **可归因到具体 `kind`**——「随机漏」不可接受，说明事件模型有洞 |
| 延迟 | `ingest_lag_ms` p99 < 200ms，**必须排除 `meta.imported=true` 的事件**（见本册 §8） |

产出：一份对账报告，写清漏了哪类、漏了多少、是否可复现。

---

## 7 验收

**DoD**：E1 通过——覆盖率 ≥ 99%，漏事件可归因。

**测试**：

| 文件 | 断言 |
|---|---|
| `tests/test_ingest.py` | ① 同 payload 投递两次 → `event_log` 只有 1 行，第二次 `hook_delivery.status='duplicate'`；② `raw` 与 harness 原文逐字节相等；③ 覆盖率 ≥ 99% 且漏掉的 `kind` 可枚举 |
| `tests/test_forbidden.py` | F1 / F2 / F3 全过 |

`scripts/reconcile_hooks.py` 输出对账报告，CI 里跑最后一档。

---

## 8 冷启动：导入历史对话

新装系统前两周没有任何核心线，「她什么都不记得」。可以用旧对话做种子，但**不能按实时事件直接灌**——直接灌会踩三个假设。

### 8.1 独立命名空间

```
harness    = "gemini_app"        # 或其他来源名
session_id = "gemini_app:<原会话id>"
meta       = { "imported": true, ... }
```

既不会和主 harness 撞时间线，也方便 E1 对账、E2 冲突统计把历史数据单独切片。

### 8.2 时间戳必须用原始时间

`ts` 填导出数据里的真实消息时间。**拿不到原始时间的对话直接丢弃，绝不用当前时间兜底。**

否则首实例锚点、`decay(age)`、`claim.valid_from` 全部失真——这三样是整套设计的地基，一旦错，后面每一步都在错的基础上算。

副作用：`ingest_lag_ms` 会变成几十天。E1 的延迟监控必须排除 `imported=true`，否则 p99 永远不达标。

### 8.3 置信度封顶 + open_loop 冻结

- 导入抽出的 claim，`confidence` **封顶 0.5**，让将来带 `tool_result` 的实证自然压过它。
- 距今 > 14 天的对话，M2 抽取时**跳过 open_loop 生成**（或直接落 `state='cooling'`），只建 `core_node` 与 `satellite`。

理由：几个月前的「回头我改一下」「下次再查」，现实里多半早已解决或放弃。全建成 `open` 的话，M3 上线第一天就会对着半年前的旧事反复问你——而这正是「主动回忆变骚扰」最典型的死法。

### 8.4 先小批量，别全量倒

历史对话没有仓库路径、没有 `tool_call` / `tool_result` 这种硬事实，还夹着大量探索性闲聊。全量灌入很容易把 800 节点的预算塞满低密度节点。

先挑 **20–50 条**与当前工程、环境配置、技术选型明确相关的对话，跑通 M1 检索和 M2a 建树。体感对了再决定要不要扩量。

### 8.5 导入后的验收

| 检查 | 期望 |
|---|---|
| `first_seen_ev` 指向的时间 | 是原始发生时间，不是导入时刻（抽查 10 条） |
| `meta.imported` 事件 | 不进入 E1 的延迟 p99 |
| `open_loop` | 14 天前的导入对话**不产生** `state='open'` |
| `confidence` | 导入 claim 全部 ≤ 0.5 |
| 节点数 | 与导入条数同量级，不是数量级膨胀 |

---

## 9 卡住时

- **hook 没触发**：先确认 harness 版本是否支持该事件；再确认 hook 配置是注册到 user 级还是 project 级（两者合并，不互相覆盖）。
- **覆盖率上不去**：按 `kind` 分组统计，通常集中在 `tool_result`——那是量最大、最容易被采样策略丢掉的一类。
- **延迟高**：检查是不是每条事件都新起进程；也检查 SQLite 是否开了 WAL。
- **拿不准的一律按 `00 §8` 停下来问。**

---

---

