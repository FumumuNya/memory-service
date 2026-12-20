# 30 · M1 · 检索

> 前置：`00`、`10`、M0 已通过 E1。产出：一个能按地址取回原文的检索层。
> 版本：v1.0-spec（2026-12-05）。

**这一册只做一件事：给定一个查询，把「地址 + 原文切片」还回来。**

不做分流、不做摘要、不做主动提及。M1 结束时记忆可能还是扁平的，那是对的。

---

## 1 四路召回

四条通道并行，各自负责不同的失败模式：

| 通道 | 解决什么 | 实现 |
|---|---|---|
| **标签倒排** | 「同一个概念换了说法」的稳定性 | FTS5 + 全局 tag |
| **向量 ANN** | 「说法完全不同但意思接近」 | `sqlite-vec` |
| **元数据过滤** | 跨项目串味 | 时间 / workspace / 人 |
| **图邻近** | 从命中节点扩散到相邻节点与挂件 | `anchor_id` 邻接，1 跳 |

`meta_filter` 是**过滤**不是**召回**——它不产生新候选，只在已有候选上裁剪。这一点决定它必须先于扩展，否则扩展会把刚滤掉的候选又捞回来。

**四条通道一律从 `visible_event` 读**（`10 §12`），不直读 `event_log`。被墓碑遮蔽的事件如果从某条通道漏出来，就等于删除失败。

---

## 2 打分与融合

```python
Cand = { id, source: tag|ann|meta|graph, score, layer: core|sat, tokens }

def recall(query, scope, budget: Budget) -> RecallResult:
    cands  = tag_inverted(query, topk=50)        # -> list[Cand]
    cands += ann_search(embed(query), topk=50)   # -> list[Cand]
    cands  = meta_filter(cands, scope)           # 先滤后排
    seed   = fuse(cands, k=60, w=WEIGHTS)[:10]   # 只拿前 10 条做扩展
    cands += graph_expand(seed, hops=1)          # list[Cand] -> list[Cand]
    ranked = fuse(cands, k=60, w=WEIGHTS)
    return pack(ranked, budget)                  # 按 token 贪心装填

# WEIGHTS = {tag: 1.0, ann: 1.0, meta: 0.6, graph: 0.8}
# graph 单独给权重：邻接是弱证据，不能和直接命中同权
```

```python
rrf(d)     = Σ_i  w_i / (k + rank_i(d))       # k = 60
final(d)   = rrf(d) × decay(age_d) × weight(node_d)
decay(age) = 0.5 ** (age_days / half_life_days)

half_life_days:  核心线节点 60 / 普通挂件 30 / 一次性流水 7
```

**排序必须全序。** 候选来自三种层（core / satellite / event），id 空间互不相同，单靠 `node_id` 构不成全序。合并后的排序键固定为：

```python
key = (anchor_id or '~', layer_rank, id)   # layer_rank: core=0, sat=1, ev=2
```

`'~'` 保证「没有 anchor 的候选」排在最后且顺序稳定。禁止依赖插入顺序、浮点末位、数据库返回顺序——这是「回滚保真度」能被验证的前提。

---

## 3 预算与返回

```python
Budget       = { core_tokens: int, sat_tokens: int, max_items: int }
RecallResult = { kind: "hits", hits: [Hit], tokens_used: int,
                 truncated: bool, next_cursor: str | None }
Hit          = { snippet, anchor_id: str | None, ev_ids: list[str], ts,
                 relative_time, confidence, layer: core|sat|ev, tokens: int }
```

- **`budget` 是 token 预算，不是条数。** 两档配额互不挪用，按分数贪心装填。
- 单条超预算：截断 `snippet` 但保留出处指针，标 `truncated=true`。宁可少给文字，不可丢出处。
- 返回值带 `tokens_used`，调用方据此决定要不要追加预算，而不是猜。

**定位符不变式（重要）**：候选可能来自三层，`anchor_id` 允许为空（还没挂上 core_node 的 event / satellite），但

> **`ev_ids` 永远非空，且每一个都能在 `visible_event` 里查到。**

- event 候选：`ev_ids = [自身 event_id]`
- satellite 候选：`ev_ids = ptr_events`
- core 候选：`ev_ids` 取该节点 `first_seen_ev` + 最近转折点，至少一个

回原文只认 `ev_ids`，不认 `anchor_id`。`anchor_id` 是**下钻与版本**的句柄，不是取原文的途径——两者混用，一旦节点还没建好（M2 之前很常见），取原文就会失败。

**游标：M1 只做单页。** `next_cursor` 恒为 `None`，`truncated=true` 表示「这一页装不下了」，调用方应当**收紧 query 或加大预算**，而不是翻页。跨页续查的游标格式**尚未定义**，见 `QUESTIONS.md` #1——不要自行发明一个。

---

## 4 MCP 工具面

工具返回最后是一段 JSON 喂给模型，模型靠 description 和字段形状猜语义。**同一个工具返回两种形状却不带判别字段，模型一定按最常见的那种解析。**

`memory_current` 就是典型：槽位分叉时若返回裸字符串，模型会当成「当前唯一值」，于是把「两者都成立」说成「就是这个」——穿帮当场发生，日志上看不出异常。

```jsonc
memory_recall { query, scope?, budget? }
  -> { kind: "hits", hits: [Hit], tokens_used, truncated, next_cursor? }

memory_current { subject, predicate, slot, condition? }
  -> { kind: "unique",   value, claim_id, confidence, valid_from }
   | { kind: "branched", branches: [{ condition, value, claim_id, confidence }],
       hint: "需按情境裁决，不得任选其一" }
   | { kind: "unknown",  reason: "no_live_claim" | "invalidated" }

memory_drill { anchor_id, ev_ids?, budget? }
  -> { kind: "raw", events: [{ ev_id, ts, raw }], truncated }

memory_open_loops { scope? }
  -> { kind: "loops", loops: [{ loop_id, anchor_id, text, last_ts, stale }] }

memory_note { text, anchor_id? }
  -> { kind: "written", ev_id, anchor_id }
  // 实现：写一条 kind="note" 的 event 进 event_log（照常走幂等与规范），
  // 再由正常分流决定它进树、进挂件还是只留原始；不直接改 node / claim

// 统一错误
  -> { kind: "error", code, message, retryable }
```

三条纪律：

1. **`kind` 必填、取值封闭。** 模型遇到不认识的 `kind` 应报错，而不是猜。
2. **`branched` 时工具层不得替调用方选。** description 必须写明「先向用户确认，或带显式 `condition` 重查」——这是 `40 §5` 裁决规则的机器可执行版本。
3. **分页用 `next_cursor`**，不要让模型自己拼 offset。

---

## 5 复现率怎么测

「不丢」的第一个数，必须可复现地量出来。

### 5.1 先界定「已被压缩掉的事件」

同时满足三条：

1. `seq` 小于最近一次 `kind=compaction` 事件的 `seq`；
2. 当前活跃上下文窗口已不含它——harness 在 compaction 事件的 `meta` 里给了保留边界就用边界；没给就退化为「不被任何 `active` 的 core_node / satellite 引用」；
3. 不是 compaction 事件自身。

### 5.2 两种测法，必须分开报

| 测法 | 做法 | 期望 | 它测的是 |
|---|---|---|---|
| **指针回取** | 按 `event_id` 直取 `raw`，字符级比对 | 100% | 有没有丢 |
| **检索回取** | 用**改写过的查询**（不是原文前缀）跑 `recall()` | 见下方口径 | 找不找得回 |

只报后一个会掩盖「数据在但索引坏了」，只报前一个会掩盖「数据在但搜不到」。前者是 ETL 问题，后者是检索质量问题，修法完全不同。

**查询必须改写，不能取原文前缀。**「用前 12 个字」本质是拿子串去查，任何索引都能命中——那是自测，不是检索测试。正确做法：让 LLM 把每条事件改写成「另一种说法」（同义替换、换视角、只留意图），并验证改写后与原文**没有长度 ≥ 6 的字面公共子串**。

**k 必须相对于语料规模。** top-10 在 30 条语料上等于取回三分之一，随机基线就是 33%，这个门槛不区分好坏。约束：

| 语料规模 | 主指标 | 辅指标 |
|---|---|---|
| < 100 条 | **top-1**、top-3 | — |
| ≥ 100 条 | top-3 | top-10（门槛 > 95%） |

报告里必须同时写「语料规模 / k / 随机基线」，缺一项这个数就没法解读。

### 5.3 回原文校验

任何进入上下文的片段都要能顺 `ptr_events` 取回原始文本。摘要漂移是多级摘要系统的必然结果——没有人会注意到自己的记忆被复述了三遍。

校验方式：取回原文，算摘要与原文的关键实体重合度；低于阈值则降级该挂件的 `confidence`，下次命中时重摘（`depth` 不增）；连续两次降级则强制 `depth=0` 重摘并记一次漂移事件。

---

## 6 验收

**DoD**：复现率 > 95%（两种测法分开报）；指针完整率 100%；任意返回片段可回取原文。

**测试** `tests/test_recall.py`：

1. 任一 `Hit.ev_ids` 可解析，且 `snippet` 是原文子串；
2. 超预算时 `truncated=true` 且 `tokens_used <= budget`；
3. 同一 query 连跑两次，返回序列**逐字节一致**（tie-break 全序）。

`tests/test_tool_union.py`：F4 / F11 全过。

---

## 7 卡住时

- **IR 效果差**：先看是不是 `meta_filter` 放错了位置（它必须过滤已有候选，不能替代召回）。
- **分数不稳定**：检查 tie-break 是否全序；浮点比较是否用了 `==`。
- **召回不到刚写入的东西**：索引写入是否在事务提交之后（写后立即查，别在未提交的连接上查）。
- **拿不准的一律按 `00 §8` 停下来问。**
