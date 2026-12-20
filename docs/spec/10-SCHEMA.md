# 10 · 数据模型

> 前置：`00`。本册只给 DDL 与字段语义，不给理由（理由见 `90 §4`）。
> 版本：v1.0-spec（2026-12-05）。

---

## 1 总则

- 单机起步：SQLite + FTS5 + `sqlite-vec`。上规模再换 Postgres + pgvector，DDL 语义与库无关。
- 所有时间列存 ISO8601 **带时区**字符串，禁止裸 datetime。
- 所有 JSON 列存数组/对象的序列化文本，写入前校验可解析。
- **建表顺序**：`event_log` → `hook_delivery` → `core_node` → `node_alias` → `open_loop` → `satellite` → `claim` → `tag` → `tag_alias` → `extraction_job`（外键依赖决定）。

---

## 2 event_log —— 唯一真相

```sql
CREATE TABLE event_log (
  seq            INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id       TEXT NOT NULL UNIQUE,   -- sha256(harness|session|turn|role|kind|raw)[:32]
  harness        TEXT NOT NULL,          -- cc / agy / 其他
  session_id     TEXT NOT NULL,          -- 全局唯一，建议 "harness:uuid"
  turn           INTEGER NOT NULL,
  ts             TEXT NOT NULL,          -- 事件发生时间（harness 侧），带时区
  role           TEXT NOT NULL,          -- user / assistant / tool / system
  kind           TEXT NOT NULL,          -- prompt / message / tool_call / tool_result
                                         -- / note / audit / tombstone / compaction
                                         -- / session_start / session_end
  workspace      TEXT,
  raw            TEXT NOT NULL,          -- 原文，逐字，永不改写
  raw_hash       TEXT NOT NULL,
  meta           TEXT,                   -- JSON：工具名、路径、agent_type、模型 id 等
  ingest_lag_ms  INTEGER                 -- 事件发生到入库的延迟，用于监控
);
CREATE INDEX idx_ev_session ON event_log(session_id, turn);
CREATE INDEX idx_ev_ts      ON event_log(ts);
CREATE INDEX idx_ev_ws      ON event_log(workspace, ts);
```

**只追加。** 修正用新事件表达，不 UPDATE。`tombstone` 事件的 `meta.target_event_id` 指向被遮蔽的事件（见 `20 §3`）。

---

## 3 hook_delivery —— 幂等与对账

```sql
CREATE TABLE hook_delivery (
  delivery_id  TEXT PRIMARY KEY,         -- harness 侧投递 id
  event_id     TEXT,                     -- 规范化后的 event_id
  hook_name    TEXT NOT NULL,
  received_ts  TEXT NOT NULL,
  status       TEXT NOT NULL,            -- ok / duplicate / rejected
  reason       TEXT
);
```

一张纯审计表，不参与业务逻辑。它的存在是为了 E1 对账时能回答「漏的是哪一类」（`20 §6`）。

---

## 4 core_node 与 node_alias —— 核心线

```sql
CREATE TABLE core_node (
  node_id        TEXT PRIMARY KEY,          -- 稳定 ID，永不复用
  anchor_key     TEXT NOT NULL UNIQUE,      -- sha256(kind|parent_id|entity_norm)
  parent_id      TEXT REFERENCES core_node(node_id),  -- 根节点为 NULL
                                                      -- 查询用 `parent_id IS ?`（IS 是 null-safe 的）
  kind           TEXT NOT NULL,             -- thread / person / project / principle
  title          TEXT NOT NULL,             -- ≤ 20 字，纯展示，可改
  gist           TEXT NOT NULL,             -- 一行提要 ≤ 80 字（展示 / 检索）
  gist_safe      TEXT NOT NULL DEFAULT '',  -- 中性投影，**唯一允许自动注入的文本**
  first_seen_ev  TEXT NOT NULL REFERENCES event_log(event_id),
  last_touch_ts  TEXT NOT NULL,
  turns          TEXT,                      -- JSON：[{ev, note, ts}] 转折点
  weight         REAL NOT NULL DEFAULT 1.0, -- 检索加权，非置信度
  state          TEXT NOT NULL DEFAULT 'active',  -- active / sunk / sealed
  created_ts     TEXT NOT NULL,
  updated_ts     TEXT NOT NULL
);
CREATE INDEX idx_cn_parent ON core_node(parent_id);
CREATE INDEX idx_cn_touch  ON core_node(last_touch_ts);
```

**`anchor_key` 不能用 LLM 生成的 title。** title 是给人看的（≤ 20 字、可随时改），同一条事件重跑抽取很可能生成「导出链路时区问题」和「Excel 导出时区」两个标题，归一化后依然不同，去重直接失效。

key 的「规范化」必须是**纯规则**：小写、去空白、去标点、同义词表映射，**不含 NER、不含 LLM**（理由见 `00 §7` 的 I4）。

**序列化口径必须写死**，否则不同语言会拼出不同的哈希：

```
anchor_key = sha256( "".join([ kind, parent_id or "", entity_norm ]) )
```

- 分隔符固定为 ``（Unit Separator），不用 `|`——实体名里可能就有 `|`；
- **根节点的 `parent_id` 是 NULL，序列化时一律当空串 `""`**，绝不能变成 `"None"` / `"null"` / `"nil"`；
- `entity_norm` 已是规范化后的字面，不再做二次转换；
- 整个拼接串按 UTF-8 编码后哈希。

Python 里 `str(None)` 是 `"None"`，Rust 里 `Option::None` 若用 `format!` 是 `"None"` 也可能被改成空串——**一次不一致，全库的 key 都会漂**，而症状是「节点莫名翻倍」。

```sql
CREATE TABLE node_alias (
  alias_norm TEXT PRIMARY KEY,              -- 主实体的另一种规范化写法
  node_id    TEXT NOT NULL REFERENCES core_node(node_id),
  source     TEXT NOT NULL,                 -- fuzzy_gist / manual_merge
  confidence REAL,
  created_ts TEXT NOT NULL
);
```

**别名表是模糊去重的收敛装置。** 改述（「导出」vs「Excel 导出」）命中不了任何确定性 key，靠 gist 兜底可以，但每次都要算；命中后写一条 alias，下次同样的写法就是精确命中。

---

## 5 open_loop —— 未收尾的事

```sql
CREATE TABLE open_loop (
  loop_id      TEXT PRIMARY KEY,
  node_id      TEXT NOT NULL REFERENCES core_node(node_id),
  text         TEXT NOT NULL,              -- 原文：「没说要不要回补」
  text_safe    TEXT NOT NULL,              -- 中性投影：「是否回补尚未确认」
  opened_ts    TEXT NOT NULL,
  last_seen_ts TEXT NOT NULL,
  closed_ts    TEXT,                       -- 非空即不再提及
  state        TEXT NOT NULL DEFAULT 'open', -- open / cooling / closed
  flagged      INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX idx_loop_open ON open_loop(state, last_seen_ts);
```

`text` 和 `text_safe` 必须分开：前者是原话（可能含触发词），后者是规则改写后的中性版本，**只有后者能被注入**。

---

## 6 satellite —— 挂件

```sql
CREATE TABLE satellite (
  sat_id         TEXT PRIMARY KEY,
  anchor_id      TEXT NOT NULL REFERENCES core_node(node_id),
  span_start_ts  TEXT NOT NULL,
  span_end_ts    TEXT NOT NULL,
  summary        TEXT NOT NULL,
  flagged        INTEGER NOT NULL DEFAULT 0, -- 1 = 含可能触发围栏的词，自动注入跳过
  depth          INTEGER NOT NULL DEFAULT 0
                 CHECK (depth BETWEEN 0 AND 2),          -- F10，库层强制
  ptr_events     TEXT NOT NULL
                 CHECK (json_valid(ptr_events)
                        AND json_array_length(ptr_events) > 0), -- F9，库层强制
  confidence     REAL NOT NULL DEFAULT 0.5,
  size_tokens    INTEGER,
  created_ts     TEXT NOT NULL
);
CREATE INDEX idx_sat_anchor ON satellite(anchor_id, span_start_ts);
```

`ptr_events` 为空即违反 F9。摘要永远不能是「裸的」——必须能顺指针回原文。

---

## 7 claim —— 索引层

```sql
CREATE TABLE claim (
  claim_id       TEXT PRIMARY KEY,
  subject        TEXT NOT NULL,
  predicate      TEXT NOT NULL,
  slot           TEXT NOT NULL,              -- 槽位名，如 "timezone"
  object         TEXT NOT NULL,
  condition      TEXT,                       -- 情境条件；NULL = 通用
  condition_key  TEXT NOT NULL DEFAULT '',   -- 规范化 condition；'' = 通用，参与唯一性
  src_ev         TEXT NOT NULL REFERENCES event_log(event_id),
  anchor_id      TEXT REFERENCES core_node(node_id),
  confidence     REAL NOT NULL DEFAULT 0.5 CHECK (confidence BETWEEN 0 AND 1),
  evidence_count INTEGER NOT NULL DEFAULT 1, -- 被提及次数，仅用于置信度回算
  flagged        INTEGER NOT NULL DEFAULT 0,
  valid_from     TEXT NOT NULL,
  valid_to       TEXT,                       -- 失效时间（软删除）
  invalidated_by TEXT REFERENCES claim(claim_id),
  created_ts     TEXT NOT NULL
);

-- 幂等去重键：同一事件、同槽位、同情境、同取值 => 同一条 claim
CREATE UNIQUE INDEX idx_claim_dedup
  ON claim(subject, predicate, slot, condition_key, object, src_ev);
-- 查询用（**非唯一**）：同槽位允许多条活 claim 并存（情境分叉）
CREATE INDEX idx_claim_slot ON claim(subject, predicate, slot, valid_to);
```

**为什么唯一键里没有 `valid_from`。** 同一次抽取、同一秒、同一槽位产生两条 claim 是合法的（不同 `condition` 的分叉，或批量处理时间戳相同）。用 `(subject,predicate,slot,valid_from)` 做唯一索引，会让这类正常输入 INSERT 失败，把「数据冲突」误报成「程序错误」。

去重键因此是内容级的：**同一事件 + 同槽位 + 同情境 + 同取值 = 真重复**，用 `INSERT OR IGNORE`；其余一律允许并存，交给 `40 §5` 的裁决规则。

---

## 8 tag 与 tag_alias —— 全局标签

```sql
CREATE TABLE tag (
  tag_id         TEXT PRIMARY KEY,
  name           TEXT NOT NULL UNIQUE,
  version        INTEGER NOT NULL DEFAULT 1,
  scope          TEXT NOT NULL,              -- global / workspace / person
  decay_half_life_days INTEGER DEFAULT 30,
  definition     TEXT,                       -- 判定标准，避免同名不同义
  created_ts     TEXT NOT NULL
);

CREATE TABLE tag_alias (
  alias          TEXT PRIMARY KEY,           -- 别名 → 主标签
  tag_id         TEXT NOT NULL REFERENCES tag(tag_id),
  source         TEXT NOT NULL,              -- manual / embedding_cluster
  confidence     REAL
);
```

标签必须**全局注册 + 别名合并**，否则同一个概念三个名字，倒排索引会碎掉。

---

## 9 extraction_job —— 补抽取

```sql
CREATE TABLE extraction_job (
  event_id   TEXT NOT NULL REFERENCES event_log(event_id),
  stage      TEXT NOT NULL,                   -- route / claim / satellite_summary
  status     TEXT NOT NULL DEFAULT 'pending', -- pending / running / done / dead
  attempts   INTEGER NOT NULL DEFAULT 0,
  next_retry TEXT,
  last_error TEXT,
  created_ts TEXT NOT NULL,
  updated_ts TEXT NOT NULL,
  PRIMARY KEY (event_id, stage)
);
CREATE INDEX idx_job_due ON extraction_job(status, next_retry);
```

`status` 的取值集合**不含 `dropped`**（F7）。失败只有两条路：重试，或 `dead` + 告警。

---

## 10 关系

```
event_log ──1:1──▶ claim.src_ev
    │
    │ first_seen_ev
    ▼
core_node ──1:N──▶ satellite.anchor_id
    │  ▲
    │  └── parent_id 自引用（构成树；子树 = 快照边界）
    │
    ├──1:N──▶ claim.anchor_id
    ├──1:N──▶ open_loop.node_id
    └──1:N──▶ node_alias.node_id

tag ◀──N:M──▶ event / node / claim（经 tag_link 关联表，本册未展开）
```

---

## 11 建表后的必做

```sql
-- F2 / F3：不可变
CREATE TRIGGER ev_no_update BEFORE UPDATE ON event_log
BEGIN SELECT RAISE(ABORT, 'event_log is append-only'); END;
CREATE TRIGGER ev_no_delete BEFORE DELETE ON event_log
BEGIN SELECT RAISE(ABORT, 'event_log is append-only'); END;
CREATE TRIGGER claim_no_delete BEFORE DELETE ON claim
BEGIN SELECT RAISE(ABORT, 'claim is soft-delete only'); END;
```

这三条触发器是 F2 / F3 的运行时实现。**物理清除只能走离线 ops 通道**（先临时移除触发器、删除、再恢复，全程写 `kind='audit'`），不在服务代码里出现。

```sql
-- F12：节点只能走状态机，不能物理删除；退役 ID 进入注册表，永不复用
CREATE TABLE node_tombstone (
  node_id    TEXT PRIMARY KEY,
  retired_ts TEXT NOT NULL,
  reason     TEXT
);
CREATE TRIGGER cn_no_delete BEFORE DELETE ON core_node
BEGIN SELECT RAISE(ABORT, 'core_node is state-machine only (use state)'); END;
CREATE TRIGGER cn_no_reuse BEFORE INSERT ON core_node
WHEN EXISTS (SELECT 1 FROM node_tombstone WHERE node_id = NEW.node_id)
BEGIN SELECT RAISE(ABORT, 'node_id retired, must not be reused'); END;
```

**为什么不是「靠应用层不删」。** 唯一约束只防「同时存在两个同 ID」，防不了「删掉后重建」——而重建出来的节点带着旧 ID，会让 `I3`（指代稳定）静默失效。注册表 + 守卫是唯一能在库层证伪的写法。

---

## 12 visible_event —— 唯一允许读取的入口

墓碑（`20 §1.2`）遮蔽的原始事件，**在所有出口上都等同于不存在**。把它做成视图，而不是让每个调用方各自记得过滤：

```sql
-- 墓碑极少但 event_log 很大：部分索引让 NOT EXISTS 走索引而不是全表扫
CREATE INDEX idx_ev_tombstone
  ON event_log(json_extract(meta, '$.target_event_id'))
  WHERE kind = 'tombstone';

CREATE VIEW visible_event AS
SELECT e.* FROM event_log e
WHERE NOT EXISTS (
  SELECT 1 FROM event_log t
  WHERE t.kind = 'tombstone'
    AND json_extract(t.meta, '$.target_event_id') = e.event_id
);
```

**规矩**：检索（30）、抽取（40）、叙事（40）、导出（ops）一律从 `visible_event` 读，只有 `purge` 之类需要看到全量时才直读 `event_log`。

漏一个调用方，被删的东西就会从那条路径复活——而它复活的痕迹，恰恰不在任何日志里。
