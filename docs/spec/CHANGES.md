# 变更日志（追加式）

**规则：只追加，不改旧条目。** 每次改动规格，在末尾加一条；同时在 `history/` 下留一份改动前的快照。

为什么单独一份：`CHANGELOG.md` 记的是「版本」，回答「v1.0 和 v0.9 有什么不同」；这份记的是「操作」，回答「上周三那次改动是谁提的、改了哪一节、当时为什么」。前者给读者，后者给回溯。

---

## 条目格式

```markdown
## YYYY-MM-DD HH:MM · <一句话标题>

- **触发**：谁提的、因为什么
- **改动**：`册 §节`：改了什么（改前 → 改后）
- **验证**：跑了什么、结果
- **快照**：`history/<目录>/`
```

---

## 2026-12-06 00:20 · 建立变更追溯机制

- **触发**：用户指出「原地改文件，改完只剩结果，没有改之前是什么」，建议做可回溯操作。
- **改动**：
  - 新增 `CHANGES.md`（本文件）。
  - 新增 `history/00-baseline-v1.0/`：v1.0 当前状态的完整快照。
  - `README.md` 增加「改动流程」一节。
- **验证**：`python3 check_spec.py spec2/` → 0 错误。
- **快照**：`history/00-baseline-v1.0/`

---

## 2026-12-06 00:15 · 六条 DDL 落差修复 + 测试抓出两个 bug

- **触发**：外部评审提出 6 条（F12 缺库层拦截、F9/F10 只有注释、`next_cursor` 不一致、非 node 候选的 tie-break、span 与「无 NER」冲突、墓碑过滤口径未下沉）。
- **改动**：
  - `10 §6`：satellite 加 `CHECK (depth BETWEEN 0 AND 2)`、`CHECK (json_array_length(ptr_events) > 0)`。
  - `10 §7`：claim 的 confidence 加 `CHECK (confidence BETWEEN 0 AND 1)`。
  - `10 §11`：新增 `node_tombstone` 表 + `cn_no_delete` / `cn_no_reuse` 触发器。
  - `10 §12`（新增）：`visible_event` 视图，统一下沉墓碑过滤。
  - `00 §4`：F9 / F10 / F12 的检查方式从「写入前断言」改为「DDL 约束 + `tests/test_constraints.py`」。
  - `30 §2`：tie-break 从单一 `node_id` 改为 `(anchor_id or '~', layer_rank, id)` 三层全序。
  - `30 §3`：`RecallResult` 补 `next_cursor`。
  - `30 §1` / `40 §1` / `20 §1.2`：检索与抽取一律从 `visible_event` 读。
  - `40 §4.3`：**`span` 语义改写**——不再用于偏移对齐，只用于回放；判定改为归一化匹配 + 别名集合，并明确「没匹配上 ≠ 越界」。
- **bug 修复（测试跑出来的）**：
  - `10 §4`：`parent_id TEXT NOT NULL DEFAULT ''` 与 `REFERENCES core_node` 冲突——空串这一行不存在，**任何根节点都插不进去**。改回可空 + `parent_id IS ?`（`IS` 是 null-safe 的）。
  - `tests/test_constraints.py`：`DELETE FROM claim` 的断言最初「通过」，因为表为空、行级触发器不触发。改为先插一行再删——**验证空集合是这类测试最阴的失败模式**。
- **验证**：`check_spec.py` 0 错误；`test_constraints.py` 7 项全过。
- **快照**：`history/00-baseline-v1.0/`（本轮之后的冻结状态）

---

## 2026-12-06 00:00 · v1.0 重写为分册

- **触发**：用户建议「几期工程分开建文档，不然上下文太大容易漏」；随后指出「你改文档的时候也会漏」；最后建议「直接重写，重构比修补清爽」。
- **改动**：见 `CHANGELOG.md` 的 v1.0 条目。要点：
  - 废掉全局章号，每册独立编号，跨册引用改 `40 §4.3`。
  - 每册结构统一为：目标 → 前置 → 做什么 → 不做什么 → 验收 → 卡住时。
  - 「为什么」全部隔离到 `90`，并声明对编码模型不构成约束。
  - 全局口径（三条判据、四条不变量、接口签名、术语、提问规则）集中到 `00`。
- **验证**：`check_spec.py` 0 错误；覆盖对比确认无小节丢失（仅丢弃 `5` / `6` / `附录C` 三个容器标题，其子节全部保留）。
- **快照**：旧版归档在 `spec-v09-archive/`

---

---

## 2026-12-06 00:25 · 定位符不变式 + 游标口径 + 待决问题清单

- **触发**：外部评审指出两处——① `anchor_id` 为空时（未挂节点的 event / satellite）怎么定位原文；② `next_cursor` 加了字段但没写编码规则，编码模型会自己发明格式。
- **改动**：
  - `30 §3`：`Hit.anchor_id` 标注为 `str | None`；新增**定位符不变式**——「`ev_ids` 永远非空且都能在 `visible_event` 查到；回原文只认 `ev_ids`，不认 `anchor_id`」。
  - `30 §3`：明确 **M1 只做单页**，`next_cursor` 恒为 `None`；`truncated=true` 的含义是「这一页装不下，请收紧 query 或加预算」，不是「请翻页」。
  - 新增 `QUESTIONS.md`：游标格式、物理清除审批人、冷启动是否导入历史，三条待决问题，统一按 `00 §8` 处理。
  - `check_spec.py`：输出细分「表 / 视图 / 触发器」三个数，避免把视图和触发器漏算成「表数不对」。
- **验证**：`check_spec.py` 0 错误；`test_constraints.py` 7 项全过（含 `cn_no_reuse` 触发器实测触发 `IntegrityError`）；SQLite 版本 3.4x，`CREATE TRIGGER ... WHEN EXISTS(...)` 行为已由测试坐实，不是推测。
- **快照**：`history/01-pre-cursor-fix/`（本轮改动前的状态）

---

---

## 2026-12-09 00:10 · 四处逻辑暗礁 + 冷启动规范

- **触发**：外部评审（Neon）通读 v1.0-spec，指出 4 处隐蔽暗礁，并给出冷启动导入方案。
- **改动**：
  - `40 §5.2`：替换条件第 3 条从「至少一条 `condition` 为空」改为「**两条 `condition_key` 完全相同**」。原写法会把「通用规则 + 特例覆盖」误判成替换，把仍然成立的通用规则 `valid_to` 掉。
  - `40 §5.3`：`current_value` 加**通用回落**——给了 condition 时先查特例，查不到回落通用。否则 40 §5.2 的「并存」在查询侧等于没生效。
  - `30 §3`：删掉重复的 `Hit` 定义（残留的旧行 `layer: core|sat`，缺 `ev`），模型会按最后一行实现。
  - `10 §12`：`visible_event` 补部分索引 `idx_ev_tombstone ... WHERE kind='tombstone'`，避免每次检索全表扫墓碑。
  - `10 §4`：写死 `anchor_key` 的序列化口径——`\x1f` 分隔、根节点 `parent_id` 一律序列化为空串、UTF-8 哈希。否则 Python 的 `"None"` 与 Rust 的空串会让全库 key 漂移。
  - `20 §7`（新增）：冷启动导入规范（独立命名空间、原始时间戳或丢弃、置信度封顶 0.5、14 天以上冻结 open_loop、先导 20–50 条）。
  - `20 §6`：E1 延迟指标排除 `imported=true`。
  - `QUESTIONS.md` #3 结案。
- **验证**：`check_spec.py` 0 错误；`test_constraints.py` 7 项全过（新增的部分索引随建表脚本一并执行）。
- **快照**：`history/02-pre-neon-fixes/`

---

---

## 2026-12-11 17:55 · 断言骨架（降低对模型等级的依赖）

- **触发**：用户发现 `test_forbidden.py` 只有 4 个测试（13 条 F 规则），原因是这一段代码由低配模型生成。指出真正的差距不在模型，在规格——`00 §4` 只写了散文式「检查方式」。
- **改动**：`00 §4.1`（新增）给出 5 条可直接粘的断言骨架：F1（AST 扫 LLM 调用）、F5（签名 + TypeError）、F6（打桩 narrate）、F14（注入字段白名单）；F2/F3/F9/F10/F12 指向已有的 `test_constraints.py`（用违规写入撞库，比静态扫描可靠）。
- **规矩**：每个测试在 docstring 首行写 F 编号，供 `check_f_coverage.py` 数缺口。
- **验证**：`check_spec.py` 0 错误。
- **快照**：`history/03-pre-assertion-skeletons/`

---

---

## 2026-12-11 18:05 · F 规则按里程碑划范围

- **触发**：M0 实跑 `check_f_coverage.py` 报「缺口 11 条」。核查后发现是**判据错了**——F4（工具层）、F8（probe）、F14（注入）在 M0 没有被测对象，要求它们有测试只会逼出 `assert True`。
- **改动**：
  - `00 §4.2`（新增）：F5–F14 按里程碑归属——M0 守 F1/F2/F3/F9/F10/F12/F13，M1 守 F4/F11，M2 守 F5/F7，M3 守 F6/F8/F14。
  - `check_f_coverage.py` 重写：支持多文件/目录合并统计，新增 `--milestone M0|M1|M2|M3`，只查该阶段应有的条数。
- **验证**：用 3 文件 7 测试的样例跑 `--milestone M0` → 7 条全覆盖、退出码 0。
- **快照**：`history/04-pre-f-scope/`

---

---

## 2026-12-11 18:40 · 覆盖检查器两次误报 + M0 远端正验

- **触发**：在用户 Windows 机器上跑 `check_f_coverage.py tests --milestone M0`，报「缺口 11 条」，逐层排查后发现是**检查器自身**的两个 bug，不是项目漏测。
- **bug 1**：正则大小写敏感。测试名是 `test_f12_core_node_no_delete_and_no_reuse`（小写 f），而规则写的是 `\bF(\d+)\b`，全部识别不到。
- **bug 2**：只扫「函数名 + 函数 docstring」，漏了**类名**与**模块 docstring**。F13 标在 `class TestEntrypointsF13` 和文件首行 docstring 里，因此被判为未覆盖。
- **改动**：`check_f_coverage.py` 改为大小写不敏感，并按 AST 收集「模块 docstring + 类名 + 类 docstring + 函数名 + 函数 docstring」的并集。
- **结果（远端实测，非推测）**：`run_checks.py` 4/4 通过；M0 七条 F 全部有测试声明——`test_constraints` 覆盖 F2/F3/F9/F10/F12（外加 visible_event），`test_entrypoints` 覆盖 F13，`test_forbidden` 覆盖 F1/F2/F3。
- **教训**：两次误报、两个不同原因。**检查器本身也要被检查**——一个「报缺口」的工具，可能只是不会数数。
- **快照**：`history/05-pre-tool-fix/`

---

---

## 2026-12-11 21:05 · 修正检索回取的测法口径

- **触发**：M1 实测报告「top-10 检索回取率 100%」，但语料只有 30 条——top-10 等于取回语料的三分之一，随机基线就有 33%，这个门槛不区分好坏。根因在 `30 §5.2` 我写的「用该事件前 12 个字当查询」：那是拿子串查子串，任何索引都能命中。
- **改动**：`30 §5.2` 重写——查询必须**改写**（并验证与原文无 ≥6 字公共子串）；k 必须相对语料规模：<100 条用 top-1/top-3，≥100 条才看 top-10；报告须同时写「语料规模 / k / 随机基线」。
- **验证**：`check_spec.py` 0 错误。
- **快照**：`history/06-pre-recall-threshold/`

---

---

## 2026-12-11 21:10 · 补全下沉/上浮的可执行规则

- **触发**：用户提出「检测主干长度，太长就自动沉、长期不用也沉」，并倾向写进提示词。「长期不用」这个触发在提示词里永远不会发生（没有交互就没有模型调用），且数量判断模型看不到全表。
- **改动**：`40 §2.1`（新增）——
  - 规模改双阈值：`Σ tokens(active gist) < 12k` 为主，`count < 800` 兜底；
  - 三条触发（时间 / 容量 / 建议）+ 两条硬豁免（有 open_loop 的永不沉、7 天内新建不参与）；
  - 滞回：下沉需连续 14 天未引用，上浮需 24h 内命中 2 次，防边界抖动；
  - 限速：每轮 sweep ≤ 50 个节点——因为下沉要生成 satellite 摘要，本身有 LLM 成本；
  - 明确 LLM 只能写 `sink_suggestion`，改 `state` 的永远是确定性逻辑，且落 `kind='audit'`。
  - 附：同册引用补上了「本册」前缀，避免被检查器误判成交叉引用。
- **验证**：`check_spec.py` 0 错误。
- **快照**：`history/07-pre-sink-rules/`

---

---

## 2026-12-11 21:30 · F 声明收紧 + 检查器自检

- **触发**：M2a 自查发现 `test_forbidden.py` 的模块头写着「F1–F14」，被 `check_f_coverage.py` 松散匹配后把 **M3 的 F14 也标成已覆盖** —— 假绿。根因是上一轮为兼容「F13 写在类名里」而放宽了匹配。
- **改动**：
  - `00 §4.2` 明确**只认三种声明形式**（文件头 `# F-COVERAGE:` / 函数名 `test_f7_...` / docstring 首行只写编号），散文一律不计。
  - `check_f_coverage.py` 重写识别逻辑，并新增 `--selftest`：8 条用例，含「散文提到 F1–F14 必须得 0 覆盖」与「`test_forbidden_scan` 不得被认成 F」。
- **实测（远端）**：收紧后 M0 真实缺口只剩 **F1、F13** 两个未声明——不是没测，是 `test_no_llm_in_ingest` 与 `test_entrypoints_*` 的名字不带编号。改两行即可。
- **教训**：检查器放宽匹配修一个假阴性，会换来一个假阳性。**假绿更危险**——漏报会被追查，假绿会让人以为已经测过。
- **快照**：`history/08-pre-f-marker/`

---

## 回溯怎么做

```bash
# 看某一轮改了什么
diff -ru history/00-baseline-v1.0 spec2/ --exclude=history

# 回滚单个文件
cp history/00-baseline-v1.0/40-M2-CORELINE.md spec2/

# 回滚整册
cp history/00-baseline-v1.0/*.md spec2/
```

快照按「改动前」拍：动手之前先 `cp -r spec2 history/<时间>/`，再改。这样 `history/` 里的永远是能回滚到的状态。

---

## 2026-12-20 22:13 · 抽取批合并改为按事件数 50 条一批（可跨会话）

- **触发**：E2 25 会话 pilot 实测平均 17.4 事件/会话，按单会话送抽取导致调用密度 59.63 次/千事件（触发 K4 > 40），根因是批粒度过小而非实现错误。
- **改动**：`40 §3.1`：批量合并口径从「同 session 相邻事件合并成一批送抽取」改为「按事件数凑 50 条一批送抽取，可跨会话（每条保留 `session_id` 与原始 `event_id` 映射）」。
- **验证**：`check_spec.py` 0 错误；`run_checks.py` 全过；`check_f_coverage.py --milestone all` 全覆盖。
- **快照**：`history/1220-2213/`

---

## 2026-12-20 22:34 · 抽取批大小 50 → 60（K4 压至 < 20）

- **触发**：50 条/批重跑 25 会话 pilot（464 事件）得 10 批 = 21.55 次/千事件（尾批 14 条略高于 20 预算线），按要求将批大小调至 60 条以压到 < 20。
- **改动**：`40 §3.1`：批量合并从「50 条一批」调整为「60 条一批」。
- **验证**：`check_spec.py` 0 错误；`run_checks.py` 全过；`check_f_coverage.py --milestone all` 全覆盖。
- **快照**：`history/1220-2234/`
