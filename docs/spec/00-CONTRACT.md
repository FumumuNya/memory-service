# 00 · 契约（每一册的前置）

> 本册是全局约束，**优先于所有其他册**。其余各册只写「怎么做」，不重复这里的规则。
> 冲突时以本册为准；本册没覆盖的，看对应里程碑册。
> 版本：v1.0-spec（2026-12-05）。修订记录见 `CHANGELOG.md`。

---

## 1 这个项目在做什么

给编码型 harness（当前是 Claude Code）加一层**外置记忆**：在消息与工具边界把原始事件落库，压缩只影响「渲染什么」，不影响「存在什么」。在此之上做一层**拟人化的连续性**——记得住主线、忘得掉细节但可捞回、会在合适的时候主动提起。

**不做**：不做通用 RAG，不做向量数据库，不追求「记忆更多更准」。那三条已经被现成方案占满（见 `90 §5`）。

---

## 2 三条成功判据

整个项目只认这三条。任何设计讨论偏了，回到这里对齐。

### 判据 A · 验收句

三个月后回到同一个仓库，开场应该是这一句：

> 「这个仓库我们八月动过导出那条链路，当时卡在时区；你决定先绕过，没说要不要回补。」

这句话里有时间感、叙事、未收尾的钩子、出处。**系统能稳定生成这样一句，拟人化就成立；生成不出来，加多少结构都没用。**

自动打分见 `40 §6`（四项机器判定），不靠人眼看。

### 判据 B · 不丢

```
不丢 ≠ 始终驻留上下文
不丢 = 任何时刻都能原样取回，且该想起来的时候想得起来
```

三个数：入库丢失率 = 0；复现率 > 95%；指针完整率 = 100%（测法见 `30 §5`）。

### 判据 C · 拟人

主动接续率 > 60%、误提率 < 10%（样本 < 30 次不计）。**这两条是 E2 的待验证假设，不是 M3 的门槛**——分母依赖 open_loop 识别质量，两周内测不出来。M3 只验链路正确性。

---

## 3 效力分层

本文档对两类读者效力不同：

| 内容 | 对人 | 对编码模型 |
|---|---|---|
| 本册的 F 规则、DoD 断言、DDL、签名 | 参考 | **唯一硬约束** |
| 各册正文的「为什么」 | 有效，用于判断边界 | **不构成约束**，不产生通过/失败判定 |
| `90` 整册 | 有效 | **不要读** |

给模型的执行规则只有三条：

1. 产出要通过当前册列出的**全部**断言；
2. 不得违反 F1–F14；
3. 正文的推理帮你选实现方式，**不能作为「这样也满足要求」的依据**。

---

## 4 F1–F14（14 条禁令）

违反任意一条即交付失败，不需要人再判断。

| # | 禁令 | 检查方式 | 失败表现 |
|---|---|---|---|
| F1 | 写入路径不得调用 LLM | `test_forbidden.py::test_no_llm_in_ingest`：对 `on_hook` 可达调用图做 AST 扫描 | CI 红 |
| F2 | `event_log` 不得 UPDATE / DELETE | 触发器 `RAISE(ABORT)` + 静态检查 SQL 字面量 | 写入抛错 + CI 红 |
| F3 | `claim` 不得物理删除 | 触发器 + 静态检查 `DELETE FROM claim` | 同上 |
| F4 | 工具层不得把多值压成单值 | `test_tool_union.py`：造两条同槽位不同 `condition` 的活 claim，断言返回 `kind=="branched"` 且 `len(branches)==2` | 测试红 |
| F5 | 渲染层不得接受字符串 | `render(hit: Hit)` 只吃结构体；单测传 `str` 必须抛 `TypeError` | CI 红 |
| F6 | `Suggestion` 不得绕过叙事校验 | 打桩 `narrate`，断言 probe 路径必经其调用 | 测试红 |
| F7 | 失败任务不得静默丢弃 | `extraction_job.status` 无 `dropped`；超限必须 `dead` 且产生告警事件 | 测试红 |
| F8 | `probe` 不得调用 ANN | 打桩 `ann_search`，断言调用次数为 0 | 测试红 |
| F9 | 挂件不得是裸摘要 | DDL 层 `CHECK (json_array_length(ptr_events) > 0)`；`tests/test_constraints.py` 触发它 | 写入抛错 |
| F10 | 摘要层深不得 > 2 | DDL 层 `CHECK (depth BETWEEN 0 AND 2)`；`tests/test_constraints.py` 触发它 | 写入抛错 |
| F11 | 禁止跨 `condition` 取 `max(valid_from)` | `test_current_value.py`：分叉场景必须返回 dict，不得返回 str | 测试红 |
| F12 | `node_id` 不得复用 | **数据库层**：`core_node` 禁 DELETE 触发器 + `node_tombstone` 注册表 + INSERT 守卫（`10 §11`）；测试断言删除与复用都抛错 | 写入抛错 + CI 红 |
| F13 | 恢复 / 导出 / 调试入口必须凭据受控且留痕 | `test_entrypoints.py`：清单里每项都要有 `auth`/`audit`/`disable`，且代码里确实调了审计 | CI 红 |
| F14 | 自动注入的文本只能来自投影字段 | `test_injection.py`：注入载荷由 `gist_safe` / `text_safe` 拼成；源码里 `gist`（非 safe）进注入路径即失败 | CI 红 |

### 4.2 F 规则的里程碑归属

每条 F 只在对应里程碑验收。**提前要求 = 逼出 `assert True`**，因为那时还没有被测对象。

| 里程碑 | 必须守住的 F | 为什么 |
|---|---|---|
| **M0** | F1 F2 F3 F9 F10 F12 F13 | 写入口、不可变、库层约束、旁路入口——这些在 M0 就有实体 |
| **M1** | F4 F11 | 工具面与 `current_value` 才出现 |
| **M2** | F5 F7 | 渲染与抽取才出现 |
| **M3** | F6 F8 F14 | probe 与注入才出现 |

`check_f_coverage.py --milestone M0` 只查第一行那 7 条。全量 13 条要到 M3 结束才要求全覆盖。

**声明方式只有三种，散文一律不计：**

| 形式 | 例子 | 作用域 |
|---|---|---|
| 文件头注释 | `# F-COVERAGE: F1, F2, F3` | 该文件全部测试 |
| 函数名前缀 | `def test_f7_no_dropped_status(...)` | 该测试 |
| docstring 首行只写编号 | `"""F4, F11"""` | 该测试 |

**为什么这么死板**：上一版允许从 docstring 里宽松匹配，结果一个写着「F1–F14」的模块头把 14 条全标成已覆盖，制造了假绿——而假绿比漏报危险，漏报会被追查，假绿会让人以为已经测过。

`check_f_coverage.py --selftest` 内置了这条回归：散文式声明必须被拒绝。

**F 编号本身没有约束力，`tests/test_forbidden.py` 才有。**在这些检查落成可运行代码之前，F1–F14 仍然只是文字——所以 M0 的第一个 PR 就是这个文件，不是 `on_hook`。

其中 **F1 / F3 / F4 / F11** 是最容易被「顺手优化掉」的四条：它们单独看都像简化，合起来会把整个设计退化成普通 RAG。

### 4.1 断言骨架（照抄即可，不必重新发明）

以下是最容易写歪的 5 条。**它们是可以直接粘的骨架，不是示意**——弱模型也能落地，强模型也不会跑偏。

**F1 · 写入路径不得调用 LLM**

```python
import ast, pathlib

BANNED_MODULES = {"openai", "anthropic", "google.generativeai", "litellm", "cohere"}
BANNED_CALLS   = {"completion", "chat", "embed", "generate", "invoke_model"}

def test_F1_no_llm_in_ingest():
    """F1"""
    src = pathlib.Path("memservice/ingest.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                assert a.name.split(".")[0] not in BANNED_MODULES, f"F1: 禁止 import {a.name}"
        if isinstance(node, ast.ImportFrom) and node.module:
            assert node.module.split(".")[0] not in BANNED_MODULES, f"F1: 禁止 from {node.module}"
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            assert node.func.attr not in BANNED_CALLS, f"F1: 禁止调用 .{node.func.attr}()"
```

**F5 · 渲染层不得接受字符串**

```python
import inspect, pytest

def test_F5_render_rejects_str():
    """F5"""
    from memservice.render import render
    ann = inspect.get_annotations(render, eval_str=True)
    assert "hit" in ann, "F5: render 的参数必须叫 hit"
    assert ann["hit"] is not str, "F5: 参数类型不能是 str"
    with pytest.raises(TypeError):
        render("随便一段字符串")
```

**F6 · Suggestion 不得绕过叙事校验**

```python
from unittest.mock import patch

def test_F6_suggestion_goes_through_narrate():
    """F6"""
    import memservice.probe as probe_mod
    with patch.object(probe_mod, "narrate", wraps=probe_mod.narrate) as spy:
        probe_mod.probe("上次那个导出问题")     # 必须走到 narrate
    assert spy.called, "F6: probe 直接返回了句子，没经过 narrate"
```

**F14 · 注入文本只能来自投影字段**

```python
import pathlib

def test_F14_injection_uses_only_safe_fields():
    """F14"""
    src = pathlib.Path("memservice/probe.py").read_text(encoding="utf-8")
    # 注入路径里出现裸 gist / summary 就是违规
    for bad in ("node.gist", ".summary", "text="):
        assert bad not in src, f"F14: 注入用了非投影字段 {bad!r}"
    assert "gist_safe" in src or "text_safe" in src, "F14: 没找到投影字段的使用"
```

**F2 / F3 / F9 / F10 / F12** 不需要额外骨架——它们在 `tests/test_constraints.py` 里已经有了，那是**建库后拿违规写入去撞**的形式，比静态扫描可靠得多。

> **写这些测试的规矩：**每个测试函数的 docstring 第一行写它的 F 编号（如 `"""F1"""`）。`check_f_coverage.py` 靠这个数缺口——**没标注的覆盖，等于没人知道它在。**

**F13 来自一次真实事故**：某自建服务留了「插 U 盘 + 建特定文件名就全量解密」的恢复入口，作者两年后忘了它，也忘了密钥，最后靠这个入口自救——而它同时也是那套加密的实际强度上限。

---

## 5 旁路入口清单

恢复、导出、调试、迁移这类入口天生是**后门形状**：绕过正常路径，通常只有一个开发者记得。必须登记，不能靠考古发现。

仓库根目录维护 `entrypoints.yaml`：

```yaml
- id: decode-export
  trigger: 插入存储介质后创建指定文件名
  auth: 文件内容需通过离线私钥签名校验
  audit: audit.export_all(via=decode)
  disable: EXPORT_ENABLED=0
  doc: README.md#紧急导出
```

四条约束，缺一不可：

1. **凭据**：签名 / token / mTLS 三选一。**不接受**「文件名、路径、环境变量存在即生效」。
2. **留痕**：每次触发写一条 `kind='audit'` 事件，含触发方式、范围、结果。
3. **可关**：不需要重建系统就能关。
4. **自述**：README 第一页列出来，不能只活在代码里。

> **签名方案的前提：私钥离线，机器上只放公钥。** 私钥若在同一台机器上，「需要签名」就退化成「需要 root」——root 自己签一个就行。

---

## 6 实现语言与检查等价性

**参考实现是 Python 3.12。**理由只有两条：LLM 编排与 prompt 迭代要快；中文文本处理生态在 Python 侧最完整。Rust 只用在 MCP shim（进程多、要小、要能在任何环境启动），不是主体语言。

但**语言不是 F 规则的判据**：

| | Python 参考实现 | 换成 Rust |
|---|---|---|
| F5 | mypy strict + 运行时断言 | newtype `Hit`，构造不出裸 `str` |
| F4 | tagged dict + 单测 | `enum CurrentResult { Unique, Branched, Unknown }` + 同一单测 |
| F7 | 状态机无 `dropped` 取值 | `Result<Done, Dead>`，`Dead` 必带 error |
| 治理 stub | `raise GovernanceUnavailable` | `Err(GovernanceError::Unavailable)` |

**判据是行为，不是语法。**「必须用 mypy」不是规则，「传字符串进去必须失败」才是。换语言只换检查手段，不换断言。

---

## 7 四条不变量

**I1　`event_log` 只追加。** 不允许 UPDATE / DELETE。任何修正都表达为一条新事件；用户行使删除权时用墓碑（见 `20 §1.2`），原始行保留但不参与检索。

**I2　`claim` 不删除。** 失效只写 `valid_to` 与 `invalidated_by`。「当前值」由确定性聚合算出，不由 LLM 判断。

**I3　`node_id` 稳定。** 一经分配永不复用、永不改指代语义。标题可改，指代不可。这是「同一套 ID 同时支撑 diff / drilldown / rollback」的前提。

**I4　身份计算不得依赖带版本的模型。**

`anchor_key`、`alias_norm`、排序 tie-break 这类决定「同不同、谁在前」的计算，只能用版本无关的确定性函数。NER、LLM、embedding 都会升级，升级一次身份就漂移一次，症状是「重跑抽取，节点翻倍」，而且极难归因——每一步单独看都正常。

> 带版本的模型只允许出现在「错了能降级」的位置：FactSet 投影、叙事句措辞、gist 打标。**不允许**出现在身份与排序里。
>
> 同义词表虽是人工规则，改版同样会让 `anchor_key` 漂移，所以规则集要带版本号，改版后全量重建，并向 `event_log` 写一条 `kind='audit'` 事件（含 `rule_set_version`、`rebuilt_nodes`、`ts`）。

---

## 8 不确定时怎么办

**默认行为是猜，这是错的。**遇到下面四类，必须停下来问人，不得自行决定：

1. 规格**没写到**（不是没读懂，是真没写）
2. 两处规格**互相冲突**
3. 两种实现**都合理但代价不同**（性能 / 复杂度 / 维护）
4. 需要**仓库外信息**（凭据、环境、产品决策、别人的偏好）

问的时候一次给全四件事，别只抛一句「这里怎么处理」：

```
读到的：<一两句上下文>
选项：  A = … / B = …
倾向：  A，因为 …（没倾向就说没有）
影响：  选错的代价是什么
```

**不许在代码里静默选一个。**拿不准就写：

```python
# TODO(ask): <具体问题>  —— 见 QUESTIONS.md #3
```

并记进仓库根目录的 `QUESTIONS.md`。口头提问会被上下文冲掉，`grep TODO(ask)` 不会。

**禁止**用「合理的默认值」掩盖不确定。默认值是这项目里最贵的东西——本设计之前的一次数据事故，就是因为一个默认值（默认 root 口令）两年没人验证过。

---

## 9 接口约定（类型与签名）

```python
# ---- 写入侧 ----
class Ingestor(Protocol):
    def on_hook(self, payload: dict) -> str: ...
        '''同步、无 LLM。返回 event_id；重复投递返回既有 event_id。'''

class Router(Protocol):
    def classify(self, ev: Event) -> Classification: ...
        '''异步。返回 core / satellite / ephemeral + 置信度。'''

class Curator(Protocol):
    def upsert_node(self, ev: Event, cls: Classification) -> str: ...
    def add_turn(self, node_id: str, ev: Event, note: str) -> None: ...
    def add_open_loop(self, node_id: str, ev: Event, text: str) -> None: ...
    def sink(self, node_id: str) -> None: ...

# ---- 读取侧 ----
class Retriever(Protocol):
    def recall(self, query: str, scope: Scope, budget: Budget) -> RecallResult: ...
        '''Hit 必须含 snippet（原文切片）、anchor_id、ev_ids、ts、confidence、tokens。'''

class Prober(Protocol):
    def probe(self, turn_ctx: str) -> Suggestion | None: ...
        '''tag 倒排 + open_loop + gist 点积（不跑 ANN 索引）。
           端到端预算 250ms；embedding > 200ms 或总预算耗尽则降级 tag-only，
           写 probe_mode（tag_plus_gist / tag_only_embed_timeout / tag_only_budget_exceeded）。
           返回的 Suggestion 必须是已回填原文切片的 Hit。'''

class Renderer(Protocol):
    def render(self, hit: Hit) -> str: ...
        '''按置信度分级模板渲染。禁止接收自由文本。'''

# ---- 工具返回类型（与 30 §4 对齐）----
class Unique(TypedDict):    kind: Literal["unique"]; value: str; claim_id: str
class Branch(TypedDict):    condition: str | None; value: str
                            claim_id: str; confidence: float
class Branched(TypedDict):  kind: Literal["branched"]; branches: list[Branch]; hint: str
class Unknown(TypedDict):   kind: Literal["unknown"]; reason: Literal["no_live_claim", "invalidated"]
class ToolError(TypedDict): kind: Literal["error"]; code: str; message: str; retryable: bool

CurrentResult = Unique | Branched | Unknown | ToolError
```

收到 `branched` 的调用方**先问用户，再带 `condition` 重查**——不要写「取最新那条」的兜底，那正是把分叉压成替换的入口。

---

## 10 编码约定

| 约定 | 说明 |
|---|---|
| 写入无 LLM | `on_hook` 内出现任何模型调用即打回 |
| 渲染只吃结构 | `render()` 只接受 `Hit`，用类型系统防穿帮 |
| 返回必须 tagged | 任何工具返回都带 `kind`；不得返回无判别的异构形状 |
| 多值不得压成单值 | `branched` 原样透出，禁止在工具层「取最新」 |
| ID 永不复用 | `node_id` 删除后不得回收 |
| 时间一律带时区 | ISO8601，禁止裸 datetime |
| 排序必须全序 | 所有 sort 都带 tie-break |
| 摘要必须可追溯 | 任何 summary 字段旁必须有 ptr |
| 测试先行 | 每册的验收都有对应测试，不接受「人工看过了」 |

---

## 11 术语

| 术语 | 含义 |
|---|---|
| **event** | 一条原始事件（用户输入、模型输出、工具调用或结果）。不可变，是唯一真相。 |
| **core_node** | 核心线节点。树内，300–800 个，承载叙事、决策、未收尾钩子、首实例。 |
| **satellite** | 挂件。树外，规模大，摘要 + 指针，懒加载，必须能回原文。 |
| **anchor** | 挂载点。既是树节点 ID，也是检索句柄；同一套 ID 支撑 diff / drilldown / rollback。 |
| **open_loop** | 未收尾的事。主动回忆的主要素材。 |
| **re-entry** | 被压缩的内容在相关时重新回到上下文前台。 |
| **穿帮** | 把没有依据的细节说得很笃定。拟人化的头号死因。 |
| **下沉（sink）** | 核心节点的「遗忘」状态：正文转挂件，节点只留一行提要。不是删除。 |
| **投影字段** | `gist_safe` / `text_safe`。规则生成的中性文本，**唯一允许自动注入的内容**。 |
| **RRF** | Reciprocal Rank Fusion，多路检索排名融合。 |

---

## 12 你该读哪些

| 你在做什么 | 读 |
|---|---|
| 建表 | 本册 + `10` |
| M0 采集 | 本册 + `10` + `20` |
| M1 检索 | 本册 + `10` + `30` |
| M2 核心线 | 本册 + `10` + `40` |
| M3 主动回忆 | 本册 + `10` + `40` + `50` |
| M4 治理 | 本册 + `10` + `60` |
| 论证设计边界 | 本册 + `90`（**编码时不要读 90**） |
