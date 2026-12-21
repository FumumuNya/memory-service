# 60 · M4 · 治理（当前：不实现）

> 前置：`00`、`10`。**状态：全部不实现。**
> 版本：v1.0-spec（2026-12-05）。

---

## 1 这一册现在不是施工图

**M4 之前：不建 `snapshot` / `seal` / `migration_log` 相关的任何表，不写任何实现，也不要为它预留字段**——「以后可能要用」是这类设计最常见的腐蚀方式。

本章唯一需要现在就留下的，是本册 §6 的 6 个函数签名（形状契约）。§3–§4 是给决策用的背景，不是施工图。

**为什么延后**：等 E2 产出真实矛盾分布后再决定要不要做（§5）。提前实现的风险是，为一个可能不存在的需求造一套复杂结构。

---

## 2 前提：树小，所以快照便宜

核心线只有几百个节点时，一次全树快照是几十 KB 级 JSON，可以在每个里程碑自动打，不需要任何特殊设计。

**如果树装下所有工程记忆，本章的所有机制都会变成过度工程——这是分层的直接收益。**

---

## 3 机制（将来可能做）

| 机制 | 动作 | 成本 |
|---|---|---|
| 封存（seal） | 冻结子树：`state=sealed`，写入拒绝，只读可查 | 低（改状态位） |
| 迁移日志 | 记录「旧树的哪些节点迁到了新树的哪些节点」 | 低（一张表） |
| 影子树 | 新旧并行，同一批查询双跑，比较 top-k 差异 | 中（双倍检索） |
| 回滚 | 按 `snapshot_id` 恢复节点集合与状态 | 低（树小） |
| 复活 | 被封存子树重新 `state=active` | 低 |

---

## 4 回滚保真度的三个前提（现在就要写死）

回滚只有在「同样的查询返回同样的结果」时才有意义。

1. **embedding 版本钉死**：记录 `model_id + dim + 归一化方式`，快照里保存该版本；换模型必须重建索引并记为新快照。
2. **索引可快照**：向量索引要能导出 / 确定性重建，不能「库里长什么样就什么样」。
3. **排序确定性**：任何 tie-break 必须有全序（用 `node_id`），禁止依赖插入顺序或浮点抖动。

少了任何一条，「回滚」只是把表恢复了，下一次同样的查询返回的东西仍然不同——那不叫回滚，叫记账。

---

## 5 四个 kill switch

这四个是**开工前的决策门**，不是运行时开关。任一触发就执行对应动作，不要自行判断范围。

| 编号 | 条件 | 动作 |
|---|---|---|
| **K1** | hooks 覆盖率 < 95% | 停止一切后续工作，修采集 |
| **K2** | 情境分叉占比 < 10% | **执行下面四条动作** |
| **K3** | 复现率 < 80% | 指针链断了，回查 `event_log` 写入是否完整 |
| **K4** | 单位事件成本超预算 2 倍 | 回退到更粗的抽取粒度 |

### K2 触发后的动作清单（照做，不要推断）

1. 关闭 M4：§6 的 6 个函数保持 `raise GovernanceUnavailable`，**永不实现**。
2. 不建 `snapshot` / `seal` / `migration_log` 任何表，也不加任何相关字段。
3. 规则集（同义词表）升级时仍必须全量重建 `anchor_key`，但记录方式降级：在 `event_log` 写一条 `kind='audit'` 的事件，`raw` 里放 `{rule_set_version, rebuilt_nodes, ts}`。**不引入迁移日志表。**
4. 把 `90 §9` 风险表里「回滚保真度」「影子树」相关行标注为「不适用（K2）」，并从 `90 §6` 指标表移除回滚保真度。

**K2 的意思是**：「封存 + 影子树 + 回滚」三件套的作用对象不存在，项目当场缩成「带审计的核心线」。这是整个计划里最省钱的杀点。

---

## 6 最小接口（必须存在，且必须抛异常）

不能只写在文档里。M2/M3 的代码需要能 import 它们并通过类型检查，但一调用就必须炸——这样「有人顺手实现了」会立刻暴露成测试失败，而不是悄悄长出半成品。

```python
class GovernanceUnavailable(NotImplementedError):
    """M4 之前的所有治理操作都必须抛这个，且不得被 except 吞掉。"""

class Governance(Protocol):
    def snapshot(self, scope: Scope) -> str: raise GovernanceUnavailable("M4")
    def seal(self, subtree_node_id: str, reason: str) -> str: raise GovernanceUnavailable("M4")
    def shadow_eval(self, a: str, b: str, queries: list[str]) -> dict: raise GovernanceUnavailable("M4")
    def rollback(self, snapshot_id: str) -> dict: raise GovernanceUnavailable("M4")
    def revive(self, seal_id: str) -> list[str]: raise GovernanceUnavailable("M4")
    def migrations(self, node_id: str) -> list[dict]: raise GovernanceUnavailable("M4")
```

`tests/test_forbidden.py::test_governance_stubs` 断言：调用任意一个都必须抛 `GovernanceUnavailable`，且实现体不得出现业务逻辑。

---

## 7 什么时候可以开始做

三个条件同时满足：

1. E2 已跑完 ≥ 4 周，冲突样本 ≥ 30（`90 §7`）；
2. 情境分叉占比 ≥ 10%（否则走 K2）；
3. 有人能回答「回滚的审批人是谁」——这是唯一还没定的策略问题。

不满足就别开工。**在需求存在之前实现治理层，是这个项目最可能犯的错。**
