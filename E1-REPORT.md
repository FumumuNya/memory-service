# E1 对账报告（E1 对抗性验收）

- **生成时间（UTC）**：`2026-12-11T12:41:13.996090+00:00`
- **结论**：**PASS**（样本 n=34；若 n<100 记为阶段性/对抗性 dry-run PASS，长期生产需百级样本复验）
- **数据库**：`data/e1_adversarial.db`
- **Transcript**：`<USER_HOME>\.claude\projects\<workspace>\<session_id>.jsonl`
- **会话**：`cc:51504506-e34f-4f8f-876f-7b99a1157680`

## 核心指标（对齐 `20 §6`）

| 指标 | 实测值 | 通过门槛 | 状态 |
|---|---|---|---|
| 覆盖率 | 34/34 (100.00%) | ≥ 99% | OK |
| 重复投递 | 0 (0.00%) | ≈ 0 | OK |
| 入库延迟 p99（CC 派生延迟：`PreToolUse` vs Transcript） | p50=16.7 ms / p99=41.9 ms | < 200 ms | OK |
| 原文逐字节一致 | 34/34 (mismatch=0) | 100% | OK |
| 生命周期边界事件 | Stop=3, SubagentStart=1, SubagentStop=2, compaction=1, session_end=4, session_start=5 | 覆盖边界 | INFO |

## 按 `kind` 覆盖明细

| kind | 匹配 / 预期 |
|---|---|
| `compaction` | 1 / 1 |
| `message` | 8 / 8 |
| `prompt` | 3 / 3 |
| `tool_call` | 11 / 11 |
| `tool_result` | 11 / 11 |

## 对抗性靶点覆盖

- **失败工具调用（`PostToolUseFailure` → `tool_result` + `status='failed'`）**：`2/2`
- **中间过渡文本（`MessageDisplay`）**：`5/5`
- **压缩边界（`PreCompact`）**：`1/1`
- **来源归属分布（`meta.agent_type`）**：`{"main": 38, "Explore": 10, "subagent": 1}`

## 漏事件归因（按 `kind`）

无漏事件（`missing_by_kind = {}`）。

## `PreCompact` 阻断验证（`20 §2`）

- Daemon 不可达时 `scripts/cc_hook_bridge.py` 返回 `exit 2`：**PASS**

## 结论分级说明

- 本次记为 **E1 对抗性 dry-run PASS**（样本 n=34 覆盖主会话 + Explore 子代理，全部 4 个对抗靶点：工具失败 `2/2`、中间过渡文本 `5/5`、压缩 `1/1`、子代理 `Explore=10 / subagent=1`，逐字节一致 `34/34`，`PreToolUse` 派生延迟 p50=16.7ms / p99=41.9ms）。
- **红线验证结论**：Claude Code 2.1.332 的 `MessageDisplay` 与 `PostToolUseFailure` 均原生支持 HTTP 实时推送，中间文本无需退回压缩后抢救；因此满足进入 M1 的前置红线。
- 最终生产级 E1 PASS（统计上区分 ≥ 99% 与 94%）待日常使用积累百级以上样本后复跑 `scripts/reconcile_hooks.py` 确认。
