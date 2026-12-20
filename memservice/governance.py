"""M4 Governance interface stubs (60-M4-GOVERNANCE.md §6 — NOT IMPLEMENTED before E2).

Per 60 §1 & §6:
  - Do NOT create snapshot / seal / migration_log tables or reserve columns.
  - All 6 governance operations MUST raise GovernanceUnavailable("M4") with zero business logic.
"""

from __future__ import annotations

from typing import Protocol

from memservice.retrieval import Scope


class GovernanceUnavailable(NotImplementedError):
    """M4 之前的所有治理操作都必须抛这个，且不得被 except 吞掉。"""


class Governance(Protocol):
    def snapshot(self, scope: Scope) -> str:
        raise GovernanceUnavailable("M4")

    def seal(self, subtree_node_id: str, reason: str) -> str:
        raise GovernanceUnavailable("M4")

    def shadow_eval(self, a: str, b: str, queries: list[str]) -> dict:
        raise GovernanceUnavailable("M4")

    def rollback(self, snapshot_id: str) -> dict:
        raise GovernanceUnavailable("M4")

    def revive(self, seal_id: str) -> list[str]:
        raise GovernanceUnavailable("M4")

    def migrations(self, node_id: str) -> list[dict]:
        raise GovernanceUnavailable("M4")


class GovernanceStub:
    """Default pre-M4 stub enforcing fail-fast GovernanceUnavailable on every call."""

    def snapshot(self, scope: Scope) -> str:
        raise GovernanceUnavailable("M4")

    def seal(self, subtree_node_id: str, reason: str) -> str:
        raise GovernanceUnavailable("M4")

    def shadow_eval(self, a: str, b: str, queries: list[str]) -> dict:
        raise GovernanceUnavailable("M4")

    def rollback(self, snapshot_id: str) -> dict:
        raise GovernanceUnavailable("M4")

    def revive(self, seal_id: str) -> list[str]:
        raise GovernanceUnavailable("M4")

    def migrations(self, node_id: str) -> list[dict]:
        raise GovernanceUnavailable("M4")


# TODO(ask): M4 回滚的审批人尚未定义 —— 见 QUESTIONS.md #4

# Declarative pre-work decision gates from 60 §5 (NOT runtime switches)
KILL_SWITCH_GATES: dict[str, dict[str, str]] = {
    "K1": {
        "condition": "hooks 覆盖率 < 95%",
        "action": "停止一切后续工作，修采集",
    },
    "K2": {
        "condition": "情境分叉占比 < 10%",
        "action": "关闭 M4（6 个函数永久保持 raise GovernanceUnavailable，不建表，规则升级仅写 event_log audit）",
    },
    "K3": {
        "condition": "复现率 < 80%",
        "action": "指针链断了，回查 event_log 写入是否完整",
    },
    "K4": {
        "condition": "单位事件成本超预算 2 倍",
        "action": "回退到更粗的抽取粒度",
    },
}
