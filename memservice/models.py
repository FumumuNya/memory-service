"""Core types and protocols aligned with 00-CONTRACT.md §9."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal, Protocol, TypedDict


VALID_ROLES = frozenset({"user", "assistant", "tool", "system"})
VALID_KINDS = frozenset(
    {
        "prompt",
        "message",
        "tool_call",
        "tool_result",
        "note",
        "audit",
        "tombstone",
        "compaction",
        "session_start",
        "session_end",
    }
)


@dataclass(frozen=True)
class Event:
    event_id: str
    harness: str
    session_id: str
    turn: int
    ts: str
    role: str
    kind: str
    raw: str
    raw_hash: str
    workspace: str | None = None
    meta: dict[str, Any] = field(default_factory=dict)
    ingest_lag_ms: int | None = None


@dataclass(frozen=True)
class Hit:
    snippet: str
    anchor_id: str | None
    ev_ids: list[str]
    ts: str
    confidence: float
    tokens: int


ProbeMode = Literal[
    "tag_plus_gist",
    "tag_only_embed_timeout",
    "tag_only_budget_exceeded",
]
SuggestionReason = Literal["open_loop", "stale_node"]


@dataclass(frozen=True)
class Suggestion(Hit):
    """50-M3-PROACTIVE.md §2.1: Suggestion IS a Hit with provenance + reason + rendered narrative."""

    reason: SuggestionReason = "open_loop"
    loop_id: str | None = None
    probe_mode: ProbeMode = "tag_plus_gist"
    rendered: str = ""
    mention_id: str | None = None
    relative_time: str = ""
    score: float = 0.0


class Unique(TypedDict):
    kind: Literal["unique"]
    value: str
    claim_id: str


class Branch(TypedDict):
    condition: str | None
    value: str
    claim_id: str
    confidence: float


class Branched(TypedDict):
    kind: Literal["branched"]
    branches: list[Branch]
    hint: str


class Unknown(TypedDict):
    kind: Literal["unknown"]
    reason: Literal["no_live_claim", "invalidated"]


class ToolError(TypedDict):
    kind: Literal["error"]
    code: str
    message: str
    retryable: bool


CurrentResult = Unique | Branched | Unknown | ToolError


class Ingestor(Protocol):
    def on_hook(self, payload: dict[str, Any]) -> str:
        """Synchronous, no LLM. Returns event_id; duplicate returns existing event_id."""
        ...


class Renderer(Protocol):
    def render(self, hit: Hit) -> str:
        """Render by confidence tier. Must not accept bare str (F5)."""
        ...


class Prober(Protocol):
    def probe(self, turn_ctx: str) -> Suggestion | None:
        """Tag inverted + open_loop + gist dot product (NO ANN — F8), 250ms budget."""
        ...
