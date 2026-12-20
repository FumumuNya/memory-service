"""M0 Ingestor: synchronous, zero-LLM hook ingestion into SQLite event_log."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from typing import Any

from memservice.adapters import adapt_claude_code_hook, is_claude_code_native_payload
from memservice.models import Event, VALID_KINDS, VALID_ROLES

HOOK_KIND_MAP: dict[str, tuple[str, str]] = {
    "UserPromptSubmit": ("prompt", "user"),
    "PreToolUse": ("tool_call", "assistant"),
    "PostToolUse": ("tool_result", "tool"),
    "PreCompact": ("compaction", "system"),
    "SessionStart": ("session_start", "system"),
    "SessionEnd": ("session_end", "system"),
}


def compute_event_id(
    harness: str,
    session_id: str,
    turn: int,
    role: str,
    kind: str,
    raw: str,
) -> str:
    """Deterministic event_id per 20-M0-INGEST.md §1.1."""
    material = f"{harness}|{session_id}|{turn}|{role}|{kind}|{raw}".encode("utf-8")
    return hashlib.sha256(material).hexdigest()[:32]


def parse_aware_iso8601(ts: str) -> datetime:
    """Parse an ISO8601 timestamp and enforce timezone awareness (00 §10)."""
    if not isinstance(ts, str) or not ts:
        raise ValueError("ts must be a non-empty ISO8601 string with timezone")
    dt = datetime.fromisoformat(ts)
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"ts must include timezone offset, got naive datetime: {ts!r}")
    return dt


def normalize_payload(payload: dict[str, Any], received_dt: datetime | None = None) -> Event:
    """Normalize a raw hook payload into a canonical Event without mutating `raw`.

    Per 00 §8, required identity fields (harness, session_id, turn, ts, raw) are not
    silently defaulted. Per 20 §3.1, unmapped `kind` falls back to `'message'`.
    """
    if not isinstance(payload, dict):
        raise ValueError("payload must be a dict")

    received = received_dt or datetime.now(timezone.utc)
    hook_name = str(payload.get("hook_name") or payload.get("hook_event_name") or "")

    harness = payload.get("harness")
    if not isinstance(harness, str) or not harness.strip():
        raise ValueError("harness is required")

    session_id = payload.get("session_id")
    if not isinstance(session_id, str) or not session_id:
        raise ValueError("session_id is required")

    if "turn" not in payload:
        raise ValueError("turn is required")
    turn_val = payload["turn"]
    if not isinstance(turn_val, int) or isinstance(turn_val, bool):
        raise ValueError("turn must be an integer")

    ts = payload.get("ts")
    event_dt = parse_aware_iso8601(ts)  # type: ignore[arg-type]

    mapped_kind, default_role = HOOK_KIND_MAP.get(hook_name, ("", ""))
    raw_kind = payload.get("kind") or mapped_kind
    kind = raw_kind if raw_kind in VALID_KINDS else "message"

    raw_role = payload.get("role") or default_role
    if not raw_role:
        raise ValueError("role is required when hook_name is unmapped")
    if raw_role not in VALID_ROLES:
        raise ValueError(f"invalid role: {raw_role!r}")
    role = raw_role

    raw = payload.get("raw")
    if not isinstance(raw, str):
        raise ValueError("raw must be a string")

    workspace = payload.get("workspace")
    if workspace is not None and not isinstance(workspace, str):
        raise ValueError("workspace must be a string or None")

    meta_in = payload.get("meta")
    if meta_in is None:
        meta: dict[str, Any] = {}
    elif isinstance(meta_in, dict):
        meta = dict(meta_in)
    else:
        raise ValueError("meta must be a dict or None")

    if "agent_type" in payload and "agent_type" not in meta:
        meta["agent_type"] = payload["agent_type"]

    raw_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    event_id = compute_event_id(harness, session_id, turn_val, role, kind, raw)
    lag_ms = max(0, int((received - event_dt).total_seconds() * 1000))

    return Event(
        event_id=event_id,
        harness=harness,
        session_id=session_id,
        turn=turn_val,
        ts=ts,  # type: ignore[arg-type]
        role=role,
        kind=kind,
        workspace=workspace,
        raw=raw,
        raw_hash=raw_hash,
        meta=meta,
        ingest_lag_ms=lag_ms,
    )


class SQLiteIngestor:
    """Synchronous, zero-LLM ingestor backed by SQLite."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn
        self._lock = threading.Lock()

    def _record_delivery(
        self,
        delivery_id: str,
        event_id: str | None,
        hook_name: str,
        received_ts: str,
        status: str,
        reason: str | None,
    ) -> None:
        """Append to hook_delivery without overwriting prior audit rows."""
        try:
            self._conn.execute(
                "INSERT INTO hook_delivery"
                "(delivery_id, event_id, hook_name, received_ts, status, reason)"
                " VALUES(?,?,?,?,?,?)",
                (delivery_id, event_id, hook_name, received_ts, status, reason),
            )
        except sqlite3.IntegrityError:
            retry_delivery_id = f"{delivery_id}#retry-{uuid.uuid4().hex[:8]}"
            retry_reason = (
                f"{reason}; reused delivery_id={delivery_id}"
                if reason
                else f"reused delivery_id={delivery_id}"
            )
            self._conn.execute(
                "INSERT INTO hook_delivery"
                "(delivery_id, event_id, hook_name, received_ts, status, reason)"
                " VALUES(?,?,?,?,?,?)",
                (retry_delivery_id, event_id, hook_name, received_ts, status, retry_reason),
            )

    def on_hook(self, payload: dict[str, Any], *, commit: bool = True) -> str:
        """Ingest one hook payload idempotently and record hook_delivery."""
        received_dt = datetime.now(timezone.utc)
        received_ts = received_dt.isoformat()
        delivery_id = (
            str(payload.get("delivery_id"))
            if isinstance(payload, dict) and payload.get("delivery_id")
            else str(uuid.uuid4())
        )
        hook_name = (
            str(payload.get("hook_name") or payload.get("hook_event_name") or "unknown")
            if isinstance(payload, dict)
            else "unknown"
        )

        with self._lock:
            try:
                effective_payload = (
                    adapt_claude_code_hook(payload, conn=self._conn, received_dt=received_dt)
                    if is_claude_code_native_payload(payload)
                    else payload
                )
                ev = normalize_payload(effective_payload, received_dt=received_dt)
            except Exception as exc:
                self._record_delivery(delivery_id, None, hook_name, received_ts, "rejected", str(exc))
                if commit:
                    self._conn.commit()
                raise

            meta_json = json.dumps(ev.meta, ensure_ascii=False)
            try:
                self._conn.execute(
                    "INSERT INTO event_log"
                    "(event_id, harness, session_id, turn, ts, role, kind, workspace, raw, raw_hash, meta, ingest_lag_ms)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        ev.event_id,
                        ev.harness,
                        ev.session_id,
                        ev.turn,
                        ev.ts,
                        ev.role,
                        ev.kind,
                        ev.workspace,
                        ev.raw,
                        ev.raw_hash,
                        meta_json,
                        ev.ingest_lag_ms,
                    ),
                )
                status = "ok"
                reason = None
                if ev.kind not in ("tombstone", "compaction"):
                    self._conn.execute(
                        "INSERT OR IGNORE INTO extraction_job"
                        "(event_id, stage, status, attempts, next_retry, last_error, created_ts, updated_ts)"
                        " VALUES(?, 'embed', 'pending', 0, NULL, NULL, ?, ?)",
                        (ev.event_id, received_ts, received_ts),
                    )
            except sqlite3.IntegrityError as exc:
                exists = self._conn.execute(
                    "SELECT 1 FROM event_log WHERE event_id = ?", (ev.event_id,)
                ).fetchone()
                if exists is None:
                    self._record_delivery(
                        delivery_id, ev.event_id, hook_name, received_ts, "rejected", str(exc)
                    )
                    if commit:
                        self._conn.commit()
                    raise
                status = "duplicate"
                reason = "duplicate event_id"

            self._record_delivery(delivery_id, ev.event_id, hook_name, received_ts, status, reason)
            if commit:
                self._conn.commit()

        return ev.event_id

    def write_tombstone(
        self,
        target_event_id: str,
        *,
        harness: str = "cc",
        session_id: str = "system:tombstone",
        turn: int = 0,
        reason: str = "user_delete",
    ) -> str:
        """Mask an event via tombstone without mutating or deleting event_log (20 §1.2)."""
        now_ts = datetime.now(timezone.utc).isoformat()
        return self.on_hook(
            {
                "hook_name": "Tombstone",
                "harness": harness,
                "session_id": session_id,
                "turn": turn,
                "ts": now_ts,
                "role": "system",
                "kind": "tombstone",
                "raw": f"tombstone:{target_event_id}",
                "meta": {"target_event_id": target_event_id, "reason": reason},
            }
        )
