"""Harness adapters mapping native hook payloads into canonical M0 event payloads (20 §3).

Pure deterministic transformation — zero LLM, zero network calls (F1 / I4).
"""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from typing import Any


def is_claude_code_native_payload(payload: dict[str, Any]) -> bool:
    """Detect a native Claude Code hook payload (has hook_event_name without canonical raw/harness)."""
    return (
        isinstance(payload, dict)
        and isinstance(payload.get("hook_event_name"), str)
        and "raw" not in payload
        and "harness" not in payload
    )


def _resolve_cc_turn(
    conn: sqlite3.Connection | None,
    session_id: str,
    hook_event_name: str,
    prompt_id: str | None,
) -> int:
    """Deterministically assign turn index per prompt_id within a session so retries are idempotent."""
    if hook_event_name == "SessionStart" and not prompt_id:
        if conn is None:
            return 0
        max_row = conn.execute(
            "SELECT COALESCE(MAX(turn), 0) FROM event_log WHERE session_id = ?",
            (session_id,),
        ).fetchone()
        return int(max_row[0])
    if conn is None:
        return 1 if prompt_id else 0

    if prompt_id:
        row = conn.execute(
            "SELECT turn FROM event_log "
            "WHERE session_id = ? AND json_extract(meta, '$.prompt_id') = ? "
            "ORDER BY seq ASC LIMIT 1",
            (session_id, prompt_id),
        ).fetchone()
        if row is not None:
            return int(row[0])
        max_row = conn.execute(
            "SELECT COALESCE(MAX(turn), 0) FROM event_log WHERE session_id = ?",
            (session_id,),
        ).fetchone()
        return int(max_row[0]) + 1

    max_row = conn.execute(
        "SELECT COALESCE(MAX(turn), 0) FROM event_log WHERE session_id = ?",
        (session_id,),
    ).fetchone()
    return int(max_row[0])


def adapt_claude_code_hook(
    payload: dict[str, Any],
    *,
    conn: sqlite3.Connection | None = None,
    received_dt: datetime | None = None,
) -> dict[str, Any]:
    """Convert a native Claude Code hook payload into a canonical M0 ingest payload."""
    if not isinstance(payload, dict):
        raise ValueError("Claude Code hook payload must be a dict")

    hook_event = payload.get("hook_event_name")
    if not isinstance(hook_event, str) or not hook_event:
        raise ValueError("hook_event_name is required")

    raw_sid = payload.get("session_id")
    if not isinstance(raw_sid, str) or not raw_sid:
        raise ValueError("session_id is required")
    session_id = raw_sid if raw_sid.startswith("cc:") else f"cc:{raw_sid}"

    received = received_dt or datetime.now(timezone.utc)
    ts = payload.get("ts")
    ts_source = "harness"
    if not ts:
        # Claude Code HTTP/command hooks omit a timestamp field; stamp UTC receive time.
        ts = received.isoformat()
        ts_source = "daemon_receive_utc"

    prompt_id = payload.get("prompt_id") if isinstance(payload.get("prompt_id"), str) else None
    turn = (
        payload["turn"]
        if isinstance(payload.get("turn"), int) and not isinstance(payload.get("turn"), bool)
        else _resolve_cc_turn(conn, session_id, hook_event, prompt_id)
    )

    workspace = payload.get("cwd") if isinstance(payload.get("cwd"), str) else None
    agent_type = payload.get("agent_type")
    if not isinstance(agent_type, str) or not agent_type:
        agent_type = "subagent" if payload.get("agent_id") else "main"

    meta: dict[str, Any] = {
        "hook_event_name": hook_event,
        "agent_type": agent_type,
        "ts_source": ts_source,
    }
    if prompt_id:
        meta["prompt_id"] = prompt_id
    if isinstance(payload.get("transcript_path"), str):
        meta["transcript_path"] = payload["transcript_path"]
    if isinstance(payload.get("permission_mode"), str):
        meta["permission_mode"] = payload["permission_mode"]
    if isinstance(payload.get("agent_id"), str):
        meta["agent_id"] = payload["agent_id"]

    if hook_event == "UserPromptSubmit":
        role = "user"
        kind = "prompt"
        prompt_text = payload.get("prompt")
        if not isinstance(prompt_text, str):
            raise ValueError("UserPromptSubmit requires string 'prompt'")
        raw = prompt_text
    elif hook_event == "MessageDisplay":
        # Captures BOTH intermediate prose before tool calls AND final turn text verbatim.
        role = "assistant"
        kind = "message"
        delta = payload.get("delta")
        if not isinstance(delta, str):
            raise ValueError("MessageDisplay requires string 'delta'")
        raw = delta
        if isinstance(payload.get("message_id"), str):
            meta["message_id"] = payload["message_id"]
        if isinstance(payload.get("turn_id"), str):
            meta["turn_id"] = payload["turn_id"]
        if "index" in payload:
            meta["chunk_index"] = payload["index"]
        if "final" in payload:
            meta["final"] = bool(payload["final"])
    elif hook_event == "PreToolUse":
        role = "assistant"
        kind = "tool_call"
        tool_name = payload.get("tool_name", "")
        tool_use_id = payload.get("tool_use_id", "")
        tool_input = payload.get("tool_input")
        meta["tool_name"] = tool_name
        meta["tool_use_id"] = tool_use_id
        raw = json.dumps(
            {
                "tool_use_id": tool_use_id,
                "tool_name": tool_name,
                "tool_input": tool_input,
            },
            ensure_ascii=False,
            sort_keys=True,
        )
    elif hook_event == "PostToolUse":
        role = "tool"
        kind = "tool_result"
        tool_name = payload.get("tool_name", "")
        tool_use_id = payload.get("tool_use_id", "")
        tool_response = payload.get("tool_response")
        meta["tool_name"] = tool_name
        meta["tool_use_id"] = tool_use_id
        meta["status"] = "ok"
        if "duration_ms" in payload:
            meta["duration_ms"] = payload["duration_ms"]
        raw = json.dumps(
            {
                "tool_use_id": tool_use_id,
                "tool_name": tool_name,
                "status": "ok",
                "tool_response": tool_response,
            },
            ensure_ascii=False,
            sort_keys=True,
        )
    elif hook_event == "PostToolUseFailure":
        role = "tool"
        kind = "tool_result"
        tool_name = payload.get("tool_name", "")
        tool_use_id = payload.get("tool_use_id", "")
        error_text = payload.get("error", "")
        is_interrupt = bool(payload.get("is_interrupt", False))
        meta["tool_name"] = tool_name
        meta["tool_use_id"] = tool_use_id
        meta["status"] = "failed"
        meta["is_interrupt"] = is_interrupt
        if "duration_ms" in payload:
            meta["duration_ms"] = payload["duration_ms"]
        raw = json.dumps(
            {
                "tool_use_id": tool_use_id,
                "tool_name": tool_name,
                "status": "failed",
                "error": error_text,
                "is_interrupt": is_interrupt,
            },
            ensure_ascii=False,
            sort_keys=True,
        )
    elif hook_event == "Stop":
        # Turn-end checkpoint (MessageDisplay carries verbatim assistant text).
        role = "system"
        kind = "note"
        msg = payload.get("last_assistant_message")
        raw = msg if isinstance(msg, str) else ""
        if "stop_hook_active" in payload:
            meta["stop_hook_active"] = bool(payload["stop_hook_active"])
    elif hook_event == "PreCompact":
        role = "system"
        kind = "compaction"
        if "trigger" in payload:
            meta["compaction_strategy"] = payload["trigger"]
        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    elif hook_event == "SessionStart":
        role = "system"
        kind = "session_start"
        if "source" in payload:
            meta["source"] = payload["source"]
        raw = json.dumps(
            {"session_id": raw_sid, "source": payload.get("source")},
            ensure_ascii=False,
            sort_keys=True,
        )
    elif hook_event == "SessionEnd":
        role = "system"
        kind = "session_end"
        if "reason" in payload:
            meta["reason"] = payload["reason"]
        raw = json.dumps(
            {"session_id": raw_sid, "reason": payload.get("reason")},
            ensure_ascii=False,
            sort_keys=True,
        )
    elif hook_event in ("SubagentStart", "SubagentStop"):
        role = "system"
        kind = "note"
        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    else:
        # 20 §3.1: Unmapped hook event -> kind='message', never drop.
        role = "system"
        kind = "message"
        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True)

    canonical: dict[str, Any] = {
        "hook_name": hook_event,
        "harness": "cc",
        "session_id": session_id,
        "turn": turn,
        "ts": ts,
        "role": role,
        "kind": kind,
        "workspace": workspace,
        "raw": raw,
        "meta": meta,
    }
    if "delivery_id" in payload:
        canonical["delivery_id"] = payload["delivery_id"]
    return canonical
