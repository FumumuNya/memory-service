"""Cold-start historical conversation importers (20-M0-INGEST.md §8).

Strict rules enforced:
  - 20 §8.1: Independent namespace (`gemini_app:<id>`, `deepseek_app:<id>`) + `meta.imported = True`
  - 20 §8.2: Original message timestamps ONLY — messages without original aware timestamps are dropped,
             NEVER backfilled with current time.
  - F1 / F2: Pure deterministic ingestion through SQLiteIngestor (zero LLM).
"""

from __future__ import annotations

import json
import sqlite3
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from memservice.ingest import SQLiteIngestor, parse_aware_iso8601


@dataclass
class ImportStats:
    source: str
    total_sessions: int = 0
    imported_sessions: int = 0
    dropped_sessions_no_ts: int = 0
    total_messages: int = 0
    inserted_events: int = 0
    duplicate_events: int = 0
    dropped_missing_ts: int = 0
    dropped_empty_content: int = 0
    earliest_ts: str | None = None
    latest_ts: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "total_sessions": self.total_sessions,
            "imported_sessions": self.imported_sessions,
            "dropped_sessions_no_ts": self.dropped_sessions_no_ts,
            "total_messages": self.total_messages,
            "inserted_events": self.inserted_events,
            "duplicate_events": self.duplicate_events,
            "dropped_missing_ts": self.dropped_missing_ts,
            "dropped_empty_content": self.dropped_empty_content,
            "earliest_ts": self.earliest_ts,
            "latest_ts": self.latest_ts,
        }


def _update_ts_bounds(stats: ImportStats, ts: str) -> None:
    dt = parse_aware_iso8601(ts)
    if stats.earliest_ts is None or dt < parse_aware_iso8601(stats.earliest_ts):
        stats.earliest_ts = ts
    if stats.latest_ts is None or dt > parse_aware_iso8601(stats.latest_ts):
        stats.latest_ts = ts


def import_gemini_json(
    conn: sqlite3.Connection,
    json_path: str | Path,
    *,
    limit_sessions: int | None = None,
) -> ImportStats:
    """Import Gemini App exported conversations JSON per 20 §8."""
    path = Path(json_path)
    data = json.loads(path.read_text(encoding="utf-8"))
    convs: list[dict[str, Any]] = data.get("conversations", [])
    if limit_sessions is not None:
        convs = convs[:limit_sessions]

    ingestor = SQLiteIngestor(conn)
    stats = ImportStats(source="gemini_app", total_sessions=len(convs))

    for conv in convs:
        conv_id = str(conv.get("id") or "").strip()
        if not conv_id:
            continue
        title = str(conv.get("title") or "")
        url = str(conv.get("url") or "")
        messages = conv.get("messages") or []
        session_id = f"gemini_app:{conv_id}"

        conv_imported_any = False
        conv_had_any_ts = False
        for idx, msg in enumerate(messages, start=1):
            stats.total_messages += 1
            raw_ts = msg.get("timestamp")
            if not isinstance(raw_ts, str) or not raw_ts.strip():
                stats.dropped_missing_ts += 1
                continue
            try:
                parse_aware_iso8601(raw_ts)
            except ValueError:
                stats.dropped_missing_ts += 1
                continue
            conv_had_any_ts = True

            content = msg.get("content")
            if not isinstance(content, str) or not content.strip():
                stats.dropped_empty_content += 1
                continue

            raw_role = str(msg.get("role") or "").lower()
            if raw_role == "user":
                role, kind = "user", "prompt"
            else:
                role, kind = "assistant", "message"

            before_cnt = conn.execute("SELECT count(*) FROM event_log").fetchone()[0]
            ingestor.on_hook(
                {
                    "hook_name": "ImportGemini",
                    "harness": "gemini_app",
                    "session_id": session_id,
                    "turn": idx,
                    "ts": raw_ts,
                    "role": role,
                    "kind": kind,
                    "workspace": None,
                    "raw": content,
                    "meta": {
                        "imported": True,
                        "source_file": path.name,
                        "title": title,
                        "url": url,
                        "agent_type": "main",
                    },
                },
                commit=False,
            )
            after_cnt = conn.execute("SELECT count(*) FROM event_log").fetchone()[0]
            if after_cnt > before_cnt:
                stats.inserted_events += 1
            else:
                stats.duplicate_events += 1
            _update_ts_bounds(stats, raw_ts)
            conv_imported_any = True

        if conv_imported_any:
            stats.imported_sessions += 1
        elif not conv_had_any_ts:
            stats.dropped_sessions_no_ts += 1

    conn.commit()
    return stats


def _extract_deepseek_message_text(msg: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """Extract verbatim text from DeepSeek fragments without mixing internal THINK or boilerplate."""
    role = str(msg.get("role") or "").upper()
    fragments = msg.get("fragments") or []
    text_parts: list[str] = []
    extra_meta: dict[str, Any] = {}
    search_queries: list[str] = []
    attached_files: list[str] = []
    thinking_chars = 0

    for frag in fragments:
        if not isinstance(frag, dict):
            continue
        ftype = str(frag.get("type") or "")
        if role == "USER":
            if ftype == "REQUEST" and isinstance(frag.get("content"), str):
                text_parts.append(frag["content"])
            elif ftype == "FILE" and isinstance(frag.get("files"), list):
                for fobj in frag["files"]:
                    if isinstance(fobj, dict) and fobj.get("file_name"):
                        attached_files.append(str(fobj["file_name"]))
        else:
            if ftype in ("RESPONSE", "TEMPLATE_RESPONSE") and isinstance(frag.get("content"), str):
                text_parts.append(frag["content"])
            elif ftype == "THINK" and isinstance(frag.get("content"), str):
                thinking_chars += len(frag["content"])
            elif ftype == "TOOL_SEARCH" and isinstance(frag.get("queries"), list):
                for q in frag["queries"]:
                    if isinstance(q, dict) and q.get("query"):
                        search_queries.append(str(q["query"]))
                    elif isinstance(q, str):
                        search_queries.append(q)

    if not text_parts and attached_files:
        text_parts.append("[files: " + ", ".join(attached_files) + "]")

    if thinking_chars > 0:
        extra_meta["has_thinking"] = True
        extra_meta["thinking_chars"] = thinking_chars
    if search_queries:
        extra_meta["search_queries"] = search_queries[:10]
    if attached_files:
        extra_meta["attached_files"] = attached_files

    return "\n\n".join(text_parts), extra_meta


def _active_branch_ids(messages: list[dict[str, Any]], current_message_id: Any) -> set[str]:
    """Walk parent_id chain from current_message_id to identify messages on the active branch."""
    by_id = {str(m.get("id")): m for m in messages if m.get("id") is not None}
    active: set[str] = set()
    cur = str(current_message_id) if current_message_id is not None else ""
    while cur and cur in by_id and cur not in active:
        active.add(cur)
        parent = by_id[cur].get("parent_id")
        cur = str(parent) if parent is not None else ""
    return active


def import_deepseek_zip(
    conn: sqlite3.Connection,
    zip_path: str | Path,
    *,
    limit_sessions: int | None = None,
) -> ImportStats:
    """Import DeepSeek exported ZIP archive (chat_sessions/*.json) per 20 §8."""
    path = Path(zip_path)
    ingestor = SQLiteIngestor(conn)

    with zipfile.ZipFile(path, "r") as zf:
        # Prefer chat_session_index.json ordering (most recent first) if present
        session_files: list[str] = []
        if "chat_session_index.json" in zf.namelist():
            index_rows = json.loads(zf.read("chat_session_index.json").decode("utf-8"))
            all_set = set(zf.namelist())
            for item in index_rows:
                candidate = f"chat_sessions/{item.get('id')}.json"
                if candidate in all_set:
                    session_files.append(candidate)
        if not session_files:
            session_files = sorted(
                n for n in zf.namelist() if n.startswith("chat_sessions/") and n.endswith(".json")
            )
        if limit_sessions is not None:
            session_files = session_files[:limit_sessions]

        stats = ImportStats(source="deepseek_app", total_sessions=len(session_files))

        for sf in session_files:
            sess = json.loads(zf.read(sf).decode("utf-8"))
            raw_sid = str(sess.get("id") or Path(sf).stem).strip()
            title = str(sess.get("title") or "")
            messages: list[dict[str, Any]] = sess.get("messages") or []
            active_ids = _active_branch_ids(messages, sess.get("current_message_id"))
            session_id = f"deepseek_app:{raw_sid}"

            sess_imported_any = False
            sess_had_any_ts = False
            for idx, msg in enumerate(messages, start=1):
                stats.total_messages += 1
                raw_ts = msg.get("inserted_at") or msg.get("timestamp")
                if not isinstance(raw_ts, str) or not raw_ts.strip():
                    stats.dropped_missing_ts += 1
                    continue
                try:
                    parse_aware_iso8601(raw_ts)
                except ValueError:
                    stats.dropped_missing_ts += 1
                    continue
                sess_had_any_ts = True

                content, extra_meta = _extract_deepseek_message_text(msg)
                if not content.strip():
                    stats.dropped_empty_content += 1
                    continue

                raw_role = str(msg.get("role") or "").upper()
                if raw_role == "USER":
                    role, kind = "user", "prompt"
                else:
                    role, kind = "assistant", "message"

                msg_id = msg.get("id")
                turn_val = int(msg_id) if isinstance(msg_id, int) else idx
                meta: dict[str, Any] = {
                    "imported": True,
                    "source_file": path.name,
                    "title": title,
                    "msg_id": msg_id,
                    "parent_id": msg.get("parent_id"),
                    "on_active_branch": str(msg_id) in active_ids if active_ids else True,
                    "agent_type": "main",
                    **extra_meta,
                }

                before_cnt = conn.execute("SELECT count(*) FROM event_log").fetchone()[0]
                ingestor.on_hook(
                    {
                        "hook_name": "ImportDeepSeek",
                        "harness": "deepseek_app",
                        "session_id": session_id,
                        "turn": turn_val,
                        "ts": raw_ts,
                        "role": role,
                        "kind": kind,
                        "workspace": None,
                        "raw": content,
                        "meta": meta,
                    },
                    commit=False,
                )
                after_cnt = conn.execute("SELECT count(*) FROM event_log").fetchone()[0]
                if after_cnt > before_cnt:
                    stats.inserted_events += 1
                else:
                    stats.duplicate_events += 1
                _update_ts_bounds(stats, raw_ts)
                sess_imported_any = True

            if sess_imported_any:
                stats.imported_sessions += 1
            elif not sess_had_any_ts:
                stats.dropped_sessions_no_ts += 1

    conn.commit()
    return stats
