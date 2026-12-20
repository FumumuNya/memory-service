"""M1 MCP Tool Surface aligned with 30-M1-RETRIEVAL.md §4 and 00-CONTRACT.md F4 / F11."""

from __future__ import annotations

import json
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from typing import Any

from memservice.coreline import normalize_condition_key
from memservice.ingest import SQLiteIngestor
from memservice.retrieval import Budget, SQLiteRetriever, Scope, estimate_tokens


class MemoryTools:
    """Closed-union tagged tool facade (all returns carry closed `kind`)."""

    def __init__(
        self,
        conn: sqlite3.Connection,
        ingestor: SQLiteIngestor | None = None,
        retriever: SQLiteRetriever | None = None,
    ) -> None:
        self._conn = conn
        self._ingestor = ingestor or SQLiteIngestor(conn)
        self._retriever = retriever or SQLiteRetriever(conn)

    def memory_recall(
        self,
        query: str,
        scope: dict[str, Any] | Scope | None = None,
        budget: dict[str, Any] | Budget | None = None,
    ) -> dict[str, Any]:
        """30 §4: memory_recall { query, scope?, budget? } -> { kind: 'hits', ... } | error."""
        try:
            if not isinstance(query, str) or not query.strip():
                return {
                    "kind": "error",
                    "code": "invalid_query",
                    "message": "query must be a non-empty string",
                    "retryable": False,
                }
            scope_obj = (
                scope
                if isinstance(scope, Scope)
                else Scope(**scope) if isinstance(scope, dict) else Scope()
            )
            budget_obj = (
                budget
                if isinstance(budget, Budget)
                else Budget(**budget) if isinstance(budget, dict) else Budget()
            )
            return self._retriever.recall(query, scope_obj, budget_obj)
        except Exception as exc:
            return {
                "kind": "error",
                "code": "recall_failed",
                "message": str(exc),
                "retryable": True,
            }

    def memory_current(
        self,
        subject: str,
        predicate: str,
        slot: str,
        condition: str | None = None,
    ) -> dict[str, Any]:
        """30 §4, F4, F11: Deterministic current value resolution.

        Never collapses multi-condition live claims into a single value (F4)
        and never takes max(valid_from) across different conditions (F11).
        When `condition` is explicitly provided, returns exact condition match
        or falls back to general (`condition_key == ''`).
        """
        try:
            # Join visible_event so claims backed by tombstoned events are invisible (10 §12)
            # Enforce BOTH valid_to IS NULL and invalidated_by IS NULL (40 §5.3)
            live_rows = self._conn.execute(
                "SELECT c.claim_id, c.object, c.condition, c.condition_key, c.confidence, c.valid_from "
                "FROM claim c "
                "JOIN visible_event v ON v.event_id = c.src_ev "
                "WHERE c.subject = ? AND c.predicate = ? AND c.slot = ? "
                "AND c.valid_to IS NULL AND c.invalidated_by IS NULL",
                (subject, predicate, slot),
            ).fetchall()

            if not live_rows:
                had_invalidated = self._conn.execute(
                    "SELECT 1 FROM claim c "
                    "JOIN visible_event v ON v.event_id = c.src_ev "
                    "WHERE c.subject = ? AND c.predicate = ? AND c.slot = ? "
                    "AND (c.valid_to IS NOT NULL OR c.invalidated_by IS NOT NULL) "
                    "LIMIT 1",
                    (subject, predicate, slot),
                ).fetchone()
                return {
                    "kind": "unknown",
                    "reason": "invalidated" if had_invalidated is not None else "no_live_claim",
                }

            # Group live claims by condition_key; sort chronologically within the SAME condition_key
            grouped: dict[str, list[sqlite3.Row]] = {}
            for r in live_rows:
                grouped.setdefault(r["condition_key"], []).append(r)

            by_cond: dict[str, sqlite3.Row] = {}
            for ck, rows_ck in grouped.items():
                rows_ck.sort(
                    key=lambda r: (datetime.fromisoformat(r["valid_from"]), r["claim_id"]),
                    reverse=True,
                )
                by_cond[ck] = rows_ck[0]

            if condition is not None:
                req_key = normalize_condition_key(condition)
                chosen = by_cond.get(req_key)
                if chosen is None and req_key != "":
                    # General fallback (40 §5.3 / CHANGES.md)
                    chosen = by_cond.get("")
                if chosen is None:
                    return {"kind": "unknown", "reason": "no_live_claim"}
                return {
                    "kind": "unique",
                    "value": chosen["object"],
                    "claim_id": chosen["claim_id"],
                    "confidence": float(chosen["confidence"]),
                    "valid_from": chosen["valid_from"],
                }

            # No explicit condition given:
            # If > 1 condition_key coexists (F4 / F11), MUST return branched — never pick latest!
            if len(by_cond) > 1:
                branches = [
                    {
                        "condition": row["condition"],
                        "value": row["object"],
                        "claim_id": row["claim_id"],
                        "confidence": float(row["confidence"]),
                    }
                    for _ck, row in sorted(
                        by_cond.items(),
                        key=lambda kv: (kv[1]["condition"] or "~", kv[1]["claim_id"]),
                    )
                ]
                return {
                    "kind": "branched",
                    "branches": branches,
                    "hint": "需按情境裁决，不得任选其一（请先向用户确认，或带显式 condition 重查）",
                }

            # Exactly one condition_key: deterministic latest valid_from if uniquely ordered,
            # else branched if simultaneous conflicting values share the exact same valid_from.
            only_ck = next(iter(grouped))
            rows_same_ck = grouped[only_ck]
            top_dt = datetime.fromisoformat(rows_same_ck[0]["valid_from"])
            top_tied = [r for r in rows_same_ck if datetime.fromisoformat(r["valid_from"]) == top_dt]
            distinct_top_vals = sorted({r["object"] for r in top_tied})
            if len(distinct_top_vals) > 1:
                branches = [
                    {
                        "condition": row["condition"],
                        "value": row["object"],
                        "claim_id": row["claim_id"],
                        "confidence": float(row["confidence"]),
                    }
                    for row in sorted(top_tied, key=lambda r: (r["condition"] or "~", r["claim_id"]))
                ]
                return {
                    "kind": "branched",
                    "branches": branches,
                    "hint": "同情境同时刻存在多条未裁决取值，请先向用户确认",
                }

            only = rows_same_ck[0]
            return {
                "kind": "unique",
                "value": only["object"],
                "claim_id": only["claim_id"],
                "confidence": float(only["confidence"]),
                "valid_from": only["valid_from"],
            }
        except Exception as exc:
            return {
                "kind": "error",
                "code": "current_failed",
                "message": str(exc),
                "retryable": True,
            }

    def memory_drill(
        self,
        *,
        anchor_id: str | None = None,
        ev_ids: list[str] | None = None,
        budget: int | None = None,
    ) -> dict[str, Any]:
        """30 §4: memory_drill { anchor_id?, ev_ids?, budget? } -> { kind: 'raw', events, truncated }."""
        try:
            target_ids: list[str] = []
            if ev_ids:
                target_ids.extend(ev_ids)
            elif anchor_id:
                cn = self._conn.execute(
                    "SELECT first_seen_ev, turns FROM core_node WHERE node_id = ?", (anchor_id,)
                ).fetchone()
                if cn is not None:
                    target_ids.append(cn["first_seen_ev"])
                    if cn["turns"]:
                        for t in json.loads(cn["turns"]):
                            if isinstance(t, dict) and t.get("ev"):
                                target_ids.append(t["ev"])
                for s in self._conn.execute(
                    "SELECT ptr_events FROM satellite WHERE anchor_id = ? ORDER BY span_start_ts ASC",
                    (anchor_id,),
                ).fetchall():
                    for eid in json.loads(s["ptr_events"]):
                        target_ids.append(eid)
                for c in self._conn.execute(
                    "SELECT src_ev FROM claim WHERE anchor_id = ?", (anchor_id,)
                ).fetchall():
                    target_ids.append(c["src_ev"])

            # Deduplicate preserving order
            deduped = list(dict.fromkeys(target_ids))
            if not deduped:
                return {"kind": "raw", "events": [], "truncated": False}

            ph = ",".join("?" for _ in deduped)
            rows = self._conn.execute(
                f"SELECT event_id, ts, raw FROM visible_event WHERE event_id IN ({ph}) ORDER BY seq ASC",
                deduped,
            ).fetchall()

            events: list[dict[str, Any]] = []
            used_tokens = 0
            truncated = False
            for r in rows:
                tok = estimate_tokens(r["raw"])
                if budget is not None and used_tokens + tok > budget:
                    truncated = True
                    break
                used_tokens += tok
                events.append({"ev_id": r["event_id"], "ts": r["ts"], "raw": r["raw"]})

            return {"kind": "raw", "events": events, "truncated": truncated}
        except Exception as exc:
            return {
                "kind": "error",
                "code": "drill_failed",
                "message": str(exc),
                "retryable": True,
            }

    def memory_open_loops(
        self,
        scope: dict[str, Any] | Scope | None = None,
        *,
        stale_days: int = 14,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """30 §4: memory_open_loops { scope? } -> { kind: 'loops', loops }."""
        try:
            ref_now = now or datetime.now(timezone.utc)
            cutoff = ref_now - timedelta(days=stale_days)
            workspace = (
                scope.workspace
                if isinstance(scope, Scope)
                else scope.get("workspace") if isinstance(scope, dict) else None
            )

            if workspace is not None:
                rows = self._conn.execute(
                    "SELECT l.loop_id, l.node_id, l.text, l.last_seen_ts "
                    "FROM open_loop l "
                    "JOIN core_node n ON n.node_id = l.node_id "
                    "JOIN visible_event v ON v.event_id = n.first_seen_ev "
                    "WHERE l.closed_ts IS NULL AND l.state != 'closed' AND v.workspace = ? "
                    "ORDER BY l.last_seen_ts DESC, l.loop_id ASC",
                    (workspace,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT l.loop_id, l.node_id, l.text, l.last_seen_ts "
                    "FROM open_loop l "
                    "JOIN core_node n ON n.node_id = l.node_id "
                    "JOIN visible_event v ON v.event_id = n.first_seen_ev "
                    "WHERE l.closed_ts IS NULL AND l.state != 'closed' "
                    "ORDER BY l.last_seen_ts DESC, l.loop_id ASC"
                ).fetchall()

            loops = []
            for r in rows:
                last_dt = datetime.fromisoformat(r["last_seen_ts"])
                loops.append(
                    {
                        "loop_id": r["loop_id"],
                        "anchor_id": r["node_id"],
                        "text": r["text"],
                        "last_ts": r["last_seen_ts"],
                        "stale": last_dt < cutoff,
                    }
                )
            return {"kind": "loops", "loops": loops}
        except Exception as exc:
            return {
                "kind": "error",
                "code": "open_loops_failed",
                "message": str(exc),
                "retryable": True,
            }

    def memory_note(
        self,
        text: str,
        *,
        anchor_id: str | None = None,
        harness: str = "cc",
        session_id: str = "cc:note",
        workspace: str | None = None,
    ) -> dict[str, Any]:
        """30 §4: Write a kind='note' event through normal M0 ingest (never mutates core_node/claim directly)."""
        try:
            if not isinstance(text, str) or not text.strip():
                return {
                    "kind": "error",
                    "code": "invalid_note",
                    "message": "text must be a non-empty string",
                    "retryable": False,
                }
            turn_row = self._conn.execute(
                "SELECT COALESCE(MAX(turn), 0) + 1 FROM event_log WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            turn = int(turn_row[0])
            now_ts = datetime.now(timezone.utc).isoformat()
            meta: dict[str, Any] = {"agent_type": "main"}
            if anchor_id is not None:
                meta["anchor_id"] = anchor_id

            ev_id = self._ingestor.on_hook(
                {
                    "hook_name": "MemoryNote",
                    "harness": harness,
                    "session_id": session_id,
                    "turn": turn,
                    "ts": now_ts,
                    "role": "user",
                    "kind": "note",
                    "workspace": workspace,
                    "raw": text,
                    "meta": meta,
                }
            )
            # Embedding is enqueued asynchronously via extraction_job(stage='embed') by on_hook
            return {"kind": "written", "ev_id": ev_id, "anchor_id": anchor_id}
        except Exception as exc:
            return {
                "kind": "error",
                "code": "note_failed",
                "message": str(exc),
                "retryable": True,
            }
