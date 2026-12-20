"""Offline ops CLI for physical purge (20-M0-INGEST.md §1.2, 00-CONTRACT.md §5 & F13).

Never imported by service code. Requires PURGE_ENABLED != '0' and valid PURGE_AUTH_TOKEN.
# TODO(ask): 物理清除的审批人尚未定义 —— 见 QUESTIONS.md #2
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import sqlite3
import sys
import uuid
from datetime import datetime, timezone


def _write_audit(
    conn: sqlite3.Connection,
    *,
    trigger: str,
    scope: str,
    result: str,
    operator: str,
    detail: str = "",
) -> str:
    """Write a kind='audit' event containing trigger, scope, and result (00 §5)."""
    now_ts = datetime.now(timezone.utc).isoformat()
    nonce = uuid.uuid4().hex[:8]
    raw = f"audit:{trigger}:{scope}:{result}:{operator}:{now_ts}:{nonce}"
    ev_id = hashlib.sha256(f"ops|ops:purge|0|system|audit|{raw}".encode("utf-8")).hexdigest()[:32]
    raw_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    meta = json.dumps(
        {
            "trigger": trigger,
            "scope": scope,
            "result": result,
            "operator": operator,
            "detail": detail,
        },
        ensure_ascii=False,
    )
    conn.execute(
        "INSERT INTO event_log(event_id,harness,session_id,turn,ts,role,kind,raw,raw_hash,meta,ingest_lag_ms)"
        " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        (ev_id, "ops", "ops:purge", 0, now_ts, "system", "audit", raw, raw_hash, meta, 0),
    )
    return ev_id


def purge_event(
    db_path: str,
    event_id: str,
    *,
    provided_token: str,
    operator: str,
    trigger: str = "cli:ops_purge",
) -> int:
    """Execute physical purge with auth check, disable switch, full audit, and safe trigger restore."""
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON")
    try:
        if os.environ.get("PURGE_ENABLED", "1") == "0":
            _write_audit(
                conn,
                trigger=trigger,
                scope=f"event_id={event_id}",
                result="disabled",
                operator=operator,
                detail="PURGE_ENABLED=0",
            )
            conn.commit()
            print("ERROR: ops-purge is disabled via PURGE_ENABLED=0", file=sys.stderr)
            return 2

        expected_token = os.environ.get("PURGE_AUTH_TOKEN", "")
        if not expected_token or not provided_token or not hmac.compare_digest(provided_token, expected_token):
            _write_audit(
                conn,
                trigger=trigger,
                scope=f"event_id={event_id}",
                result="auth_failed",
                operator=operator,
            )
            conn.commit()
            print("ERROR: invalid or missing PURGE_AUTH_TOKEN", file=sys.stderr)
            return 3

        _write_audit(
            conn,
            trigger=trigger,
            scope=f"event_id={event_id}",
            result="started",
            operator=operator,
        )
        conn.commit()

        deleted = 0
        error_msg = ""
        try:
            conn.execute("DROP TRIGGER IF EXISTS ev_no_delete")
            cur = conn.execute("DELETE FROM event_log WHERE event_id = ?", (event_id,))
            deleted = cur.rowcount
            conn.commit()
        except sqlite3.DatabaseError as exc:
            conn.rollback()
            error_msg = str(exc)
        finally:
            conn.execute(
                "CREATE TRIGGER IF NOT EXISTS ev_no_delete BEFORE DELETE ON event_log "
                "BEGIN SELECT RAISE(ABORT, 'event_log is append-only'); END;"
            )
            conn.commit()

        if error_msg:
            _write_audit(
                conn,
                trigger=trigger,
                scope=f"event_id={event_id}",
                result="error",
                operator=operator,
                detail=error_msg,
            )
            conn.commit()
            print(f"ERROR: purge failed: {error_msg}", file=sys.stderr)
            return 1

        _write_audit(
            conn,
            trigger=trigger,
            scope=f"event_id={event_id}",
            result="purged" if deleted > 0 else "not_found",
            operator=operator,
            detail=f"deleted_rows={deleted}",
        )
        conn.commit()
        print(f"Purged event_id={event_id} (deleted_rows={deleted}) with audit trail.")
        return 0
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Offline physical purge for event_log")
    parser.add_argument("--db", required=True, help="SQLite DB path")
    parser.add_argument("--event-id", required=True, help="Target event_id to physically purge")
    parser.add_argument(
        "--token-env",
        default="PURGE_PROVIDED_TOKEN",
        help="Env var carrying the caller-supplied approval token (avoid passing secrets in argv)",
    )
    parser.add_argument("--operator", required=True, help="Operator identifier")
    args = parser.parse_args()

    provided_token = os.environ.get(args.token_env, "")
    rc = purge_event(
        args.db,
        args.event_id,
        provided_token=provided_token,
        operator=args.operator,
    )
    sys.exit(rc)


if __name__ == "__main__":
    main()
