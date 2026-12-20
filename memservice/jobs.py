"""Async job queue & retry/dead-letter engine (10 §9, 40 §3.2, F7).

Handles `embed` (M1 vector backfill off the query path) as well as M2 stages
(`route`, `claim`, `satellite_summary`) with atomic claiming, exponential backoff,
and mandatory dead-letter alerting (never silent drop — F7).
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

import numpy as np

MAX_ATTEMPTS = 5
BACKOFF_MINUTES: tuple[int, ...] = (1, 5, 30, 120, 360)
MAX_BATCH_CLAIM = 50


def _utc_iso(dt: datetime | None = None) -> str:
    """Normalize timestamp to UTC ISO8601 so SQLite string comparisons are chronologically exact."""
    ref = dt or datetime.now(timezone.utc)
    if ref.tzinfo is None or ref.utcoffset() is None:
        raise ValueError("datetime must be timezone-aware")
    return ref.astimezone(timezone.utc).isoformat()


def enqueue_job(
    conn: sqlite3.Connection,
    event_id: str,
    stage: str,
    *,
    now: datetime | None = None,
) -> bool:
    """Idempotently enqueue an extraction/embed job for (event_id, stage)."""
    ts = _utc_iso(now)
    cur = conn.execute(
        "INSERT OR IGNORE INTO extraction_job"
        "(event_id, stage, status, attempts, next_retry, last_error, created_ts, updated_ts)"
        " VALUES(?, ?, 'pending', 0, NULL, NULL, ?, ?)",
        (event_id, stage, ts, ts),
    )
    conn.commit()
    return cur.rowcount > 0


def enqueue_missing_embed_jobs(
    conn: sqlite3.Connection,
    *,
    now: datetime | None = None,
) -> int:
    """Backfill pending 'embed' jobs for visible events not yet in event_vec."""
    ts = _utc_iso(now)
    rows = conn.execute(
        "SELECT v.event_id FROM visible_event v "
        "LEFT JOIN event_vec ev ON ev.event_id = v.event_id "
        "WHERE ev.event_id IS NULL AND v.kind NOT IN ('tombstone', 'compaction')"
    ).fetchall()
    added = 0
    for r in rows:
        cur = conn.execute(
            "INSERT OR IGNORE INTO extraction_job"
            "(event_id, stage, status, attempts, next_retry, last_error, created_ts, updated_ts)"
            " VALUES(?, 'embed', 'pending', 0, NULL, NULL, ?, ?)",
            (r[0], ts, ts),
        )
        added += cur.rowcount
    conn.commit()
    return added


def claim_job(
    conn: sqlite3.Connection,
    event_id: str,
    stage: str,
    *,
    now: datetime | None = None,
) -> bool:
    """Atomically claim one pending due job (40 §3.2). Returns False if already claimed."""
    ts = _utc_iso(now)
    cur = conn.execute(
        "UPDATE extraction_job "
        "SET status = 'running', attempts = attempts + 1, updated_ts = ? "
        "WHERE event_id = ? AND stage = ? AND status = 'pending' "
        "AND (next_retry IS NULL OR next_retry <= ?)",
        (ts, event_id, stage, ts),
    )
    conn.commit()
    return cur.rowcount == 1


def claim_due_jobs(
    conn: sqlite3.Connection,
    stage: str,
    *,
    limit: int = MAX_BATCH_CLAIM,
    now: datetime | None = None,
) -> list[str]:
    """Atomically claim up to `min(limit, 50)` due pending jobs for `stage`."""
    ref = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    ts = ref.isoformat()
    capped = max(1, min(limit, MAX_BATCH_CLAIM))
    candidates = conn.execute(
        "SELECT event_id FROM extraction_job "
        "WHERE stage = ? AND status = 'pending' "
        "AND (next_retry IS NULL OR next_retry <= ?) "
        "ORDER BY created_ts ASC, event_id ASC LIMIT ?",
        (stage, ts, capped),
    ).fetchall()

    claimed: list[str] = []
    for row in candidates:
        eid = row[0]
        if claim_job(conn, eid, stage, now=ref):
            claimed.append(eid)
    return claimed


def complete_job(
    conn: sqlite3.Connection,
    event_id: str,
    stage: str,
    *,
    now: datetime | None = None,
) -> None:
    """Mark a running job as done."""
    ts = _utc_iso(now)
    conn.execute(
        "UPDATE extraction_job SET status = 'done', last_error = NULL, next_retry = NULL, updated_ts = ? "
        "WHERE event_id = ? AND stage = ?",
        (ts, event_id, stage),
    )
    conn.commit()


def defer_job(
    conn: sqlite3.Connection,
    event_id: str,
    stage: str,
    reason: str,
    *,
    retry_after_minutes: int = 60,
    now: datetime | None = None,
) -> None:
    """Defer a job due to quota/429 without counting against retry attempts (prevents false dead-lettering)."""
    ref = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    ts = ref.isoformat()
    next_retry = (ref + timedelta(minutes=max(1, int(retry_after_minutes)))).isoformat()
    conn.execute(
        "UPDATE extraction_job "
        "SET status = 'deferred', "
        "    attempts = CASE WHEN status = 'running' AND attempts > 0 THEN attempts - 1 ELSE attempts END, "
        "    next_retry = ?, "
        "    last_error = ?, "
        "    updated_ts = ? "
        "WHERE event_id = ? AND stage = ?",
        (next_retry, f"quota_deferred: {reason}", ts, event_id, stage),
    )
    conn.commit()


def resume_deferred_jobs(
    conn: sqlite3.Connection,
    stage: str | None = None,
    *,
    force: bool = False,
    now: datetime | None = None,
) -> int:
    """Move due 'deferred' jobs back to 'pending' once quota recovers."""
    ref = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    ts = ref.isoformat()
    if stage is not None:
        if force:
            cur = conn.execute(
                "UPDATE extraction_job SET status = 'pending', next_retry = NULL, updated_ts = ? "
                "WHERE stage = ? AND status = 'deferred'",
                (ts, stage),
            )
        else:
            cur = conn.execute(
                "UPDATE extraction_job SET status = 'pending', next_retry = NULL, updated_ts = ? "
                "WHERE stage = ? AND status = 'deferred' AND (next_retry IS NULL OR next_retry <= ?)",
                (ts, stage, ts),
            )
    else:
        if force:
            cur = conn.execute(
                "UPDATE extraction_job SET status = 'pending', next_retry = NULL, updated_ts = ? "
                "WHERE status = 'deferred'",
                (ts,),
            )
        else:
            cur = conn.execute(
                "UPDATE extraction_job SET status = 'pending', next_retry = NULL, updated_ts = ? "
                "WHERE status = 'deferred' AND (next_retry IS NULL OR next_retry <= ?)",
                (ts, ts),
            )
    conn.commit()
    return cur.rowcount


def _emit_dead_letter_alert(
    conn: sqlite3.Connection,
    event_id: str,
    stage: str,
    attempts: int,
    error: str,
    *,
    now: datetime,
) -> str:
    """Write a kind='audit' alert event when a job hits status='dead' (F7)."""
    ts = now.isoformat()
    nonce = uuid.uuid4().hex[:8]
    raw = f"alert:extraction_job_dead:{stage}:{event_id}:attempts={attempts}:{error}:{nonce}"
    ev_id = hashlib.sha256(f"system|system:jobs|0|system|audit|{raw}".encode("utf-8")).hexdigest()[:32]
    raw_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    meta = json.dumps(
        {
            "alert": "extraction_job_dead",
            "target_event_id": event_id,
            "stage": stage,
            "attempts": attempts,
            "last_error": error,
        },
        ensure_ascii=False,
    )
    conn.execute(
        "INSERT INTO event_log"
        "(event_id, harness, session_id, turn, ts, role, kind, raw, raw_hash, meta, ingest_lag_ms)"
        " VALUES(?, 'system', 'system:jobs', 0, ?, 'system', 'audit', ?, ?, ?, 0)",
        (ev_id, ts, raw, raw_hash, meta),
    )
    return ev_id


def fail_job(
    conn: sqlite3.Connection,
    event_id: str,
    stage: str,
    error: str,
    *,
    now: datetime | None = None,
) -> str:
    """Record job failure: schedule backoff retry if attempts < 5, else mark 'dead' + emit alert (F7)."""
    ref = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    ts = ref.isoformat()
    row = conn.execute(
        "SELECT attempts FROM extraction_job WHERE event_id = ? AND stage = ?",
        (event_id, stage),
    ).fetchone()
    attempts = int(row[0]) if row is not None else MAX_ATTEMPTS

    if attempts >= MAX_ATTEMPTS:
        conn.execute(
            "UPDATE extraction_job SET status = 'dead', next_retry = NULL, last_error = ?, updated_ts = ? "
            "WHERE event_id = ? AND stage = ?",
            (error, ts, event_id, stage),
        )
        _emit_dead_letter_alert(conn, event_id, stage, attempts, error, now=ref)
        conn.commit()
        return "dead"

    delay_min = BACKOFF_MINUTES[min(attempts - 1, len(BACKOFF_MINUTES) - 1)]
    next_retry = (ref + timedelta(minutes=delay_min)).isoformat()
    conn.execute(
        "UPDATE extraction_job SET status = 'pending', next_retry = ?, last_error = ?, updated_ts = ? "
        "WHERE event_id = ? AND stage = ?",
        (next_retry, error, ts, event_id, stage),
    )
    conn.commit()
    return "pending"


def run_stage_jobs(
    conn: sqlite3.Connection,
    stage: str,
    handler: Callable[[sqlite3.Row], None],
    *,
    limit: int = MAX_BATCH_CLAIM,
    now: datetime | None = None,
) -> dict[str, int]:
    """Generic per-stage runner: each job executes in its own transaction boundary (40 §3.2)."""
    ref = now or datetime.now(timezone.utc)
    claimed = claim_due_jobs(conn, stage, limit=limit, now=ref)
    done = 0
    retried = 0
    dead = 0
    skipped = 0

    for eid in claimed:
        ev_row = conn.execute(
            "SELECT * FROM visible_event WHERE event_id = ?", (eid,)
        ).fetchone()
        if ev_row is None:
            # Event was tombstoned after enqueue; do not extract tombstoned data (40 §1)
            complete_job(conn, eid, stage, now=ref)
            skipped += 1
            continue
        try:
            handler(ev_row)
            complete_job(conn, eid, stage, now=ref)
            done += 1
        except Exception as exc:
            conn.rollback()
            new_status = fail_job(conn, eid, stage, str(exc), now=ref)
            if new_status == "dead":
                dead += 1
            else:
                retried += 1

    return {"claimed": len(claimed), "done": done, "retried": retried, "dead": dead, "skipped": skipped}


def run_embed_jobs(
    conn: sqlite3.Connection,
    embedder: Any = None,
    *,
    limit: int = MAX_BATCH_CLAIM,
    now: datetime | None = None,
) -> dict[str, int]:
    """Process due 'embed' jobs asynchronously in batches, keeping the query path pure read-only."""
    ref = now or datetime.now(timezone.utc)
    claimed = claim_due_jobs(conn, "embed", limit=limit, now=ref)
    if not claimed:
        return {"claimed": 0, "done": 0, "retried": 0, "dead": 0, "skipped": 0}

    if embedder is None:
        from memservice.embeddings import get_default_embedder

        embedder = get_default_embedder()

    visible_rows: list[sqlite3.Row] = []
    skipped = 0
    for eid in claimed:
        row = conn.execute(
            "SELECT event_id, raw, ts FROM visible_event WHERE event_id = ?", (eid,)
        ).fetchone()
        if row is None:
            complete_job(conn, eid, "embed", now=ref)
            skipped += 1
        else:
            visible_rows.append(row)

    if not visible_rows:
        return {"claimed": len(claimed), "done": 0, "retried": 0, "dead": 0, "skipped": skipped}

    done = 0
    retried = 0
    dead = 0
    completed_ids: set[str] = set()

    try:
        texts = [r["raw"] for r in visible_rows]
        if hasattr(embedder, "embed_batch"):
            vecs = embedder.embed_batch(texts)
        else:
            vecs = [embedder.embed(t) for t in texts]
        for row, vec in zip(visible_rows, vecs):
            eid = row["event_id"]
            raw_bytes = np.asarray(vec, dtype=np.float32).tobytes()
            conn.execute("DELETE FROM event_vec WHERE event_id = ?", (eid,))
            conn.execute(
                "INSERT INTO event_vec(event_id, embedding) VALUES (?, ?)",
                (eid, raw_bytes),
            )
            conn.execute(
                "INSERT OR REPLACE INTO embedding_vec(target_kind, target_id, dim, vec, updated_ts)"
                " VALUES('event', ?, ?, ?, ?)",
                (eid, int(len(vec)), raw_bytes, row["ts"]),
            )
            complete_job(conn, eid, "embed", now=ref)
            completed_ids.add(eid)
            done += 1
    except Exception as exc:
        conn.rollback()
        for row in visible_rows:
            if row["event_id"] in completed_ids:
                continue
            st = fail_job(conn, row["event_id"], "embed", str(exc), now=ref)
            if st == "dead":
                dead += 1
            else:
                retried += 1

    return {"claimed": len(claimed), "done": done, "retried": retried, "dead": dead, "skipped": skipped}
