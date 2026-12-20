"""SQLite DDL and database initialization aligned with 10-SCHEMA.md."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import sqlite_vec

EMBED_DIM = 512


SCHEMA_SQL = """
-- 10 §2 event_log
CREATE TABLE IF NOT EXISTS event_log (
  seq            INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id       TEXT NOT NULL UNIQUE,
  harness        TEXT NOT NULL,
  session_id     TEXT NOT NULL,
  turn           INTEGER NOT NULL,
  ts             TEXT NOT NULL,
  role           TEXT NOT NULL,
  kind           TEXT NOT NULL,
  workspace      TEXT,
  raw            TEXT NOT NULL,
  raw_hash       TEXT NOT NULL,
  meta           TEXT,
  ingest_lag_ms  INTEGER
);
CREATE INDEX IF NOT EXISTS idx_ev_session ON event_log(session_id, turn);
CREATE INDEX IF NOT EXISTS idx_ev_ts      ON event_log(ts);
CREATE INDEX IF NOT EXISTS idx_ev_ws      ON event_log(workspace, ts);

-- 10 §3 hook_delivery
CREATE TABLE IF NOT EXISTS hook_delivery (
  delivery_id  TEXT PRIMARY KEY,
  event_id     TEXT,
  hook_name    TEXT NOT NULL,
  received_ts  TEXT NOT NULL,
  status       TEXT NOT NULL,
  reason       TEXT
);

-- 10 §4 core_node & node_alias
CREATE TABLE IF NOT EXISTS core_node (
  node_id        TEXT PRIMARY KEY,
  anchor_key     TEXT NOT NULL UNIQUE,
  parent_id      TEXT REFERENCES core_node(node_id),
  kind           TEXT NOT NULL,
  title          TEXT NOT NULL,
  gist           TEXT NOT NULL,
  gist_safe      TEXT NOT NULL DEFAULT '',
  first_seen_ev  TEXT NOT NULL REFERENCES event_log(event_id),
  last_touch_ts  TEXT NOT NULL,
  turns          TEXT,
  weight         REAL NOT NULL DEFAULT 1.0,
  state          TEXT NOT NULL DEFAULT 'active',
  created_ts     TEXT NOT NULL,
  updated_ts     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cn_parent ON core_node(parent_id);
CREATE INDEX IF NOT EXISTS idx_cn_touch  ON core_node(last_touch_ts);

CREATE TABLE IF NOT EXISTS node_alias (
  alias_norm TEXT PRIMARY KEY,
  node_id    TEXT NOT NULL REFERENCES core_node(node_id),
  source     TEXT NOT NULL,
  confidence REAL,
  created_ts TEXT NOT NULL
);

-- 10 §5 open_loop
CREATE TABLE IF NOT EXISTS open_loop (
  loop_id      TEXT PRIMARY KEY,
  node_id      TEXT NOT NULL REFERENCES core_node(node_id),
  text         TEXT NOT NULL,
  text_safe    TEXT NOT NULL,
  opened_ts    TEXT NOT NULL,
  last_seen_ts TEXT NOT NULL,
  closed_ts    TEXT,
  state        TEXT NOT NULL DEFAULT 'open',
  flagged      INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_loop_open ON open_loop(state, last_seen_ts);

-- 10 §6 satellite (F9 & F10 enforced at DB layer)
CREATE TABLE IF NOT EXISTS satellite (
  sat_id         TEXT PRIMARY KEY,
  anchor_id      TEXT NOT NULL REFERENCES core_node(node_id),
  span_start_ts  TEXT NOT NULL,
  span_end_ts    TEXT NOT NULL,
  summary        TEXT NOT NULL,
  flagged        INTEGER NOT NULL DEFAULT 0,
  depth          INTEGER NOT NULL DEFAULT 0
                 CHECK (depth BETWEEN 0 AND 2),
  ptr_events     TEXT NOT NULL
                 CHECK (json_valid(ptr_events)
                        AND json_array_length(ptr_events) > 0),
  confidence     REAL NOT NULL DEFAULT 0.5,
  size_tokens    INTEGER,
  created_ts     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sat_anchor ON satellite(anchor_id, span_start_ts);

-- 10 §7 claim
CREATE TABLE IF NOT EXISTS claim (
  claim_id       TEXT PRIMARY KEY,
  subject        TEXT NOT NULL,
  predicate      TEXT NOT NULL,
  slot           TEXT NOT NULL,
  object         TEXT NOT NULL,
  condition      TEXT,
  condition_key  TEXT NOT NULL DEFAULT '',
  src_ev         TEXT NOT NULL REFERENCES event_log(event_id),
  anchor_id      TEXT REFERENCES core_node(node_id),
  confidence     REAL NOT NULL DEFAULT 0.5 CHECK (confidence BETWEEN 0 AND 1),
  evidence_count INTEGER NOT NULL DEFAULT 1,
  flagged        INTEGER NOT NULL DEFAULT 0,
  valid_from     TEXT NOT NULL,
  valid_to       TEXT,
  invalidated_by TEXT REFERENCES claim(claim_id),
  created_ts     TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_claim_dedup
  ON claim(subject, predicate, slot, condition_key, object, src_ev);
CREATE INDEX IF NOT EXISTS idx_claim_slot ON claim(subject, predicate, slot, valid_to);

-- E2 read-only conflict shadow log (when MEMSERVICE_CONFLICT_SHADOW_ONLY=1, conflicts log here without mutating claim)
CREATE TABLE IF NOT EXISTS conflict_shadow (
  shadow_id      TEXT PRIMARY KEY,
  subject        TEXT NOT NULL,
  predicate      TEXT NOT NULL,
  slot           TEXT NOT NULL,
  old_claim_id   TEXT NOT NULL REFERENCES claim(claim_id),
  old_object     TEXT NOT NULL,
  old_condition  TEXT,
  new_object     TEXT NOT NULL,
  new_condition  TEXT,
  new_src_ev     TEXT NOT NULL REFERENCES event_log(event_id),
  new_valid_from TEXT NOT NULL,
  conflict_kind  TEXT NOT NULL CHECK (conflict_kind IN ('replacement', 'branch')),
  created_ts     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cs_slot ON conflict_shadow(subject, predicate, slot, created_ts);

-- 10 §8 tag & tag_alias
CREATE TABLE IF NOT EXISTS tag (
  tag_id               TEXT PRIMARY KEY,
  name                 TEXT NOT NULL UNIQUE,
  version              INTEGER NOT NULL DEFAULT 1,
  scope                TEXT NOT NULL,
  decay_half_life_days INTEGER DEFAULT 30,
  definition           TEXT,
  created_ts           TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tag_alias (
  alias      TEXT PRIMARY KEY,
  tag_id     TEXT NOT NULL REFERENCES tag(tag_id),
  source     TEXT NOT NULL,
  confidence REAL
);

CREATE TABLE IF NOT EXISTS tag_link (
  tag_id      TEXT NOT NULL REFERENCES tag(tag_id),
  target_kind TEXT NOT NULL CHECK (target_kind IN ('event', 'node', 'claim')),
  target_id   TEXT NOT NULL,
  created_ts  TEXT NOT NULL,
  PRIMARY KEY (tag_id, target_kind, target_id)
);
CREATE INDEX IF NOT EXISTS idx_tag_link_target ON tag_link(target_kind, target_id);

-- M1 retrieval indexes (FTS5 + local vector store; queries always join visible_event)
CREATE VIRTUAL TABLE IF NOT EXISTS event_fts USING fts5(
  event_id UNINDEXED,
  raw,
  tokenize='trigram'
);

CREATE TRIGGER IF NOT EXISTS ev_fts_ai AFTER INSERT ON event_log
BEGIN
  INSERT INTO event_fts(event_id, raw) VALUES (NEW.event_id, NEW.raw);
END;

CREATE TABLE IF NOT EXISTS embedding_vec (
  target_kind TEXT NOT NULL CHECK (target_kind IN ('event', 'node', 'satellite')),
  target_id   TEXT NOT NULL,
  dim         INTEGER NOT NULL,
  vec         BLOB NOT NULL,
  updated_ts  TEXT NOT NULL,
  PRIMARY KEY (target_kind, target_id)
);

-- 10 §9 extraction_job (F7: status has no 'dropped'; 'deferred' preserves attempts on quota exhaustion)
CREATE TABLE IF NOT EXISTS extraction_job (
  event_id   TEXT NOT NULL REFERENCES event_log(event_id),
  stage      TEXT NOT NULL,
  status     TEXT NOT NULL DEFAULT 'pending'
             CHECK (status IN ('pending', 'running', 'done', 'deferred', 'dead')),
  attempts   INTEGER NOT NULL DEFAULT 0,
  next_retry TEXT,
  last_error TEXT,
  created_ts TEXT NOT NULL,
  updated_ts TEXT NOT NULL,
  PRIMARY KEY (event_id, stage)
);
CREATE INDEX IF NOT EXISTS idx_job_due ON extraction_job(status, next_retry);

-- M2a hysteresis recall-hit log for float-up debouncing (40 §2.1)
CREATE TABLE IF NOT EXISTS node_recall_hit (
  node_id TEXT NOT NULL REFERENCES core_node(node_id),
  hit_ts  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_nrh_node ON node_recall_hit(node_id, hit_ts);

-- M2b narrative 3-strike fallback state per anchor (40 §4.4)
CREATE TABLE IF NOT EXISTS narrative_state (
  anchor_id            TEXT PRIMARY KEY REFERENCES core_node(node_id),
  consecutive_failures INTEGER NOT NULL DEFAULT 0,
  locked_template      INTEGER NOT NULL DEFAULT 0,
  updated_ts           TEXT NOT NULL
);

-- M3 proactive probe mention & response tracking (50 §2.2 & §5)
CREATE TABLE IF NOT EXISTS probe_mention (
  mention_id  TEXT PRIMARY KEY,
  session_id  TEXT NOT NULL,
  turn        INTEGER NOT NULL,
  node_id     TEXT NOT NULL REFERENCES core_node(node_id),
  loop_id     TEXT REFERENCES open_loop(loop_id),
  reason      TEXT NOT NULL CHECK (reason IN ('open_loop', 'stale_node')),
  probe_mode  TEXT NOT NULL CHECK (probe_mode IN (
                'tag_plus_gist',
                'tag_only_embed_timeout',
                'tag_only_budget_exceeded'
              )),
  rendered    TEXT NOT NULL,
  responded   INTEGER,
  created_ts  TEXT NOT NULL,
  updated_ts  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pm_session_turn ON probe_mention(session_id, turn);
CREATE INDEX IF NOT EXISTS idx_pm_loop ON probe_mention(loop_id, created_ts);

-- 10 §11 F2 / F3 triggers
CREATE TRIGGER IF NOT EXISTS ev_no_update BEFORE UPDATE ON event_log
BEGIN SELECT RAISE(ABORT, 'event_log is append-only'); END;

CREATE TRIGGER IF NOT EXISTS ev_no_delete BEFORE DELETE ON event_log
BEGIN SELECT RAISE(ABORT, 'event_log is append-only'); END;

CREATE TRIGGER IF NOT EXISTS claim_no_delete BEFORE DELETE ON claim
BEGIN SELECT RAISE(ABORT, 'claim is soft-delete only'); END;

-- 10 §11 F12 node_tombstone + triggers
CREATE TABLE IF NOT EXISTS node_tombstone (
  node_id    TEXT PRIMARY KEY,
  retired_ts TEXT NOT NULL,
  reason     TEXT
);

CREATE TRIGGER IF NOT EXISTS cn_no_delete BEFORE DELETE ON core_node
BEGIN SELECT RAISE(ABORT, 'core_node is state-machine only (use state)'); END;

CREATE TRIGGER IF NOT EXISTS cn_no_reuse BEFORE INSERT ON core_node
WHEN EXISTS (SELECT 1 FROM node_tombstone WHERE node_id = NEW.node_id)
BEGIN SELECT RAISE(ABORT, 'node_id retired, must not be reused'); END;

-- 10 §12 visible_event
CREATE INDEX IF NOT EXISTS idx_ev_tombstone
  ON event_log(json_extract(meta, '$.target_event_id'))
  WHERE kind = 'tombstone';

CREATE VIEW IF NOT EXISTS visible_event AS
SELECT e.* FROM event_log e
WHERE NOT EXISTS (
  SELECT 1 FROM event_log t
  WHERE t.kind = 'tombstone'
    AND json_extract(t.meta, '$.target_event_id') = e.event_id
);
"""

VEC_SCHEMA_SQL = f"""
CREATE VIRTUAL TABLE IF NOT EXISTS event_vec USING vec0(
  event_id TEXT PRIMARY KEY,
  embedding float[{EMBED_DIM}] distance_metric=cosine
);
"""


def load_sqlite_vec(conn: sqlite3.Connection) -> None:
    """Load the sqlite-vec extension onto an open SQLite connection."""
    conn.enable_load_extension(True)
    try:
        sqlite_vec.load(conn)
    finally:
        conn.enable_load_extension(False)


def init_db(db_path: str | Path = ":memory:") -> sqlite3.Connection:
    """Open SQLite connection, load sqlite-vec, enable foreign_keys and WAL, and apply schema."""
    path_str = str(db_path)
    if path_str != ":memory:":
        Path(path_str).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path_str, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    load_sqlite_vec(conn)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 5000")
    if path_str != ":memory:":
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA synchronous = NORMAL")
    conn.executescript(SCHEMA_SQL)
    conn.executescript(VEC_SCHEMA_SQL)
    return conn
