"""M2a Coreline Structure: deterministic identity, Curator, sink/float hysteresis, and claim rules (40-M2-CORELINE.md)."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import unicodedata
import uuid
from datetime import datetime, timezone
from typing import Any

import numpy as np

from memservice.retrieval import estimate_tokens
from memservice.safety import detect_flagged, to_safe_projection, truncate_token_safe

RULE_SET_VERSION = "v1.0"
VALID_NODE_KINDS = frozenset({"thread", "person", "project", "principle"})
DEFAULT_ACTIVE_TOKEN_BUDGET = 12_000
DEFAULT_ACTIVE_NODE_LIMIT = 800
MAX_SINK_PER_SWEEP = 50
FUZZY_GIST_THRESHOLD = 0.90


def normalize_entity(text: str, synonym_map: dict[str, str] | None = None) -> str:
    """Pure deterministic rule normalization (no NER, no LLM — 00 §7 I4, 10 §4)."""
    if not isinstance(text, str) or not text.strip():
        raise ValueError("entity text must be a non-empty string")
    # NFKC unifies full-width/half-width; lowercase; strip whitespace and punctuation
    norm = unicodedata.normalize("NFKC", text).lower()
    norm = re.sub(r"[\s\W_]+", "", norm, flags=re.UNICODE)
    if not norm:
        raise ValueError(f"entity normalized to empty string: {text!r}")
    if synonym_map:
        norm = synonym_map.get(norm, norm)
    return norm


def normalize_condition_key(condition: str | None) -> str:
    """Deterministic normalization for claim.condition_key ('' = general)."""
    if condition is None:
        return ""
    return re.sub(r"\s+", " ", unicodedata.normalize("NFKC", condition).strip().lower())


def compute_anchor_key(kind: str, parent_id: str | None, entity_norm: str) -> str:
    """Exact cross-language anchor_key serialization per 10 §4.

    Separator is Unit Separator (\x1f); root parent_id=None ALWAYS serializes as "".
    """
    if kind not in VALID_NODE_KINDS:
        raise ValueError(f"invalid core_node kind: {kind!r}")
    if not entity_norm:
        raise ValueError("entity_norm must be non-empty")
    material = "\x1f".join([kind, parent_id or "", entity_norm]).encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def _write_coreline_audit(
    conn: sqlite3.Connection,
    *,
    action: str,
    meta: dict[str, Any],
    now: datetime,
) -> str:
    ts = now.isoformat()
    nonce = uuid.uuid4().hex[:8]
    raw = f"audit:{action}:{ts}:{nonce}"
    ev_id = hashlib.sha256(f"system|system:coreline|0|system|audit|{raw}".encode("utf-8")).hexdigest()[:32]
    raw_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    conn.execute(
        "INSERT INTO event_log"
        "(event_id, harness, session_id, turn, ts, role, kind, raw, raw_hash, meta, ingest_lag_ms)"
        " VALUES(?, 'system', 'system:coreline', 0, ?, 'system', 'audit', ?, ?, ?, 0)",
        (ev_id, ts, raw, raw_hash, json.dumps({"action": action, **meta}, ensure_ascii=False)),
    )
    return ev_id


def _later_ts(ts_a: str, ts_b: str) -> str:
    """Return the chronologically later ISO8601 timestamp (handles mixed timezone offsets)."""
    return ts_a if datetime.fromisoformat(ts_a) >= datetime.fromisoformat(ts_b) else ts_b


def rebuild_anchor_keys(
    conn: sqlite3.Connection,
    *,
    rule_set_version: str,
    entity_by_node_id: dict[str, str],
    synonym_map: dict[str, str] | None = None,
    now: datetime | None = None,
) -> int:
    """Rebuild anchor_keys from explicit canonical entities (never LLM titles) and log audit (00 §7 I4)."""
    ref = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    rows = conn.execute(
        "SELECT node_id, kind, parent_id, anchor_key FROM core_node ORDER BY node_id ASC"
    ).fetchall()
    rebuilt = 0
    for row in rows:
        nid = str(row["node_id"])
        if nid not in entity_by_node_id:
            continue
        ent_norm = normalize_entity(entity_by_node_id[nid], synonym_map=synonym_map)
        new_key = compute_anchor_key(row["kind"], row["parent_id"], ent_norm)
        if new_key == row["anchor_key"]:
            continue
        # Guard against collision on UNIQUE(anchor_key): record alias to winning node instead of crashing
        clash = conn.execute(
            "SELECT node_id FROM core_node WHERE anchor_key = ? AND node_id != ?",
            (new_key, nid),
        ).fetchone()
        if clash is not None:
            conn.execute(
                "INSERT OR IGNORE INTO node_alias(alias_norm, node_id, source, confidence, created_ts)"
                " VALUES(?, ?, 'manual_merge', 1.0, ?)",
                (ent_norm, clash["node_id"], ref.isoformat()),
            )
            continue
        conn.execute(
            "UPDATE core_node SET anchor_key = ?, updated_ts = ? WHERE node_id = ?",
            (new_key, ref.isoformat(), nid),
        )
        rebuilt += 1
    _write_coreline_audit(
        conn,
        action="rebuild_anchor_keys",
        meta={"rule_set_version": rule_set_version, "rebuilt_nodes": rebuilt, "ts": ref.isoformat()},
        now=ref,
    )
    conn.commit()
    return rebuilt


class SQLiteCurator:
    """M2a core_node / open_loop / satellite / sink-sweep curator."""

    def __init__(
        self,
        conn: sqlite3.Connection,
        *,
        embedder: Any = None,
        synonym_map: dict[str, str] | None = None,
    ) -> None:
        self._conn = conn
        self._embedder = embedder
        self._synonym_map = synonym_map

    def _require_visible_event(self, event_id: str) -> sqlite3.Row:
        row = self._conn.execute(
            "SELECT * FROM visible_event WHERE event_id = ?", (event_id,)
        ).fetchone()
        if row is None:
            raise ValueError(f"event_id not visible (missing or tombstoned): {event_id!r}")
        return row

    def _upsert_node_gist_vector(self, node_id: str, gist: str, updated_ts: str) -> None:
        """Incrementally persist normalized gist vector in embedding_vec(target_kind='node') (50 §1)."""
        if self._embedder is None:
            return
        vec = np.asarray(self._embedder.embed(gist), dtype=np.float32)
        norm = float(np.linalg.norm(vec))
        if norm > 0.0:
            vec = vec / norm
        self._conn.execute(
            "INSERT OR REPLACE INTO embedding_vec(target_kind, target_id, dim, vec, updated_ts)"
            " VALUES('node', ?, ?, ?, ?)",
            (node_id, int(vec.shape[0]), vec.tobytes(), updated_ts),
        )

    def index_node_gist(self, node_id: str, *, embedder: Any = None, now: datetime | None = None) -> bool:
        """Refresh one core_node's gist vector in embedding_vec without touching probe path (50 §1)."""
        emb = embedder or self._embedder
        if emb is None:
            return False
        row = self._conn.execute(
            "SELECT node_id, gist, updated_ts FROM core_node WHERE node_id = ?", (node_id,)
        ).fetchone()
        if row is None:
            return False
        vec = np.asarray(emb.embed(row["gist"]), dtype=np.float32)
        norm = float(np.linalg.norm(vec))
        if norm > 0.0:
            vec = vec / norm
        ts = (now or datetime.now(timezone.utc)).isoformat()
        self._conn.execute(
            "INSERT OR REPLACE INTO embedding_vec(target_kind, target_id, dim, vec, updated_ts)"
            " VALUES('node', ?, ?, ?, ?)",
            (node_id, int(vec.shape[0]), vec.tobytes(), ts),
        )
        self._conn.commit()
        return True

    def upsert_node(
        self,
        first_seen_ev: str,
        *,
        kind: str,
        entity: str,
        title: str,
        gist: str,
        gist_safe: str = "",
        parent_id: str | None = None,
        weight: float = 1.0,
        now: datetime | None = None,
    ) -> str:
        """Create or reuse a core_node via alias -> exact anchor_key -> sibling fuzzy gist (40 §3.2)."""
        ev_row = self._require_visible_event(first_seen_ev)
        if kind not in VALID_NODE_KINDS:
            raise ValueError(f"invalid node kind: {kind!r}")
        if not title.strip() or not gist.strip():
            raise ValueError("title and gist must be non-empty")

        ref = now or datetime.now(timezone.utc)
        now_ts = ref.isoformat()
        ev_ts = ev_row["ts"]
        entity_norm = normalize_entity(entity, synonym_map=self._synonym_map)
        anchor_key = compute_anchor_key(kind, parent_id, entity_norm)

        # 1) Alias-first lookup (40 §3.2): only reuse non-sealed node in same parent/kind scope
        alias_row = self._conn.execute(
            "SELECT n.node_id, n.last_touch_ts FROM node_alias a "
            "JOIN core_node n ON n.node_id = a.node_id "
            "WHERE a.alias_norm = ? AND n.parent_id IS ? AND n.kind = ? AND n.state != 'sealed'",
            (entity_norm, parent_id, kind),
        ).fetchone()
        if alias_row is not None:
            existing_id = str(alias_row["node_id"])
            new_touch = _later_ts(str(alias_row["last_touch_ts"]), ev_ts)
            self._conn.execute(
                "UPDATE core_node SET last_touch_ts = ?, updated_ts = ? WHERE node_id = ?",
                (new_touch, now_ts, existing_id),
            )
            self._conn.commit()
            return existing_id

        # 2) Exact anchor_key lookup (40 §3.2)
        exact_row = self._conn.execute(
            "SELECT node_id, last_touch_ts FROM core_node WHERE anchor_key = ?", (anchor_key,)
        ).fetchone()
        if exact_row is not None:
            existing_id = str(exact_row["node_id"])
            new_touch = _later_ts(str(exact_row["last_touch_ts"]), ev_ts)
            self._conn.execute(
                "UPDATE core_node SET last_touch_ts = ?, updated_ts = ? WHERE node_id = ?",
                (new_touch, now_ts, existing_id),
            )
            self._conn.commit()
            return existing_id

        # 3) Fuzzy sibling gist dedup (WHERE parent_id IS ? — NULL-safe, >= 0.90 cosine, writes node_alias)
        if self._embedder is not None:
            siblings = self._conn.execute(
                "SELECT node_id, gist, last_touch_ts FROM core_node WHERE parent_id IS ? AND state != 'sealed'",
                (parent_id,),
            ).fetchall()
            if siblings:
                new_vec = np.asarray(self._embedder.embed(gist), dtype=np.float32)
                new_norm = float(np.linalg.norm(new_vec))
                if new_norm > 0.0:
                    new_vec = new_vec / new_norm
                    best_sim = -1.0
                    best_sib: sqlite3.Row | None = None
                    for sib in siblings:
                        sib_vec = np.asarray(self._embedder.embed(sib["gist"]), dtype=np.float32)
                        sib_norm = float(np.linalg.norm(sib_vec))
                        if sib_norm > 0.0:
                            sim = float(np.dot(new_vec, sib_vec / sib_norm))
                            if sim > best_sim:
                                best_sim = sim
                                best_sib = sib
                    if best_sib is not None and best_sim >= FUZZY_GIST_THRESHOLD:
                        best_nid = str(best_sib["node_id"])
                        new_touch = _later_ts(str(best_sib["last_touch_ts"]), ev_ts)
                        self._conn.execute(
                            "INSERT OR IGNORE INTO node_alias(alias_norm, node_id, source, confidence, created_ts)"
                            " VALUES(?, ?, 'fuzzy_gist', ?, ?)",
                            (entity_norm, best_nid, round(best_sim, 6), now_ts),
                        )
                        self._conn.execute(
                            "UPDATE core_node SET last_touch_ts = ?, updated_ts = ? WHERE node_id = ?",
                            (new_touch, now_ts, best_nid),
                        )
                        self._conn.commit()
                        return best_nid

        # 4) Allocate fresh non-retired node_id (F12 DB trigger also enforces no reuse)
        node_id = f"node_{uuid.uuid4().hex[:16]}"
        clean_title = truncate_token_safe(title, 20)
        clean_gist = truncate_token_safe(gist, 80)
        safe_proj = (
            truncate_token_safe(gist_safe.strip(), 80)
            if gist_safe and gist_safe.strip()
            else to_safe_projection(clean_gist, max_len=80)
        )
        self._conn.execute(
            "INSERT INTO core_node"
            "(node_id, anchor_key, parent_id, kind, title, gist, gist_safe, first_seen_ev,"
            " last_touch_ts, turns, weight, state, created_ts, updated_ts)"
            " VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, '[]', ?, 'active', ?, ?)",
            (
                node_id,
                anchor_key,
                parent_id,
                kind,
                clean_title,
                clean_gist,
                safe_proj,
                first_seen_ev,
                ev_ts,
                float(weight),
                ev_ts,
                now_ts,
            ),
        )
        self._upsert_node_gist_vector(node_id, clean_gist, now_ts)
        self._conn.commit()
        return node_id

    def add_turn(
        self,
        node_id: str,
        event_id: str,
        note: str,
        *,
        now: datetime | None = None,
    ) -> None:
        """Append a turning point [{ev, note, ts}] to core_node.turns (40 §2)."""
        ev_row = self._require_visible_event(event_id)
        node = self._conn.execute(
            "SELECT turns, last_touch_ts FROM core_node WHERE node_id = ?", (node_id,)
        ).fetchone()
        if node is None:
            raise ValueError(f"core_node not found: {node_id!r}")
        turns = json.loads(node["turns"]) if node["turns"] else []
        turns.append({"ev": event_id, "note": note, "ts": ev_row["ts"]})
        now_ts = (now or datetime.now(timezone.utc)).isoformat()
        new_touch = _later_ts(str(node["last_touch_ts"]), ev_row["ts"])
        self._conn.execute(
            "UPDATE core_node SET turns = ?, last_touch_ts = ?, updated_ts = ? WHERE node_id = ?",
            (json.dumps(turns, ensure_ascii=False), new_touch, now_ts, node_id),
        )
        self._conn.commit()

    def add_open_loop(
        self,
        node_id: str,
        event_id: str,
        text: str,
        text_safe: str,
        *,
        now: datetime | None = None,
    ) -> str:
        """Create an open_loop; imported events > 14 days old freeze to state='cooling' (20 §8.3)."""
        ev_row = self._require_visible_event(event_id)
        ref = now or datetime.now(timezone.utc)
        ev_dt = datetime.fromisoformat(ev_row["ts"])
        meta = json.loads(ev_row["meta"]) if ev_row["meta"] else {}
        age_days = (ref - ev_dt).total_seconds() / 86400.0
        state = "cooling" if (meta.get("imported") is True and age_days > 14.0) else "open"

        loop_id = f"loop_{uuid.uuid4().hex[:16]}"
        is_flagged, _ = detect_flagged(text)
        safe_text = text_safe.strip() if text_safe and text_safe.strip() else to_safe_projection(text, max_len=80)
        self._conn.execute(
            "INSERT INTO open_loop"
            "(loop_id, node_id, text, text_safe, opened_ts, last_seen_ts, closed_ts, state, flagged)"
            " VALUES(?, ?, ?, ?, ?, ?, NULL, ?, ?)",
            (loop_id, node_id, text, safe_text, ev_row["ts"], ev_row["ts"], state, 1 if is_flagged else 0),
        )
        self._conn.commit()
        return loop_id

    def add_satellite(
        self,
        anchor_id: str,
        ptr_events: list[str],
        summary: str,
        *,
        span_start_ts: str,
        span_end_ts: str,
        depth: int = 0,
        confidence: float = 0.5,
        now: datetime | None = None,
    ) -> str:
        """Create a satellite with non-empty visible ptr_events (F9/F10 enforced at DB layer too)."""
        for eid in ptr_events:
            self._require_visible_event(eid)
        sat_id = f"sat_{uuid.uuid4().hex[:16]}"
        now_ts = (now or datetime.now(timezone.utc)).isoformat()
        is_flagged, _ = detect_flagged(summary)
        self._conn.execute(
            "INSERT INTO satellite"
            "(sat_id, anchor_id, span_start_ts, span_end_ts, summary, flagged, depth,"
            " ptr_events, confidence, size_tokens, created_ts)"
            " VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                sat_id,
                anchor_id,
                span_start_ts,
                span_end_ts,
                summary,
                1 if is_flagged else 0,
                depth,
                json.dumps(ptr_events, ensure_ascii=False),
                float(confidence),
                estimate_tokens(summary),
                now_ts,
            ),
        )
        self._conn.commit()
        return sat_id

    def sink(
        self,
        node_id: str,
        *,
        trigger: str = "manual",
        sink_score: float = 0.0,
        tokens_before: int = 0,
        summary: str | None = None,
        now: datetime | None = None,
    ) -> str:
        """Sink a core_node: state='sunk', preserve non-empty gist, spill detail to satellite, audit (40 §2.1)."""
        ref = now or datetime.now(timezone.utc)
        now_ts = ref.isoformat()
        node = self._conn.execute(
            "SELECT * FROM core_node WHERE node_id = ?", (node_id,)
        ).fetchone()
        if node is None:
            raise ValueError(f"core_node not found: {node_id!r}")

        ptr_events: list[str] = [node["first_seen_ev"]]
        turns = json.loads(node["turns"]) if node["turns"] else []
        for t in turns:
            if isinstance(t, dict) and t.get("ev") and t["ev"] not in ptr_events:
                ptr_events.append(t["ev"])
        # Keep only visible ptr_events
        visible_ptrs = [
            eid
            for eid in ptr_events
            if self._conn.execute("SELECT 1 FROM visible_event WHERE event_id = ?", (eid,)).fetchone()
            is not None
        ]
        if not visible_ptrs:
            raise ValueError(f"cannot sink node {node_id!r}: no visible ptr_events (F9)")

        sat_summary = summary or f"{node['title']}: {node['gist']}"
        sat_id = self.add_satellite(
            node_id,
            visible_ptrs,
            sat_summary,
            span_start_ts=node["created_ts"],
            span_end_ts=node["last_touch_ts"],
            depth=0,
            confidence=0.8,
            now=ref,
        )

        self._conn.execute(
            "UPDATE core_node SET state = 'sunk', updated_ts = ? WHERE node_id = ?",
            (now_ts, node_id),
        )
        _write_coreline_audit(
            self._conn,
            action="core_node_sink",
            meta={
                "node_id": node_id,
                "satellite_id": sat_id,
                "trigger": trigger,
                "sink_score": round(float(sink_score), 6),
                "tokens_before": int(tokens_before),
            },
            now=ref,
        )
        self._conn.commit()
        return sat_id

    def record_recall_hit(self, node_id: str, *, now: datetime | None = None) -> bool:
        """Record a recall hit on a sunk node; floats up once 2 hits occur >= 24h apart (40 §2.1)."""
        ref = now or datetime.now(timezone.utc)
        now_ts = ref.isoformat()
        node = self._conn.execute(
            "SELECT state FROM core_node WHERE node_id = ?", (node_id,)
        ).fetchone()
        if node is None:
            return False

        self._conn.execute(
            "INSERT INTO node_recall_hit(node_id, hit_ts) VALUES(?, ?)", (node_id, now_ts)
        )
        self._conn.commit()

        if node["state"] != "sunk":
            return False

        hits = [
            datetime.fromisoformat(r["hit_ts"])
            for r in self._conn.execute(
                "SELECT hit_ts FROM node_recall_hit WHERE node_id = ? ORDER BY hit_ts ASC",
                (node_id,),
            ).fetchall()
        ]
        if len(hits) >= 2 and (hits[-1] - hits[0]).total_seconds() >= 86400.0:
            self.float_up(node_id, explicit=False, now=ref)
            return True
        return False

    def float_up(
        self,
        node_id: str,
        *,
        explicit: bool = True,
        now: datetime | None = None,
    ) -> None:
        """Restore a sunk node to active with weight += 0.2 and refreshed last_touch_ts (40 §2.1)."""
        ref = now or datetime.now(timezone.utc)
        now_ts = ref.isoformat()
        node = self._conn.execute(
            "SELECT weight FROM core_node WHERE node_id = ?", (node_id,)
        ).fetchone()
        if node is None:
            raise ValueError(f"core_node not found: {node_id!r}")
        new_weight = round(float(node["weight"]) + 0.2, 6)
        self._conn.execute(
            "UPDATE core_node SET state = 'active', weight = ?, last_touch_ts = ?, updated_ts = ? "
            "WHERE node_id = ?",
            (new_weight, now_ts, now_ts, node_id),
        )
        self._conn.execute("DELETE FROM node_recall_hit WHERE node_id = ?", (node_id,))
        _write_coreline_audit(
            self._conn,
            action="core_node_float_up",
            meta={"node_id": node_id, "explicit": explicit, "new_weight": new_weight},
            now=ref,
        )
        self._conn.commit()

    def sweep_sink(
        self,
        *,
        now: datetime | None = None,
        max_per_sweep: int = MAX_SINK_PER_SWEEP,
        token_budget: int = DEFAULT_ACTIVE_TOKEN_BUDGET,
        node_limit: int = DEFAULT_ACTIVE_NODE_LIMIT,
        sink_suggestions: set[str] | None = None,
    ) -> list[str]:
        """Deterministic code-only sink sweep with exemptions, scoring, and rate limit (40 §2.1)."""
        ref = now or datetime.now(timezone.utc)
        suggestions = sink_suggestions or set()

        active_rows = self._conn.execute(
            "SELECT * FROM core_node WHERE state = 'active'"
        ).fetchall()
        if not active_rows:
            return []

        tokens_before = sum(estimate_tokens(r["gist"]) for r in active_rows)
        over_capacity = tokens_before > token_budget or len(active_rows) > node_limit

        # Hard exemption 1: nodes with any open_loop in state='open' NEVER sink
        open_loop_nodes = {
            r[0]
            for r in self._conn.execute(
                "SELECT DISTINCT node_id FROM open_loop WHERE state = 'open' AND closed_ts IS NULL"
            ).fetchall()
        }

        eligible: list[tuple[float, str, str]] = []  # (sink_score, node_id, trigger)
        for r in active_rows:
            nid = str(r["node_id"])
            if nid in open_loop_nodes:
                continue
            created_dt = datetime.fromisoformat(r["created_ts"])
            touch_dt = datetime.fromisoformat(r["last_touch_ts"])
            created_age_days = (ref - created_dt).total_seconds() / 86400.0
            touch_age_days = (ref - touch_dt).total_seconds() / 86400.0

            # Hard exemption 2: nodes created < 7 days ago NEVER sink
            if created_age_days < 7.0:
                continue

            # Hysteresis rule: must be untouched >= 14 days to sink
            if touch_age_days < 14.0:
                continue

            trigger: str | None = None
            if nid in suggestions:
                trigger = "suggestion"
            elif over_capacity:
                trigger = "capacity"
            elif touch_age_days > 14.0:
                trigger = "time"

            if trigger is None:
                continue

            score = float(r["weight"]) * (0.5 ** (max(0.0, touch_age_days) / 60.0))
            eligible.append((round(score, 12), nid, trigger))

        # Ascending sink_score: lightest & oldest sink first (deterministic tie-break by node_id)
        eligible.sort(key=lambda item: (item[0], item[1]))
        cap = max(1, min(max_per_sweep, MAX_SINK_PER_SWEEP))

        tokens_remaining = tokens_before
        active_remaining = len(active_rows)
        gist_tokens_by_id = {str(r["node_id"]): estimate_tokens(r["gist"]) for r in active_rows}

        sunk_ids: list[str] = []
        for score, nid, trigger in eligible:
            if len(sunk_ids) >= cap:
                break
            if trigger == "capacity" and tokens_remaining <= token_budget and active_remaining <= node_limit:
                continue
            try:
                self.sink(
                    nid,
                    trigger=trigger,
                    sink_score=score,
                    tokens_before=tokens_before,
                    now=ref,
                )
            except ValueError:
                # Skip nodes whose backing events were all tombstoned without aborting the sweep
                continue
            sunk_ids.append(nid)
            tokens_remaining -= gist_tokens_by_id.get(nid, 0)
            active_remaining -= 1
        return sunk_ids


def is_conflict_shadow_only(override: bool | None = None) -> bool:
    """Return True when E2 read-only conflict shadow switch is enabled (never mutates claim on conflict)."""
    if override is not None:
        return bool(override)
    return os.environ.get("MEMSERVICE_CONFLICT_SHADOW_ONLY", "").strip().lower() in ("1", "true", "yes", "on")


def upsert_claim(
    conn: sqlite3.Connection,
    *,
    subject: str,
    predicate: str,
    slot: str,
    obj: str,
    src_ev: str,
    valid_from: str,
    condition: str | None = None,
    anchor_id: str | None = None,
    confidence: float = 0.5,
    imported: bool = False,
    conflict_shadow_only: bool | None = None,
    now: datetime | None = None,
) -> str:
    """Upsert a claim with ON CONFLICT max(confidence) and 3-condition replacement rule (40 §3.2 & §5.2).

    When `conflict_shadow_only` (or env `MEMSERVICE_CONFLICT_SHADOW_ONLY=1`) is True:
    any conflict against an existing live claim on `(subject, predicate, slot)` is recorded
    strictly into `conflict_shadow` without mutating `claim` or writing `valid_to`.
    """
    ev_row = conn.execute(
        "SELECT event_id, meta FROM visible_event WHERE event_id = ?", (src_ev,)
    ).fetchone()
    if ev_row is None:
        raise ValueError(f"src_ev not visible (missing or tombstoned): {src_ev!r}")

    meta = json.loads(ev_row["meta"]) if ev_row["meta"] else {}
    is_imported = imported or (meta.get("imported") is True)
    eff_conf = min(float(confidence), 0.5) if is_imported else float(confidence)
    cond_key = normalize_condition_key(condition)
    now_ts = (now or datetime.now(timezone.utc)).isoformat()

    if is_conflict_shadow_only(conflict_shadow_only):
        live_existing = conn.execute(
            "SELECT claim_id, object, condition, condition_key, valid_from FROM claim "
            "WHERE subject = ? AND predicate = ? AND slot = ? "
            "AND valid_to IS NULL AND invalidated_by IS NULL "
            "ORDER BY valid_from DESC, claim_id ASC",
            (subject, predicate, slot),
        ).fetchall()
        conflicts = [r for r in live_existing if str(r["object"]) != obj]
        if conflicts:
            last_shadow_id = ""
            for old in conflicts:
                kind = "replacement" if str(old["condition_key"]) == cond_key else "branch"
                last_shadow_id = f"csh_{uuid.uuid4().hex[:16]}"
                conn.execute(
                    "INSERT INTO conflict_shadow"
                    "(shadow_id, subject, predicate, slot, old_claim_id, old_object, old_condition,"
                    " new_object, new_condition, new_src_ev, new_valid_from, conflict_kind, created_ts)"
                    " VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        last_shadow_id,
                        subject,
                        predicate,
                        slot,
                        str(old["claim_id"]),
                        str(old["object"]),
                        old["condition"],
                        obj,
                        condition,
                        src_ev,
                        valid_from,
                        kind,
                        now_ts,
                    ),
                )
            conn.commit()
            return last_shadow_id

    claim_id = f"clm_{uuid.uuid4().hex[:16]}"

    # 40 §3.2: ON CONFLICT DO UPDATE SET confidence = max(claim.confidence, excluded.confidence)
    is_flagged, _ = detect_flagged(f"{obj} {condition or ''}")
    conn.execute(
        "INSERT INTO claim"
        "(claim_id, subject, predicate, slot, object, condition, condition_key, src_ev,"
        " anchor_id, confidence, evidence_count, flagged, valid_from, valid_to, invalidated_by, created_ts)"
        " VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, NULL, NULL, ?)"
        " ON CONFLICT(subject, predicate, slot, condition_key, object, src_ev)"
        " DO UPDATE SET confidence = max(claim.confidence, excluded.confidence)",
        (
            claim_id,
            subject,
            predicate,
            slot,
            obj,
            condition,
            cond_key,
            src_ev,
            anchor_id,
            eff_conf,
            1 if is_flagged else 0,
            valid_from,
            now_ts,
        ),
    )

    row = conn.execute(
        "SELECT claim_id, valid_from FROM claim "
        "WHERE subject = ? AND predicate = ? AND slot = ? AND condition_key = ? AND object = ? AND src_ev = ?",
        (subject, predicate, slot, cond_key, obj, src_ev),
    ).fetchone()
    actual_id = str(row["claim_id"])
    new_vf_dt = datetime.fromisoformat(valid_from)

    # 40 §5.2 Hard 3-condition replacement:
    # 1) same (subject, predicate, slot)
    # 2) comparable time (new.valid_from > old.valid_from)
    # 3) exact same condition_key (general NEVER replaces special; special NEVER replaces general)
    prior_live = conn.execute(
        "SELECT claim_id, valid_from, object FROM claim "
        "WHERE subject = ? AND predicate = ? AND slot = ? AND condition_key = ? "
        "AND valid_to IS NULL AND invalidated_by IS NULL AND claim_id != ?",
        (subject, predicate, slot, cond_key, actual_id),
    ).fetchall()
    for old in prior_live:
        old_vf_dt = datetime.fromisoformat(old["valid_from"])
        if new_vf_dt > old_vf_dt and old["object"] != obj:
            conn.execute(
                "UPDATE claim SET valid_to = ?, invalidated_by = ? WHERE claim_id = ?",
                (valid_from, actual_id, old["claim_id"]),
            )

    conn.commit()
    return actual_id
