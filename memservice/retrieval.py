"""M1 Retrieval Engine: 4-channel recall, RRF fusion, total-order tie-break, and budget packing (30-M1-RETRIEVAL.md)."""

from __future__ import annotations

import hashlib
import json
import math
import re
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal, Protocol

import numpy as np

Layer = Literal["core", "sat", "ev"]
SourceChannel = Literal["tag", "ann", "meta", "graph"]

WEIGHTS: dict[SourceChannel, float] = {
    "tag": 1.0,
    "ann": 1.0,
    "meta": 0.6,
    "graph": 0.8,
}

HALF_LIFE_DAYS: dict[Layer, float] = {
    "core": 60.0,
    "sat": 30.0,
    "ev": 7.0,
}

LAYER_RANK: dict[Layer, int] = {
    "core": 0,
    "sat": 1,
    "ev": 2,
}

RRF_K = 60


@dataclass(frozen=True)
class Scope:
    workspace: str | None = None
    session_id: str | None = None
    harness: str | None = None
    role: str | None = None
    kind: str | None = None
    agent_type: str | None = None
    ts_from: str | None = None
    ts_to: str | None = None


@dataclass(frozen=True)
class Budget:
    core_tokens: int = 800
    sat_tokens: int = 1200
    max_items: int = 20


@dataclass(frozen=True)
class Candidate:
    id: str
    source: SourceChannel
    score: float
    layer: Layer
    anchor_id: str | None
    ev_ids: tuple[str, ...]
    ts: str
    snippet: str
    confidence: float
    weight: float
    tokens: int
    workspace: str | None = None
    session_id: str | None = None
    harness: str | None = None
    role: str | None = None
    kind: str | None = None
    agent_type: str | None = None


class Embedder(Protocol):
    dim: int

    def embed(self, text: str) -> np.ndarray:
        ...


class HashNgramEmbedder:
    """Offline test-double embedder (only for explicit unit-test injection; production uses FastEmbedder)."""

    def __init__(self, dim: int = 512) -> None:
        self.dim = dim
        self.model_name = "hash-ngram-test-double"

    def embed(self, text: str) -> np.ndarray:
        vec = np.zeros(self.dim, dtype=np.float32)
        cleaned = re.sub(r"\s+", " ", text.strip().lower())
        if not cleaned:
            return vec
        # Combine char 2-grams, 3-grams, and word tokens for both CJK and ASCII semantic overlap
        grams: list[str] = []
        compact = cleaned.replace(" ", "")
        for n in (2, 3):
            if len(compact) >= n:
                for i in range(len(compact) - n + 1):
                    grams.append(f"{n}:{compact[i:i+n]}")
        for tok in re.findall(r"[a-z0-9_]+|[\u4e00-\u9fff]{2,}", cleaned):
            grams.append(f"w:{tok}")
        if not grams:
            grams = [f"c:{cleaned}"]

        for g in grams:
            digest = hashlib.blake2b(g.encode("utf-8"), digest_size=8).digest()
            h = int.from_bytes(digest, "little")
            idx = h % self.dim
            sign = 1.0 if ((h >> 63) & 1) == 0 else -1.0
            vec[idx] += sign

        norm = float(np.linalg.norm(vec))
        if norm > 0.0:
            vec /= norm
        return vec


def estimate_tokens(text: str) -> int:
    """Deterministic token count estimate (CJK ~1 token/char, ASCII ~1 token/4 chars)."""
    if not text:
        return 1
    cjk = len(re.findall(r"[\u4e00-\u9fff\u3000-\u303f\uff00-\uffef]", text))
    rest = len(text) - cjk
    return max(1, cjk + math.ceil(rest / 4.0))


def _truncate_snippet_to_tokens(text: str, max_tokens: int) -> str:
    """Return a strict prefix substring of `text` fitting within `max_tokens`."""
    if max_tokens <= 0 or not text:
        return ""
    if estimate_tokens(text) <= max_tokens:
        return text
    lo, hi = 1, len(text)
    best = text[:1]
    while lo <= hi:
        mid = (lo + hi) // 2
        candidate = text[:mid]
        if estimate_tokens(candidate) <= max_tokens:
            best = candidate
            lo = mid + 1
        else:
            hi = mid - 1
    return best


def _format_relative_time(ts: str, now: datetime) -> str:
    dt = datetime.fromisoformat(ts)
    delta_sec = max(0.0, (now - dt).total_seconds())
    days = int(delta_sec // 86400)
    if days == 0:
        hours = int(delta_sec // 3600)
        return f"{hours}h ago" if hours > 0 else "just now"
    if days < 30:
        return f"{days}d ago"
    months = days // 30
    return f"{months}mo ago"


def _decay(ts: str, layer: Layer, now: datetime) -> float:
    dt = datetime.fromisoformat(ts)
    age_days = max(0.0, (now - dt).total_seconds() / 86400.0)
    return 0.5 ** (age_days / HALF_LIFE_DAYS[layer])


def _extract_query_terms(query: str) -> list[str]:
    cleaned = query.strip()
    if not cleaned:
        return []
    parts = [p for p in re.split(r"[\s,，。；;、/|\\]+", cleaned) if p]
    return parts or [cleaned]


class SQLiteRetriever:
    """Four-channel retriever backed by SQLite (visible_event + FTS5 + sqlite-vec ANN + anchor graph)."""

    def __init__(self, conn: sqlite3.Connection, embedder: Embedder | None = None) -> None:
        self._conn = conn
        self._embedder_override: Embedder | None = embedder

    @property
    def _embedder(self) -> Embedder:
        if self._embedder_override is not None:
            return self._embedder_override
        from memservice.embeddings import get_default_embedder

        return get_default_embedder()

    def _upsert_event_vector(self, event_id: str, vec: np.ndarray, ts: str) -> None:
        raw_bytes = np.asarray(vec, dtype=np.float32).tobytes()
        self._conn.execute("DELETE FROM event_vec WHERE event_id = ?", (event_id,))
        self._conn.execute(
            "INSERT INTO event_vec(event_id, embedding) VALUES (?, ?)",
            (event_id, raw_bytes),
        )
        self._conn.execute(
            "INSERT OR REPLACE INTO embedding_vec(target_kind, target_id, dim, vec, updated_ts)"
            " VALUES('event', ?, ?, ?, ?)",
            (event_id, int(vec.shape[0]), raw_bytes, ts),
        )

    def index_event(self, event_id: str) -> None:
        """Compute and upsert the vector embedding for one visible event into sqlite-vec."""
        row = self._conn.execute(
            "SELECT event_id, raw, ts FROM visible_event WHERE event_id = ?", (event_id,)
        ).fetchone()
        if row is None:
            return
        vec = self._embedder.embed(row["raw"]).astype(np.float32)
        self._upsert_event_vector(event_id, vec, row["ts"])
        self._conn.execute(
            "UPDATE extraction_job SET status = 'done', updated_ts = ? "
            "WHERE event_id = ? AND stage = 'embed' AND status != 'done'",
            (row["ts"], event_id),
        )
        self._conn.commit()

    def _build_event_candidate(
        self, row: sqlite3.Row, source: SourceChannel, score: float, anchor_id: str | None = None
    ) -> Candidate:
        meta = json.loads(row["meta"]) if row["meta"] else {}
        raw = row["raw"]
        return Candidate(
            id=row["event_id"],
            source=source,
            score=score,
            layer="ev",
            anchor_id=anchor_id,
            ev_ids=(row["event_id"],),
            ts=row["ts"],
            snippet=raw,
            confidence=1.0,
            weight=1.0,
            tokens=estimate_tokens(raw),
            workspace=row["workspace"],
            session_id=row["session_id"],
            harness=row["harness"],
            role=row["role"],
            kind=row["kind"],
            agent_type=meta.get("agent_type"),
        )

    def _build_core_candidate(
        self, row: sqlite3.Row, source: SourceChannel, score: float
    ) -> Candidate | None:
        ev_row = self._conn.execute(
            "SELECT event_id, raw, ts, workspace, session_id, harness, role, kind, meta "
            "FROM visible_event WHERE event_id = ?",
            (row["first_seen_ev"],),
        ).fetchone()
        if ev_row is None:
            return None
        ev_ids: list[str] = [ev_row["event_id"]]
        if row["turns"]:
            try:
                turns = json.loads(row["turns"])
                for t in turns[-3:]:
                    tid = t.get("ev") if isinstance(t, dict) else None
                    if tid and tid not in ev_ids:
                        exists = self._conn.execute(
                            "SELECT 1 FROM visible_event WHERE event_id = ?", (tid,)
                        ).fetchone()
                        if exists is not None:
                            ev_ids.append(tid)
            except json.JSONDecodeError:
                pass
        # Snippet must be a verifiable substring of original raw (30 §6 ①)
        snippet = ev_row["raw"]
        meta = json.loads(ev_row["meta"]) if ev_row["meta"] else {}
        return Candidate(
            id=row["node_id"],
            source=source,
            score=score,
            layer="core",
            anchor_id=row["node_id"],
            ev_ids=tuple(ev_ids),
            ts=row["last_touch_ts"] or ev_row["ts"],
            snippet=snippet,
            confidence=0.9,
            weight=float(row["weight"]),
            tokens=estimate_tokens(snippet),
            workspace=ev_row["workspace"],
            session_id=ev_row["session_id"],
            harness=ev_row["harness"],
            role=ev_row["role"],
            kind=ev_row["kind"],
            agent_type=meta.get("agent_type"),
        )

    def _build_sat_candidate(
        self, row: sqlite3.Row, source: SourceChannel, score: float
    ) -> Candidate | None:
        ptr_events = json.loads(row["ptr_events"])
        if not ptr_events:
            return None
        placeholders = ",".join("?" for _ in ptr_events)
        ev_rows = self._conn.execute(
            f"SELECT event_id, raw, ts, workspace, session_id, harness, role, kind, meta "
            f"FROM visible_event WHERE event_id IN ({placeholders}) ORDER BY seq ASC",
            ptr_events,
        ).fetchall()
        if not ev_rows:
            return None
        visible_ids = tuple(r["event_id"] for r in ev_rows)
        first_ev = ev_rows[0]
        snippet = first_ev["raw"]
        meta = json.loads(first_ev["meta"]) if first_ev["meta"] else {}
        return Candidate(
            id=row["sat_id"],
            source=source,
            score=score,
            layer="sat",
            anchor_id=row["anchor_id"],
            ev_ids=visible_ids,
            ts=row["span_end_ts"] or first_ev["ts"],
            snippet=snippet,
            confidence=float(row["confidence"]),
            weight=1.0,
            tokens=estimate_tokens(snippet),
            workspace=first_ev["workspace"],
            session_id=first_ev["session_id"],
            harness=first_ev["harness"],
            role=first_ev["role"],
            kind=first_ev["kind"],
            agent_type=meta.get("agent_type"),
        )

    def tag_inverted(self, query: str, topk: int = 50) -> list[Candidate]:
        """Channel 1: global tag/tag_alias inverted index + FTS5 over visible_event."""
        terms = _extract_query_terms(query)
        if not terms:
            return []

        results: dict[tuple[Layer, str], Candidate] = {}

        # 1a) Global tag + tag_alias lookup
        lowered = [t.lower() for t in terms]
        t_ph = ",".join("?" for _ in lowered)
        tag_rows = self._conn.execute(
            f"SELECT DISTINCT tag_id FROM tag WHERE lower(name) IN ({t_ph}) "
            f"UNION SELECT DISTINCT tag_id FROM tag_alias WHERE lower(alias) IN ({t_ph})",
            lowered + lowered,
        ).fetchall()
        tag_ids = [r[0] for r in tag_rows]
        if tag_ids:
            id_ph = ",".join("?" for _ in tag_ids)
            links = self._conn.execute(
                f"SELECT target_kind, target_id, count(*) AS hits "
                f"FROM tag_link WHERE tag_id IN ({id_ph}) "
                f"GROUP BY target_kind, target_id ORDER BY hits DESC, target_id ASC LIMIT ?",
                [*tag_ids, topk],
            ).fetchall()
            for lk in links:
                tk, tid, score = lk["target_kind"], lk["target_id"], float(lk["hits"])
                if tk == "event":
                    row = self._conn.execute(
                        "SELECT * FROM visible_event WHERE event_id = ?", (tid,)
                    ).fetchone()
                    if row is not None:
                        c = self._build_event_candidate(row, "tag", score + 1.0)
                        results[("ev", tid)] = c
                elif tk == "node":
                    row = self._conn.execute(
                        "SELECT * FROM core_node WHERE node_id = ?", (tid,)
                    ).fetchone()
                    if row is not None:
                        c = self._build_core_candidate(row, "tag", score + 1.0)
                        if c is not None:
                            results[("core", tid)] = c

        # 1b) FTS5 trigram search joined strictly with visible_event
        ev_scores: dict[str, float] = {}
        for term in terms:
            if len(term) >= 3:
                escaped = term.replace('"', '""')
                try:
                    fts_rows = self._conn.execute(
                        "SELECT v.event_id, -bm25(event_fts) AS s "
                        "FROM event_fts JOIN visible_event v ON v.event_id = event_fts.event_id "
                        "WHERE event_fts MATCH ? AND v.kind NOT IN ('tombstone', 'compaction') "
                        "ORDER BY s DESC, v.event_id ASC LIMIT ?",
                        (f'"{escaped}"', topk),
                    ).fetchall()
                except sqlite3.OperationalError:
                    fts_rows = []
                for r in fts_rows:
                    ev_scores[r["event_id"]] = ev_scores.get(r["event_id"], 0.0) + max(0.1, float(r["s"]) + 1.0)
            else:
                like_rows = self._conn.execute(
                    "SELECT event_id FROM visible_event "
                    "WHERE instr(lower(raw), lower(?)) > 0 AND kind NOT IN ('tombstone', 'compaction') "
                    "ORDER BY seq DESC LIMIT ?",
                    (term, topk),
                ).fetchall()
                for r in like_rows:
                    ev_scores[r["event_id"]] = ev_scores.get(r["event_id"], 0.0) + 0.5

        if ev_scores:
            ranked_ids = sorted(ev_scores.items(), key=lambda kv: (-kv[1], kv[0]))[:topk]
            id_list = [eid for eid, _ in ranked_ids]
            ph = ",".join("?" for _ in id_list)
            rows_by_id = {
                r["event_id"]: r
                for r in self._conn.execute(
                    f"SELECT * FROM visible_event WHERE event_id IN ({ph})", id_list
                ).fetchall()
            }
            for eid, sc in ranked_ids:
                row = rows_by_id.get(eid)
                if row is not None and ("ev", eid) not in results:
                    results[("ev", eid)] = self._build_event_candidate(row, "tag", sc)

        # 1c) Core node title/gist matches (only if first_seen_ev is visible)
        for term in terms:
            cn_rows = self._conn.execute(
                "SELECT * FROM core_node "
                "WHERE (instr(lower(title), lower(?)) > 0 OR instr(lower(gist), lower(?)) > 0) "
                "AND state != 'sealed' ORDER BY node_id ASC LIMIT ?",
                (term, term, topk),
            ).fetchall()
            for r in cn_rows:
                c = self._build_core_candidate(r, "tag", 1.0)
                if c is not None and ("core", c.id) not in results:
                    results[("core", c.id)] = c

        ordered = sorted(
            results.values(),
            key=lambda c: (-round(c.score, 12), c.anchor_id or "~", LAYER_RANK[c.layer], c.id),
        )
        return ordered[:topk]

    def ann_search(self, query_vec: np.ndarray, topk: int = 50) -> list[Candidate]:
        """Channel 2: pure read-only sqlite-vec cosine ANN over event_vec joined strictly with visible_event.

        Never embeds or backfills missing vectors on the query path — indexing is handled
        asynchronously by `memservice.jobs.run_embed_jobs` so M3 probe latency stays bounded.
        """
        q_norm = float(np.linalg.norm(query_vec))
        if q_norm == 0.0:
            return []
        q = (query_vec / q_norm).astype(np.float32)

        total_vecs = int(self._conn.execute("SELECT count(*) FROM event_vec").fetchone()[0])
        if total_vecs == 0:
            return []
        fetch_k = min(total_vecs, max(topk * 2, topk + 16))

        rows = self._conn.execute(
            "SELECT ev.distance, v.* "
            "FROM ("
            "  SELECT event_id, distance FROM event_vec WHERE embedding MATCH ? AND k = ?"
            ") ev "
            "JOIN visible_event v ON v.event_id = ev.event_id "
            "WHERE v.kind NOT IN ('tombstone', 'compaction') "
            "ORDER BY ev.distance ASC, v.event_id ASC",
            (q.tobytes(), fetch_k),
        ).fetchall()

        scored: list[Candidate] = []
        for row in rows:
            sim = 1.0 - float(row["distance"])
            if sim > 0.0:
                scored.append(self._build_event_candidate(row, "ann", sim))

        scored.sort(
            key=lambda c: (-round(c.score, 12), c.anchor_id or "~", LAYER_RANK[c.layer], c.id)
        )
        return scored[:topk]

    def meta_filter(self, cands: list[Candidate], scope: Scope) -> list[Candidate]:
        """Channel 3: filter existing candidates by metadata scope (never recalls new candidates)."""
        ts_from_dt = datetime.fromisoformat(scope.ts_from) if scope.ts_from is not None else None
        ts_to_dt = datetime.fromisoformat(scope.ts_to) if scope.ts_to is not None else None
        filtered: list[Candidate] = []
        for c in cands:
            if scope.workspace is not None and c.workspace != scope.workspace:
                continue
            if scope.session_id is not None and c.session_id != scope.session_id:
                continue
            if scope.harness is not None and c.harness != scope.harness:
                continue
            if scope.role is not None and c.role != scope.role:
                continue
            if scope.kind is not None and c.kind != scope.kind:
                continue
            if scope.agent_type is not None and c.agent_type != scope.agent_type:
                continue
            if ts_from_dt is not None and datetime.fromisoformat(c.ts) < ts_from_dt:
                continue
            if ts_to_dt is not None and datetime.fromisoformat(c.ts) > ts_to_dt:
                continue
            filtered.append(c)
        return filtered

    def graph_expand(self, seeds: list[Candidate], hops: int = 1, scope: Scope | None = None) -> list[Candidate]:
        """Channel 4: 1-hop adjacency expansion via anchor_id (core_node <-> satellite <-> anchored events)."""
        if hops <= 0 or not seeds:
            return []
        anchor_ids = sorted({s.anchor_id for s in seeds if s.anchor_id})
        if not anchor_ids:
            # Check if any seed event_id is first_seen_ev of a core_node
            ev_ids = sorted({eid for s in seeds for eid in s.ev_ids})
            if ev_ids:
                ph = ",".join("?" for _ in ev_ids)
                cn_rows = self._conn.execute(
                    f"SELECT node_id FROM core_node WHERE first_seen_ev IN ({ph})", ev_ids
                ).fetchall()
                anchor_ids = sorted({r[0] for r in cn_rows})
        if not anchor_ids:
            return []

        expanded: list[Candidate] = []
        ph = ",".join("?" for _ in anchor_ids)

        # Neighboring core nodes (parent / children)
        neighbor_nodes = self._conn.execute(
            f"SELECT * FROM core_node WHERE parent_id IN ({ph}) "
            f"OR node_id IN (SELECT parent_id FROM core_node WHERE node_id IN ({ph}) AND parent_id IS NOT NULL)",
            anchor_ids + anchor_ids,
        ).fetchall()
        for nr in neighbor_nodes:
            c = self._build_core_candidate(nr, "graph", 0.5)
            if c is not None:
                expanded.append(c)

        # Satellites attached to anchor_ids
        sat_rows = self._conn.execute(
            f"SELECT * FROM satellite WHERE anchor_id IN ({ph}) ORDER BY span_start_ts DESC",
            anchor_ids,
        ).fetchall()
        for sr in sat_rows:
            c = self._build_sat_candidate(sr, "graph", 0.5)
            if c is not None:
                expanded.append(c)

        # Apply scope filter to expanded neighbors so meta_filter invariants cannot be bypassed
        if scope is not None:
            expanded = self.meta_filter(expanded, scope)
        return expanded

    def fuse(
        self,
        cands: list[Candidate],
        *,
        now: datetime,
        k: int = RRF_K,
        w: dict[SourceChannel, float] = WEIGHTS,
    ) -> list[tuple[float, Candidate]]:
        """RRF fusion * time decay * node weight with deterministic total-order tie-break (30 §2)."""
        by_channel: dict[SourceChannel, list[Candidate]] = {}
        for c in cands:
            by_channel.setdefault(c.source, []).append(c)

        rrf_scores: dict[tuple[Layer, str], float] = {}
        rep: dict[tuple[Layer, str], Candidate] = {}

        for src, ch_cands in by_channel.items():
            # Deduplicate per channel keeping highest raw score
            best_in_ch: dict[tuple[Layer, str], Candidate] = {}
            for c in ch_cands:
                key = (c.layer, c.id)
                if key not in best_in_ch or c.score > best_in_ch[key].score:
                    best_in_ch[key] = c
            ordered = sorted(
                best_in_ch.values(),
                key=lambda c: (-round(c.score, 12), c.anchor_id or "~", LAYER_RANK[c.layer], c.id),
            )
            weight_ch = w[src]
            for rank, c in enumerate(ordered, start=1):
                key = (c.layer, c.id)
                rrf_scores[key] = rrf_scores.get(key, 0.0) + (weight_ch / (k + rank))
                if key not in rep:
                    rep[key] = c

        scored: list[tuple[float, Candidate]] = []
        for key, rrf_val in rrf_scores.items():
            cand = rep[key]
            final = rrf_val * _decay(cand.ts, cand.layer, now) * cand.weight
            scored.append((round(final, 12), cand))

        # Mandatory total-order tie-break per 30 §2: (anchor_id or '~', layer_rank, id)
        scored.sort(
            key=lambda item: (
                -item[0],
                item[1].anchor_id or "~",
                LAYER_RANK[item[1].layer],
                item[1].id,
            )
        )
        return scored

    def pack(
        self,
        ranked: list[tuple[float, Candidate]],
        budget: Budget,
        *,
        now: datetime,
    ) -> dict[str, Any]:
        """Greedy token-budget packer with isolated core/sat quotas (30 §3)."""
        core_used = 0
        sat_used = 0
        hits: list[dict[str, Any]] = []
        truncated = False

        for _score, cand in ranked:
            if len(hits) >= budget.max_items:
                truncated = True
                break

            is_core = cand.layer == "core"
            remaining = (budget.core_tokens - core_used) if is_core else (budget.sat_tokens - sat_used)
            if remaining <= 0:
                truncated = True
                continue

            snippet = cand.snippet
            tok = cand.tokens
            if tok > remaining:
                snippet = _truncate_snippet_to_tokens(snippet, remaining)
                if not snippet:
                    truncated = True
                    continue
                tok = estimate_tokens(snippet)
                truncated = True

            if is_core:
                core_used += tok
            else:
                sat_used += tok

            hits.append(
                {
                    "snippet": snippet,
                    "anchor_id": cand.anchor_id,
                    "ev_ids": list(cand.ev_ids),
                    "ts": cand.ts,
                    "relative_time": _format_relative_time(cand.ts, now),
                    "confidence": cand.confidence,
                    "layer": cand.layer,
                    "tokens": tok,
                }
            )

        # TODO(ask): recall() 跨页续查的游标格式尚未定义 —— 见 QUESTIONS.md #1
        return {
            "kind": "hits",
            "hits": hits,
            "tokens_used": core_used + sat_used,
            "truncated": truncated,
            "next_cursor": None,
        }

    def recall(
        self,
        query: str,
        scope: Scope | None = None,
        budget: Budget | None = None,
        *,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Execute 4-channel recall -> meta_filter -> seed -> graph_expand -> RRF -> pack."""
        active_scope = scope or Scope()
        active_budget = budget or Budget()
        ref_now = now or datetime.now(timezone.utc)

        cands: list[Candidate] = []
        cands.extend(self.tag_inverted(query, topk=50))
        q_vec = (
            self._embedder.embed_query(query)  # type: ignore[attr-defined]
            if hasattr(self._embedder, "embed_query")
            else self._embedder.embed(query)
        )
        cands.extend(self.ann_search(q_vec, topk=50))
        cands = self.meta_filter(cands, active_scope)

        seed_pairs = self.fuse(cands, now=ref_now, k=RRF_K, w=WEIGHTS)[:10]
        seeds = [cand for _score, cand in seed_pairs]
        cands.extend(self.graph_expand(seeds, hops=1, scope=active_scope))

        ranked = self.fuse(cands, now=ref_now, k=RRF_K, w=WEIGHTS)
        return self.pack(ranked, active_budget, now=ref_now)


def find_compacted_events(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    """Identify compacted events per 30 §5.1."""
    comp_row = conn.execute(
        "SELECT MAX(seq) AS max_seq FROM visible_event WHERE kind = 'compaction'"
    ).fetchone()
    if comp_row is None or comp_row["max_seq"] is None:
        return []
    comp_seq = int(comp_row["max_seq"])

    # Referenced by active core_node or satellite
    active_refs: set[str] = set()
    for r in conn.execute("SELECT first_seen_ev FROM core_node WHERE state = 'active'").fetchall():
        active_refs.add(r[0])
    for r in conn.execute(
        "SELECT s.ptr_events FROM satellite s JOIN core_node n ON n.node_id = s.anchor_id WHERE n.state = 'active'"
    ).fetchall():
        try:
            for eid in json.loads(r[0]):
                active_refs.add(eid)
        except json.JSONDecodeError:
            pass

    rows = conn.execute(
        "SELECT * FROM visible_event WHERE seq < ? AND kind NOT IN ('compaction', 'tombstone') ORDER BY seq ASC",
        (comp_seq,),
    ).fetchall()
    return [r for r in rows if r["event_id"] not in active_refs]


def _extract_repro_query(raw: str, kind: str) -> str:
    """Build a meaningful 12-char query for 30 §5.2 reproducibility eval.

    Plain text events use raw[:12]; JSON-wrapped tool/lifecycle events extract inner payload text
    so queries don't degenerate to shared JSON key prefixes like '{"status": "'.
    """
    stripped = raw.strip()
    if not stripped:
        return ""
    if stripped.startswith("{") and kind in {"tool_call", "tool_result", "session_start", "session_end", "note"}:
        try:
            obj = json.loads(stripped)
            if isinstance(obj, dict):
                if kind == "tool_call":
                    tname = str(obj.get("tool_name", ""))
                    tinput = obj.get("tool_input")
                    if isinstance(tinput, dict) and tinput:
                        if "file_path" in tinput:
                            tail = str(tinput["file_path"]).replace("\\", "/").split("/")[-1]
                            return f"{tname} {tail}".strip()
                        first_val = next(iter(tinput.values()))
                        return f"{tname} {str(first_val)[:24]}".strip()
                    if obj.get("tool_use_id"):
                        return str(obj["tool_use_id"])
                elif kind == "tool_result":
                    tname = str(obj.get("tool_name", ""))
                    if obj.get("error"):
                        return f"{tname} {str(obj['error'])[:20]}".strip()
                    resp = obj.get("tool_response")
                    if isinstance(resp, dict):
                        file_obj = resp.get("file")
                        if isinstance(file_obj, dict):
                            fname = str(file_obj.get("filePath", "")).replace("\\", "/").split("/")[-1]
                            fhead = str(file_obj.get("content", "")).strip()[:16]
                            return f"{tname} {fname} {fhead}".strip()
                        if resp.get("content"):
                            return f"{tname} {str(resp['content'])[:20]}".strip()
                    if obj.get("tool_use_id"):
                        return str(obj["tool_use_id"])
                elif obj.get("source"):
                    return f"{obj.get('session_id', '')[:12]} {obj['source']}".strip()
                elif obj.get("reason"):
                    return f"{obj.get('session_id', '')[:12]} {obj['reason']}".strip()
        except json.JSONDecodeError:
            pass
    return stripped[:12]


def evaluate_compaction_reproducibility(
    conn: sqlite3.Connection,
    retriever: SQLiteRetriever,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Measure pointer recall (100% target) and retrieval recall (>95% target) separately (30 §5.2)."""
    compacted = find_compacted_events(conn)
    if not compacted:
        return {
            "compacted_count": 0,
            "pointer_recall_rate": 0.0,
            "retrieval_recall_rate": 0.0,
            "passed": False,
        }

    pointer_ok = 0
    retrieval_ok = 0
    missed_retrieval: list[str] = []

    for ev in compacted:
        eid = ev["event_id"]
        # 1) Pointer fetch
        fetched = conn.execute(
            "SELECT raw FROM visible_event WHERE event_id = ?", (eid,)
        ).fetchone()
        if fetched is not None and fetched["raw"] == ev["raw"]:
            pointer_ok += 1

        # 2) Retrieval fetch (first 12 chars / semantic payload query -> top-10)
        query = _extract_repro_query(ev["raw"], ev["kind"])
        if not query:
            continue
        res = retriever.recall(
            query,
            Scope(),
            Budget(core_tokens=4000, sat_tokens=4000, max_items=10),
            now=now,
        )
        top10_evs = {x for h in res["hits"][:10] for x in h["ev_ids"]}
        if eid in top10_evs:
            retrieval_ok += 1
        else:
            missed_retrieval.append(eid)

    total = len(compacted)
    ptr_rate = pointer_ok / total
    ret_rate = retrieval_ok / total
    return {
        "compacted_count": total,
        "pointer_recall_rate": ptr_rate,
        "retrieval_recall_rate": ret_rate,
        "missed_retrieval_ev_ids": missed_retrieval,
        "passed": ptr_rate == 1.0 and ret_rate > 0.95,
    }


def verify_source_fidelity(
    conn: sqlite3.Connection,
    sat_id: str,
    *,
    overlap_threshold: float = 0.25,
) -> dict[str, Any]:
    """Verify satellite summary against its ptr_events raw text (30 §5.3)."""
    sat = conn.execute("SELECT * FROM satellite WHERE sat_id = ?", (sat_id,)).fetchone()
    if sat is None:
        return {"sat_id": sat_id, "ok": False, "reason": "not_found"}

    ptr_events = json.loads(sat["ptr_events"])
    ph = ",".join("?" for _ in ptr_events)
    raws = [
        r["raw"]
        for r in conn.execute(
            f"SELECT raw FROM visible_event WHERE event_id IN ({ph})", ptr_events
        ).fetchall()
    ]
    if not raws:
        return {"sat_id": sat_id, "ok": False, "reason": "missing_visible_source"}

    sum_tokens = set(re.findall(r"[a-z0-9_]+|[\u4e00-\u9fff]{2}", sat["summary"].lower()))
    raw_tokens = set(re.findall(r"[a-z0-9_]+|[\u4e00-\u9fff]{2}", " ".join(raws).lower()))
    overlap = (len(sum_tokens & raw_tokens) / len(sum_tokens)) if sum_tokens else 0.0

    if overlap < overlap_threshold:
        new_conf = max(0.0, round(float(sat["confidence"]) - 0.2, 4))
        conn.execute(
            "UPDATE satellite SET confidence = ? WHERE sat_id = ?", (new_conf, sat_id)
        )
        conn.commit()
        return {"sat_id": sat_id, "ok": False, "overlap": overlap, "new_confidence": new_conf}
    return {"sat_id": sat_id, "ok": True, "overlap": overlap, "confidence": float(sat["confidence"])}
