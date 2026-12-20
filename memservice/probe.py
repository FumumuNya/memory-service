"""M3 Proactive Recall: low-cost turn-start Prober, safe projection injection, and F6/F8/F14 guards (50-M3-PROACTIVE.md).

Strict invariants enforced in this module:
  - F6: Every Suggestion MUST pass through `narrate()` + `verify_narrative()` (25-char output is NOT exempt).
  - F8: NEVER calls `ann_search` or queries `event_vec`. Only tag inverted + open_loop + in-memory <=800 gist dot product.
  - F14: Automatic injection reads ONLY `gist_safe` and `text_safe` projection columns (never raw columns).
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import json
import re
import sqlite3
import threading
import time
import unicodedata
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

import numpy as np

from memservice.models import Hit, ProbeMode, Suggestion, SuggestionReason
from memservice.narrative import Fact, NarrativeRenderer, normalize_text, verify_narrative
from memservice.retrieval import _decay, estimate_tokens
from memservice.safety import detect_flagged, truncate_token_safe

MAX_ACTIVE_GIST_NODES = 800
DEFAULT_TOTAL_BUDGET_MS = 250.0
DEFAULT_EMBED_TIMEOUT_MS = 200.0
DEFAULT_MIN_TURN_INTERVAL = 5
DEFAULT_GIST_THRESHOLD = 0.55
DEFAULT_COOLDOWN_HOURS = 24.0
DEFAULT_MAX_SUGGESTION_CHARS = 25

_CJK_STOP_BIGRAMS = frozenset(
    {
        "我们", "你们", "他们", "这个", "那个", "什么", "怎么", "为什么",
        "一下", "可以", "需要", "应该", "还是", "或者", "因为", "所以",
        "已经", "目前", "现在", "今天", "昨天", "明天", "问题", "情况",
        "讨论", "看看", "继续", "一下", "是否", "尚未", "没有", "还没",
        "关于", "进行", "处理", "确认", "方案", "时候", "东西", "地方",
    }
)


def _cjk_informative_bigrams(norm_str: str) -> set[str]:
    """Extract non-stopword CJK bigrams for unspaced Chinese overlap matching."""
    chunks = re.findall(r"[\u4e00-\u9fff]{2,}", norm_str)
    out: set[str] = set()
    for ch in chunks:
        for i in range(len(ch) - 1):
            bg = ch[i : i + 2]
            if bg not in _CJK_STOP_BIGRAMS:
                out.add(bg)
    return out


def _project_concise_safe_clause(safe_body: str, max_chars: int) -> str:
    """Select a concise <= max_chars clause from a safe projection without splitting ASCII tokens."""
    s = safe_body.strip()
    if len(s) <= max_chars:
        return s
    # Prefer the first clause split on Chinese/ASCII punctuation if informative
    clauses = [c.strip() for c in re.split(r"[；;，,。！？!?]+", s) if c.strip()]
    for c in clauses:
        if 4 <= len(c) <= max_chars:
            return c
    # Fall back to token-safe prefix within max_chars (never slicing ASCII identifiers/model names)
    return truncate_token_safe(s, max_chars)


def _format_cn_relative_time(ts: str, now: datetime) -> str:
    """Render Chinese relative time at injection only — never persisted (50 §4)."""
    dt = datetime.fromisoformat(ts)
    delta_sec = max(0.0, (now - dt).total_seconds())
    days = int(delta_sec // 86400)
    if days == 0:
        hours = int(delta_sec // 3600)
        return f"{hours}小时前" if hours > 0 else "今天"
    if days == 1:
        return "昨天"
    if days == 2:
        return "前天"
    if days < 30:
        return f"{days}天前"
    months = max(1, days // 30)
    return f"{months}个月前"


def _extract_terms(turn_ctx: str) -> list[str]:
    cleaned = unicodedata.normalize("NFKC", turn_ctx).strip().lower()
    if not cleaned:
        return []
    parts = [p for p in re.split(r"[\s,，。；;、/|\\?!？！:：()（）\[\]\"'「」『』]+", cleaned) if p]
    return list(dict.fromkeys(parts))


def _write_probe_audit(
    conn: sqlite3.Connection,
    *,
    action: str,
    meta: dict[str, Any],
    now: datetime,
) -> str:
    ts = now.astimezone(timezone.utc).isoformat()
    nonce = uuid.uuid4().hex[:8]
    raw = f"audit:{action}:{ts}:{nonce}"
    ev_id = hashlib.sha256(f"system|system:probe|0|system|audit|{raw}".encode("utf-8")).hexdigest()[:32]
    raw_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    conn.execute(
        "INSERT INTO event_log"
        "(event_id, harness, session_id, turn, ts, role, kind, raw, raw_hash, meta, ingest_lag_ms)"
        " VALUES(?, 'system', 'system:probe', 0, ?, 'system', 'audit', ?, ?, ?, 0)",
        (ev_id, ts, raw, raw_hash, json.dumps({"action": action, **meta}, ensure_ascii=False)),
    )
    conn.commit()
    return ev_id


def _build_safe_short_sentence(
    facts: list[Fact],
    *,
    relative_time: str,
    max_chars: int = DEFAULT_MAX_SUGGESTION_CHARS,
) -> str:
    """Build a deterministic <= max_chars sentence strictly from safe FactSet items."""
    loop_fact = next((f for f in facts if f.kind == "open_loop"), None)
    pred_fact = next((f for f in facts if f.kind == "predicate"), None)
    primary = loop_fact.text if loop_fact is not None else (pred_fact.text if pred_fact is not None else "")
    if not primary:
        return ""

    # Prefer including relative time when it fits within max_chars (25 chars per 50 §2.1)
    if relative_time and relative_time != "今天":
        cand_with_time = f"{relative_time}{primary}，要继续吗？"
        if len(cand_with_time) <= max_chars:
            return cand_with_time
        cand_short_time = f"{relative_time}{primary}"
        if len(cand_short_time) <= max_chars:
            return cand_short_time

    cand_plain = f"上次的{primary}，要继续吗？"
    if len(cand_plain) <= max_chars:
        return cand_plain
    if len(primary) <= max_chars:
        return primary
    return truncate_token_safe(primary, max_chars)


def narrate(
    hit: Hit,
    facts: list[Fact],
    *,
    llm_fn: Callable[[str], str] | None = None,
    relative_time: str | None = None,
    renderer: NarrativeRenderer | None = None,
    max_chars: int = DEFAULT_MAX_SUGGESTION_CHARS,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Mandatory F6 narrative verification gate for proactive Suggestions (50 §2.1, 40 §4).

    25-char suggestions are NOT exempt: every Suggestion MUST be a Hit struct (F5)
    and MUST pass `verify_narrative()` over its safe FactSet before injection.
    """
    if not isinstance(hit, Hit):
        raise TypeError(f"F5/F6 violation: narrate() requires Hit/Suggestion, got {type(hit).__name__}")

    # Exercise F5 struct-only renderer contract on the Hit/Suggestion
    active_renderer = renderer or NarrativeRenderer()
    _ = active_renderer.render(hit)

    rel_time = relative_time or ""
    candidate = ""
    used_fallback = False

    if llm_fn is not None:
        fact_lines = "\n".join(f"- [{f.kind}] {f.text}" for f in facts)
        prompt = (
            f"用不超过{max_chars}个字自然提起以下未完成事项，禁止添加事实清单之外的任何实体、数字或时间：\n"
            f"{fact_lines}"
        )
        try:
            raw_out = llm_fn(prompt)
            candidate = raw_out.strip() if isinstance(raw_out, str) else ""
        except Exception:
            candidate = ""

    verdict = None
    if candidate and len(candidate) <= max_chars:
        v = verify_narrative(candidate, facts, relative_time=rel_time or None)
        if v.passed:
            verdict = v

    if verdict is None:
        used_fallback = True
        candidate = _build_safe_short_sentence(facts, relative_time=rel_time, max_chars=max_chars)
        verdict = verify_narrative(candidate, facts, relative_time=rel_time or None)

    return {
        "passed": bool(verdict.passed and 0 < len(candidate) <= max_chars),
        "sentence": candidate if verdict.passed else "",
        "fallback": used_fallback,
        "verdict": verdict,
        "confidence": max(0.1, round(hit.confidence - (0.15 if used_fallback else 0.0), 4)),
    }


def build_injection_payload(suggestion: Suggestion) -> dict[str, Any]:
    """Build the minimal context-injection payload using ONLY safe projection fields (F14, 50 §3.1)."""
    if not isinstance(suggestion, Suggestion):
        raise TypeError(f"expected Suggestion, got {type(suggestion).__name__}")
    return {
        "anchor_id": suggestion.anchor_id,
        "ev_ids": list(suggestion.ev_ids),
        "loop_id": suggestion.loop_id,
        "reason": suggestion.reason,
        "relative_time": suggestion.relative_time,
        "probe_mode": suggestion.probe_mode,
        "safe_projection": suggestion.snippet,
        "rendered": suggestion.rendered,
        "confidence": suggestion.confidence,
    }


class _GistVectorCache:
    """In-memory cache of <= 800 active core_node vectors, incrementally refreshed from embedding_vec (50 §1)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._by_node: dict[str, tuple[str, np.ndarray]] = {}
        self._matrix_ids: list[str] = []
        self._matrix: np.ndarray | None = None

    def sync(self, conn: sqlite3.Connection) -> tuple[list[str], np.ndarray | None]:
        """Incrementally sync active node vectors from SQLite without computing any new embeddings."""
        rows = conn.execute(
            "SELECT e.target_id, e.dim, e.vec, e.updated_ts "
            "FROM embedding_vec e "
            "JOIN core_node n ON n.node_id = e.target_id "
            "JOIN visible_event v ON v.event_id = n.first_seen_ev "
            "WHERE e.target_kind = 'node' AND n.state = 'active' "
            "ORDER BY n.weight DESC, n.node_id ASC LIMIT ?",
            (MAX_ACTIVE_GIST_NODES,),
        ).fetchall()

        with self._lock:
            live_ids = {str(r["target_id"]) for r in rows}
            dirty = False

            # Drop nodes no longer active
            for stale in list(self._by_node.keys()):
                if stale not in live_ids:
                    del self._by_node[stale]
                    dirty = True

            # Insert or update only rows whose updated_ts changed
            for r in rows:
                nid = str(r["target_id"])
                uts = str(r["updated_ts"])
                cached = self._by_node.get(nid)
                if cached is not None and cached[0] == uts:
                    continue
                vec = np.frombuffer(r["vec"], dtype=np.float32).copy()
                norm = float(np.linalg.norm(vec))
                if norm > 0.0:
                    vec /= norm
                self._by_node[nid] = (uts, vec)
                dirty = True

            if dirty or (self._matrix is None and self._by_node):
                if not self._by_node:
                    self._matrix_ids = []
                    self._matrix = None
                else:
                    ordered = sorted(self._by_node.keys())
                    self._matrix_ids = ordered
                    self._matrix = np.vstack([self._by_node[nid][1] for nid in ordered]).astype(np.float32)

            return self._matrix_ids, self._matrix


@dataclass
class _ProbeCandidate:
    node_id: str
    loop_id: str | None
    reason: SuggestionReason
    safe_body: str
    gist_safe: str
    ts: str
    last_touch_ts: str
    weight: float
    channel_score: float
    ev_ids: list[str]
    confidence: float


class SQLiteProber:
    """M3 turn-start proactive recall engine implementing `Prober` Protocol (50-M3-PROACTIVE.md)."""

    def __init__(
        self,
        conn: sqlite3.Connection,
        *,
        embedder: Any = None,
        llm_fn: Callable[[str], str] | None = None,
        total_budget_ms: float = DEFAULT_TOTAL_BUDGET_MS,
        embed_timeout_ms: float = DEFAULT_EMBED_TIMEOUT_MS,
        min_turn_interval: int = DEFAULT_MIN_TURN_INTERVAL,
        gist_threshold: float = DEFAULT_GIST_THRESHOLD,
        cooldown_hours: float = DEFAULT_COOLDOWN_HOURS,
        max_chars: int = DEFAULT_MAX_SUGGESTION_CHARS,
        clock: Callable[[], float] = time.perf_counter,
    ) -> None:
        self._conn = conn
        self._embedder_override = embedder
        self._llm_fn = llm_fn
        self._total_budget_ms = float(total_budget_ms)
        self._embed_timeout_ms = float(embed_timeout_ms)
        self._min_turn_interval = int(min_turn_interval)
        self._gist_threshold = float(gist_threshold)
        self._cooldown_hours = float(cooldown_hours)
        self._max_chars = int(max_chars)
        self._clock = clock
        self._gist_cache = _GistVectorCache()
        self._renderer = NarrativeRenderer(conn)
        self._embed_pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        self.last_probe_mode: ProbeMode = "tag_plus_gist"
        self.last_elapsed_ms: float = 0.0
        self.last_blocked_count: int = 0

    def warmup(self) -> float:
        """Pre-warm embedder (dummy query vector) + in-memory gist cache to eliminate first-probe cold start."""
        t0 = self._clock()
        self._gist_cache.sync(self._conn)
        _ = self._embed_with_timeout("warmup 预热查询向量")
        return (self._clock() - t0) * 1000.0

    def _get_embedder(self) -> Any:
        if self._embedder_override is not None:
            return self._embedder_override
        from memservice.embeddings import get_default_embedder

        return get_default_embedder()

    def _embed_with_timeout(self, turn_ctx: str) -> tuple[np.ndarray | None, bool]:
        """Run a single query embedding bounded by `embed_timeout_ms` (50 §1.2)."""
        embedder = self._get_embedder()

        def _call() -> np.ndarray:
            if hasattr(embedder, "embed_query"):
                return np.asarray(embedder.embed_query(turn_ctx), dtype=np.float32)
            return np.asarray(embedder.embed(turn_ctx), dtype=np.float32)

        t_emb0 = self._clock()
        fut = self._embed_pool.submit(_call)
        try:
            vec = fut.result(timeout=max(0.001, self._embed_timeout_ms / 1000.0))
        except concurrent.futures.TimeoutError:
            self._embed_pool.shutdown(wait=False, cancel_futures=True)
            self._embed_pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
            return None, True
        except Exception:
            return None, True

        emb_ms = (self._clock() - t_emb0) * 1000.0
        if emb_ms > self._embed_timeout_ms:
            return None, True

        norm = float(np.linalg.norm(vec))
        if norm > 0.0:
            vec = vec / norm
        return vec, False

    def _tag_channel_nodes(self, turn_ctx: str) -> dict[str, float]:
        """Channel 1: exact tag / tag_alias inverted lookup + open_loop safe-term match (NO ANN)."""
        terms = _extract_terms(turn_ctx)
        if not terms:
            return {}
        norm_ctx = normalize_text(turn_ctx)
        scores: dict[str, float] = {}

        # 1a) Registered tag & tag_alias inverted index -> core_node
        tag_rows = self._conn.execute(
            "SELECT t.tag_id, t.name, tl.target_id AS node_id "
            "FROM tag t "
            "JOIN tag_link tl ON tl.tag_id = t.tag_id "
            "JOIN core_node n ON n.node_id = tl.target_id "
            "JOIN visible_event v ON v.event_id = n.first_seen_ev "
            "WHERE tl.target_kind = 'node' AND n.state = 'active'"
        ).fetchall()
        alias_rows = self._conn.execute(
            "SELECT ta.alias, tl.target_id AS node_id "
            "FROM tag_alias ta "
            "JOIN tag_link tl ON tl.tag_id = ta.tag_id "
            "JOIN core_node n ON n.node_id = tl.target_id "
            "JOIN visible_event v ON v.event_id = n.first_seen_ev "
            "WHERE tl.target_kind = 'node' AND n.state = 'active'"
        ).fetchall()

        matched_counts: dict[str, int] = {}
        for r in tag_rows:
            t_norm = normalize_text(str(r["name"]))
            if t_norm and (t_norm in norm_ctx or any(t_norm in normalize_text(tm) for tm in terms)):
                nid = str(r["node_id"])
                matched_counts[nid] = matched_counts.get(nid, 0) + 1
        for r in alias_rows:
            a_norm = normalize_text(str(r["alias"]))
            if a_norm and (a_norm in norm_ctx or any(a_norm in normalize_text(tm) for tm in terms)):
                nid = str(r["node_id"])
                matched_counts[nid] = matched_counts.get(nid, 0) + 1

        for nid, cnt in matched_counts.items():
            scores[nid] = min(1.0, 0.7 + 0.15 * cnt)

        # 1b) Direct overlap with active open_loop.text_safe (only safe projection column — F14)
        ctx_bigrams = _cjk_informative_bigrams(norm_ctx)
        loop_rows = self._conn.execute(
            "SELECT ol.node_id, ol.text_safe "
            "FROM open_loop ol "
            "JOIN core_node n ON n.node_id = ol.node_id "
            "JOIN visible_event v ON v.event_id = n.first_seen_ev "
            "WHERE ol.state = 'open' AND ol.closed_ts IS NULL AND n.state = 'active'"
        ).fetchall()
        for r in loop_rows:
            safe_norm = normalize_text(str(r["text_safe"]))
            if not safe_norm:
                continue
            term_overlap = sum(
                1 for tm in terms if len(normalize_text(tm)) >= 2 and normalize_text(tm) in safe_norm
            )
            bg_overlap = len(ctx_bigrams & _cjk_informative_bigrams(safe_norm))
            if term_overlap > 0 or bg_overlap > 0:
                nid = str(r["node_id"])
                if term_overlap > 0:
                    bonus = min(1.0, 0.7 + 0.15 * term_overlap)
                else:
                    ratio = bg_overlap / max(1, len(ctx_bigrams))
                    bonus = min(1.0, 0.25 + 0.75 * ratio)
                scores[nid] = min(1.5, scores.get(nid, 0.0) + bonus)

        return scores

    def _gist_channel_nodes(self, q_vec: np.ndarray, now: datetime) -> dict[str, float]:
        """Channel 2: O(n*d) brute-force cosine dot product over <=800 cached active node vectors (50 §1.1)."""
        ids, mat = self._gist_cache.sync(self._conn)
        if not ids or mat is None:
            return {}
        if mat.shape[1] != q_vec.shape[0]:
            return {}

        sims = mat @ q_vec
        above = np.where(sims >= self._gist_threshold)[0]
        if len(above) == 0:
            return {}

        cand_ids = [ids[int(i)] for i in above]
        ph = ",".join("?" for _ in cand_ids)
        touch_rows = self._conn.execute(
            f"SELECT node_id, last_touch_ts FROM core_node WHERE node_id IN ({ph}) AND state = 'active'",
            cand_ids,
        ).fetchall()
        touch_by_id = {str(r["node_id"]): str(r["last_touch_ts"]) for r in touch_rows}

        out: dict[str, float] = {}
        for idx in above:
            nid = ids[int(idx)]
            lt = touch_by_id.get(nid)
            if not lt:
                continue
            age_hours = (now - datetime.fromisoformat(lt)).total_seconds() / 3600.0
            if age_hours > self._cooldown_hours:
                out[nid] = float(sims[int(idx)])
        return out

    def _resolve_visible_ev_ids(self, node_id: str) -> list[str]:
        row = self._conn.execute(
            "SELECT first_seen_ev, turns FROM core_node WHERE node_id = ?", (node_id,)
        ).fetchone()
        if row is None:
            return []
        raw_ids: list[str] = [str(row["first_seen_ev"])]
        if row["turns"]:
            for t in json.loads(row["turns"]):
                if isinstance(t, dict) and t.get("ev") and str(t["ev"]) not in raw_ids:
                    raw_ids.append(str(t["ev"]))
        ph = ",".join("?" for _ in raw_ids)
        vis_rows = self._conn.execute(
            f"SELECT event_id FROM visible_event WHERE event_id IN ({ph}) ORDER BY seq ASC",
            raw_ids,
        ).fetchall()
        return [str(r["event_id"]) for r in vis_rows]

    def _frequency_blocked(self, session_id: str | None, turn: int | None) -> bool:
        if not session_id or turn is None or self._min_turn_interval <= 0:
            return False
        row = self._conn.execute(
            "SELECT turn FROM probe_mention WHERE session_id = ? ORDER BY turn DESC LIMIT 1",
            (session_id,),
        ).fetchone()
        if row is None:
            return False
        return (int(turn) - int(row["turn"])) < self._min_turn_interval

    def probe(
        self,
        turn_ctx: str,
        *,
        session_id: str | None = None,
        turn: int | None = None,
        now: datetime | None = None,
    ) -> Suggestion | None:
        """Run low-cost turn-start probe (tag + open_loop + <=800 gist dot product, NO ANN — F8).

        Returns a verified Suggestion (Hit subclass) or None.
        """
        t_start = self._clock()
        ref = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        self.last_blocked_count = 0

        if not isinstance(turn_ctx, str) or not turn_ctx.strip():
            self.last_probe_mode = "tag_plus_gist"
            self.last_elapsed_ms = (self._clock() - t_start) * 1000.0
            return None

        if self._frequency_blocked(session_id, turn):
            self.last_probe_mode = "tag_plus_gist"
            self.last_elapsed_ms = (self._clock() - t_start) * 1000.0
            return None

        # Step 1: Tag & open_loop inverted channel (fast, deterministic)
        tag_scores = self._tag_channel_nodes(turn_ctx)

        # Step 2: Gist semantic channel with strict 200ms embed / 250ms total budget fallback (50 §1.2)
        gist_scores: dict[str, float] = {}
        probe_mode: ProbeMode = "tag_plus_gist"
        elapsed_ms = (self._clock() - t_start) * 1000.0
        if elapsed_ms >= self._total_budget_ms:
            probe_mode = "tag_only_budget_exceeded"
        else:
            q_vec, timed_out = self._embed_with_timeout(turn_ctx)
            elapsed_ms = (self._clock() - t_start) * 1000.0
            if timed_out:
                probe_mode = "tag_only_embed_timeout"
            elif elapsed_ms >= self._total_budget_ms:
                probe_mode = "tag_only_budget_exceeded"
            elif q_vec is not None:
                gist_scores = self._gist_channel_nodes(q_vec, ref)
                if (self._clock() - t_start) * 1000.0 > self._total_budget_ms:
                    gist_scores = {}
                    probe_mode = "tag_only_budget_exceeded"

        self.last_probe_mode = probe_mode

        merged_nodes: dict[str, float] = {}
        for nid, sc in tag_scores.items():
            merged_nodes[nid] = max(merged_nodes.get(nid, 0.0), sc)
        for nid, sc in gist_scores.items():
            merged_nodes[nid] = max(merged_nodes.get(nid, 0.0), sc)

        if not merged_nodes:
            self.last_elapsed_ms = (self._clock() - t_start) * 1000.0
            return None

        # Step 3: Load ONLY safe projection columns (gist_safe, text_safe — F14) and apply pollution isolation
        node_ids = sorted(merged_nodes.keys())
        ph = ",".join("?" for _ in node_ids)
        node_rows = self._conn.execute(
            f"SELECT n.node_id, n.gist_safe, n.last_touch_ts, n.weight "
            f"FROM core_node n "
            f"JOIN visible_event v ON v.event_id = n.first_seen_ev "
            f"WHERE n.node_id IN ({ph}) AND n.state = 'active'",
            node_ids,
        ).fetchall()

        candidates: list[_ProbeCandidate] = []
        for nr in node_rows:
            nid = str(nr["node_id"])
            gist_safe = str(nr["gist_safe"] or "").strip()
            last_touch_ts = str(nr["last_touch_ts"])
            weight = float(nr["weight"])
            ch_score = merged_nodes[nid]
            ev_ids = self._resolve_visible_ev_ids(nid)
            if not ev_ids:
                continue

            # Check open_loops attached to this node first (50 §2: primary proactive material)
            loops = self._conn.execute(
                "SELECT loop_id, text_safe, opened_ts, last_seen_ts, flagged "
                "FROM open_loop "
                "WHERE node_id = ? AND state = 'open' AND closed_ts IS NULL "
                "ORDER BY last_seen_ts DESC, loop_id ASC",
                (nid,),
            ).fetchall()

            added_loop_candidate = False
            for lr in loops:
                lid = str(lr["loop_id"])
                l_safe = str(lr["text_safe"] or "").strip()
                l_flagged = int(lr["flagged"]) == 1 or detect_flagged(l_safe)[0]
                if l_flagged or not l_safe:
                    self.last_blocked_count += 1
                    _write_probe_audit(
                        self._conn,
                        action="injection_blocked",
                        meta={
                            "layer": "open_loop",
                            "target_id": lid,
                            "node_id": nid,
                            "reason": "flagged" if l_flagged else "empty_safe_projection",
                        },
                        now=ref,
                    )
                    continue

                candidates.append(
                    _ProbeCandidate(
                        node_id=nid,
                        loop_id=lid,
                        reason="open_loop",
                        safe_body=l_safe,
                        gist_safe=gist_safe,
                        ts=str(lr["last_seen_ts"]),
                        last_touch_ts=last_touch_ts,
                        weight=weight * 1.2,
                        channel_score=ch_score,
                        ev_ids=ev_ids,
                        confidence=min(0.95, max(0.55, ch_score)),
                    )
                )
                added_loop_candidate = True

            if added_loop_candidate:
                continue

            # Fallback to stale active node via gist_safe ONLY (F14)
            node_flagged = detect_flagged(gist_safe)[0]
            if node_flagged or not gist_safe:
                self.last_blocked_count += 1
                _write_probe_audit(
                    self._conn,
                    action="injection_blocked",
                    meta={
                        "layer": "core_node",
                        "target_id": nid,
                        "reason": "flagged" if node_flagged else "empty_safe_projection",
                    },
                    now=ref,
                )
                continue

            candidates.append(
                _ProbeCandidate(
                    node_id=nid,
                    loop_id=None,
                    reason="stale_node",
                    safe_body=gist_safe,
                    gist_safe=gist_safe,
                    ts=last_touch_ts,
                    last_touch_ts=last_touch_ts,
                    weight=weight,
                    channel_score=ch_score,
                    ev_ids=ev_ids,
                    confidence=min(0.9, max(0.5, ch_score)),
                )
            )

        if not candidates:
            self.last_elapsed_ms = (self._clock() - t_start) * 1000.0
            return None

        # Step 4: Rank with 30 §2 time decay + deterministic total-order tie-break (50 §4, 00 §10)
        scored: list[tuple[float, str, str, _ProbeCandidate]] = []
        for c in candidates:
            decayed = c.channel_score * c.weight * _decay(c.last_touch_ts, "core", ref)
            scored.append((round(decayed, 12), c.node_id, c.loop_id or "", c))
        scored.sort(key=lambda item: (-item[0], item[1], item[2]))

        # Step 5: Assemble Suggestion (Hit) -> MANDATORY F6 narrate() verification -> record mention
        for final_score, _nid, _lid, cand in scored:
            rel_time = _format_cn_relative_time(cand.ts, ref)
            primary_ev = cand.ev_ids[0]

            # Build FactSet strictly from safe projection fields (F14, positional args)
            # Reserve space for relative_time so <= 25-char sentences cover both time + core fact
            time_prefix_len = len(rel_time) if (rel_time and rel_time != "今天") else 0
            body_limit = max(6, self._max_chars - time_prefix_len)
            concise_safe = _project_concise_safe_clause(cand.safe_body, body_limit)
            facts: list[Fact] = []
            if rel_time and rel_time != "今天":
                facts.append(Fact("f_time", "time", rel_time, primary_ev, cand.node_id))
            if cand.reason == "open_loop":
                facts.append(Fact("f_loop_1", "open_loop", concise_safe, primary_ev, cand.node_id))
            else:
                facts.append(Fact("f_pred_1", "predicate", concise_safe, primary_ev, cand.node_id))

            draft = Suggestion(
                snippet=cand.safe_body,
                anchor_id=cand.node_id,
                ev_ids=cand.ev_ids,
                ts=cand.ts,
                confidence=cand.confidence,
                tokens=estimate_tokens(cand.safe_body),
                reason=cand.reason,
                loop_id=cand.loop_id,
                probe_mode=probe_mode,
                rendered="",
                mention_id=None,
                relative_time=rel_time,
                score=final_score,
            )

            nar = narrate(
                draft,
                facts,
                llm_fn=self._llm_fn,
                relative_time=rel_time if rel_time != "今天" else None,
                renderer=self._renderer,
                max_chars=self._max_chars,
                now=ref,
            )
            if not nar["passed"] or not nar["sentence"]:
                self.last_blocked_count += 1
                _write_probe_audit(
                    self._conn,
                    action="injection_blocked",
                    meta={
                        "layer": "narrative",
                        "target_id": cand.loop_id or cand.node_id,
                        "reason": "narrative_rejected",
                    },
                    now=ref,
                )
                continue

            mention_id = f"pm_{uuid.uuid4().hex[:16]}"
            ts_iso = ref.isoformat()
            self._conn.execute(
                "INSERT INTO probe_mention"
                "(mention_id, session_id, turn, node_id, loop_id, reason, probe_mode,"
                " rendered, responded, created_ts, updated_ts)"
                " VALUES(?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)",
                (
                    mention_id,
                    session_id or "default",
                    int(turn) if turn is not None else 0,
                    cand.node_id,
                    cand.loop_id,
                    cand.reason,
                    probe_mode,
                    str(nar["sentence"]),
                    ts_iso,
                    ts_iso,
                ),
            )
            self._conn.commit()

            self.last_elapsed_ms = (self._clock() - t_start) * 1000.0
            return Suggestion(
                snippet=cand.safe_body,
                anchor_id=cand.node_id,
                ev_ids=cand.ev_ids,
                ts=cand.ts,
                confidence=float(nar["confidence"]),
                tokens=estimate_tokens(str(nar["sentence"])),
                reason=cand.reason,
                loop_id=cand.loop_id,
                probe_mode=probe_mode,
                rendered=str(nar["sentence"]),
                mention_id=mention_id,
                relative_time=rel_time,
                score=final_score,
            )

        self.last_elapsed_ms = (self._clock() - t_start) * 1000.0
        return None


def record_probe_response(
    conn: sqlite3.Connection,
    mention_id: str,
    responded: bool,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Record whether the user responded to a proactive mention; cool open_loop after 2 misses (50 §2.2)."""
    ref = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    ts = ref.isoformat()
    row = conn.execute(
        "SELECT mention_id, node_id, loop_id FROM probe_mention WHERE mention_id = ?",
        (mention_id,),
    ).fetchone()
    if row is None:
        raise ValueError(f"probe_mention not found: {mention_id!r}")

    conn.execute(
        "UPDATE probe_mention SET responded = ?, updated_ts = ? WHERE mention_id = ?",
        (1 if responded else 0, ts, mention_id),
    )

    cooled = False
    loop_id = row["loop_id"]
    if not responded and loop_id:
        recent = conn.execute(
            "SELECT responded FROM probe_mention "
            "WHERE loop_id = ? AND responded IS NOT NULL "
            "ORDER BY created_ts DESC, mention_id DESC LIMIT 2",
            (loop_id,),
        ).fetchall()
        if len(recent) == 2 and all(int(r["responded"]) == 0 for r in recent):
            conn.execute(
                "UPDATE open_loop SET state = 'cooling', last_seen_ts = ? "
                "WHERE loop_id = ? AND state = 'open'",
                (ts, loop_id),
            )
            _write_probe_audit(
                conn,
                action="open_loop_cooled",
                meta={"loop_id": loop_id, "node_id": row["node_id"], "consecutive_unresponded": 2},
                now=ref,
            )
            cooled = True

    conn.commit()
    return {"mention_id": mention_id, "responded": responded, "cooled": cooled, "loop_id": loop_id}


def probe(
    turn_ctx: str,
    *,
    conn: sqlite3.Connection,
    embedder: Any = None,
    llm_fn: Callable[[str], str] | None = None,
    session_id: str | None = None,
    turn: int | None = None,
    now: datetime | None = None,
    **kwargs: Any,
) -> Suggestion | None:
    """Module-level convenience entry point matching 00 §4.1 & §9."""
    prober = SQLiteProber(conn, embedder=embedder, llm_fn=llm_fn, **kwargs)
    return prober.probe(turn_ctx, session_id=session_id, turn=turn, now=now)
