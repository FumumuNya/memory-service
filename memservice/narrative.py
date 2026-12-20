"""M2b Narrative generation, deterministic FactSet projection, verifiable-token check, and F5 renderer (40 §4)."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import unicodedata
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Literal

from memservice.models import Hit

FactKind = Literal["entity", "predicate", "value", "time", "open_loop"]

COVERAGE_THRESHOLD = 0.6

_CN_MONTH_MAP: dict[str, tuple[str, ...]] = {
    "1": ("一月", "1月", "一月份", "1月份"),
    "2": ("二月", "2月", "二月份", "2月份"),
    "3": ("三月", "3月", "三月份", "3月份"),
    "4": ("四月", "4月", "四月份", "4月份"),
    "5": ("五月", "5月", "五月份", "5月份"),
    "6": ("六月", "6月", "六月份", "6月份"),
    "7": ("七月", "7月", "七月份", "7月份"),
    "8": ("八月", "8月", "八月份", "8月份"),
    "9": ("九月", "9月", "九月份", "9月份"),
    "10": ("十月", "10月", "十月份", "10月份"),
    "11": ("十一月", "11月", "十一月份", "11月份"),
    "12": ("十二月", "12月", "十二月份", "12月份"),
}

_MONTH_REVERSE: dict[str, str] = {}
for _num, _forms in _CN_MONTH_MAP.items():
    for _f in _forms:
        _MONTH_REVERSE[_f] = _num

_TIME_EXPR_RE = re.compile(
    r"(?:"
    r"\d{4}-\d{1,2}-\d{1,2}"
    r"|\d{4}年(?:\d{1,2}月(?:\d{1,2}[日号])?)?"
    r"|(?:十[一二]|[一二三四五六七八九十]|\d{1,2})月份?"
    r"|(?:[一二两三四五六七八九十百]+|\d+)(?:天|周|星期|个月|月|年|小时)前"
    r"|去年(?:春天|夏天|秋天|冬天|年底|年初)?"
    r"|今年(?:春天|夏天|秋天|冬天|年底|年初)?"
    r"|上(?:个月|周|星期)|前天|昨天|今天|上周|上月"
    r")"
)

# Strictly paired quote/book-title delimiters (prevents cross-sentence mismatched pairs)
_QUOTED_RE = re.compile(
    r"「([^「」]{1,60})」"
    r"|『([^『』]{1,60})』"
    r"|《([^《》]{1,60})》"
    r"|\"([^\"\n]{1,60})\""
    r"|“([^“”]{1,60})”"
    r"|`([^`\n]{1,60})`"
)

# ASCII-specific lookarounds (Python \b treats CJK chars as \w and fails on "用Redis绕过"/"重试42次")
_ASCII_ID_RE = re.compile(r"(?<![A-Za-z0-9_])[A-Za-z][A-Za-z0-9_./:-]{1,}(?![A-Za-z0-9_])")
_NUMBER_RE = re.compile(r"(?<![A-Za-z0-9_.])\d+(?:\.\d+)?%?(?![A-Za-z0-9_])")


@dataclass(frozen=True)
class Fact:
    fact_id: str
    kind: FactKind
    text: str
    ev_id: str
    anchor_id: str | None = None
    span: tuple[int, int] | None = None  # Replay/highlight only; NEVER used for verification (40 §4.3)
    aliases: tuple[str, ...] = ()


@dataclass(frozen=True)
class VerifiableToken:
    kind: Literal["time", "quoted", "ascii", "number"]
    value: str


@dataclass(frozen=True)
class VerificationResult:
    passed: bool
    weighted_coverage: float
    open_loops_covered: bool
    out_of_bounds_tokens: list[str]
    time_consistent: bool
    covered_fact_ids: list[str] = field(default_factory=list)
    missed_fact_ids: list[str] = field(default_factory=list)
    reasons: list[str] = field(default_factory=list)


def normalize_text(text: str) -> str:
    """NFKC + lowercase + strip whitespace/punctuation for matching (40 §4.3)."""
    s = unicodedata.normalize("NFKC", text).lower()
    return re.sub(r"[\s\W_]+", "", s, flags=re.UNICODE)


def _normalize_number(text: str) -> str:
    """Normalize numeric token while preserving decimal point and percent sign."""
    return unicodedata.normalize("NFKC", text).strip().lower()


_CN_DIGITS: dict[str, int] = {
    "一": 1,
    "二": 2,
    "两": 2,
    "三": 3,
    "四": 4,
    "五": 5,
    "六": 6,
    "七": 7,
    "八": 8,
    "九": 9,
}
_INT_TO_CN_BASE: dict[int, tuple[str, ...]] = {
    1: ("一",),
    2: ("二", "两"),
    3: ("三",),
    4: ("四",),
    5: ("五",),
    6: ("六",),
    7: ("七",),
    8: ("八",),
    9: ("九",),
    10: ("十",),
}
_REL_TIME_RE = re.compile(r"^([一二两三四五六七八九十]+|\d+)(天|周|星期|个月|月|年|小时)前$")


def _parse_small_cn_or_int(token: str) -> int | None:
    if token.isdigit():
        val = int(token)
        return val if 1 <= val <= 99 else None
    if token == "十":
        return 10
    if "十" in token:
        parts = token.split("十", 1)
        tens = 1 if parts[0] == "" else _CN_DIGITS.get(parts[0])
        ones = 0 if parts[1] == "" else _CN_DIGITS.get(parts[1])
        if tens is None or ones is None:
            return None
        return tens * 10 + ones
    return _CN_DIGITS.get(token)


def _cn_forms_for_int(n: int) -> tuple[str, ...]:
    if n in _INT_TO_CN_BASE:
        return _INT_TO_CN_BASE[n]
    if 11 <= n <= 19:
        return (f"十{_INT_TO_CN_BASE[n - 10][0]}",)
    if 20 <= n <= 99:
        tens, ones = divmod(n, 10)
        t_str = _INT_TO_CN_BASE[tens][0]
        return (f"{t_str}十",) if ones == 0 else (f"{t_str}十{_INT_TO_CN_BASE[ones][0]}",)
    return ()


def _time_equivalents(expr: str) -> set[str]:
    """Expand a time expression to canonical month/relative-time equivalents (NEVER bare digits like '8')."""
    norm = normalize_text(expr)
    out = {norm}
    if norm in _MONTH_REVERSE:
        m_num = _MONTH_REVERSE[norm]
        for form in _CN_MONTH_MAP[m_num]:
            out.add(normalize_text(form))
    m_rel = _REL_TIME_RE.match(norm)
    if m_rel:
        num_val = _parse_small_cn_or_int(m_rel.group(1))
        unit = m_rel.group(2)
        if num_val is not None:
            out.add(f"{num_val}{unit}前")
            for cn in _cn_forms_for_int(num_val):
                out.add(f"{cn}{unit}前")
    return out


def extract_time_expressions(text: str) -> list[str]:
    """Extract normalized time expressions from text using syntax patterns (no NER)."""
    nfkc = unicodedata.normalize("NFKC", text)
    return [normalize_text(m.group(0)) for m in _TIME_EXPR_RE.finditer(nfkc) if m.group(0).strip()]


def _extract_typed_verifiable_tokens(text: str) -> list[VerifiableToken]:
    """Extract typed verifiable tokens (time, quoted, ascii, number) with CJK-safe boundaries (40 §4.3)."""
    nfkc = unicodedata.normalize("NFKC", text)
    tokens: list[VerifiableToken] = []
    seen: set[tuple[str, str]] = set()

    def _add(kind: Literal["time", "quoted", "ascii", "number"], val: str) -> None:
        if val and (kind, val) not in seen:
            seen.add((kind, val))
            tokens.append(VerifiableToken(kind=kind, value=val))

    time_spans: list[tuple[int, int]] = []
    for m in _TIME_EXPR_RE.finditer(nfkc):
        time_spans.append(m.span())
        _add("time", normalize_text(m.group(0)))

    for m in _QUOTED_RE.finditer(nfkc):
        inner = next((g for g in m.groups() if g is not None), "")
        _add("quoted", normalize_text(inner))

    ascii_spans: list[tuple[int, int]] = []
    for m in _ASCII_ID_RE.finditer(nfkc):
        ascii_spans.append(m.span())
        _add("ascii", normalize_text(m.group(0)))

    excluded_spans = time_spans + ascii_spans
    for m in _NUMBER_RE.finditer(nfkc):
        s, e = m.span()
        if any(xs <= s and e <= xe for xs, xe in excluded_spans):
            continue
        _add("number", _normalize_number(m.group(0)))

    return tokens


def extract_verifiable_tokens(text: str) -> list[str]:
    """Extract deduplicated verifiable token values from text (numbers, times, quoted spans, ASCII ids)."""
    return list(dict.fromkeys(t.value for t in _extract_typed_verifiable_tokens(text)))


def _month_label_from_ts(ts: str) -> str:
    dt = datetime.fromisoformat(ts)
    return _CN_MONTH_MAP[str(dt.month)][0]


def project_factset(
    conn: sqlite3.Connection,
    hit: Hit,
    *,
    relative_time: str | None = None,
) -> list[Fact]:
    """Deterministic FactSet projection (zero LLM, zero NER, strictly visible_event — 40 §4.2, 10 §12).

    Raw hit.snippet is NEVER passed to the narrator LLM.
    """
    if not isinstance(hit, Hit):
        raise TypeError(f"project_factset requires Hit, got {type(hit).__name__}")

    facts: list[Fact] = []
    ev_id = hit.ev_ids[0] if hit.ev_ids else ""

    # 1) time fact
    time_text = relative_time or _month_label_from_ts(hit.ts)
    facts.append(
        Fact(
            fact_id="f_time",
            kind="time",
            text=time_text,
            ev_id=ev_id,
            anchor_id=hit.anchor_id,
            aliases=tuple(sorted(_time_equivalents(time_text))),
        )
    )

    # 2) entity & predicate from core_node (ONLY when first_seen_ev is visible in visible_event!)
    if hit.anchor_id:
        node = conn.execute(
            "SELECT n.node_id, n.title, n.gist, n.first_seen_ev, n.turns "
            "FROM core_node n "
            "JOIN visible_event v ON v.event_id = n.first_seen_ev "
            "WHERE n.node_id = ?",
            (hit.anchor_id,),
        ).fetchone()
        if node is not None:
            alias_rows = conn.execute(
                "SELECT alias_norm FROM node_alias WHERE node_id = ? ORDER BY alias_norm ASC",
                (hit.anchor_id,),
            ).fetchall()
            tag_alias_rows = conn.execute(
                "SELECT ta.alias FROM tag_link tl "
                "JOIN tag_alias ta ON ta.tag_id = tl.tag_id "
                "WHERE tl.target_kind = 'node' AND tl.target_id = ? "
                "ORDER BY ta.alias ASC",
                (hit.anchor_id,),
            ).fetchall()
            aliases = tuple(
                dict.fromkeys(
                    [str(r["alias_norm"]) for r in alias_rows]
                    + [str(r["alias"]) for r in tag_alias_rows]
                )
            )
            facts.append(
                Fact(
                    fact_id="f_entity",
                    kind="entity",
                    text=str(node["title"]),
                    ev_id=str(node["first_seen_ev"]),
                    anchor_id=hit.anchor_id,
                    aliases=aliases,
                )
            )
            # Split gist into clean atomic predicate clauses on Chinese/ASCII clause punctuation
            gist_text = str(node["gist"]).strip()
            if gist_text:
                clauses = [c.strip() for c in re.split(r"[，,；;。]+", gist_text) if c.strip()]
                for idx, clause in enumerate(clauses, start=1):
                    if normalize_text(clause) == normalize_text(str(node["title"])):
                        continue
                    facts.append(
                        Fact(
                            fact_id=f"f_predicate_{idx}",
                            kind="predicate",
                            text=clause,
                            ev_id=str(node["first_seen_ev"]),
                            anchor_id=hit.anchor_id,
                        )
                    )
            if node["turns"]:
                try:
                    turns = json.loads(node["turns"])
                    if turns and isinstance(turns[-1], dict) and turns[-1].get("note"):
                        turn_ev = str(turns[-1].get("ev") or "")
                        turn_visible = (
                            not turn_ev
                            or conn.execute(
                                "SELECT 1 FROM visible_event WHERE event_id = ?", (turn_ev,)
                            ).fetchone()
                            is not None
                        )
                        if turn_visible:
                            facts.append(
                                Fact(
                                    fact_id="f_turn",
                                    kind="predicate",
                                    text=str(turns[-1]["note"]),
                                    ev_id=turn_ev or ev_id,
                                    anchor_id=hit.anchor_id,
                                )
                            )
                except json.JSONDecodeError:
                    pass

            # 3) open_loop facts (direct table lookup for this visible node)
            loop_rows = conn.execute(
                "SELECT loop_id, text, text_safe FROM open_loop "
                "WHERE node_id = ? AND state != 'closed' AND closed_ts IS NULL "
                "ORDER BY last_seen_ts DESC, loop_id ASC",
                (hit.anchor_id,),
            ).fetchall()
            for idx, lr in enumerate(loop_rows, start=1):
                loop_aliases = tuple(
                    x for x in (str(lr["text_safe"]),) if x and x != str(lr["text"])
                )
                facts.append(
                    Fact(
                        fact_id=f"f_loop_{idx}",
                        kind="open_loop",
                        text=str(lr["text"]),
                        ev_id=ev_id,
                        anchor_id=hit.anchor_id,
                        aliases=loop_aliases,
                    )
                )

            # 4) live claim value facts (only visible src_ev, chronological sort across timezones)
            claim_rows = conn.execute(
                "SELECT c.claim_id, c.slot, c.object, c.src_ev, c.valid_from "
                "FROM claim c JOIN visible_event v ON v.event_id = c.src_ev "
                "WHERE c.anchor_id = ? AND c.valid_to IS NULL AND c.invalidated_by IS NULL",
                (hit.anchor_id,),
            ).fetchall()
            claim_rows_sorted = sorted(
                claim_rows,
                key=lambda r: (datetime.fromisoformat(r["valid_from"]), r["claim_id"]),
                reverse=True,
            )[:5]
            for idx, cr in enumerate(claim_rows_sorted, start=1):
                facts.append(
                    Fact(
                        fact_id=f"f_val_{idx}",
                        kind="value",
                        text=str(cr["object"]),
                        ev_id=str(cr["src_ev"]),
                        anchor_id=hit.anchor_id,
                        aliases=(f"{cr['slot']}:{cr['object']}",),
                    )
                )

    return facts


def verify_narrative(
    sentence: str,
    facts: list[Fact],
    *,
    relative_time: str | None = None,
    extra_aliases: dict[str, list[str]] | None = None,
    coverage_threshold: float = COVERAGE_THRESHOLD,
) -> VerificationResult:
    """Four deterministic machine checks for Criterion A (zero LLM, zero NER — 40 §4.3 & §4.5).

    1. Weighted coverage >= 0.6 (open_loop weight=2, others=1)
    2. All open_loop facts covered (hard gate)
    3. Zero out-of-bounds verifiable tokens (strict exact match for numbers, times, ASCII ids)
    4. Time expressions consistent with relative_time / time facts
    """
    if not isinstance(sentence, str) or not sentence.strip():
        return VerificationResult(
            passed=False,
            weighted_coverage=0.0,
            open_loops_covered=False,
            out_of_bounds_tokens=[],
            time_consistent=False,
            reasons=["empty_sentence"],
        )

    sent_norm = normalize_text(sentence)
    alias_lookup = extra_aliases or {}

    # Build strict typed allowed pools from FactSet + aliases + relative_time
    allowed_times: set[str] = set()
    allowed_numbers: set[str] = set()
    allowed_ascii: set[str] = set()
    allowed_phrases: set[str] = set()

    if relative_time:
        t_eq = _time_equivalents(relative_time)
        allowed_times |= t_eq
        allowed_phrases |= t_eq

    for f in facts:
        forms = [f.text, *f.aliases, *alias_lookup.get(f.fact_id, []), *alias_lookup.get(f.text, [])]
        for form in forms:
            nf = normalize_text(form)
            if nf:
                allowed_phrases.add(nf)
            for vt in _extract_typed_verifiable_tokens(form):
                if vt.kind == "time":
                    allowed_times |= _time_equivalents(vt.value)
                elif vt.kind == "number":
                    allowed_numbers.add(vt.value)
                elif vt.kind == "ascii":
                    allowed_ascii.add(vt.value)
                elif vt.kind == "quoted":
                    allowed_phrases.add(vt.value)
            if f.kind == "time":
                t_eq = _time_equivalents(form)
                allowed_times |= t_eq
                allowed_phrases |= t_eq

    # Check 1 & 2: weighted coverage + hard open_loop coverage
    total_weight = 0.0
    covered_weight = 0.0
    covered_ids: list[str] = []
    missed_ids: list[str] = []
    open_loops_ok = True

    for f in facts:
        weight = 2.0 if f.kind == "open_loop" else 1.0
        total_weight += weight

        candidates: set[str] = set()
        raw_forms = [f.text, *f.aliases, *alias_lookup.get(f.fact_id, []), *alias_lookup.get(f.text, [])]
        for form in raw_forms:
            if f.kind == "time":
                candidates |= _time_equivalents(form)
            else:
                nf = normalize_text(form)
                if nf:
                    candidates.add(nf)

        is_covered = any(cand in sent_norm for cand in candidates)
        if is_covered:
            covered_weight += weight
            covered_ids.append(f.fact_id)
        else:
            missed_ids.append(f.fact_id)
            if f.kind == "open_loop":
                open_loops_ok = False

    weighted_cov = (covered_weight / total_weight) if total_weight > 0.0 else 0.0

    # Check 3: strict typed check — numbers, times, and ASCII identifiers require EXACT membership!
    sent_typed = _extract_typed_verifiable_tokens(sentence)
    out_of_bounds: list[str] = []
    for vt in sent_typed:
        if vt.kind == "time":
            if not (_time_equivalents(vt.value) & allowed_times):
                out_of_bounds.append(vt.value)
        elif vt.kind == "number":
            if vt.value not in allowed_numbers:
                out_of_bounds.append(vt.value)
        elif vt.kind == "ascii":
            if vt.value not in allowed_ascii:
                out_of_bounds.append(vt.value)
        elif vt.kind == "quoted":
            if vt.value not in allowed_phrases and not any(
                vt.value in ph for ph in allowed_phrases if len(ph) >= len(vt.value)
            ):
                out_of_bounds.append(vt.value)
    out_of_bounds = list(dict.fromkeys(out_of_bounds))

    # Check 4: time consistency with relative_time / time facts
    sent_times = extract_time_expressions(sentence)
    time_ok = True
    if sent_times and allowed_times:
        for st in sent_times:
            if not (_time_equivalents(st) & allowed_times):
                time_ok = False
                break
    elif sent_times and not allowed_times:
        time_ok = False

    reasons: list[str] = []
    if weighted_cov < coverage_threshold:
        reasons.append(f"weighted_coverage {weighted_cov:.3f} < {coverage_threshold}")
    if not open_loops_ok:
        reasons.append("missing_open_loop_fact")
    if out_of_bounds:
        reasons.append(f"out_of_bounds_tokens={out_of_bounds}")
    if not time_ok:
        reasons.append(f"time_inconsistent={sent_times}")

    return VerificationResult(
        passed=len(reasons) == 0,
        weighted_coverage=round(weighted_cov, 6),
        open_loops_covered=open_loops_ok,
        out_of_bounds_tokens=out_of_bounds,
        time_consistent=time_ok,
        covered_fact_ids=covered_ids,
        missed_fact_ids=missed_ids,
        reasons=reasons,
    )


NARRATOR_SYSTEM_PROMPT = (
    "你是一个克制、自然的编码搭档。你的任务是把给定的 FactSet（事实列表）组装成一句自然、口语化的中文开场白。\n"
    "硬性纪律：\n"
    "1. 只能使用 FactSet 里出现的事实，严禁编造或补充任何 FactSet 之外的实体、工具名、数字、时间、路径或引号内容。\n"
    "2. 每一个 kind='open_loop' 的事实都必须原样保留在句子里（可使用其 aliases 中的写法），一条都不能漏。\n"
    "3. 尽量把所有 entity、time、predicate、value 都自然地串进同一句话里，保持简洁（20–60 字）。\n"
    "4. 不要加外层引号，不要解释，只输出那一句中文。"
)


def build_narrator_prompt(facts: list[Fact]) -> str:
    """Build the narrator user prompt strictly from FactSet (NEVER raw snippet — 40 §4.2)."""
    fact_payload = [
        {
            "fact_id": f.fact_id,
            "kind": f.kind,
            "text": f.text,
            **({"aliases": list(f.aliases)} if f.aliases else {}),
        }
        for f in facts
    ]
    return (
        "请仅依据以下 FactSet 写一句自然中文回忆句（严禁引入列表之外的任何实体/数字/时间/英文词）：\n"
        + json.dumps(fact_payload, ensure_ascii=False, indent=2)
    )


class NarrativeRenderer:
    """F5-enforced struct-only Renderer + M2b verified narrator with 3-strike fallback (40 §4.4)."""

    def __init__(self, conn: sqlite3.Connection | None = None) -> None:
        self._conn = conn

    def render(self, hit: Hit) -> str:
        """F5: Render Hit by confidence tier. Passing bare str or non-Hit MUST raise TypeError."""
        if not isinstance(hit, Hit):
            raise TypeError(f"F5 violation: render() only accepts Hit struct, got {type(hit).__name__}")
        if hit.confidence >= 0.8:
            return f"之前我们处理过：{hit.snippet}"
        if hit.confidence >= 0.5:
            return f"我记得我们提到过：{hit.snippet}（如有偏差请指正）"
        return f"我记得你说过 {hit.snippet}，如果不对你纠我。"

    def _fallback_sentence(self, hit: Hit, facts: list[Fact]) -> str:
        core_parts = [f.text for f in facts if f.kind in ("entity", "predicate", "open_loop")]
        summary = " / ".join(core_parts) if core_parts else hit.snippet
        return f"我记得你说过 {summary}，如果不对你纠我。"

    def _is_anchor_locked(self, anchor_id: str | None) -> bool:
        if not self._conn or not anchor_id:
            return False
        row = self._conn.execute(
            "SELECT locked_template FROM narrative_state WHERE anchor_id = ?", (anchor_id,)
        ).fetchone()
        return bool(row and int(row["locked_template"]) == 1)

    def _record_success(self, anchor_id: str | None, now: datetime) -> None:
        if not self._conn or not anchor_id:
            return
        ts = now.astimezone(timezone.utc).isoformat()
        self._conn.execute(
            "INSERT INTO narrative_state(anchor_id, consecutive_failures, locked_template, updated_ts)"
            " VALUES(?, 0, 0, ?) "
            "ON CONFLICT(anchor_id) DO UPDATE SET consecutive_failures = 0, updated_ts = excluded.updated_ts",
            (anchor_id, ts),
        )
        self._conn.commit()

    def _record_failure(self, anchor_id: str | None, reasons: list[str], now: datetime) -> bool:
        """Increment failure streak; lock template & emit narrative_fallback audit on 3rd failure (40 §4.4)."""
        if not self._conn or not anchor_id:
            return False
        ts = now.astimezone(timezone.utc).isoformat()
        row = self._conn.execute(
            "SELECT consecutive_failures, locked_template FROM narrative_state WHERE anchor_id = ?",
            (anchor_id,),
        ).fetchone()
        fails = (int(row["consecutive_failures"]) + 1) if row is not None else 1
        already_locked = bool(row and int(row["locked_template"]) == 1)
        locked = already_locked or fails >= 3

        self._conn.execute(
            "INSERT INTO narrative_state(anchor_id, consecutive_failures, locked_template, updated_ts)"
            " VALUES(?, ?, ?, ?) "
            "ON CONFLICT(anchor_id) DO UPDATE SET "
            "consecutive_failures = excluded.consecutive_failures, "
            "locked_template = excluded.locked_template, "
            "updated_ts = excluded.updated_ts",
            (anchor_id, fails, 1 if locked else 0, ts),
        )

        if locked and not already_locked:
            nonce = uuid.uuid4().hex[:8]
            raw = f"audit:narrative_fallback:{anchor_id}:failures={fails}:{ts}:{nonce}"
            ev_id = hashlib.sha256(
                f"system|system:narrative|0|system|audit|{raw}".encode("utf-8")
            ).hexdigest()[:32]
            raw_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
            meta = json.dumps(
                {
                    "action": "narrative_fallback",
                    "anchor_id": anchor_id,
                    "consecutive_failures": fails,
                    "reasons": reasons,
                },
                ensure_ascii=False,
            )
            self._conn.execute(
                "INSERT INTO event_log"
                "(event_id, harness, session_id, turn, ts, role, kind, raw, raw_hash, meta, ingest_lag_ms)"
                " VALUES(?, 'system', 'system:narrative', 0, ?, 'system', 'audit', ?, ?, ?, 0)",
                (ev_id, ts, raw, raw_hash, meta),
            )
        self._conn.commit()
        return locked

    def narrate_hit(
        self,
        hit: Hit,
        llm_fn: Callable[[str], str],
        *,
        relative_time: str | None = None,
        facts: list[Fact] | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Generate & verify a Criterion A narrative sentence for `hit`, with 3-strike fallback (40 §4.4)."""
        if not isinstance(hit, Hit):
            raise TypeError(f"F5 violation: narrate_hit() only accepts Hit struct, got {type(hit).__name__}")

        ref = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        factset = facts if facts is not None else (
            project_factset(self._conn, hit, relative_time=relative_time) if self._conn is not None else []
        )

        # 40 §4.4: 3-strike locked anchor bypasses LLM completely
        if self._is_anchor_locked(hit.anchor_id):
            return {
                "text": self._fallback_sentence(hit, factset),
                "fallback": True,
                "locked_template": True,
                "confidence": max(0.1, round(hit.confidence - 0.2, 4)),
                "verdict": None,
            }

        prompt = build_narrator_prompt(factset)
        try:
            raw_out = llm_fn(prompt)
            candidate = raw_out.strip() if isinstance(raw_out, str) else ""
        except Exception as exc:
            locked = self._record_failure(hit.anchor_id, [f"llm_error:{exc}"], ref)
            return {
                "text": self._fallback_sentence(hit, factset),
                "fallback": True,
                "locked_template": locked,
                "confidence": max(0.1, round(hit.confidence - 0.2, 4)),
                "verdict": None,
            }

        verdict = verify_narrative(candidate, factset, relative_time=relative_time)

        if verdict.passed:
            self._record_success(hit.anchor_id, ref)
            return {
                "text": candidate,
                "fallback": False,
                "locked_template": False,
                "confidence": hit.confidence,
                "verdict": verdict,
            }

        locked = self._record_failure(hit.anchor_id, verdict.reasons, ref)
        return {
            "text": self._fallback_sentence(hit, factset),
            "fallback": True,
            "locked_template": locked,
            "confidence": max(0.1, round(hit.confidence - 0.2, 4)),
            "verdict": verdict,
        }
