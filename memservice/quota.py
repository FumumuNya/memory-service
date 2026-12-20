"""Quota tiering & reactive 429/quota degradation engine for E2 extraction (Step C).

Tiers by daily local token budget ratio (or reactive 429/quota error):
  - < 80%       : tier_full          -> run route + claim + satellite_summary
  - 80% .. 95%  : tier_no_satellite  -> stop satellite_summary (run route + claim)
  - 95% .. 100% : tier_route_only    -> route only (EXCEPT during E2: claim MUST NOT downgrade!)
  - >= 100%/429 : tier_exhausted     -> stop all LLM calls; mark jobs status='deferred' (attempts unchanged)
"""

from __future__ import annotations

import json
import sqlite3
import urllib.error
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Literal

QuotaTierName = Literal[
    "tier_full",
    "tier_no_satellite",
    "tier_route_only",
    "tier_exhausted",
]

_QUOTA_ERROR_MARKERS = (
    "429",
    "rate limit",
    "rate_limit",
    "too many requests",
    "quota",
    "insufficient_quota",
    "resource_exhausted",
)


@dataclass(frozen=True)
class QuotaDecision:
    tier: QuotaTierName
    used_tokens: int
    budget_tokens: int
    usage_ratio: float
    run_route: bool
    run_claim: bool
    run_satellite: bool
    skipped_stages: tuple[str, ...]
    e2_claim_protected: bool
    reactive_429: bool = False


def is_quota_error(exc: Exception) -> bool:
    """Detect reactive HTTP 429 / quota / rate-limit errors."""
    if isinstance(exc, urllib.error.HTTPError) and int(exc.code) == 429:
        return True
    msg = str(exc).lower()
    return any(m in msg for m in _QUOTA_ERROR_MARKERS)


def get_daily_used_tokens(
    conn: sqlite3.Connection,
    *,
    now: datetime | None = None,
) -> int:
    """Sum today's (UTC date) prompt + completion tokens from extraction_batch_cost audits."""
    ref = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    day_prefix = ref.strftime("%Y-%m-%d")
    rows = conn.execute(
        "SELECT meta FROM event_log "
        "WHERE kind = 'audit' "
        "AND json_extract(meta, '$.action') = 'extraction_batch_cost' "
        "AND ts LIKE ?",
        (f"{day_prefix}%",),
    ).fetchall()
    total = 0
    for r in rows:
        try:
            m = json.loads(r["meta"])
            total += int(m.get("prompt_tokens", 0)) + int(m.get("completion_tokens", 0))
        except (ValueError, TypeError):
            continue
    return total


def evaluate_quota_tier(
    used_tokens: int,
    budget_tokens: int,
    *,
    e2_protect_claim: bool = True,
    reactive_429: bool = False,
) -> QuotaDecision:
    """Determine active extraction tier and skipped stages from deterministic budget + reactive 429."""
    budget = max(1, int(budget_tokens))
    used = max(0, int(used_tokens))
    ratio = used / budget

    if reactive_429 or ratio >= 1.0:
        return QuotaDecision(
            tier="tier_exhausted",
            used_tokens=used,
            budget_tokens=budget,
            usage_ratio=round(ratio, 4),
            run_route=False,
            run_claim=False,
            run_satellite=False,
            skipped_stages=("route", "claim", "satellite_summary"),
            e2_claim_protected=e2_protect_claim,
            reactive_429=reactive_429,
        )

    if ratio >= 0.95:
        if e2_protect_claim:
            # E2 rule: claim stage MUST NOT be downgraded (sole source of conflict data)
            return QuotaDecision(
                tier="tier_route_only",
                used_tokens=used,
                budget_tokens=budget,
                usage_ratio=round(ratio, 4),
                run_route=True,
                run_claim=True,
                run_satellite=False,
                skipped_stages=("satellite_summary",),
                e2_claim_protected=True,
                reactive_429=False,
            )
        return QuotaDecision(
            tier="tier_route_only",
            used_tokens=used,
            budget_tokens=budget,
            usage_ratio=round(ratio, 4),
            run_route=True,
            run_claim=False,
            run_satellite=False,
            skipped_stages=("claim", "satellite_summary"),
            e2_claim_protected=False,
            reactive_429=False,
        )

    if ratio >= 0.80:
        return QuotaDecision(
            tier="tier_no_satellite",
            used_tokens=used,
            budget_tokens=budget,
            usage_ratio=round(ratio, 4),
            run_route=True,
            run_claim=True,
            run_satellite=False,
            skipped_stages=("satellite_summary",),
            e2_claim_protected=e2_protect_claim,
            reactive_429=False,
        )

    return QuotaDecision(
        tier="tier_full",
        used_tokens=used,
        budget_tokens=budget,
        usage_ratio=round(ratio, 4),
        run_route=True,
        run_claim=True,
        run_satellite=True,
        skipped_stages=(),
        e2_claim_protected=e2_protect_claim,
        reactive_429=False,
    )
