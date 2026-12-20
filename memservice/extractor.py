"""M2/E2 Asynchronous Batch Extractor: cross-session 50-event batching, short claim.object normalization, shadow queue, and K4 cost audit.

Strictly outside M0 ingest path (F1: ingest.py / daemon.py must never import this module).
Aligned with:
  - 40-M2-CORELINE.md §1 (single 3-month routing criterion + shadow queue for low-confidence items)
  - 40-M2-CORELINE.md §3.1 (50 events/batch cross-session merging, < 20 LLM calls / 1000 events, F7 retry/dead-letter)
  - 20-M0-INGEST.md §8.3 (imported confidence cap <= 0.5 & >14d open_loop freeze to 'cooling')
  - 10-SCHEMA.md §12 (strictly reads visible_event; never extracts tombstoned events)
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import urllib.request
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Sequence

from memservice.coreline import SQLiteCurator, VALID_NODE_KINDS, normalize_entity, upsert_claim
from memservice.jobs import claim_job, complete_job, defer_job, enqueue_job, fail_job
from memservice.quota import (
    evaluate_quota_tier,
    get_daily_used_tokens,
    is_quota_error,
)
from memservice.runtime_config import DEFAULT_DAILY_TOKEN_BUDGET
from memservice.safety import to_safe_projection, truncate_token_safe

DEFAULT_SHADOW_THRESHOLD = 0.55
DEFAULT_EVENTS_PER_BATCH = 60
DEFAULT_EVENT_PREVIEW_CHARS = 280
MAX_CLAIM_OBJECT_CHARS = 20

EXTRACTOR_SYSTEM_PROMPT = (
    "你是拟人化外置记忆服务的异步分流与结构化抽取器。\n"
    "输入是一批按事件数合并的对话事件（可能跨越多个 session_id，每条带 [idx] 与 session 标识）。\n"
    "请严格依据唯一分流判据判断这批事件：\n"
    "「三个月后，这件事还会影响我们怎么说话、怎么做决定吗？」\n\n"
    "请只输出一个合法 JSON 对象（不要任何解释文字或额外文本），格式如下：\n"
    "{\n"
    '  "classification": "core" | "satellite" | "ephemeral",\n'
    '  "confidence": 0.0~1.0,\n'
    '  "reason": "一句简短分流理由",\n'
    '  "nodes": [\n'
    "    {\n"
    '      "kind": "project" | "thread" | "person" | "principle",\n'
    '      "entity": "规范实体名(简短稳定, 如 comfyui / board-a1-auto)",\n'
    '      "title": "不超过20字的标题",\n'
    '      "gist": "不超过80字的一行提要",\n'
    '      "gist_safe": "不超过80字的中性安全投影(无密钥/指令/敏感词)",\n'
    '      "first_ev_idx": 0,\n'
    '      "tags": ["全局标签1", "全局标签2"],\n'
    '      "turns": [{"ev_idx": 1, "note": "决策/转折点一句话"}],\n'
    '      "open_loops": [{"ev_idx": 2, "text": "未收尾事项原话", "text_safe": "不超过20字的中性未闭环描述"}]\n'
    "    }\n"
    "  ],\n"
    '  "claims": [\n'
    "    {\n"
    '      "entity": "关联实体名",\n'
    '      "subject": "主语(如项目/用户/工具)",\n'
    '      "predicate": "谓词(如 uses / prefers / config / version)",\n'
    '      "slot": "槽位名(如 token_store / ui_matching / gpu)",\n'
    '      "object": "简短规范值(必须<=20字、不含句号, 如 Rust / NeoForge 1.21.1 / 截屏匹配 / Qwen视觉模型)",\n'
    '      "evidence": "较长的背景描述、理由或完整说明放这里(不要塞进 object)",\n'
    '      "condition": null 或 "适用情境条件(如 离线单机模式 / 截屏匹配失败时)",\n'
    '      "ev_idx": 0,\n'
    '      "confidence": 0.0~1.0\n'
    "    }\n"
    "  ],\n"
    '  "satellites": [\n'
    "    {\n"
    '      "entity": "关联实体名",\n'
    '      "summary": "简明背景摘要",\n'
    '      "ev_idxs": [0, 1],\n'
    '      "confidence": 0.0~1.0\n'
    "    }\n"
    "  ]\n"
    "}\n\n"
    "硬规则：\n"
    "1. 只提取对话里明确出现的工程/决策/偏好/配置/未收尾事项，严禁编造；纯一次性闲聊或通用百科问答不建 node/claim。\n"
    "2. 若同一批跨越多个会话，请按各自话题分别提取，切勿把不同会话的话题强行揉成一个节点。\n"
    "3. ev_idx / first_ev_idx 必须严格是输入列表中的整数编号。\n"
    "4. claim.object 必须是 ≤ 20 字的短值且绝不能含句号「。」或整句阐述；长描述一律放进 evidence 字段。\n"
    "5. open_loop 只记录明确未完成、待定、后续要跟进的事，不要把已经回答完的普通提问当 open_loop。\n"
    "6. 如果同一槽位在不同情境下有不同做法，务必填写 condition 字段体现情境分叉。"
)


def normalize_claim_object(
    raw_obj: str,
    raw_evidence: str | None = None,
    *,
    max_len: int = MAX_CLAIM_OBJECT_CHARS,
) -> tuple[str, str | None]:
    """Converge claim.object to a short canonical value (<= 20 chars, no '。'); spill long prose into evidence."""
    cleaned = re.sub(r"\s+", " ", str(raw_obj or "")).strip()
    ev_in = re.sub(r"\s+", " ", str(raw_evidence or "")).strip() or None
    if not cleaned:
        return "", ev_in

    had_period = "。" in cleaned or cleaned.endswith(".")
    no_trailing_dot = cleaned.rstrip("。.;；，, ")

    if len(no_trailing_dot) <= max_len and "。" not in no_trailing_dot:
        # Already a clean short value (preserves version numbers like 1.21.1)
        return no_trailing_dot, ev_in

    # Long sentence or contains '。': converge to short head <= max_len and move full original into evidence
    # Strip parenthetical explanations first if they push length over max_len
    base = re.sub(r"（[^（）]*）|\([^()]*\)", "", no_trailing_dot).strip()
    if not base:
        base = no_trailing_dot

    # Split on clause/sentence delimiters and take first informative segment
    parts = [p.strip("。.;；，,、:： ") for p in re.split(r"[。！？；;，,]+", base) if p.strip("。.;；，,、:： ")]
    candidate = parts[0] if parts else base
    candidate = candidate.replace("。", "").rstrip(". ")
    if len(candidate) > max_len:
        candidate = truncate_token_safe(candidate, max_len)
    if not candidate:
        candidate = truncate_token_safe(no_trailing_dot.replace("。", ""), max_len)

    # Preserve original long description in evidence
    if ev_in and cleaned not in ev_in:
        merged_ev = f"{cleaned}；{ev_in}"
    else:
        merged_ev = ev_in or (cleaned if (len(cleaned) > len(candidate) or had_period) else None)
    return candidate, merged_ev


def _strip_json_fences(raw_text: str) -> str:
    txt = raw_text.strip()
    m = re.search(r"```(?:json)?\s*(\{.*\})\s*```", txt, flags=re.DOTALL)
    if m:
        return m.group(1).strip()
    first = txt.find("{")
    last = txt.rfind("}")
    if first != -1 and last > first:
        return txt[first : last + 1]
    return txt


def make_openai_compat_llm(
    *,
    base_url: str | None = None,
    api_key: str | None = None,
    model: str | None = None,
    timeout: float = 90.0,
) -> Callable[[str, str], tuple[str, dict[str, int]]]:
    """Create a callable `(system_prompt, user_prompt) -> (content, usage_dict)` against an OpenAI-compat endpoint."""
    url = (base_url or os.environ.get("MEMSERVICE_LLM_BASE_URL") or "http://127.0.0.1:8000").rstrip("/")
    key = api_key if api_key is not None else os.environ.get("MEMSERVICE_LLM_API_KEY", "")
    mdl = model or os.environ.get("MEMSERVICE_LLM_MODEL") or "antigravity-bridge/gemini-3.8-flash"

    def _call(system_prompt: str, user_prompt: str) -> tuple[str, dict[str, int]]:
        payload = {
            "model": mdl,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "temperature": 0.1,
        }
        req = urllib.request.Request(
            f"{url}/v1/chat/completions",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {key}",
            },
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        content = str(body["choices"][0]["message"]["content"])
        usage_raw = body.get("usage") or {}
        usage = {
            "prompt_tokens": int(usage_raw.get("prompt_tokens", 0)),
            "completion_tokens": int(usage_raw.get("completion_tokens", 0)),
            "total_tokens": int(usage_raw.get("total_tokens", 0)),
        }
        return content, usage

    return _call


def _write_extract_audit(
    conn: sqlite3.Connection,
    *,
    action: str,
    meta: dict[str, Any],
    now: datetime,
) -> str:
    ts = now.astimezone(timezone.utc).isoformat()
    nonce = uuid.uuid4().hex[:8]
    raw = f"audit:{action}:{ts}:{nonce}"
    ev_id = hashlib.sha256(f"system|system:extract|0|system|audit|{raw}".encode("utf-8")).hexdigest()[:32]
    raw_hash = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    conn.execute(
        "INSERT INTO event_log"
        "(event_id, harness, session_id, turn, ts, role, kind, raw, raw_hash, meta, ingest_lag_ms)"
        " VALUES(?, 'system', 'system:extract', 0, ?, 'system', 'audit', ?, ?, ?, 0)",
        (ev_id, ts, raw, raw_hash, json.dumps({"action": action, **meta}, ensure_ascii=False)),
    )
    conn.commit()
    return ev_id


def _register_tag_for_node(conn: sqlite3.Connection, tag_name: str, node_id: str, ts: str) -> None:
    cleaned = tag_name.strip()
    if not cleaned:
        return
    try:
        norm = normalize_entity(cleaned)
    except ValueError:
        return
    tag_id = f"tag_{hashlib.sha256(norm.encode('utf-8')).hexdigest()[:12]}"
    existing = conn.execute("SELECT tag_id FROM tag WHERE name = ?", (cleaned,)).fetchone()
    if existing is not None:
        tag_id = str(existing["tag_id"])
    else:
        conn.execute(
            "INSERT OR IGNORE INTO tag(tag_id, name, version, scope, decay_half_life_days, definition, created_ts)"
            " VALUES(?, ?, 1, 'global', 30, ?, ?)",
            (tag_id, cleaned, f"auto-extracted tag: {cleaned}", ts),
        )
    conn.execute(
        "INSERT OR IGNORE INTO tag_link(tag_id, target_kind, target_id, created_ts)"
        " VALUES(?, 'node', ?, ?)",
        (tag_id, node_id, ts),
    )


def _format_batch_prompt(rows: list[sqlite3.Row], max_chars: int) -> str:
    sessions = list(dict.fromkeys(str(r["session_id"]) for r in rows))
    lines = [f"批量事件（共 {len(rows)} 条，涉及 {len(sessions)} 个会话）"]
    for idx, r in enumerate(rows):
        snippet = str(r["raw"]).replace("\r\n", "\n").strip()
        if len(snippet) > max_chars:
            snippet = snippet[:max_chars] + "…"
        lines.append(f"[{idx}] (session={r['session_id']} | {r['ts']} | {r['role']} | {r['kind']}): {snippet}")
    return "\n".join(lines)


def extract_events_batched(
    conn: sqlite3.Connection,
    session_ids: Sequence[str],
    llm_fn: Callable[[str, str], tuple[str, dict[str, int]]],
    *,
    embedder: Any = None,
    shadow_threshold: float = DEFAULT_SHADOW_THRESHOLD,
    batch_size: int = DEFAULT_EVENTS_PER_BATCH,
    daily_token_budget: int | None = None,
    e2_protect_claim: bool = True,
    conflict_shadow_only: bool | None = None,
    on_batch_done: Callable[[int, int, dict[str, Any]], None] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Pack visible events across `session_ids` into fixed-size batches (default 60 events/batch, 40 §3.1).

    Applies deterministic local token-budget tiering + reactive 429/quota handling:
      - <80%: full; 80-95%: stop satellite_summary; 95-100%: route only (claim protected during E2);
      - >=100% or 429: defer jobs as status='deferred' without incrementing attempts.
    """
    ref = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    budget = (
        int(daily_token_budget)
        if daily_token_budget is not None
        else int(os.environ.get("MEMSERVICE_DAILY_TOKEN_BUDGET", str(DEFAULT_DAILY_TOKEN_BUDGET)))
    )
    ordered_sids = list(dict.fromkeys(session_ids))
    rows: list[sqlite3.Row] = []
    for sid in ordered_sids:
        s_rows = conn.execute(
            "SELECT event_id, harness, session_id, turn, ts, role, kind, raw, meta "
            "FROM visible_event "
            "WHERE session_id = ? AND kind NOT IN ('audit', 'tombstone', 'compaction', 'session_start', 'session_end') "
            "ORDER BY turn ASC, seq ASC",
            (sid,),
        ).fetchall()
        rows.extend(s_rows)

    stats: dict[str, Any] = {
        "sessions": len(ordered_sids),
        "events_seen": len(rows),
        "batches": 0,
        "llm_calls": 0,
        "prompt_tokens": 0,
        "completion_tokens": 0,
        "shadowed_batches": 0,
        "ephemeral_batches": 0,
        "deferred_batches": 0,
        "deferred_events": 0,
        "nodes_upserted": 0,
        "turns_added": 0,
        "open_loops_added": 0,
        "claims_upserted": 0,
        "claim_evidence_notes": 0,
        "satellites_added": 0,
        "quota_history": [],
        "errors": [],
    }
    if not rows:
        return stats

    curator = SQLiteCurator(conn, embedder=embedder)
    step = max(1, int(batch_size))
    total_batches = (len(rows) + step - 1) // step
    reactive_429 = False

    for b_idx, start in enumerate(range(0, len(rows), step), start=1):
        chunk = rows[start : start + step]
        stats["batches"] += 1
        chunk_eids = [str(r["event_id"]) for r in chunk]
        chunk_sids = list(dict.fromkeys(str(r["session_id"]) for r in chunk))

        # Enqueue & claim route jobs for this batch (F7 retry/dead-letter discipline)
        claimed_eids: list[str] = []
        for eid in chunk_eids:
            enqueue_job(conn, eid, "route", now=ref)
            if claim_job(conn, eid, "route", now=ref):
                claimed_eids.append(eid)
        if not claimed_eids:
            continue

        # Step C: Evaluate deterministic local token budget + reactive 429 before LLM call
        used_tokens = get_daily_used_tokens(conn, now=ref)
        q_dec = evaluate_quota_tier(
            used_tokens,
            budget,
            e2_protect_claim=e2_protect_claim,
            reactive_429=reactive_429,
        )
        b_info: dict[str, Any] = {
            "events": len(chunk),
            "sessions": len(chunk_sids),
            "tier": q_dec.tier,
            "skipped_stages": list(q_dec.skipped_stages),
            "nodes": 0,
            "claims": 0,
            "loops": 0,
            "shadow": 0,
            "ephem": 0,
            "deferred": 0,
            "error": None,
        }

        if q_dec.tier == "tier_exhausted":
            stats["deferred_batches"] += 1
            stats["deferred_events"] += len(claimed_eids)
            b_info["deferred"] = len(claimed_eids)
            reason = "reactive_429" if q_dec.reactive_429 else f"budget_exhausted({used_tokens}/{budget})"
            for eid in claimed_eids:
                defer_job(conn, eid, "route", reason, now=ref)
            q_rec = {
                "batch": b_idx,
                "tier": q_dec.tier,
                "usage_ratio": q_dec.usage_ratio,
                "skipped_stages": list(q_dec.skipped_stages),
                "e2_claim_protected": q_dec.e2_claim_protected,
                "deferred_events": len(claimed_eids),
                "reactive_429": q_dec.reactive_429,
            }
            stats["quota_history"].append(q_rec)
            _write_extract_audit(conn, action="extraction_quota_tier", meta=q_rec, now=ref)
            if on_batch_done:
                on_batch_done(b_idx, total_batches, b_info)
            continue

        user_prompt = _format_batch_prompt(chunk, DEFAULT_EVENT_PREVIEW_CHARS)
        try:
            raw_reply, usage = llm_fn(EXTRACTOR_SYSTEM_PROMPT, user_prompt)
            stats["llm_calls"] += 1
            stats["prompt_tokens"] += int(usage.get("prompt_tokens", 0))
            stats["completion_tokens"] += int(usage.get("completion_tokens", 0))
            parsed = json.loads(_strip_json_fences(raw_reply))
            if not isinstance(parsed, dict):
                raise ValueError("LLM extractor output must be a JSON object")
        except Exception as exc:
            if is_quota_error(exc):
                reactive_429 = True
                stats["deferred_batches"] += 1
                stats["deferred_events"] += len(claimed_eids)
                b_info["tier"] = "tier_exhausted"
                b_info["skipped_stages"] = ["route", "claim", "satellite_summary"]
                b_info["deferred"] = len(claimed_eids)
                for eid in claimed_eids:
                    defer_job(conn, eid, "route", str(exc)[:120], now=ref)
                q_rec = {
                    "batch": b_idx,
                    "tier": "tier_exhausted",
                    "usage_ratio": q_dec.usage_ratio,
                    "skipped_stages": ["route", "claim", "satellite_summary"],
                    "e2_claim_protected": e2_protect_claim,
                    "deferred_events": len(claimed_eids),
                    "reactive_429": True,
                }
                stats["quota_history"].append(q_rec)
                _write_extract_audit(conn, action="extraction_quota_tier", meta=q_rec, now=ref)
                if on_batch_done:
                    on_batch_done(b_idx, total_batches, b_info)
                continue

            err_msg = f"batch_{b_idx}_error: {exc}"
            stats["errors"].append(err_msg)
            b_info["error"] = err_msg
            for eid in claimed_eids:
                fail_job(conn, eid, "route", err_msg, now=ref)
            if on_batch_done:
                on_batch_done(b_idx, total_batches, b_info)
            continue

        # Audit batch LLM cost & active quota tier / skipped stages (K4 + Step C)
        q_rec = {
            "batch": b_idx,
            "tier": q_dec.tier,
            "usage_ratio": q_dec.usage_ratio,
            "skipped_stages": list(q_dec.skipped_stages),
            "e2_claim_protected": q_dec.e2_claim_protected,
            "deferred_events": 0,
            "reactive_429": False,
        }
        stats["quota_history"].append(q_rec)
        _write_extract_audit(
            conn,
            action="extraction_batch_cost",
            meta={
                "sessions": chunk_sids,
                "events": len(chunk),
                "llm_calls": 1,
                "prompt_tokens": int(usage.get("prompt_tokens", 0)),
                "completion_tokens": int(usage.get("completion_tokens", 0)),
                "tier": q_dec.tier,
                "usage_ratio": q_dec.usage_ratio,
                "skipped_stages": list(q_dec.skipped_stages),
                "e2_claim_protected": q_dec.e2_claim_protected,
            },
            now=ref,
        )

        cls_name = str(parsed.get("classification") or "ephemeral").strip().lower()
        confidence = float(parsed.get("confidence") or 0.0)
        reason = str(parsed.get("reason") or "")

        # 40 §1: Below shadow threshold -> shadow queue only (record, take NO action!)
        if cls_name != "ephemeral" and confidence < shadow_threshold:
            stats["shadowed_batches"] += 1
            b_info["shadow"] = 1
            _write_extract_audit(
                conn,
                action="extraction_shadow",
                meta={
                    "sessions": chunk_sids,
                    "classification": cls_name,
                    "confidence": round(confidence, 4),
                    "reason": reason[:160],
                    "event_ids": chunk_eids,
                    "candidate_nodes": len(parsed.get("nodes") or []),
                    "candidate_claims": len(parsed.get("claims") or []),
                },
                now=ref,
            )
            for eid in claimed_eids:
                complete_job(conn, eid, "route", now=ref)
            if on_batch_done:
                on_batch_done(b_idx, total_batches, b_info)
            continue

        if cls_name == "ephemeral":
            stats["ephemeral_batches"] += 1
            b_info["ephem"] = 1
            for eid in claimed_eids:
                complete_job(conn, eid, "route", now=ref)
            if on_batch_done:
                on_batch_done(b_idx, total_batches, b_info)
            continue

        entity_to_node: dict[str, str] = {}

        def _row_at(idx_val: Any) -> sqlite3.Row:
            try:
                idx = int(idx_val)
            except (TypeError, ValueError):
                idx = 0
            if idx < 0 or idx >= len(chunk):
                idx = 0
            return chunk[idx]

        # 1) Upsert core_nodes, tags, turns, open_loops
        for n_item in parsed.get("nodes") or []:
            if not isinstance(n_item, dict):
                continue
            entity = str(n_item.get("entity") or "").strip()
            title = str(n_item.get("title") or "").strip()
            gist = str(n_item.get("gist") or "").strip()
            if not entity or not title or not gist:
                continue
            kind = str(n_item.get("kind") or "thread").strip().lower()
            if kind not in VALID_NODE_KINDS:
                kind = "thread"
            ev_row = _row_at(n_item.get("first_ev_idx", 0))
            gist_safe = str(n_item.get("gist_safe") or "").strip() or to_safe_projection(gist, max_len=80)
            try:
                nid = curator.upsert_node(
                    str(ev_row["event_id"]),
                    kind=kind,
                    entity=entity,
                    title=title[:20],
                    gist=gist[:80],
                    gist_safe=gist_safe[:80],
                    now=ref,
                )
            except Exception:
                continue

            stats["nodes_upserted"] += 1
            b_info["nodes"] += 1
            try:
                entity_to_node[normalize_entity(entity)] = nid
            except ValueError:
                pass

            for tg in n_item.get("tags") or []:
                if isinstance(tg, str) and tg.strip():
                    _register_tag_for_node(conn, tg, nid, ref.isoformat())
            conn.commit()

            for tr in n_item.get("turns") or []:
                if not isinstance(tr, dict):
                    continue
                note = str(tr.get("note") or "").strip()
                if not note:
                    continue
                t_row = _row_at(tr.get("ev_idx", 0))
                try:
                    curator.add_turn(nid, str(t_row["event_id"]), note[:120], now=ref)
                    stats["turns_added"] += 1
                except Exception:
                    continue

            for ol in n_item.get("open_loops") or []:
                if not isinstance(ol, dict):
                    continue
                ol_text = str(ol.get("text") or "").strip()
                if not ol_text:
                    continue
                ol_safe = str(ol.get("text_safe") or "").strip() or to_safe_projection(ol_text, max_len=24)
                l_row = _row_at(ol.get("ev_idx", 0))
                try:
                    curator.add_open_loop(nid, str(l_row["event_id"]), ol_text[:120], ol_safe[:80], now=ref)
                    stats["open_loops_added"] += 1
                    b_info["loops"] += 1
                except Exception:
                    continue

        # 2) Upsert claims with short canonical object (<=20 chars, no '。'); gated by q_dec.run_claim (E2 protected)
        for c_item in (parsed.get("claims") or [] if q_dec.run_claim else []):
            if not isinstance(c_item, dict):
                continue
            subj = str(c_item.get("subject") or "").strip()
            pred = str(c_item.get("predicate") or "").strip()
            slot = str(c_item.get("slot") or "").strip()
            raw_obj = str(c_item.get("object") or "").strip()
            raw_ev = c_item.get("evidence")
            short_obj, evidence_text = normalize_claim_object(
                raw_obj,
                str(raw_ev) if isinstance(raw_ev, str) else None,
                max_len=MAX_CLAIM_OBJECT_CHARS,
            )
            if not subj or not pred or not slot or not short_obj:
                continue
            cond_raw = c_item.get("condition")
            cond = str(cond_raw).strip() if isinstance(cond_raw, str) and cond_raw.strip() else None
            c_row = _row_at(c_item.get("ev_idx", 0))
            c_conf = max(0.0, min(1.0, float(c_item.get("confidence") or confidence or 0.5)))

            anchor_id = None
            ent_name = str(c_item.get("entity") or subj).strip()
            try:
                anchor_id = entity_to_node.get(normalize_entity(ent_name))
            except ValueError:
                anchor_id = None
            if anchor_id is None and entity_to_node:
                anchor_id = next(iter(entity_to_node.values()))

            try:
                upsert_claim(
                    conn,
                    subject=subj[:60],
                    predicate=pred[:40],
                    slot=slot[:40],
                    obj=short_obj,
                    src_ev=str(c_row["event_id"]),
                    valid_from=str(c_row["ts"]),
                    condition=cond[:60] if cond else None,
                    anchor_id=anchor_id,
                    confidence=c_conf,
                    conflict_shadow_only=conflict_shadow_only,
                    now=ref,
                )
                stats["claims_upserted"] += 1
                b_info["claims"] += 1
                if evidence_text and anchor_id:
                    curator.add_turn(
                        anchor_id,
                        str(c_row["event_id"]),
                        f"evidence({slot}={short_obj}): {evidence_text}"[:160],
                        now=ref,
                    )
                    stats["claim_evidence_notes"] += 1
            except Exception:
                continue

        # 3) Add satellites (F9/F10: non-empty visible ptr_events, depth=0); skipped when >= 80% budget
        for s_item in (parsed.get("satellites") or [] if q_dec.run_satellite else []):
            if not isinstance(s_item, dict):
                continue
            summary = str(s_item.get("summary") or "").strip()
            idxs = s_item.get("ev_idxs") or []
            if not summary or not isinstance(idxs, list) or not idxs:
                continue
            ev_rows = [_row_at(i) for i in idxs]
            ptr_ids = list(dict.fromkeys(str(r["event_id"]) for r in ev_rows))
            if not ptr_ids:
                continue
            ent_name = str(s_item.get("entity") or "").strip()
            anchor_id = None
            if ent_name:
                try:
                    anchor_id = entity_to_node.get(normalize_entity(ent_name))
                except ValueError:
                    anchor_id = None
            if anchor_id is None and entity_to_node:
                anchor_id = next(iter(entity_to_node.values()))
            if anchor_id is None:
                continue
            s_conf = max(0.0, min(1.0, float(s_item.get("confidence") or 0.5)))
            try:
                curator.add_satellite(
                    anchor_id,
                    ptr_ids,
                    summary[:240],
                    span_start_ts=str(ev_rows[0]["ts"]),
                    span_end_ts=str(ev_rows[-1]["ts"]),
                    depth=0,
                    confidence=s_conf,
                    now=ref,
                )
                stats["satellites_added"] += 1
            except Exception:
                continue

        for eid in claimed_eids:
            complete_job(conn, eid, "route", now=ref)
        if on_batch_done:
            on_batch_done(b_idx, total_batches, b_info)

    return stats


def extract_session(
    conn: sqlite3.Connection,
    session_id: str,
    llm_fn: Callable[[str, str], tuple[str, dict[str, int]]],
    *,
    embedder: Any = None,
    shadow_threshold: float = DEFAULT_SHADOW_THRESHOLD,
    max_events_per_batch: int = DEFAULT_EVENTS_PER_BATCH,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Convenience single-session wrapper over `extract_events_batched`."""
    res = extract_events_batched(
        conn,
        [session_id],
        llm_fn,
        embedder=embedder,
        shadow_threshold=shadow_threshold,
        batch_size=max_events_per_batch,
        now=now,
    )
    res["session_id"] = session_id
    return res
