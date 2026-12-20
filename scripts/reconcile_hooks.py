"""E1 Reconciliation script: compare harness transcript against event_log (20-M0-INGEST.md §6).

Supports both:
  1. Canonical M0 JSONL transcripts (fields: harness, session_id, turn, ts, role, kind, raw).
  2. Native Claude Code `.jsonl` session transcripts (auto-detected via `sessionId` + `type`).
"""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.ingest import normalize_payload


def _percentile(values: list[int | float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return float(ordered[idx])


def _is_claude_code_transcript(records: list[dict[str, Any]]) -> bool:
    for rec in records:
        if "sessionId" in rec and "type" in rec and "harness" not in rec:
            return True
    return False


def extract_claude_code_transcript_events(
    records: list[dict[str, Any]],
) -> tuple[list[str], list[dict[str, Any]]]:
    """Extract reconcilable conversation/tool events from a native Claude Code transcript JSONL."""
    session_ids: set[str] = set()
    events: list[dict[str, Any]] = []

    for line_no, obj in enumerate(records, start=1):
        raw_sid = obj.get("sessionId")
        if isinstance(raw_sid, str) and raw_sid:
            sid = raw_sid if raw_sid.startswith("cc:") else f"cc:{raw_sid}"
            session_ids.add(sid)
        else:
            continue

        rec_type = obj.get("type")
        ts = obj.get("timestamp")
        msg = obj.get("message")

        if (
            rec_type == "user"
            and not obj.get("isMeta")
            and not obj.get("isCompactSummary")
            and not obj.get("isVisibleInTranscriptOnly")
            and isinstance(msg, dict)
        ):
            content = msg.get("content")
            if isinstance(content, str):
                # Skip slash-command local command markup (e.g. /compact command & stdout)
                stripped = content.lstrip()
                if stripped.startswith(("<command-name>", "<local-command-stdout>", "<local-command-caveat>")):
                    continue
                events.append(
                    {
                        "line": line_no,
                        "session_id": sid,
                        "kind": "prompt",
                        "role": "user",
                        "prompt_id": obj.get("promptId"),
                        "raw": content,
                        "ts": ts,
                    }
                )
            elif isinstance(content, list):
                for block in content:
                    if not isinstance(block, dict):
                        continue
                    btype = block.get("type")
                    if btype == "tool_result":
                        events.append(
                            {
                                "line": line_no,
                                "session_id": sid,
                                "kind": "tool_result",
                                "role": "tool",
                                "tool_use_id": block.get("tool_use_id"),
                                "is_error": bool(block.get("is_error", False)),
                                "tool_use_result": obj.get("toolUseResult"),
                                "raw_content": block.get("content"),
                                "ts": ts,
                            }
                        )
                    elif btype == "text" and isinstance(block.get("text"), str) and block["text"].strip():
                        events.append(
                            {
                                "line": line_no,
                                "session_id": sid,
                                "kind": "prompt",
                                "role": "user",
                                "prompt_id": obj.get("promptId"),
                                "raw": block["text"],
                                "ts": ts,
                            }
                        )
        elif rec_type == "assistant" and isinstance(msg, dict):
            content = msg.get("content")
            stop_reason = msg.get("stop_reason")
            if isinstance(content, list):
                for block in content:
                    if not isinstance(block, dict):
                        continue
                    btype = block.get("type")
                    if btype == "tool_use":
                        events.append(
                            {
                                "line": line_no,
                                "session_id": sid,
                                "kind": "tool_call",
                                "role": "assistant",
                                "tool_use_id": block.get("id"),
                                "tool_name": block.get("name"),
                                "tool_input": block.get("input"),
                                "ts": ts,
                            }
                        )
                    elif btype == "text" and isinstance(block.get("text"), str) and block["text"].strip():
                        events.append(
                            {
                                "line": line_no,
                                "session_id": sid,
                                "kind": "message",
                                "role": "assistant",
                                "stop_reason": stop_reason,
                                "raw": block["text"],
                                "ts": ts,
                            }
                        )
        elif rec_type == "system" and obj.get("subtype") in {"compact_boundary", "microcompact_boundary"}:
            events.append(
                {
                    "line": line_no,
                    "session_id": sid,
                    "kind": "compaction",
                    "role": "system",
                    "subtype": obj.get("subtype"),
                    "ts": ts,
                }
            )

    return sorted(session_ids), events


def _reassemble_assistant_messages(parsed_db: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Reassemble MessageDisplay chunks by message_id (ordered by chunk_index) if streamed."""
    by_mid: dict[str, list[dict[str, Any]]] = defaultdict(list)
    standalone: list[dict[str, Any]] = []
    for r in parsed_db:
        if r["kind"] == "message" and r["role"] == "assistant":
            mid = r["meta"].get("message_id")
            if mid:
                by_mid[mid].append(r)
            else:
                standalone.append(r)

    assembled: list[dict[str, Any]] = list(standalone)
    for mid, chunks in by_mid.items():
        chunks.sort(key=lambda c: (int(c["meta"].get("chunk_index", 0)), c["event_id"]))
        combined_raw = "".join(c["raw"] for c in chunks)
        assembled.append(
            {
                "event_id": chunks[0]["event_id"],
                "message_id": mid,
                "raw": combined_raw,
                "meta": chunks[-1]["meta"],
                "ts": chunks[-1]["ts"],
            }
        )
    return assembled


def _reconcile_claude_code(
    conn: sqlite3.Connection,
    records: list[dict[str, Any]],
    *,
    max_duplicate_ratio: float = 0.01,
) -> dict[str, Any]:
    session_ids, expected_events = extract_claude_code_transcript_events(records)
    if not expected_events:
        return {
            "format": "claude_code_jsonl",
            "sessions": session_ids,
            "total_transcript_events": 0,
            "matched_events": 0,
            "coverage": 0.0,
            "byte_exact_matches": 0,
            "byte_mismatches": 0,
            "duplicate_deliveries": 0,
            "rejected_deliveries": 0,
            "duplicate_ratio": 0.0,
            "expected_by_kind": {},
            "matched_by_kind": {},
            "missing_by_kind": {},
            "missing_details": [],
            "adversarial_coverage": {},
            "lifecycle_events": {},
            "ingest_lag_p50_ms": 0.0,
            "ingest_lag_p95_ms": 0.0,
            "ingest_lag_p99_ms": 0.0,
            "hook_dispatch_lag_p50_ms": 0.0,
            "hook_dispatch_lag_p99_ms": 0.0,
            "passed": False,
            "failure_reasons": ["empty_transcript"],
        }

    placeholders = ",".join("?" for _ in session_ids)
    db_rows = conn.execute(
        f"SELECT event_id, session_id, turn, ts, role, kind, raw, meta, ingest_lag_ms "
        f"FROM event_log WHERE session_id IN ({placeholders}) ORDER BY seq ASC",
        session_ids,
    ).fetchall()

    parsed_db: list[dict[str, Any]] = []
    lifecycle_counts: Counter[str] = Counter()
    agent_type_counts: Counter[str] = Counter()
    lags: list[int] = []
    for row in db_rows:
        meta = json.loads(row[7]) if row[7] else {}
        rec = {
            "event_id": row[0],
            "session_id": row[1],
            "turn": row[2],
            "ts": row[3],
            "role": row[4],
            "kind": row[5],
            "raw": row[6],
            "meta": meta,
            "ingest_lag_ms": row[8],
        }
        parsed_db.append(rec)
        agent_type_counts[str(meta.get("agent_type", "unknown"))] += 1
        if rec["kind"] in {"session_start", "session_end", "compaction"}:
            lifecycle_counts[rec["kind"]] += 1
        elif meta.get("hook_event_name") in {"SubagentStart", "SubagentStop", "Stop"}:
            lifecycle_counts[meta["hook_event_name"]] += 1
        if rec["ingest_lag_ms"] is not None and meta.get("imported") is not True:
            lags.append(int(rec["ingest_lag_ms"]))

    duplicate_count = conn.execute(
        f"SELECT count(*) FROM hook_delivery "
        f"WHERE status = 'duplicate' "
        f"AND event_id IN (SELECT event_id FROM event_log WHERE session_id IN ({placeholders}))",
        session_ids,
    ).fetchone()[0]
    rejected_count = conn.execute(
        "SELECT count(*) FROM hook_delivery WHERE status = 'rejected'"
    ).fetchone()[0]

    prompts_by_pid = {
        r["meta"].get("prompt_id"): r
        for r in parsed_db
        if r["kind"] == "prompt" and r["meta"].get("prompt_id")
    }
    tool_calls_by_id = {
        r["meta"].get("tool_use_id"): r
        for r in parsed_db
        if r["kind"] == "tool_call" and r["meta"].get("tool_use_id")
    }
    tool_results_by_id = {
        r["meta"].get("tool_use_id"): r
        for r in parsed_db
        if r["kind"] == "tool_result" and r["meta"].get("tool_use_id")
    }
    assistant_msgs = _reassemble_assistant_messages(parsed_db)
    compactions = [r for r in parsed_db if r["kind"] == "compaction"]

    matched = 0
    byte_exact = 0
    byte_mismatches = 0
    dispatch_lags_ms: list[float] = []
    expected_by_kind: Counter[str] = Counter()
    matched_by_kind: Counter[str] = Counter()
    missing_by_kind: Counter[str] = Counter()
    missing_details: list[dict[str, Any]] = []
    used_msg_ids: set[str] = set()
    used_compact_ids: set[str] = set()

    # Adversarial target counters
    failed_tools_expected = 0
    failed_tools_matched = 0
    intermediate_msgs_expected = 0
    intermediate_msgs_matched = 0
    compactions_expected = 0
    compactions_matched = 0

    for ev in expected_events:
        kind = ev["kind"]
        expected_by_kind[kind] += 1
        hit: dict[str, Any] | None = None
        exact = False

        if kind == "prompt":
            pid = ev.get("prompt_id")
            if pid and pid in prompts_by_pid:
                hit = prompts_by_pid[pid]
            else:
                for r in parsed_db:
                    if r["kind"] == "prompt" and r["raw"] == ev["raw"]:
                        hit = r
                        break
            if hit is not None:
                exact = hit["raw"].encode("utf-8") == ev["raw"].encode("utf-8")

        elif kind == "tool_call":
            tid = ev.get("tool_use_id")
            hit = tool_calls_by_id.get(tid) if tid else None
            if hit is not None:
                stored = json.loads(hit["raw"])
                exact = (
                    stored.get("tool_name") == ev.get("tool_name")
                    and stored.get("tool_input") == ev.get("tool_input")
                )
                if ev.get("ts") and hit.get("ts"):
                    delta = (
                        datetime.fromisoformat(hit["ts"]) - datetime.fromisoformat(ev["ts"])
                    ).total_seconds() * 1000.0
                    if delta >= 0:
                        dispatch_lags_ms.append(round(delta, 1))

        elif kind == "tool_result":
            is_err = bool(ev.get("is_error", False))
            if is_err:
                failed_tools_expected += 1
            tid = ev.get("tool_use_id")
            hit = tool_results_by_id.get(tid) if tid else None
            if hit is not None:
                stored = json.loads(hit["raw"])
                if is_err:
                    failed_tools_matched += 1
                    exact = (
                        hit["meta"].get("status") == "failed"
                        and str(stored.get("error", "")) == str(ev.get("raw_content", ""))
                    )
                elif ev.get("tool_use_result") is not None:
                    exact = (
                        hit["meta"].get("status") == "ok"
                        and stored.get("tool_response") == ev.get("tool_use_result")
                    )
                else:
                    exact = True

        elif kind == "message":
            is_intermediate = ev.get("stop_reason") != "end_turn"
            if is_intermediate:
                intermediate_msgs_expected += 1
            for r in assistant_msgs:
                if r["event_id"] in used_msg_ids:
                    continue
                if r["raw"] == ev["raw"] or r["raw"].strip() == ev["raw"].strip():
                    hit = r
                    used_msg_ids.add(r["event_id"])
                    exact = r["raw"].encode("utf-8") == ev["raw"].encode("utf-8")
                    if is_intermediate:
                        intermediate_msgs_matched += 1
                    break

        elif kind == "compaction":
            compactions_expected += 1
            for r in compactions:
                if r["event_id"] not in used_compact_ids:
                    hit = r
                    used_compact_ids.add(r["event_id"])
                    exact = True
                    compactions_matched += 1
                    break

        if hit is not None:
            matched += 1
            matched_by_kind[kind] += 1
            if exact:
                byte_exact += 1
            else:
                byte_mismatches += 1
        else:
            missing_by_kind[kind] += 1
            attribution = "unknown"
            if kind == "tool_result" and ev.get("is_error"):
                attribution = "failed_tool_result (check PostToolUseFailure subscription)"
            elif kind == "message" and ev.get("stop_reason") != "end_turn":
                attribution = "intermediate_assistant_text (check MessageDisplay subscription)"
            missing_details.append(
                {
                    "line": ev["line"],
                    "kind": kind,
                    "attribution": attribution,
                    "preview": str(ev.get("raw") or ev.get("tool_name") or ev.get("tool_use_id") or "")[:120],
                }
            )

    total = len(expected_events)
    coverage = matched / total
    duplicate_ratio = duplicate_count / total
    p50 = _percentile(lags, 50.0)
    p95 = _percentile(lags, 95.0)
    p99 = _percentile(lags, 99.0)
    dispatch_p50 = _percentile(dispatch_lags_ms, 50.0)
    dispatch_p99 = _percentile(dispatch_lags_ms, 99.0)

    reasons: list[str] = []
    if coverage < 0.99:
        reasons.append(f"coverage {coverage:.4f} < 0.99")
    if p99 >= 200.0:
        reasons.append(f"ingest_lag_p99_ms {p99:.1f} >= 200.0")
    if dispatch_lags_ms and dispatch_p99 >= 200.0:
        reasons.append(f"hook_dispatch_lag_p99_ms {dispatch_p99:.1f} >= 200.0")
    if duplicate_ratio > max_duplicate_ratio:
        reasons.append(f"duplicate_ratio {duplicate_ratio:.4f} > {max_duplicate_ratio:.4f}")

    return {
        "format": "claude_code_jsonl",
        "sessions": session_ids,
        "total_transcript_events": total,
        "matched_events": matched,
        "coverage": coverage,
        "byte_exact_matches": byte_exact,
        "byte_mismatches": byte_mismatches,
        "duplicate_deliveries": duplicate_count,
        "rejected_deliveries": rejected_count,
        "duplicate_ratio": duplicate_ratio,
        "expected_by_kind": dict(expected_by_kind),
        "matched_by_kind": dict(matched_by_kind),
        "missing_by_kind": dict(missing_by_kind),
        "missing_details": missing_details,
        "adversarial_coverage": {
            "failed_tools": f"{failed_tools_matched}/{failed_tools_expected}",
            "intermediate_messages": f"{intermediate_msgs_matched}/{intermediate_msgs_expected}",
            "compactions": f"{compactions_matched}/{compactions_expected}",
            "agent_types": dict(agent_type_counts),
        },
        "lifecycle_events": dict(lifecycle_counts),
        "ingest_lag_p50_ms": p50,
        "ingest_lag_p95_ms": p95,
        "ingest_lag_p99_ms": p99,
        "hook_dispatch_lag_p50_ms": dispatch_p50,
        "hook_dispatch_lag_p99_ms": dispatch_p99,
        "passed": len(reasons) == 0,
        "failure_reasons": reasons,
    }


def reconcile(
    conn: sqlite3.Connection,
    transcript_records: list[dict[str, Any]],
    *,
    max_duplicate_ratio: float = 0.01,
) -> dict[str, Any]:
    """Compare transcript records against event_log and hook_delivery (scoped by session)."""
    if not transcript_records:
        return {
            "total_transcript_events": 0,
            "matched_events": 0,
            "coverage": 0.0,
            "duplicate_deliveries": 0,
            "duplicate_ratio": 0.0,
            "missing_by_kind": {},
            "ingest_lag_p99_ms": 0.0,
            "passed": False,
            "failure_reasons": ["empty_transcript"],
        }

    if _is_claude_code_transcript(transcript_records):
        return _reconcile_claude_code(
            conn, transcript_records, max_duplicate_ratio=max_duplicate_ratio
        )

    normalized = [normalize_payload(rec) for rec in transcript_records]
    session_ids = sorted({ev.session_id for ev in normalized})
    placeholders = ",".join("?" for _ in session_ids)

    db_event_ids = {
        row[0]
        for row in conn.execute(
            f"SELECT event_id FROM event_log WHERE session_id IN ({placeholders})",
            session_ids,
        ).fetchall()
    }

    duplicate_count = conn.execute(
        f"SELECT count(*) FROM hook_delivery "
        f"WHERE status = 'duplicate' "
        f"AND event_id IN (SELECT event_id FROM event_log WHERE session_id IN ({placeholders}))",
        session_ids,
    ).fetchone()[0]

    # Exclude meta.imported = true from E1 lag p99 (20 §6 & §8.2)
    lag_rows = conn.execute(
        f"SELECT ingest_lag_ms FROM event_log "
        f"WHERE session_id IN ({placeholders}) "
        f"AND ingest_lag_ms IS NOT NULL "
        f"AND COALESCE(json_extract(meta, '$.imported'), 0) != 1",
        session_ids,
    ).fetchall()
    lags = [int(r[0]) for r in lag_rows]
    p99_lag_ms = _percentile(lags, 99.0)

    missing_by_kind: Counter[str] = Counter()
    matched = 0
    for ev in normalized:
        if ev.event_id in db_event_ids:
            matched += 1
        else:
            missing_by_kind[ev.kind] += 1

    total = len(normalized)
    coverage = matched / total
    duplicate_ratio = duplicate_count / total

    reasons: list[str] = []
    if coverage < 0.99:
        reasons.append(f"coverage {coverage:.4f} < 0.99")
    if p99_lag_ms >= 200.0:
        reasons.append(f"ingest_lag_p99_ms {p99_lag_ms:.1f} >= 200.0")
    if duplicate_ratio > max_duplicate_ratio:
        reasons.append(f"duplicate_ratio {duplicate_ratio:.4f} > {max_duplicate_ratio:.4f}")

    return {
        "format": "canonical_jsonl",
        "sessions": session_ids,
        "total_transcript_events": total,
        "matched_events": matched,
        "coverage": coverage,
        "duplicate_deliveries": duplicate_count,
        "duplicate_ratio": duplicate_ratio,
        "missing_by_kind": dict(missing_by_kind),
        "ingest_lag_p99_ms": p99_lag_ms,
        "passed": len(reasons) == 0,
        "failure_reasons": reasons,
    }


def render_markdown_report(
    report: dict[str, Any],
    *,
    transcript_path: str,
    db_path: str,
    tier: str = "E1 对抗性验收",
) -> str:
    """Render an E1 reconciliation Markdown report per 20-M0-INGEST.md §6."""
    now = datetime.now(timezone.utc).isoformat()
    verdict = "PASS" if report["passed"] else "FAIL"
    lines = [
        f"# E1 对账报告（{tier}）",
        "",
        f"- **生成时间（UTC）**：`{now}`",
        f"- **结论**：**{verdict}**（样本 n={report['total_transcript_events']}；若 n<100 记为阶段性/对抗性 dry-run PASS，长期生产需百级样本复验）",
        f"- **数据库**：`{db_path}`",
        f"- **Transcript**：`{transcript_path}`",
        f"- **会话**：`{', '.join(report.get('sessions', []))}`",
        "",
        "## 核心指标（对齐 `20 §6`）",
        "",
        "| 指标 | 实测值 | 通过门槛 | 状态 |",
        "|---|---|---|---|",
        f"| 覆盖率 | {report['matched_events']}/{report['total_transcript_events']} ({report['coverage']*100:.2f}%) | ≥ 99% | {'OK' if report['coverage'] >= 0.99 else 'FAIL'} |",
        f"| 重复投递 | {report['duplicate_deliveries']} ({report['duplicate_ratio']*100:.2f}%) | ≈ 0 | {'OK' if report['duplicate_ratio'] <= 0.01 else 'FAIL'} |",
        f"| 入库延迟 p99（CC 派生延迟：`PreToolUse` vs Transcript） | p50={report.get('hook_dispatch_lag_p50_ms', 0.0):.1f} ms / p99={report.get('hook_dispatch_lag_p99_ms', report['ingest_lag_p99_ms']):.1f} ms | < 200 ms | {'OK' if max(report.get('hook_dispatch_lag_p99_ms', 0.0), report['ingest_lag_p99_ms']) < 200.0 else 'FAIL'} |",
    ]
    if "byte_exact_matches" in report:
        lines.append(
            f"| 原文逐字节一致 | {report['byte_exact_matches']}/{report['matched_events']} (mismatch={report['byte_mismatches']}) | 100% | {'OK' if report['byte_mismatches'] == 0 else 'WARN'} |"
        )
    if report.get("lifecycle_events"):
        lc = ", ".join(f"{k}={v}" for k, v in sorted(report["lifecycle_events"].items()))
        lines.append(f"| 生命周期边界事件 | {lc} | 覆盖边界 | INFO |")

    if report.get("expected_by_kind"):
        lines.extend(["", "## 按 `kind` 覆盖明细", "", "| kind | 匹配 / 预期 |", "|---|---|"])
        for k in sorted(report["expected_by_kind"]):
            lines.append(f"| `{k}` | {report['matched_by_kind'].get(k, 0)} / {report['expected_by_kind'][k]} |")

    if report.get("adversarial_coverage"):
        adv = report["adversarial_coverage"]
        lines.extend(
            [
                "",
                "## 对抗性靶点覆盖",
                "",
                f"- **失败工具调用（`PostToolUseFailure` → `tool_result` + `status='failed'`）**：`{adv.get('failed_tools')}`",
                f"- **中间过渡文本（`MessageDisplay`）**：`{adv.get('intermediate_messages')}`",
                f"- **压缩边界（`PreCompact`）**：`{adv.get('compactions')}`",
                f"- **来源归属分布（`meta.agent_type`）**：`{json.dumps(adv.get('agent_types', {}), ensure_ascii=False)}`",
            ]
        )

    lines.extend(["", "## 漏事件归因（按 `kind`）", ""])
    if not report["missing_by_kind"]:
        lines.append("无漏事件（`missing_by_kind = {}`）。")
    else:
        for k, cnt in sorted(report["missing_by_kind"].items()):
            lines.append(f"- `{k}`：{cnt} 条")
        for detail in report.get("missing_details", []):
            lines.append(
                f"  - L{detail['line']} [`{detail['kind']}`] 归因：{detail['attribution']} | 预览：`{detail['preview']}`"
            )

    if report.get("failure_reasons"):
        lines.extend(["", "## 失败原因", ""])
        for r in report["failure_reasons"]:
            lines.append(f"- {r}")

    lines.append("")
    return "\n".join(lines)


def load_claude_code_transcript_with_subagents(transcript_path: Path) -> list[dict[str, Any]]:
    """Load main Claude Code transcript plus any sibling subagents/*.jsonl tool events."""
    records = [
        json.loads(line)
        for line in transcript_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    sub_dir = transcript_path.with_suffix("") / "subagents"
    if sub_dir.is_dir():
        for sf in sorted(sub_dir.glob("*.jsonl")):
            for line in sf.read_text(encoding="utf-8").splitlines():
                if not line.strip():
                    continue
                obj = json.loads(line)
                # Include subagent tool_use and tool_result blocks (its prompt/final reply live in main Agent tool call/result)
                msg = obj.get("message")
                if isinstance(msg, dict) and isinstance(msg.get("content"), list):
                    blocks = [
                        b
                        for b in msg["content"]
                        if isinstance(b, dict) and b.get("type") in {"tool_use", "tool_result"}
                    ]
                    if blocks:
                        sub_rec = dict(obj)
                        sub_rec["message"] = {**msg, "content": blocks}
                        records.append(sub_rec)
    return records


def main() -> None:
    parser = argparse.ArgumentParser(description="E1 hook reconciliation report")
    parser.add_argument("--db", required=True, help="Path to SQLite DB")
    parser.add_argument("--transcript", required=True, help="Path to transcript JSONL")
    parser.add_argument("--markdown-out", help="Optional path to write Markdown E1 report")
    args = parser.parse_args()

    tx_path = Path(args.transcript)
    records = load_claude_code_transcript_with_subagents(tx_path)
    conn = sqlite3.connect(args.db)
    try:
        report = reconcile(conn, records)
    finally:
        conn.close()

    if args.markdown_out:
        md = render_markdown_report(report, transcript_path=args.transcript, db_path=args.db)
        Path(args.markdown_out).write_text(md, encoding="utf-8")

    print(json.dumps(report, ensure_ascii=False, indent=2))
    sys.exit(0 if report["passed"] else 1)


if __name__ == "__main__":
    main()
