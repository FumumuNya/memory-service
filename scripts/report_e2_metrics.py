"""Read-only E2 Metrics & Kill-Switch (K1–K4) Dashboard Generator (00 §2, 40 §1/§3, 50 §5, 60 §5/§7)."""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from memservice.db_config import resolve_db_path
from memservice.retrieval import estimate_tokens


def collect_e2_metrics(db_path: Path) -> dict[str, Any]:
    conn = sqlite3.connect(f"file:{db_path.as_posix()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}

        ev_total = conn.execute("SELECT COUNT(*) FROM event_log WHERE kind != 'audit'").fetchone()[0]
        vis_total = conn.execute("SELECT COUNT(*) FROM visible_event WHERE kind != 'audit'").fetchone()[0]
        sessions_total = conn.execute(
            "SELECT COUNT(DISTINCT session_id) FROM visible_event WHERE kind != 'audit'"
        ).fetchone()[0]
        ev_vecs = conn.execute("SELECT COUNT(*) FROM embedding_vec WHERE target_kind='event'").fetchone()[0]
        node_vecs = conn.execute("SELECT COUNT(*) FROM embedding_vec WHERE target_kind='node'").fetchone()[0]

        # Coreline stats
        active_nodes = conn.execute(
            "SELECT node_id, title, gist, weight FROM core_node WHERE state='active'"
        ).fetchall()
        sunk_nodes = conn.execute("SELECT COUNT(*) FROM core_node WHERE state='sunk'").fetchone()[0]
        active_gist_tokens = sum(estimate_tokens(str(r["gist"])) for r in active_nodes)

        loop_counts = dict(
            conn.execute("SELECT state, COUNT(*) FROM open_loop GROUP BY state").fetchall()
        )
        flagged_loops = conn.execute("SELECT COUNT(*) FROM open_loop WHERE flagged=1").fetchone()[0]
        sat_count = conn.execute("SELECT COUNT(*) FROM satellite").fetchone()[0]
        tag_count = conn.execute("SELECT COUNT(*) FROM tag").fetchone()[0]

        # Claim contradiction & branching analysis (K2 & M4 gate: 60 §5 & §7)
        claim_total = conn.execute("SELECT COUNT(*) FROM claim").fetchone()[0]
        claim_live = conn.execute(
            "SELECT COUNT(*) FROM claim WHERE valid_to IS NULL AND invalidated_by IS NULL"
        ).fetchone()[0]
        claim_replaced = conn.execute(
            "SELECT COUNT(*) FROM claim WHERE valid_to IS NOT NULL OR invalidated_by IS NOT NULL"
        ).fetchone()[0]

        # Conflict slots: (subject, predicate, slot) with >= 2 total claims (either replacement or branching)
        slot_rows = conn.execute(
            "SELECT subject, predicate, slot, "
            "COUNT(*) AS total_cnt, "
            "SUM(CASE WHEN valid_to IS NULL AND invalidated_by IS NULL THEN 1 ELSE 0 END) AS live_cnt, "
            "COUNT(DISTINCT CASE WHEN valid_to IS NULL AND invalidated_by IS NULL THEN condition_key END) AS live_cond_cnt "
            "FROM claim GROUP BY subject, predicate, slot"
        ).fetchall()
        conflict_slots = [r for r in slot_rows if int(r["total_cnt"]) >= 2]
        branched_slots = [r for r in slot_rows if int(r["live_cond_cnt"]) >= 2]
        conflict_count = len(conflict_slots)
        branch_count = len(branched_slots)
        branch_ratio = (branch_count / conflict_count) if conflict_count > 0 else None

        # E2 conflict_shadow breakdown (read-only shadow mode)
        shadow_conflicts_by_kind: dict[str, int] = {}
        if "conflict_shadow" in tables:
            shadow_conflicts_by_kind = dict(
                conn.execute("SELECT conflict_kind, COUNT(*) FROM conflict_shadow GROUP BY conflict_kind").fetchall()
            )
        shadow_conflict_total = sum(shadow_conflicts_by_kind.values())
        shadow_branch_cnt = int(shadow_conflicts_by_kind.get("branch", 0))
        shadow_branch_ratio = (shadow_branch_cnt / shadow_conflict_total) if shadow_conflict_total > 0 else None

        # Shadow queue & extraction cost audits (40 §1 & K4)
        shadow_count = conn.execute(
            "SELECT COUNT(*) FROM event_log WHERE kind='audit' "
            "AND json_extract(meta, '$.action') = 'extraction_shadow'"
        ).fetchone()[0]
        cost_rows = conn.execute(
            "SELECT meta FROM event_log WHERE kind='audit' "
            "AND json_extract(meta, '$.action') = 'extraction_batch_cost'"
        ).fetchall()
        llm_calls = 0
        extracted_events = 0
        prompt_tokens = 0
        completion_tokens = 0
        for cr in cost_rows:
            m = json.loads(cr["meta"])
            llm_calls += int(m.get("llm_calls", 0))
            extracted_events += int(m.get("events", 0))
            prompt_tokens += int(m.get("prompt_tokens", 0))
            completion_tokens += int(m.get("completion_tokens", 0))
        calls_per_1k = round((llm_calls / extracted_events) * 1000.0, 2) if extracted_events > 0 else None

        # Proactive recall telemetry (50 §5 & 00 §2 Criterion C)
        probe_total = 0
        probe_modes: dict[str, int] = {}
        responded_yes = 0
        responded_no = 0
        responded_pending = 0
        if "probe_mention" in tables:
            probe_total = conn.execute("SELECT COUNT(*) FROM probe_mention").fetchone()[0]
            probe_modes = dict(
                conn.execute("SELECT probe_mode, COUNT(*) FROM probe_mention GROUP BY probe_mode").fetchall()
            )
            responded_yes = conn.execute("SELECT COUNT(*) FROM probe_mention WHERE responded = 1").fetchone()[0]
            responded_no = conn.execute("SELECT COUNT(*) FROM probe_mention WHERE responded = 0").fetchone()[0]
            responded_pending = conn.execute("SELECT COUNT(*) FROM probe_mention WHERE responded IS NULL").fetchone()[0]

        judged = responded_yes + responded_no
        engagement_rate = round(responded_yes / judged, 4) if judged > 0 else None
        false_mention_rate = round(responded_no / judged, 4) if judged > 0 else None
        injection_blocked = conn.execute(
            "SELECT COUNT(*) FROM event_log WHERE kind='audit' "
            "AND json_extract(meta, '$.action') = 'injection_blocked'"
        ).fetchone()[0]
        dead_jobs = conn.execute("SELECT COUNT(*) FROM extraction_job WHERE status='dead'").fetchone()[0]

        # Kill-switch evaluation (60 §5)
        k2_status = (
            "INSUFFICIENT_SAMPLES (<30 conflicts)"
            if conflict_count < 30
            else ("TRIGGERED (<10%)" if (branch_ratio or 0.0) < 0.10 else "OK (>=10%)")
        )
        k4_status = (
            "NO_DATA"
            if calls_per_1k is None
            else ("TRIGGERED (>40 calls/1k)" if calls_per_1k > 40.0 else "OK (<=20 target)" if calls_per_1k <= 20.0 else "WATCH (20..40 calls/1k)")
        )

        return {
            "db_path": str(db_path),
            "events": {
                "non_audit_events": ev_total,
                "visible_events": vis_total,
                "sessions": sessions_total,
                "event_vectors": ev_vecs,
                "node_vectors": node_vecs,
                "dead_jobs": dead_jobs,
            },
            "coreline": {
                "active_nodes": len(active_nodes),
                "sunk_nodes": sunk_nodes,
                "active_gist_tokens": active_gist_tokens,
                "active_gist_token_budget": 12000,
                "open_loops_by_state": loop_counts,
                "flagged_open_loops": flagged_loops,
                "satellites": sat_count,
                "tags": tag_count,
                "shadow_queue_batches": shadow_count,
            },
            "claims_and_k2": {
                "total_claims": claim_total,
                "live_claims": claim_live,
                "replaced_claims": claim_replaced,
                "conflict_slots": conflict_count,
                "branched_slots": branch_count,
                "branch_ratio": round(branch_ratio, 4) if branch_ratio is not None else None,
                "conflict_shadow_total": shadow_conflict_total,
                "conflict_shadow_by_kind": shadow_conflicts_by_kind,
                "conflict_shadow_branch_ratio": round(shadow_branch_ratio, 4) if shadow_branch_ratio is not None else None,
                "k2_gate": k2_status,
            },
            "proactive_and_criterion_c": {
                "mentions_total": probe_total,
                "probe_modes": probe_modes,
                "responded_yes": responded_yes,
                "responded_no": responded_no,
                "responded_pending": responded_pending,
                "judged_samples": judged,
                "engagement_rate": engagement_rate,
                "false_mention_rate": false_mention_rate,
                "criterion_c_ready": judged >= 30,
                "injection_blocked_events": injection_blocked,
            },
            "cost_and_k4": {
                "extracted_events": extracted_events,
                "llm_calls": llm_calls,
                "calls_per_1k_events": calls_per_1k,
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "k4_gate": k4_status,
            },
        }
    finally:
        conn.close()


def format_markdown(metrics: dict[str, Any]) -> str:
    ev = metrics["events"]
    cl = metrics["coreline"]
    ck = metrics["claims_and_k2"]
    pr = metrics["proactive_and_criterion_c"]
    co = metrics["cost_and_k4"]

    br_str = (
        f"{ck['branch_ratio'] * 100:.1f}% ({ck['branched_slots']}/{ck['conflict_slots']}, n={ck['conflict_slots']})"
        if ck["branch_ratio"] is not None
        else "N/A (0/0, n=0)"
    )
    sh_tot = ck.get("conflict_shadow_total", 0)
    sh_br = ck.get("conflict_shadow_by_kind", {}).get("branch", 0)
    sh_str = (
        f"{ck['conflict_shadow_branch_ratio'] * 100:.1f}% ({sh_br}/{sh_tot}, n={sh_tot})"
        if ck.get("conflict_shadow_branch_ratio") is not None
        else "N/A (0/0, n=0)"
    )
    eng_str = (
        f"{pr['engagement_rate'] * 100:.1f}% ({pr['responded_yes']}/{pr['judged_samples']}, n={pr['judged_samples']})"
        if pr["engagement_rate"] is not None
        else "N/A (0/0, n=0)"
    )
    fm_str = (
        f"{pr['false_mention_rate'] * 100:.1f}% ({pr['responded_no']}/{pr['judged_samples']}, n={pr['judged_samples']})"
        if pr["false_mention_rate"] is not None
        else "N/A (0/0, n=0)"
    )
    c1k_str = (
        f"{co['calls_per_1k_events']} ({co['llm_calls']} 次 / {co['extracted_events']} 事件)"
        if co["calls_per_1k_events"] is not None
        else "N/A (0/0)"
    )

    lines = [
        "# E2 指标与 Kill-Switch 报告",
        "",
        f"- 数据库：`{metrics['db_path']}`",
        "",
        "## 1. 语料与核心线规模",
        f"- 可见非审计事件：**{ev['visible_events']}**（会话数：{ev['sessions']}，事件向量：{ev['event_vectors']}，节点向量：{ev['node_vectors']}，死信任务：{ev['dead_jobs']}）",
        f"- `core_node`：active = **{cl['active_nodes']}** / sunk = **{cl['sunk_nodes']}**，Σ active gist tokens = **{cl['active_gist_tokens']} / {cl['active_gist_token_budget']}**",
        f"- `open_loop`：{json.dumps(cl['open_loops_by_state'], ensure_ascii=False)}（其中 `flagged = {cl['flagged_open_loops']}`）",
        f"- `satellite`：**{cl['satellites']}**，`tag`：**{cl['tags']}**，影子队列（低置信度未落树）：**{cl['shadow_queue_batches']}** 批",
        "",
        "## 2. 矛盾分布与 K2 / M4 准入门（`60 §5 & §7`）",
        f"- `claim` 总数：**{ck['total_claims']}**（live = {ck['live_claims']}，历史替换 = {ck['replaced_claims']}）",
        f"- 冲突槽位数：**{ck['conflict_slots']}**（M4 门槛 ≥ 30），情境分叉占比 = **{br_str}**",
        f"- 只读冲突影子表 `conflict_shadow`：{json.dumps(ck.get('conflict_shadow_by_kind', {}), ensure_ascii=False)}，影子分叉占比 = **{sh_str}**",
        f"- **K2 状态**：`{ck['k2_gate']}`",
        "",
        "## 3. 主动回忆与判据 C（`00 §2` / `50 §5`）",
        f"- 主动提起总次：**{pr['mentions_total']}**（已判定：{pr['judged_samples']}，待判定：{pr['responded_pending']}；判据 C 要求样本 ≥ 30）",
        f"- `probe_mode` 分布：`{json.dumps(pr['probe_modes'], ensure_ascii=False)}`",
        f"- 主动接续率：**{eng_str}**（目标 > 60%），误提率：**{fm_str}**（目标 < 10%），`injection_blocked` 拦截次数：**{pr['injection_blocked_events']}**",
        "",
        "## 4. 抽取成本与 K4（`40 §3.1` / `60 §5`）",
        f"- 已抽取事件：**{co['extracted_events']}**，LLM 调用：**{co['llm_calls']} 次**，**每千事件调用 = {c1k_str}**（预算 < 20，K4 熔断 > 40）",
        f"- Token 消耗：prompt = {co['prompt_tokens']}，completion = {co['completion_tokens']}",
        f"- **K4 状态**：`{co['k4_gate']}`",
    ]
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate read-only E2 metrics & Kill-Switch report")
    parser.add_argument("--env", choices=["prod", "test"], default="test")
    parser.add_argument("--db", default=None)
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--markdown-out", default=None)
    args = parser.parse_args()

    db_path = Path(args.db) if args.db else resolve_db_path(args.env)
    metrics = collect_e2_metrics(db_path)
    md = format_markdown(metrics)
    if args.markdown_out:
        Path(args.markdown_out).write_text(md, encoding="utf-8")
    if args.json:
        print(json.dumps(metrics, ensure_ascii=False, indent=2))
    else:
        print(md)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
