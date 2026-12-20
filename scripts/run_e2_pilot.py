"""E2 Small-Batch Historical Extraction Pilot (20 §8.4: 25 engineering sessions in isolated test DB).

NEVER writes to data/prod/memory.db: reads selected sessions from prod DB in strict read-only URI mode,
copies them + precomputed vectors into data/test/e2_pilot.db, runs real LLM batch extraction,
tests M3 proactive recall against the freshly extracted coreline, and generates E2-PILOT-REPORT.md.
"""

from __future__ import annotations

import argparse
import json
import re
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from memservice.db_config import get_prod_db_path
from memservice.embeddings import get_default_embedder, warmup_embedder
from memservice.extractor import extract_events_batched, make_openai_compat_llm
from memservice.probe import SQLiteProber, record_probe_response
from memservice.schema import init_db
from scripts.report_e2_metrics import collect_e2_metrics, format_markdown

ENG_RE = re.compile(
    r"(?:python|sqlite|docker|git|api|bug|代码|脚本|数据库|端口|服务器|部署|报错|调试|架构|接口|模型|缓存|配置|测试|编译|前端|后端|内存|线程|并发|comfyui|java|html|linux|windows|gpu)",
    re.IGNORECASE,
)


def prod_snapshot() -> tuple[bool, int, float]:
    p = get_prod_db_path()
    if not p.exists():
        return (False, 0, 0.0)
    st = p.stat()
    return (True, st.st_size, st.st_mtime)


def select_engineering_sessions(prod_path: Path, limit: int = 25) -> list[dict[str, Any]]:
    conn = sqlite3.connect(f"file:{prod_path.as_posix()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT session_id, harness, COUNT(*) AS cnt, MIN(ts) AS t0, "
            "GROUP_CONCAT(substr(raw, 1, 140), ' ') AS sample "
            "FROM visible_event "
            "WHERE kind NOT IN ('audit', 'tombstone', 'compaction') "
            "GROUP BY session_id, harness"
        ).fetchall()
    finally:
        conn.close()

    scored = []
    for r in rows:
        cnt = int(r["cnt"])
        if cnt < 4 or cnt > 40:
            # Prefer focused engineering sessions (4..40 events) for clean small-batch pilot
            continue
        sample = r["sample"] or ""
        hits = len(ENG_RE.findall(sample))
        if hits >= 3:
            scored.append({
                "session_id": str(r["session_id"]),
                "harness": str(r["harness"]),
                "cnt": cnt,
                "hits": hits,
                "t0": str(r["t0"]),
            })

    # Balanced selection across deepseek_app and gemini_app
    scored.sort(key=lambda x: (-x["hits"], -x["cnt"], x["session_id"]))
    gemini = [s for s in scored if s["harness"] == "gemini_app"][: max(5, limit // 3)]
    deepseek = [s for s in scored if s["harness"] == "deepseek_app"][: limit - len(gemini)]
    selected = (gemini + deepseek)[:limit]
    return selected


def build_pilot_db(prod_path: Path, pilot_path: Path, session_ids: list[str]) -> int:
    for suffix in ("", "-wal", "-shm"):
        p = Path(str(pilot_path) + suffix)
        if p.exists():
            p.unlink()

    src = sqlite3.connect(f"file:{prod_path.as_posix()}?mode=ro", uri=True)
    src.row_factory = sqlite3.Row
    dst = init_db(pilot_path)
    try:
        ph = ",".join("?" for _ in session_ids)
        events = src.execute(
            f"SELECT event_id, harness, session_id, turn, ts, role, kind, workspace, raw, raw_hash, meta, ingest_lag_ms "
            f"FROM visible_event WHERE session_id IN ({ph}) ORDER BY seq ASC",
            session_ids,
        ).fetchall()
        ev_ids = [str(r["event_id"]) for r in events]
        for r in events:
            dst.execute(
                "INSERT OR IGNORE INTO event_log"
                "(event_id, harness, session_id, turn, ts, role, kind, workspace, raw, raw_hash, meta, ingest_lag_ms)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    r["event_id"], r["harness"], r["session_id"], r["turn"], r["ts"],
                    r["role"], r["kind"], r["workspace"], r["raw"], r["raw_hash"],
                    r["meta"], r["ingest_lag_ms"],
                ),
            )

        # Copy precomputed event vectors so pilot DB has instant ANN + zero re-embedding wait
        if ev_ids:
            ph_ev = ",".join("?" for _ in ev_ids)
            vecs = src.execute(
                f"SELECT target_id, dim, vec, updated_ts FROM embedding_vec "
                f"WHERE target_kind='event' AND target_id IN ({ph_ev})",
                ev_ids,
            ).fetchall()
            for vr in vecs:
                dst.execute(
                    "INSERT OR REPLACE INTO embedding_vec(target_kind, target_id, dim, vec, updated_ts)"
                    " VALUES('event', ?, ?, ?, ?)",
                    (vr["target_id"], vr["dim"], vr["vec"], vr["updated_ts"]),
                )
                dst.execute(
                    "INSERT INTO event_vec(event_id, embedding) VALUES(?, ?)",
                    (vr["target_id"], vr["vec"]),
                )
        dst.commit()
        return len(events)
    finally:
        src.close()
        dst.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Run E2 small-batch pilot on isolated test DB")
    parser.add_argument("--sessions", type=int, default=25, help="Number of engineering sessions (20..50 per 20 §8.4)")
    parser.add_argument("--pilot-db", default=str(REPO_ROOT / "data" / "test" / "e2_pilot.db"))
    parser.add_argument("--report-out", default=str(REPO_ROOT / "E2-PILOT-REPORT.md"))
    args = parser.parse_args()

    prod_before = prod_snapshot()
    prod_path = get_prod_db_path()
    pilot_path = Path(args.pilot_db)

    selected = select_engineering_sessions(prod_path, limit=args.sessions)
    session_ids = [s["session_id"] for s in selected]
    copied_events = build_pilot_db(prod_path, pilot_path, session_ids)
    print(
        f"Prepared isolated pilot DB {pilot_path}: {len(selected)} sessions "
        f"(gemini={sum(1 for s in selected if s['harness']=='gemini_app')}, "
        f"deepseek={sum(1 for s in selected if s['harness']=='deepseek_app')}), "
        f"{copied_events} events.",
        flush=True,
    )

    embedder = get_default_embedder()
    warmup_ms = warmup_embedder(embedder)
    print(f"Embedder warmed up in {warmup_ms:.1f}ms.", flush=True)
    llm_fn = make_openai_compat_llm()
    conn = init_db(pilot_path)
    t0 = time.perf_counter()
    now = datetime.now(timezone.utc)

    def _on_batch(b_idx: int, total_b: int, info: dict[str, Any]) -> None:
        print(
            f"  [batch {b_idx:02d}/{total_b:02d}] ev={info['events']:2d} sessions={info['sessions']} "
            f"nodes={info['nodes']} claims={info['claims']} loops={info['loops']} "
            f"shadow={info['shadow']} ephem={info['ephem']}"
            + (f" ERR={info['error']}" if info["error"] else ""),
            flush=True,
        )

    try:
        extract_stats = extract_events_batched(
            conn,
            session_ids,
            llm_fn,
            embedder=embedder,
            batch_size=60,
            on_batch_done=_on_batch,
            now=now,
        )

        # Sample live M3 proactive recall after startup warmup (measuring warmed first-probe p99)
        prober = SQLiteProber(conn, embedder=embedder, min_turn_interval=0, gist_threshold=0.55, cooldown_hours=0.0)
        prober_warm_ms = prober.warmup()

        sample_nodes = conn.execute(
            "SELECT node_id, kind, title, gist, gist_safe, state FROM core_node ORDER BY updated_ts DESC LIMIT 12"
        ).fetchall()
        sample_claims = conn.execute(
            "SELECT subject, predicate, slot, object, condition, confidence, valid_to FROM claim ORDER BY created_ts DESC LIMIT 16"
        ).fetchall()
        all_claim_objs = [str(r[0]) for r in conn.execute("SELECT object FROM claim").fetchall()]
        max_obj_len = max((len(o) for o in all_claim_objs), default=0)
        objs_with_period = sum(1 for o in all_claim_objs if "。" in o or o.endswith("."))
        sample_loops = conn.execute(
            "SELECT loop_id, text, text_safe, state, flagged FROM open_loop ORDER BY opened_ts DESC LIMIT 10"
        ).fetchall()

        probe_samples: list[dict[str, Any]] = []
        probe_queries = [
            "我想把本地的模型部署到服务器上给手机连",
            "为什么脚本运行这么慢怎么排查性能",
            "网页直接返回纯文本怎么设响应头",
            "老显卡装机配置够不够用",
            "Python 和 Java 执行速度差异",
        ]
        # Measure warmed first-probe latencies (5 distinct queries, each on a freshly-warmed prober)
        first_probe_lats: list[float] = []
        for qi, pq in enumerate(probe_queries, 1):
            p_inst = SQLiteProber(conn, embedder=embedder, min_turn_interval=0, gist_threshold=0.55, cooldown_hours=0.0)
            p_inst.warmup()
            sug = p_inst.probe(pq, session_id=f"e2_pilot_probe_{qi}", turn=1, now=now)
            el_ms = round(p_inst.last_elapsed_ms, 2)
            first_probe_lats.append(el_ms)
            if sug is not None:
                record_probe_response(conn, sug.mention_id or "", True, now=now)
                probe_samples.append({
                    "query": pq,
                    "hit": True,
                    "probe_mode": sug.probe_mode,
                    "reason": sug.reason,
                    "rendered": sug.rendered,
                    "elapsed_ms": el_ms,
                })
            else:
                probe_samples.append({
                    "query": pq,
                    "hit": False,
                    "probe_mode": p_inst.last_probe_mode,
                    "elapsed_ms": el_ms,
                })
    finally:
        conn.close()

    wall_s = round(time.perf_counter() - t0, 2)
    prod_after = prod_snapshot()
    if prod_before != prod_after:
        raise RuntimeError(f"PRODUCTION DB MUTATED! {prod_before} != {prod_after}")

    sorted_fp = sorted(first_probe_lats)
    first_probe_p50 = sorted_fp[len(sorted_fp) // 2] if sorted_fp else 0.0
    first_probe_p99 = sorted_fp[-1] if sorted_fp else 0.0

    metrics = collect_e2_metrics(pilot_path)
    metrics["pilot_summary"] = {
        "batches": extract_stats["batches"],
        "failed_batches": len(extract_stats["errors"]),
        "prober_warmup_ms": round(prober_warm_ms, 2),
        "first_probe_p50_ms": first_probe_p50,
        "first_probe_p99_ms": first_probe_p99,
        "claim_object_max_len": max_obj_len,
        "claim_objects_with_period": objs_with_period,
        "claim_evidence_notes": extract_stats["claim_evidence_notes"],
    }
    md_parts = [
        format_markdown(metrics).rstrip(),
        "",
        "---",
        "",
        f"## 5. E2 小批量试跑详情（`20 §8.4`，60 条/批跨会话，总耗时 {wall_s}s，生产库零改动校验 PASS）",
        "",
        f"- 试跑会话数：**{len(selected)}**（`gemini_app`: {sum(1 for s in selected if s['harness']=='gemini_app')}，`deepseek_app`: {sum(1 for s in selected if s['harness']=='deepseek_app')}）",
        f"- 批次数：**{extract_stats['batches']}**（每批 ≤ 60 条事件），失败批次数：**{len(extract_stats['errors'])}**",
        f"- `claim.object` 规范化检验：最大长度 = **{max_obj_len} 字**（≤ 20），含句号条数 = **{objs_with_period}**，溢出至 evidence 笔记 = **{extract_stats['claim_evidence_notes']}**",
        f"- 预热后首探延迟：p50 = **{first_probe_p50} ms**，**首探 p99 = {first_probe_p99} ms**（预热耗时 {prober_warm_ms:.1f} ms）",
        "",
        "### 抽取出的 `core_node` 样本（最多 12 条）",
        "| kind | title | gist_safe | state |",
        "|---|---|---|---|",
    ]
    for nr in sample_nodes:
        md_parts.append(f"| `{nr['kind']}` | {nr['title']} | {nr['gist_safe']} | `{nr['state']}` |")

    md_parts.extend([
        "",
        "### 抽取出的 `claim` 样本（最多 12 条）",
        "| subject | predicate | slot | object | condition | conf |",
        "|---|---|---|---|---|---|",
    ])
    for cr in sample_claims:
        cond_s = cr["condition"] or "*(通用)*"
        md_parts.append(
            f"| {cr['subject']} | {cr['predicate']} | {cr['slot']} | {cr['object']} | {cond_s} | {cr['confidence']:.2f} |"
        )

    md_parts.extend([
        "",
        "### 抽取出的 `open_loop` 样本（最多 10 条）",
        "| state | flagged | text_safe |",
        "|---|---|---|",
    ])
    for lr in sample_loops:
        md_parts.append(f"| `{lr['state']}` | {lr['flagged']} | {lr['text_safe']} |")

    md_parts.extend([
        "",
        "### M3 主动回忆实盘探针抽测（基于刚抽出的真实核心线）",
        "| 查询 | 命中 | probe_mode | 延迟(ms) | 渲染句（≤25字） |",
        "|---|---|---|---|---|",
    ])
    for ps in probe_samples:
        rend = ps.get("rendered", "-")
        md_parts.append(f"| {ps['query']} | {'✅' if ps['hit'] else '—'} | `{ps['probe_mode']}` | {ps['elapsed_ms']} | {rend} |")

    report_text = "\n".join(md_parts) + "\n"
    Path(args.report_out).write_text(report_text, encoding="utf-8")
    print(f"\nWrote {args.report_out}")
    print(json.dumps(metrics, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
