"""Conversation Continuity & Stress Test Suite (isolated test DBs only; never writes to prod DB).

Covers:
  Part A — Conversation Continuity:
    A1: 3-session, 15-turn lifecycle across PreCompact & cross-harness via live HTTP daemon
        (claims branching/superseding, open_loops, paraphrased recall, drill fidelity,
         compaction reproducibility, M2b narrative + 3-strike lock).
    A2: Long-horizon sink / open_loop exemption / 24h hysteresis float-up / mid-session tombstone.
    A3: Real imported conversation continuity (on an isolated copy of data/test/memory.db).

  Part B — Stress & Concurrency:
    B1: HTTP Daemon concurrent /ingest stress (20 threads, 1,000 requests w/ race retries + bad payloads).
    B2: WAL concurrent read + write + async embed_job stress across multiple SQLite connections.
    B3: Real-scale latency benchmark (isolated copy of 3,614-event corpus, 50 queries, M3 budget check).
    B4: Coreline bulk churn + 4-worker atomic claim_due_jobs stress + 500x verify_narrative stress.
"""

from __future__ import annotations

import concurrent.futures
import json
import os
import shutil
import sqlite3
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from memservice.coreline import SQLiteCurator, upsert_claim
from memservice.daemon import create_server
from memservice.db_config import get_prod_db_path, get_test_db_path
from memservice.embeddings import get_default_embedder
from memservice.ingest import SQLiteIngestor
from memservice.jobs import claim_due_jobs, enqueue_job, run_embed_jobs
from memservice.models import Hit
from memservice.narrative import NarrativeRenderer, project_factset, verify_narrative
from memservice.retrieval import (
    Budget,
    SQLiteRetriever,
    Scope,
    evaluate_compaction_reproducibility,
    verify_source_fidelity,
)
from memservice.schema import init_db
from memservice.tools import MemoryTools


STRESS_DIR = REPO_ROOT / "data" / "test" / "_stress_tmp"


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((p / 100.0) * (len(ordered) - 1)))))
    return ordered[idx]


def http_post_json(url: str, payload: dict[str, Any], timeout: float = 10.0) -> tuple[int, dict[str, Any], float]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            dt_ms = (time.perf_counter() - t0) * 1000.0
            return resp.status, json.loads(resp.read().decode("utf-8")), dt_ms
    except urllib.error.HTTPError as exc:
        dt_ms = (time.perf_counter() - t0) * 1000.0
        try:
            err_body = json.loads(exc.read().decode("utf-8"))
        except Exception:
            err_body = {"error": str(exc)}
        return exc.code, err_body, dt_ms


def prod_snapshot() -> tuple[bool, int, float]:
    p = get_prod_db_path()
    if not p.exists():
        return (False, 0, 0.0)
    st = p.stat()
    return (True, st.st_size, st.st_mtime)


def start_ephemeral_daemon(db_path: Path) -> tuple[Any, threading.Thread, str]:
    server = create_server(db_path=db_path, host="127.0.0.1", port=0)
    host, port = server.server_address
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, f"http://{host}:{port}"


def stop_daemon(server: Any, thread: threading.Thread) -> None:
    server.shutdown()
    server.server_close()
    server.db_conn.close()
    thread.join(timeout=5.0)


def drain_embed_jobs(conn: sqlite3.Connection, embedder: Any, *, max_rounds: int = 20, limit: int = 50) -> int:
    total = 0
    for _ in range(max_rounds):
        st = run_embed_jobs(conn, embedder=embedder, limit=limit)
        total += st["done"]
        if st["claimed"] == 0:
            break
    return total


# ---------------------------------------------------------------------------
# Part A: Conversation Continuity Tests
# ---------------------------------------------------------------------------

def run_a1_lifecycle_continuity(embedder: Any) -> dict[str, Any]:
    db_path = STRESS_DIR / "a1_continuity.db"
    server, th, base_url = start_ephemeral_daemon(db_path)
    ingest_url = f"{base_url}/ingest"
    base_dt = datetime(2026, 12, 1, 9, 0, 0, tzinfo=timezone.utc)
    issues: list[str] = []

    try:
        def post_ev(session_id: str, turn: int, offset_min: int, *, harness: str = "claude-code",
                    role: str, kind: str, raw: str, hook_name: str = "UserPromptSubmit",
                    meta: dict[str, Any] | None = None) -> str:
            ts = (base_dt + timedelta(minutes=offset_min)).isoformat()
            status, body, _ = http_post_json(
                ingest_url,
                {
                    "harness": harness,
                    "session_id": session_id,
                    "turn": turn,
                    "ts": ts,
                    "role": role,
                    "kind": kind,
                    "workspace": "F:/Projects/auth-gateway",
                    "raw": raw,
                    "hook_name": hook_name,
                    "meta": meta or {},
                },
            )
            if status != 200 or "event_id" not in body:
                raise RuntimeError(f"ingest failed: status={status} body={body}")
            return str(body["event_id"])

        # Session 1 (Turns 1-5): initial architecture + tool failure + intermediate text + PreCompact
        ev_s1_start = post_ev("sess_cont_01", 0, 0, role="system", kind="session_start",
                              raw="SessionStart auth-gateway", hook_name="SessionStart")
        ev_s1_p1 = post_ev("sess_cont_01", 1, 1, role="user", kind="prompt",
                           raw="我们开始设计 auth-gateway，默认线上令牌存储先用 Redis，离线单机模式用 SQLite。")
        ev_s1_mid = post_ev("sess_cont_01", 1, 2, role="assistant", kind="message",
                            raw="我先检查本地 auth-gateway 配置目录和令牌过期策略。", hook_name="MessageDisplay")
        ev_s1_tf = post_ev("sess_cont_01", 2, 3, role="tool", kind="tool_result",
                           raw="ENOENT: config/token_refresh.yaml not found",
                           hook_name="PostToolUseFailure", meta={"status": "failed", "tool_name": "Read"})
        ev_s1_loop1 = post_ev("sess_cont_01", 3, 4, role="user", kind="prompt",
                              raw="记得后面一定要补测 token 刷新并发竞争条件，防止双请求同时失效。")
        ev_s1_p4 = post_ev("sess_cont_01", 4, 5, role="assistant", kind="message",
                           raw="已记录 Redis 线上方案与 SQLite 离线单机分支，以及 token 刷新并发竞争待测项。")
        ev_s1_compact = post_ev("sess_cont_01", 5, 6, role="system", kind="compaction",
                                raw="PreCompact context window flushed", hook_name="PreCompact")

        # Session 2 (Turns 6-10): after compaction, new session supersedes general Redis -> Valkey
        ev_s2_start = post_ev("sess_cont_02", 0, 120, role="system", kind="session_start",
                              raw="SessionStart auth-gateway resume", hook_name="SessionStart")
        ev_s2_p1 = post_ev("sess_cont_02", 6, 121, role="user", kind="prompt",
                           raw="许可证变更了，auth-gateway 默认线上令牌存储从 Redis 切换为 Valkey，但离线单机模式仍保留 SQLite。")
        ev_s2_p2 = post_ev("sess_cont_02", 7, 122, role="user", kind="prompt",
                           raw="刚才已经补测完 token 刷新并发竞争条件并通过，另外新发现需要给 JWT 密钥轮换加灰度宽限期。")
        ev_s2_p3 = post_ev("sess_cont_02", 8, 123, role="assistant", kind="message",
                           raw="确认切换到 Valkey 并关闭并发竞争待办，已新增 JWT 密钥轮换灰度宽限期事项。")

        # Session 3 (cross-harness: cursor)
        ev_s3_p1 = post_ev("sess_cont_03", 1, 240, harness="cursor", role="user", kind="prompt",
                           raw="切到 Cursor 继续改 auth-gateway，帮我核对一下当前令牌存储方案和未完成事项。")

        # Build M2a coreline structure + claims + open_loops + async embeddings
        conn = init_db(db_path)
        try:
            embed_done = drain_embed_jobs(conn, embedder)
            curator = SQLiteCurator(conn, embedder=embedder)

            node_id = curator.upsert_node(
                ev_s1_p1,
                kind="project",
                entity="auth-gateway",
                title="auth-gateway 令牌存储",
                gist="auth-gateway 默认线上令牌存储现已由 Redis 切换为 Valkey，离线单机模式使用 SQLite。",
                gist_safe="auth-gateway 令牌存储主备方案记录",
                now=base_dt + timedelta(minutes=1),
            )
            # Same entity from Session 2 MUST resolve to exact same node_id
            node_id_s2 = curator.upsert_node(
                ev_s2_p1,
                kind="project",
                entity="Auth_Gateway",
                title="auth-gateway 迁移",
                gist="切换到 Valkey",
                now=base_dt + timedelta(minutes=121),
            )
            if node_id_s2 != node_id:
                issues.append(f"entity continuity broken: {node_id} != {node_id_s2}")

            curator.add_turn(node_id, ev_s1_tf, "缺少 token_refresh.yaml 配置文件", now=base_dt + timedelta(minutes=3))
            curator.add_turn(node_id, ev_s2_p1, "线上存储从 Redis 切到 Valkey", now=base_dt + timedelta(minutes=121))

            # Claims: general Redis (T+1m), conditional SQLite (T+1m), then general Valkey supersedes Redis (T+121m)
            c_redis = upsert_claim(
                conn,
                subject="auth-gateway",
                predicate="uses",
                slot="token_store",
                obj="Redis",
                src_ev=ev_s1_p1,
                valid_from=(base_dt + timedelta(minutes=1)).isoformat(),
                condition=None,
                anchor_id=node_id,
                confidence=0.85,
            )
            c_sqlite = upsert_claim(
                conn,
                subject="auth-gateway",
                predicate="uses",
                slot="token_store",
                obj="SQLite",
                src_ev=ev_s1_p1,
                valid_from=(base_dt + timedelta(minutes=1)).isoformat(),
                condition="离线单机模式",
                anchor_id=node_id,
                confidence=0.9,
            )
            c_valkey = upsert_claim(
                conn,
                subject="auth-gateway",
                predicate="uses",
                slot="token_store",
                obj="Valkey",
                src_ev=ev_s2_p1,
                valid_from=(base_dt + timedelta(minutes=121)).isoformat(),
                condition=None,
                anchor_id=node_id,
                confidence=0.95,
            )

            # Open loops: open #1 in S1, close #1 & open #2 in S2
            loop1 = curator.add_open_loop(
                node_id,
                ev_s1_loop1,
                "补测 token 刷新并发竞争条件",
                "补测 token 刷新并发竞争条件",
                now=base_dt + timedelta(minutes=4),
            )
            conn.execute(
                "UPDATE open_loop SET state = 'closed', closed_ts = ?, last_seen_ts = ? WHERE loop_id = ?",
                ((base_dt + timedelta(minutes=122)).isoformat(), (base_dt + timedelta(minutes=122)).isoformat(), loop1),
            )
            conn.commit()
            loop2 = curator.add_open_loop(
                node_id,
                ev_s2_p2,
                "给 JWT 密钥轮换加灰度宽限期",
                "给 JWT 密钥轮换加灰度宽限期",
                now=base_dt + timedelta(minutes=122),
            )

            # Session 3 recovery (ZERO in-context memory, pure MemoryTools)
            retriever = SQLiteRetriever(conn, embedder=embedder)
            tools = MemoryTools(conn, retriever=retriever)

            # 1) Branched current claim check (F4 / F11 + Redis superseded by Valkey)
            cur_all = tools.memory_current("auth-gateway", "uses", "token_store")
            cur_offline = tools.memory_current("auth-gateway", "uses", "token_store", condition="离线单机模式")
            cur_prod_fallback = tools.memory_current("auth-gateway", "uses", "token_store", condition="默认线上环境")

            if cur_all.get("kind") != "branched":
                issues.append(f"expected branched claim, got {cur_all}")
            else:
                vals = sorted(b["value"] for b in cur_all["branches"])
                if vals != ["SQLite", "Valkey"]:
                    issues.append(f"expected live branches ['SQLite', 'Valkey'], got {vals}")
            if cur_offline.get("kind") != "unique" or cur_offline.get("value") != "SQLite":
                issues.append(f"offline branch mismatch: {cur_offline}")
            if cur_prod_fallback.get("kind") != "unique" or cur_prod_fallback.get("value") != "Valkey":
                issues.append(f"general fallback mismatch: {cur_prod_fallback}")

            # 2) Open loops continuity
            loops_res = tools.memory_open_loops()
            loop_texts = [x["text"] for x in loops_res.get("loops", [])]
            if loop_texts != ["给 JWT 密钥轮换加灰度宽限期"]:
                issues.append(f"open_loops continuity mismatch: {loop_texts}")

            # 3) Paraphrased semantic recall across PreCompact & session boundary
            rec_res = tools.memory_recall(
                "之前为什么把线上缓存中间件换掉了？离线部署又用的是什么库？",
                budget={"core_tokens": 1200, "sat_tokens": 1200, "max_items": 10},
            )
            recalled_evs = {eid for h in rec_res.get("hits", []) for eid in h["ev_ids"]}
            if ev_s2_p1 not in recalled_evs and ev_s1_p1 not in recalled_evs:
                issues.append(f"paraphrased cross-session recall missed key events: hits={len(rec_res.get('hits', []))}")

            # 4) Drill verbatim continuity across Session 1 -> Session 2
            drill_res = tools.memory_drill(anchor_id=node_id)
            drill_ids = [e["ev_id"] for e in drill_res.get("events", [])]
            for must_ev in (ev_s1_p1, ev_s1_tf, ev_s2_p1):
                if must_ev not in drill_ids:
                    issues.append(f"memory_drill missing cross-session evidence {must_ev}")

            # 5) Compaction reproducibility across PreCompact
            repro = evaluate_compaction_reproducibility(conn, retriever, now=base_dt + timedelta(hours=5))
            if not repro["passed"]:
                issues.append(f"compaction reproducibility failed: {repro}")

            # 6) M2b Narrative fidelity + 3-strike lock continuity
            hit = Hit(
                snippet="auth-gateway 默认线上令牌存储现已由 Redis 切换为 Valkey，离线单机模式使用 SQLite。",
                anchor_id=node_id,
                ev_ids=[ev_s1_p1, ev_s2_p1, ev_s2_p2],
                ts=(base_dt + timedelta(minutes=122)).isoformat(),
                confidence=0.92,
                tokens=36,
            )
            renderer = NarrativeRenderer(conn=conn)
            good_out = renderer.narrate_hit(
                hit,
                lambda _p: "2小时前我们把 auth-gateway 令牌存储从 Redis 切换为 Valkey（离线单机模式使用 SQLite），目前还差给 JWT 密钥轮换加灰度宽限期。",
                relative_time="2小时前",
                now=base_dt + timedelta(hours=4),
            )
            if good_out["fallback"]:
                issues.append(f"valid narrative unexpectedly fell back: {good_out}")

            # Trigger 3 consecutive hallucinations -> verify lock + audit event
            for idx in range(3):
                bad_out = renderer.narrate_hit(
                    hit,
                    lambda _p: "昨天你把 auth-gateway 迁到 MongoDB 并且加了 999 个分片。",
                    relative_time="2小时前",
                    now=base_dt + timedelta(hours=4, minutes=idx + 1),
                )
            if not bad_out["locked_template"]:
                issues.append("3-strike narrative lock did not trigger")
            audit_cnt = conn.execute(
                "SELECT COUNT(*) FROM event_log WHERE kind='audit' AND json_extract(meta,'$.action')='narrative_fallback'"
            ).fetchone()[0]
            if audit_cnt != 1:
                issues.append(f"expected 1 narrative_fallback audit row, got {audit_cnt}")

            return {
                "name": "A1_lifecycle_continuity",
                "passed": len(issues) == 0,
                "issues": issues,
                "metrics": {
                    "sessions": 3,
                    "events_ingested": conn.execute("SELECT COUNT(*) FROM event_log WHERE kind != 'audit'").fetchone()[0],
                    "embed_done": embed_done,
                    "compaction_pointer_recall": repro["pointer_recall_rate"],
                    "compaction_retrieval_recall": repro["retrieval_recall_rate"],
                    "drill_evidence_count": len(drill_ids),
                    "live_claim_branches": [b["value"] for b in cur_all.get("branches", [])],
                    "open_loops_remaining": len(loop_texts),
                },
            }
        finally:
            conn.close()
    finally:
        stop_daemon(server, th)


def run_a2_long_horizon_and_tombstone(embedder: Any) -> dict[str, Any]:
    db_path = STRESS_DIR / "a2_horizon.db"
    conn = init_db(db_path)
    issues: list[str] = []
    t0 = datetime(2026, 11, 1, 10, 0, 0, tzinfo=timezone.utc)
    try:
        ing = SQLiteIngestor(conn)
        ev_idle = ing.on_hook({
            "harness": "claude-code", "session_id": "s_hor", "turn": 1, "ts": t0.isoformat(),
            "role": "user", "kind": "prompt", "raw": "旧模块 billing-legacy 的对账脚本计划月底下线。",
        })
        ev_active = ing.on_hook({
            "harness": "claude-code", "session_id": "s_hor", "turn": 2, "ts": t0.isoformat(),
            "role": "user", "kind": "prompt", "raw": "核心模块 payment-router 还需要补幂等重试测试。",
        })
        ev_secret = ing.on_hook({
            "harness": "claude-code", "session_id": "s_hor", "turn": 3, "ts": (t0 + timedelta(minutes=5)).isoformat(),
            "role": "user", "kind": "prompt", "raw": "临时调试密钥 SECRET_TMP_8842，测完要删掉。",
        })
        drain_embed_jobs(conn, embedder)

        curator = SQLiteCurator(conn, embedder=embedder)
        n_idle = curator.upsert_node(
            ev_idle, kind="project", entity="billing-legacy",
            title="billing-legacy 下线", gist="旧模块 billing-legacy 对账脚本计划月底下线。", now=t0,
        )
        n_active = curator.upsert_node(
            ev_active, kind="project", entity="payment-router",
            title="payment-router 重试", gist="核心模块 payment-router 需补幂等重试测试。", now=t0,
        )
        curator.add_open_loop(n_active, ev_active, "补幂等重试测试", "补幂等重试测试", now=t0)

        # Advance 20 days -> sweep_sink: n_idle MUST sink, n_active MUST stay active (exempt via open_loop)
        t_plus20 = t0 + timedelta(days=20)
        sunk = curator.sweep_sink(now=t_plus20)
        if n_idle not in sunk or n_active in sunk:
            issues.append(f"sink exemption mismatch: sunk={sunk}, idle={n_idle}, active={n_active}")

        sat_row = conn.execute("SELECT sat_id FROM satellite WHERE anchor_id = ?", (n_idle,)).fetchone()
        if sat_row is None:
            issues.append("sunk node missing satellite record")
        else:
            fid = verify_source_fidelity(conn, sat_row["sat_id"])
            if not fid["ok"]:
                issues.append(f"satellite source fidelity failed: {fid}")

        # Float-up 24h hysteresis: 1st hit + hit 12h later -> still sunk; hit 26h after 1st -> floats back to active
        f1 = curator.record_recall_hit(n_idle, now=t_plus20 + timedelta(hours=1))
        f2 = curator.record_recall_hit(n_idle, now=t_plus20 + timedelta(hours=13))
        f3 = curator.record_recall_hit(n_idle, now=t_plus20 + timedelta(hours=27))
        state_after = conn.execute("SELECT state FROM core_node WHERE node_id = ?", (n_idle,)).fetchone()["state"]
        if f1 or f2 or (not f3) or state_after != "active":
            issues.append(f"hysteresis float-up failed: f1={f1}, f2={f2}, f3={f3}, state={state_after}")

        # Tombstone mid-session secret event: must vanish from visible_event, recall, drill, and FactSet
        ing.write_tombstone(ev_secret, reason="user_cleanup")
        tools = MemoryTools(conn, retriever=SQLiteRetriever(conn, embedder=embedder))
        rec_secret = tools.memory_recall("SECRET_TMP_8842 临时调试密钥")
        recalled_ids = {eid for h in rec_secret.get("hits", []) for eid in h["ev_ids"]}
        drill_secret = tools.memory_drill(ev_ids=[ev_secret])
        if ev_secret in recalled_ids or drill_secret.get("events"):
            issues.append(f"tombstoned event leaked! recalled={ev_secret in recalled_ids}, drill={drill_secret}")

        # Remaining events in same session still intact
        drill_ok = tools.memory_drill(ev_ids=[ev_idle, ev_active])
        if len(drill_ok.get("events", [])) != 2:
            issues.append(f"non-tombstoned sibling events lost: {drill_ok}")

        return {
            "name": "A2_long_horizon_and_tombstone",
            "passed": len(issues) == 0,
            "issues": issues,
            "metrics": {
                "sunk_count": len(sunk),
                "hysteresis_sequence": [f1, f2, f3],
                "state_after_float": state_after,
                "tombstone_hidden": ev_secret not in recalled_ids and not drill_secret.get("events"),
            },
        }
    finally:
        conn.close()


def run_a3_real_imported_continuity(embedder: Any) -> dict[str, Any]:
    src_test_db = get_test_db_path()
    dst_db = STRESS_DIR / "a3_real_imported.db"
    shutil.copy2(src_test_db, dst_db)
    conn = init_db(dst_db)
    issues: list[str] = []
    try:
        ev_cnt = conn.execute("SELECT COUNT(*) FROM visible_event").fetchone()[0]
        vec_cnt = conn.execute("SELECT COUNT(*) FROM event_vec").fetchone()[0]
        if ev_cnt != vec_cnt:
            issues.append(f"event/vec mismatch: visible_event={ev_cnt}, event_vec={vec_cnt}")

        # Check turn & timestamp monotonicity per session
        sessions = conn.execute(
            "SELECT session_id, harness, COUNT(*) AS cnt FROM visible_event "
            "GROUP BY session_id, harness HAVING cnt >= 4 ORDER BY cnt DESC LIMIT 6"
        ).fetchall()
        checked_sessions = 0
        recall_hits_ok = 0
        tools = MemoryTools(conn, retriever=SQLiteRetriever(conn, embedder=embedder))

        for s in sessions:
            rows = conn.execute(
                "SELECT event_id, turn, ts, raw FROM visible_event WHERE session_id = ? ORDER BY turn ASC, seq ASC",
                (s["session_id"],),
            ).fetchall()
            turns = [int(r["turn"]) for r in rows]
            if turns != sorted(turns):
                issues.append(f"non-monotonic turns in {s['session_id']}: {turns[:10]}")
            # Verify drill of full session preserves exact order & content
            ev_ids = [r["event_id"] for r in rows[:6]]
            drilled = tools.memory_drill(ev_ids=ev_ids)
            if len(drilled.get("events", [])) != len(ev_ids):
                issues.append(f"drill count mismatch in {s['session_id']}")
            # Test recall on a mid-session message snippet scoped to that session
            mid_row = rows[len(rows) // 2]
            snippet_q = mid_row["raw"].strip().replace("\n", " ")[:40]
            if snippet_q:
                rec = tools.memory_recall(snippet_q, scope={"session_id": s["session_id"]})
                top_evs = {eid for h in rec.get("hits", [])[:5] for eid in h["ev_ids"]}
                if mid_row["event_id"] in top_evs:
                    recall_hits_ok += 1
            checked_sessions += 1

        if checked_sessions == 0 or recall_hits_ok < checked_sessions:
            issues.append(f"real session continuity recall {recall_hits_ok}/{checked_sessions}")

        return {
            "name": "A3_real_imported_continuity",
            "passed": len(issues) == 0,
            "issues": issues,
            "metrics": {
                "total_events": ev_cnt,
                "total_vectors": vec_cnt,
                "multi_turn_sessions_checked": checked_sessions,
                "mid_session_recall_hit_rate": f"{recall_hits_ok}/{checked_sessions}",
            },
        }
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Part B: Stress & Concurrency Tests
# ---------------------------------------------------------------------------

def run_b1_http_concurrent_ingest_stress() -> dict[str, Any]:
    db_path = STRESS_DIR / "b1_http_ingest.db"
    server, th, base_url = start_ephemeral_daemon(db_path)
    ingest_url = f"{base_url}/ingest"
    issues: list[str] = []

    unique_count = 800
    dup_count = 200
    bad_count = 10
    workers = 20
    base_dt = datetime(2026, 12, 10, 0, 0, 0, tzinfo=timezone.utc)

    tasks: list[tuple[str, dict[str, Any]]] = []
    for i in range(unique_count):
        payload = {
            "harness": "claude-code",
            "session_id": f"stress_sess_{i % 16:02d}",
            "turn": i // 16 + 1,
            "ts": (base_dt + timedelta(seconds=i)).isoformat(),
            "role": "user" if i % 2 == 0 else "assistant",
            "kind": "prompt" if i % 2 == 0 else "message",
            "workspace": "F:/Projects/stress-bench",
            "raw": f"压测事件 #{i:04d}：并发写入验证 SQLite WAL 与幂等去重可靠性。",
            "hook_name": "UserPromptSubmit" if i % 2 == 0 else "MessageDisplay",
        }
        tasks.append(("unique", payload))
    # 200 concurrent duplicate retries targeting first 200 unique events
    for i in range(dup_count):
        tasks.append(("dup", dict(tasks[i][1])))
    # 10 malformed payloads (missing ts / naive ts)
    for i in range(bad_count):
        tasks.append(("bad", {"harness": "claude-code", "session_id": "bad", "turn": i, "ts": "2026-12-10T00:00:00", "role": "user", "raw": "naive ts"}))

    latencies_ms: list[float] = []
    status_counts: dict[int, int] = {}
    errors: list[str] = []

    def send_one(item: tuple[str, dict[str, Any]]) -> None:
        tag, payload = item
        try:
            st, body, dt_ms = http_post_json(ingest_url, payload, timeout=15.0)
            latencies_ms.append(dt_ms)
            status_counts[st] = status_counts.get(st, 0) + 1
            if tag in ("unique", "dup") and st != 200:
                errors.append(f"{tag} got HTTP {st}: {body}")
            if tag == "bad" and st != 400:
                errors.append(f"bad payload expected 400 got {st}: {body}")
        except Exception as exc:
            errors.append(f"{tag} exception: {exc!r}")

    try:
        # 0) Single-client sequential ingest latency baseline (20 §5 budget: p99 < 50ms)
        seq_lat_ms: list[float] = []
        for s_idx in range(100):
            st, body, dt_ms = http_post_json(
                ingest_url,
                {
                    "harness": "claude-code",
                    "session_id": "seq_latency_sess",
                    "turn": s_idx + 1,
                    "ts": (base_dt - timedelta(seconds=200 - s_idx)).isoformat(),
                    "role": "user",
                    "kind": "prompt",
                    "workspace": "F:/Projects/stress-bench",
                    "raw": f"单客户端顺序延迟基线事件 #{s_idx:03d}",
                    "hook_name": "UserPromptSubmit",
                },
                timeout=10.0,
            )
            seq_lat_ms.append(dt_ms)
            if st != 200:
                errors.append(f"seq-{s_idx} got HTTP {st}: {body}")

        t_start = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            futs = [pool.submit(send_one, item) for item in tasks]
            for f in concurrent.futures.as_completed(futs):
                f.result()
        wall_s = time.perf_counter() - t_start

        # Verify >10 MiB body cap returns HTTP 413 cleanly (without flooding unread socket buffer)
        import http.client
        host, port = server.server_address
        hc = http.client.HTTPConnection(host, port, timeout=10.0)
        try:
            hc.putrequest("POST", "/ingest")
            hc.putheader("Content-Type", "application/json")
            hc.putheader("Content-Length", str(11 * 1024 * 1024))
            hc.endheaders()
            resp = hc.getresponse()
            big_status = resp.status
            resp.read()
        finally:
            hc.close()
        if big_status != 413:
            issues.append(f"oversized body expected HTTP 413, got {big_status}")

        conn = init_db(db_path)
        try:
            ev_rows = conn.execute("SELECT COUNT(*) FROM event_log").fetchone()[0]
            deliv_ok = conn.execute("SELECT COUNT(*) FROM hook_delivery WHERE status='ok'").fetchone()[0]
            deliv_dup = conn.execute("SELECT COUNT(*) FROM hook_delivery WHERE status='duplicate'").fetchone()[0]
            deliv_rej = conn.execute("SELECT COUNT(*) FROM hook_delivery WHERE status='rejected'").fetchone()[0]
            pending_embed = conn.execute(
                "SELECT COUNT(*) FROM extraction_job WHERE stage='embed' AND status='pending'"
            ).fetchone()[0]
        finally:
            conn.close()

        expected_ok = unique_count + 100
        seq_p99 = percentile(seq_lat_ms, 99)
        if errors:
            issues.append(f"{len(errors)} HTTP errors (first 3: {errors[:3]})")
        if seq_p99 >= 50.0:
            issues.append(f"sequential ingest p99 {seq_p99:.2f}ms >= 50ms budget (20 §5)")
        if ev_rows != expected_ok:
            issues.append(f"event_log reconciliation mismatch: got {ev_rows}, expected {expected_ok}")
        if deliv_ok != expected_ok or deliv_dup != dup_count or deliv_rej != bad_count:
            issues.append(
                f"hook_delivery mismatch: ok={deliv_ok}({expected_ok}), duplicate={deliv_dup}({dup_count}), rejected={deliv_rej}({bad_count})"
            )
        if pending_embed != expected_ok:
            issues.append(f"embed job queue mismatch: {pending_embed} != {expected_ok}")

        return {
            "name": "B1_http_concurrent_ingest",
            "passed": len(issues) == 0,
            "issues": issues,
            "metrics": {
                "seq_100_ms_p50_p95_p99": [
                    round(percentile(seq_lat_ms, 50), 2),
                    round(percentile(seq_lat_ms, 95), 2),
                    round(seq_p99, 2),
                ],
                "workers": workers,
                "burst_requests": len(tasks),
                "burst_wall_sec": round(wall_s, 3),
                "burst_throughput_req_per_sec": round(len(tasks) / wall_s, 1),
                "burst_latency_ms_p50_p95_p99": [
                    round(percentile(latencies_ms, 50), 2),
                    round(percentile(latencies_ms, 95), 2),
                    round(percentile(latencies_ms, 99), 2),
                ],
                "http_5xx": status_counts.get(500, 0),
                "oversized_413_status": big_status,
                "event_log_rows": ev_rows,
                "hook_delivery": {"ok": deliv_ok, "duplicate": deliv_dup, "rejected": deliv_rej},
            },
        }
    finally:
        stop_daemon(server, th)


def run_b2_wal_mixed_rw_embed_stress(embedder: Any) -> dict[str, Any]:
    db_path = STRESS_DIR / "b2_wal_mixed.db"
    server, th, base_url = start_ephemeral_daemon(db_path)
    ingest_url = f"{base_url}/ingest"
    issues: list[str] = []

    base_dt = datetime(2026, 12, 12, 0, 0, 0, tzinfo=timezone.utc)
    # Seed 60 initial events + vectors so readers have live data immediately
    for i in range(60):
        http_post_json(
            ingest_url,
            {
                "harness": "claude-code",
                "session_id": f"wal_seed_{i % 4}",
                "turn": i + 1,
                "ts": (base_dt + timedelta(seconds=i)).isoformat(),
                "role": "user",
                "kind": "prompt",
                "raw": f"初始化种子记忆 #{i}：讨论分布式锁、SQLite WAL 并发读写与缓存失效策略。",
            },
        )
    seed_conn = init_db(db_path)
    drain_embed_jobs(seed_conn, embedder)
    seed_conn.close()

    stop_evt = threading.Event()
    write_lat: list[float] = []
    read_lat: list[float] = []
    write_errs: list[str] = []
    read_errs: list[str] = []
    embed_errs: list[str] = []
    embed_total = [0]

    def writer_fn(wid: int) -> None:
        for j in range(60):
            idx = wid * 100 + j
            try:
                st, body, dt_ms = http_post_json(
                    ingest_url,
                    {
                        "harness": "claude-code",
                        "session_id": f"wal_live_{wid}",
                        "turn": j + 1,
                        "ts": (base_dt + timedelta(seconds=100 + idx)).isoformat(),
                        "role": "user" if j % 2 == 0 else "assistant",
                        "kind": "prompt" if j % 2 == 0 else "message",
                        "raw": f"并发写线程 {wid} 第 {j} 条：验证 WAL 模式下高并发写入不阻塞语义检索与嵌入。",
                    },
                    timeout=15.0,
                )
                write_lat.append(dt_ms)
                if st != 200:
                    write_errs.append(f"w{wid}-{j}: HTTP {st} {body}")
            except Exception as exc:
                write_errs.append(f"w{wid}-{j}: {exc!r}")

    queries = [
        "SQLite WAL 并发读写会不会锁库",
        "分布式锁和缓存失效怎么处理",
        "高并发写入时语义检索延迟多少",
        "嵌入任务后台队列怎么避免阻塞查询",
    ]

    def reader_fn(rid: int) -> None:
        rconn = init_db(db_path)
        tools = MemoryTools(rconn, retriever=SQLiteRetriever(rconn, embedder=embedder))
        q_idx = 0
        try:
            while not stop_evt.is_set() or q_idx < 15:
                if q_idx >= 25 and stop_evt.is_set():
                    break
                q = queries[(rid + q_idx) % len(queries)]
                t0 = time.perf_counter()
                try:
                    res = tools.memory_recall(q, budget={"core_tokens": 600, "sat_tokens": 800, "max_items": 8})
                    dt_ms = (time.perf_counter() - t0) * 1000.0
                    read_lat.append(dt_ms)
                    if res.get("kind") != "hits":
                        read_errs.append(f"r{rid}-{q_idx}: {res}")
                except Exception as exc:
                    read_errs.append(f"r{rid}-{q_idx}: {exc!r}")
                q_idx += 1
        finally:
            rconn.close()

    def embed_worker_fn() -> None:
        econn = init_db(db_path)
        try:
            while not stop_evt.is_set():
                try:
                    st = run_embed_jobs(econn, embedder=embedder, limit=25)
                    embed_total[0] += st["done"]
                    if st["claimed"] == 0:
                        time.sleep(0.05)
                except Exception as exc:
                    embed_errs.append(repr(exc))
                    time.sleep(0.05)
        finally:
            econn.close()

    try:
        t0 = time.perf_counter()
        readers = [threading.Thread(target=reader_fn, args=(r,)) for r in range(6)]
        embed_th = threading.Thread(target=embed_worker_fn)
        writers = [threading.Thread(target=writer_fn, args=(w,)) for w in range(4)]

        for t in readers + [embed_th] + writers:
            t.start()
        for t in writers:
            t.join()
        stop_evt.set()
        for t in readers + [embed_th]:
            t.join()
        wall_s = time.perf_counter() - t0

        # Final drain of remaining embed jobs
        final_conn = init_db(db_path)
        try:
            embed_total[0] += drain_embed_jobs(final_conn, embedder, max_rounds=30, limit=50)
            ev_cnt = final_conn.execute("SELECT COUNT(*) FROM visible_event").fetchone()[0]
            vec_cnt = final_conn.execute("SELECT COUNT(*) FROM event_vec").fetchone()[0]
            dead_cnt = final_conn.execute("SELECT COUNT(*) FROM extraction_job WHERE status='dead'").fetchone()[0]
            pending_cnt = final_conn.execute("SELECT COUNT(*) FROM extraction_job WHERE status='pending'").fetchone()[0]
        finally:
            final_conn.close()

        if write_errs:
            issues.append(f"{len(write_errs)} writer errors (sample: {write_errs[:3]})")
        if read_errs:
            issues.append(f"{len(read_errs)} reader errors (sample: {read_errs[:3]})")
        if embed_errs:
            issues.append(f"{len(embed_errs)} embed worker errors (sample: {embed_errs[:3]})")
        if ev_cnt != 300 or vec_cnt != 300 or dead_cnt != 0 or pending_cnt != 0:
            issues.append(f"final consistency mismatch: ev={ev_cnt}, vec={vec_cnt}, dead={dead_cnt}, pending={pending_cnt}")

        return {
            "name": "B2_wal_mixed_rw_embed",
            "passed": len(issues) == 0,
            "issues": issues,
            "metrics": {
                "wall_sec": round(wall_s, 3),
                "writes_completed": len(write_lat),
                "reads_completed": len(read_lat),
                "write_ms_p50_p95_p99": [
                    round(percentile(write_lat, 50), 2),
                    round(percentile(write_lat, 95), 2),
                    round(percentile(write_lat, 99), 2),
                ],
                "read_ms_p50_p95_p99": [
                    round(percentile(read_lat, 50), 2),
                    round(percentile(read_lat, 95), 2),
                    round(percentile(read_lat, 99), 2),
                ],
                "write_errors": len(write_errs),
                "read_errors": len(read_errs),
                "embed_errors": len(embed_errs),
                "final_events_and_vectors": f"{ev_cnt}/{vec_cnt}",
            },
        }
    finally:
        stop_daemon(server, th)


def run_b3_scale_latency_benchmark(embedder: Any) -> dict[str, Any]:
    prod_path = get_prod_db_path()
    scale_db = STRESS_DIR / "b3_scale_copy.db"
    shutil.copy2(prod_path, scale_db)
    conn = init_db(scale_db)
    issues: list[str] = []

    queries = [
        "对话记录怎么导出和迁移",
        "Python 异步并发性能优化怎么排查",
        "数据库索引设计与查询慢怎么办",
        "前端页面状态管理和渲染卡顿",
        "大模型提示词工程怎么减少幻觉",
        "Windows PowerShell 编码和脚本执行问题",
        "Git 分支合并冲突如何安全处理",
        "微服务接口超时重试与幂等性",
        "向量检索和全文搜索混合排序",
        "本地部署模型的内存占用优化",
    ] * 5  # 50 realistic queries

    try:
        ev_cnt = conn.execute("SELECT COUNT(*) FROM visible_event").fetchone()[0]
        vec_cnt = conn.execute("SELECT COUNT(*) FROM event_vec").fetchone()[0]
        retriever = SQLiteRetriever(conn, embedder=embedder)
        tools = MemoryTools(conn, retriever=retriever)

        # Warm up 2 queries
        for wq in queries[:2]:
            tools.memory_recall(wq)

        embed_lat: list[float] = []
        recall_lat: list[float] = []
        drill_lat: list[float] = []
        non_empty_hits = 0

        for q in queries:
            t0 = time.perf_counter()
            embedder.embed_query(q)
            embed_lat.append((time.perf_counter() - t0) * 1000.0)

            t1 = time.perf_counter()
            res = tools.memory_recall(q, budget={"core_tokens": 800, "sat_tokens": 1200, "max_items": 10})
            recall_lat.append((time.perf_counter() - t1) * 1000.0)

            hits = res.get("hits", [])
            if hits:
                non_empty_hits += 1
                sample_evs = hits[0]["ev_ids"][:3]
                t2 = time.perf_counter()
                tools.memory_drill(ev_ids=sample_evs)
                drill_lat.append((time.perf_counter() - t2) * 1000.0)

        embed_p99 = percentile(embed_lat, 99)
        recall_p99 = percentile(recall_lat, 99)
        if embed_p99 >= 200.0:
            issues.append(f"embed_query p99 {embed_p99:.1f}ms >= 200ms M3 timeout budget")
        if recall_p99 >= 250.0:
            issues.append(f"full recall p99 {recall_p99:.1f}ms >= 250ms M3 total budget")

        db_mb = round(scale_db.stat().st_size / (1024 * 1024), 2)
        return {
            "name": "B3_scale_latency_benchmark",
            "passed": len(issues) == 0,
            "issues": issues,
            "metrics": {
                "corpus_events": ev_cnt,
                "corpus_vectors": vec_cnt,
                "db_size_mb": db_mb,
                "queries_run": len(queries),
                "non_empty_recall": f"{non_empty_hits}/{len(queries)}",
                "embed_ms_p50_p95_p99": [
                    round(percentile(embed_lat, 50), 2),
                    round(percentile(embed_lat, 95), 2),
                    round(embed_p99, 2),
                ],
                "recall_ms_p50_p95_p99": [
                    round(percentile(recall_lat, 50), 2),
                    round(percentile(recall_lat, 95), 2),
                    round(recall_p99, 2),
                ],
                "drill_ms_p50_p99": [
                    round(percentile(drill_lat, 50), 2),
                    round(percentile(drill_lat, 99), 2),
                ],
            },
        }
    finally:
        conn.close()


def run_b4_coreline_jobs_narrative_stress() -> dict[str, Any]:
    db_path = STRESS_DIR / "b4_coreline_stress.db"
    conn = init_db(db_path)
    issues: list[str] = []
    t0 = datetime(2026, 10, 1, 0, 0, 0, tzinfo=timezone.utc)

    try:
        ing = SQLiteIngestor(conn)
        curator = SQLiteCurator(conn, embedder=None)
        event_ids: list[str] = []
        node_ids: list[str] = []

        t_build_0 = time.perf_counter()
        # 200 events + 200 core_nodes + 400 turns + 200 claims + 60 open_loops
        for i in range(200):
            ev_id = ing.on_hook(
                {
                    "harness": "claude-code",
                    "session_id": f"core_s_{i % 10}",
                    "turn": i + 1,
                    "ts": (t0 + timedelta(minutes=i)).isoformat(),
                    "role": "user",
                    "kind": "prompt",
                    "raw": f"项目 module-{i:03d} 采用策略 v{i % 5} 处理超时重试。",
                },
                commit=False,
            )
            event_ids.append(ev_id)
        conn.commit()

        for i, ev_id in enumerate(event_ids):
            nid = curator.upsert_node(
                ev_id,
                kind="project",
                entity=f"module-{i:03d}",
                title=f"模块 {i:03d}",
                gist=f"项目 module-{i:03d} 使用策略 v{i % 5} 进行超时控制。",
                now=t0 + timedelta(minutes=i),
            )
            node_ids.append(nid)
            curator.add_turn(nid, ev_id, f"初始化策略 v{i % 5}", now=t0 + timedelta(minutes=i))
            upsert_claim(
                conn,
                subject=f"module-{i:03d}",
                predicate="policy",
                slot="retry",
                obj=f"v{i % 5}",
                src_ev=ev_id,
                valid_from=(t0 + timedelta(minutes=i)).isoformat(),
                anchor_id=nid,
                confidence=0.8,
            )
            if i < 60:
                curator.add_open_loop(nid, ev_id, f"补测 module-{i:03d}", f"补测 module-{i:03d}", now=t0 + timedelta(minutes=i))
        build_s = time.perf_counter() - t_build_0

        # 1) sweep_sink rate-limit <= 50 check (140 eligible nodes > 50 cap)
        sunk = curator.sweep_sink(now=t0 + timedelta(days=30), max_per_sweep=999)
        if len(sunk) != 50:
            issues.append(f"sweep_sink cap violation: expected 50, got {len(sunk)}")
        if any(nid in sunk for nid in node_ids[:60]):
            issues.append("sweep_sink violated open_loop exemption!")

        # 2) Concurrent atomic claim_due_jobs across 4 worker threads on 200 pending 'route' jobs
        for eid in event_ids:
            enqueue_job(conn, eid, "route", now=t0)

        claimed_by_worker: list[list[str]] = [[], [], [], []]
        claim_errs: list[str] = []

        def claim_worker(idx: int) -> None:
            wconn = init_db(db_path)
            try:
                while True:
                    try:
                        batch = claim_due_jobs(wconn, "route", limit=15, now=t0 + timedelta(minutes=1))
                    except sqlite3.OperationalError as exc:
                        claim_errs.append(f"w{idx}: {exc}")
                        time.sleep(0.02)
                        continue
                    if not batch:
                        break
                    claimed_by_worker[idx].extend(batch)
            finally:
                wconn.close()

        threads = [threading.Thread(target=claim_worker, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        all_claimed = [eid for sub in claimed_by_worker for eid in sub]
        unique_claimed = set(all_claimed)
        if len(all_claimed) != len(unique_claimed):
            issues.append(f"DOUBLE CLAIM DETECTED: total={len(all_claimed)}, unique={len(unique_claimed)}")
        if len(unique_claimed) != len(event_ids):
            issues.append(f"missed jobs during concurrent claim: {len(unique_claimed)}/{len(event_ids)}")
        if claim_errs:
            issues.append(f"claim_due_jobs OperationalErrors: {len(claim_errs)} (sample: {claim_errs[:3]})")

        # 3) 500x verify_narrative throughput & adversarial accuracy check
        sample_hit = Hit(
            snippet="项目 module-000 使用策略 v0 进行超时控制。",
            anchor_id=node_ids[0],
            ev_ids=[event_ids[0]],
            ts=t0.isoformat(),
            confidence=0.9,
            tokens=22,
        )
        factset = project_factset(conn, sample_hit, relative_time="3天前")
        good_cand = "三天前我们定下项目 module-000 使用策略 v0 进行超时控制，目前还没完成补测 module-000。"
        bad_cand = "三天前我们决定用 RedisCluster 替换 module-000 并重试 42 次，还要补测 module-000。"

        nar_lat: list[float] = []
        good_pass = 0
        bad_reject = 0
        for i in range(500):
            cand = good_cand if i % 2 == 0 else bad_cand
            t_n0 = time.perf_counter()
            v = verify_narrative(cand, factset, relative_time="3天前")
            nar_lat.append((time.perf_counter() - t_n0) * 1000.0)
            if i % 2 == 0 and v.passed:
                good_pass += 1
            if i % 2 == 1 and not v.passed:
                bad_reject += 1

        if good_pass != 250 or bad_reject != 250:
            issues.append(f"verify_narrative accuracy mismatch: good={good_pass}/250, bad_reject={bad_reject}/250")

        return {
            "name": "B4_coreline_jobs_narrative_stress",
            "passed": len(issues) == 0,
            "issues": issues,
            "metrics": {
                "build_200_nodes_claims_sec": round(build_s, 3),
                "sweep_sink_capped_count": len(sunk),
                "concurrent_claim_total_vs_unique": f"{len(all_claimed)}/{len(unique_claimed)}",
                "claim_errors": len(claim_errs),
                "verify_narrative_500_p50_p99_ms": [
                    round(percentile(nar_lat, 50), 3),
                    round(percentile(nar_lat, 99), 3),
                ],
                "verify_narrative_good_and_bad_reject": f"{good_pass}/250 & {bad_reject}/250",
            },
        }
    finally:
        conn.close()


def main() -> int:
    os.environ["MEMSERVICE_TEST_GUARD"] = "1"
    prod_before = prod_snapshot()

    if STRESS_DIR.exists():
        shutil.rmtree(STRESS_DIR)
    STRESS_DIR.mkdir(parents=True, exist_ok=True)

    print("Loading FastEmbedder (BAAI/bge-small-zh-v1.5)...")
    t_load = time.perf_counter()
    embedder = get_default_embedder()
    print(f"Embedder ready in {time.perf_counter() - t_load:.2f}s.\n")

    results: list[dict[str, Any]] = []
    runners = [
        ("A1", lambda: run_a1_lifecycle_continuity(embedder)),
        ("A2", lambda: run_a2_long_horizon_and_tombstone(embedder)),
        ("A3", lambda: run_a3_real_imported_continuity(embedder)),
        ("B1", run_b1_http_concurrent_ingest_stress),
        ("B2", lambda: run_b2_wal_mixed_rw_embed_stress(embedder)),
        ("B3", lambda: run_b3_scale_latency_benchmark(embedder)),
        ("B4", run_b4_coreline_jobs_narrative_stress),
    ]

    for label, fn in runners:
        print(f"Running {label}...", flush=True)
        res = fn()
        results.append(res)
        status_str = "PASS" if res["passed"] else "FAIL"
        print(f"  [{status_str}] {res['name']}: {json.dumps(res['metrics'], ensure_ascii=False)}")
        if res["issues"]:
            for iss in res["issues"]:
                print(f"    ! {iss}")

    # Clean up temporary stress DBs
    shutil.rmtree(STRESS_DIR, ignore_errors=True)

    prod_after = prod_snapshot()
    prod_untouched = prod_before == prod_after
    print(f"\nProduction DB untouched check: {'PASS' if prod_untouched else 'FAIL'} ({prod_before} == {prod_after})")

    all_passed = prod_untouched and all(r["passed"] for r in results)
    summary = {
        "all_passed": all_passed,
        "prod_untouched": prod_untouched,
        "results": results,
    }
    print("\n=== JSON_SUMMARY ===")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
