"""CLI for managing Prod/Test DBs and importing Gemini / DeepSeek historical conversations (20 §8).

Examples:
    # Import full historical data into Production DB and build vector embeddings:
    python scripts/import_history.py --env prod --gemini path/to/gemini.json --deepseek path/to/ds.zip --embed

    # Reset and seed isolated Test/Sandbox DB with a small slice (never touches prod):
    python scripts/import_history.py --env test --reset-test --gemini path/to/gemini.json --deepseek path/to/ds.zip --limit-sessions 15 --embed
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.db_config import open_db, reset_test_db, resolve_db_path
from memservice.importers import import_deepseek_zip, import_gemini_json
from memservice.jobs import run_embed_jobs


def main() -> int:
    parser = argparse.ArgumentParser(description="Import Gemini/DeepSeek history into prod or test DB")
    parser.add_argument("--env", choices=["prod", "test"], default="test", help="Target DB environment")
    parser.add_argument("--reset-test", action="store_true", help="Reset test DB before importing (refused for prod)")
    parser.add_argument("--gemini", help="Path to Gemini exported JSON")
    parser.add_argument("--deepseek", help="Path to DeepSeek exported ZIP")
    parser.add_argument("--limit-sessions", type=int, default=None, help="Optional max sessions per source")
    parser.add_argument("--embed", action="store_true", help="Drain pending embed_job queue after import")
    args = parser.parse_args()

    if args.reset_test:
        if args.env != "test":
            print("ERROR: --reset-test is only allowed with --env test", file=sys.stderr)
            return 2
        reset_test_db()

    db_path = resolve_db_path(args.env)
    conn = open_db(args.env)
    report: dict = {"env": args.env, "db_path": str(db_path), "imports": []}

    try:
        if args.gemini:
            t0 = time.perf_counter()
            st = import_gemini_json(conn, args.gemini, limit_sessions=args.limit_sessions)
            d = st.to_dict()
            d["elapsed_ms"] = round((time.perf_counter() - t0) * 1000.0, 1)
            report["imports"].append(d)

        if args.deepseek:
            t0 = time.perf_counter()
            st = import_deepseek_zip(conn, args.deepseek, limit_sessions=args.limit_sessions)
            d = st.to_dict()
            d["elapsed_ms"] = round((time.perf_counter() - t0) * 1000.0, 1)
            report["imports"].append(d)

        if args.embed:
            t_emb = time.perf_counter()
            from memservice.embeddings import get_default_embedder

            embedder = get_default_embedder()
            total_done = 0
            total_dead = 0
            while True:
                batch = run_embed_jobs(conn, embedder=embedder, limit=50)
                total_done += batch["done"]
                total_dead += batch["dead"]
                if batch["claimed"] == 0:
                    break
            report["embed_jobs"] = {
                "embedded": total_done,
                "dead": total_dead,
                "elapsed_sec": round(time.perf_counter() - t_emb, 2),
            }

        report["db_totals"] = {
            "event_log": conn.execute("SELECT count(*) FROM event_log").fetchone()[0],
            "visible_event": conn.execute("SELECT count(*) FROM visible_event").fetchone()[0],
            "event_vec": conn.execute("SELECT count(*) FROM event_vec").fetchone()[0],
            "pending_embed_jobs": conn.execute(
                "SELECT count(*) FROM extraction_job WHERE stage = 'embed' AND status = 'pending'"
            ).fetchone()[0],
            "by_harness": {
                r[0]: r[1]
                for r in conn.execute(
                    "SELECT harness, count(*) FROM event_log GROUP BY harness ORDER BY harness"
                ).fetchall()
            },
        }
    finally:
        conn.close()

    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
