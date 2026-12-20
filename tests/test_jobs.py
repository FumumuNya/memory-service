"""Async embed_job & extraction_job tests covering F7 (00 §4, 40 §3.2)."""

from __future__ import annotations

import json
import sqlite3
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.ingest import SQLiteIngestor
from memservice.jobs import claim_job, enqueue_job, fail_job, run_embed_jobs
from memservice.retrieval import HashNgramEmbedder, SQLiteRetriever
from memservice.schema import init_db


class _CountingEmbedder(HashNgramEmbedder):
    def __init__(self) -> None:
        super().__init__(dim=512)
        self.calls = 0

    def embed(self, text: str):  # type: ignore[override]
        self.calls += 1
        return super().embed(text)


class TestExtractionJobsF7(unittest.TestCase):
    def setUp(self) -> None:
        self.db = init_db(":memory:")
        self.ingestor = SQLiteIngestor(self.db)
        self.now = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)

    def tearDown(self) -> None:
        self.db.close()

    def _seed_event(self, turn: int = 1, raw: str = "测试异步向量补抽取") -> str:
        return self.ingestor.on_hook(
            {
                "hook_name": "UserPromptSubmit",
                "harness": "cc",
                "session_id": "cc:jobs",
                "turn": turn,
                "ts": self.now.isoformat(),
                "raw": raw,
            }
        )

    def test_query_path_never_batch_embeds_missing_vectors(self) -> None:
        """Query path (ann_search) must be pure read-only; vectors are populated only via embed_job."""
        ev_id = self._seed_event(1, "导出链路时区问题")
        emb = _CountingEmbedder()
        retriever = SQLiteRetriever(self.db, embedder=emb)

        # Event is in event_log with pending embed_job, NOT yet in event_vec
        pending = self.db.execute(
            "SELECT status FROM extraction_job WHERE event_id = ? AND stage = 'embed'", (ev_id,)
        ).fetchone()
        self.assertEqual(pending["status"], "pending")
        self.assertEqual(self.db.execute("SELECT count(*) FROM event_vec").fetchone()[0], 0)

        # Calling ann_search must NOT trigger batch embedding or write to event_vec
        q_vec = emb.embed("导出链路")
        self.assertEqual(emb.calls, 1)
        cands_before = retriever.ann_search(q_vec, topk=10)
        self.assertEqual(cands_before, [])
        self.assertEqual(emb.calls, 1, "ann_search must never call embed() on unindexed rows")
        self.assertEqual(self.db.execute("SELECT count(*) FROM event_vec").fetchone()[0], 0)

        # Running async embed_job populates event_vec and marks job done
        stats = run_embed_jobs(self.db, embedder=emb, now=self.now)
        self.assertEqual(stats["done"], 1)
        self.assertEqual(self.db.execute("SELECT count(*) FROM event_vec").fetchone()[0], 1)

        cands_after = retriever.ann_search(q_vec, topk=10)
        self.assertEqual([c.id for c in cands_after], [ev_id])

    def test_f7_no_dropped_status_and_dead_letter_alert_after_max_retries(self) -> None:
        """F7: extraction_job rejects status='dropped'; exceeding 5 attempts sets status='dead' + emits audit alert."""
        ev_id = self._seed_event(2, "可能失败的抽取事件")

        # 1) DB-layer CHECK rejects 'dropped'
        with self.assertRaises(sqlite3.DatabaseError):
            self.db.execute(
                "INSERT INTO extraction_job(event_id, stage, status, created_ts, updated_ts)"
                " VALUES(?, 'route', 'dropped', ?, ?)",
                (ev_id, self.now.isoformat(), self.now.isoformat()),
            )

        # 2) Atomic claim prevents double execution
        enqueue_job(self.db, ev_id, "route", now=self.now)
        self.assertTrue(claim_job(self.db, ev_id, "route", now=self.now))
        self.assertFalse(claim_job(self.db, ev_id, "route", now=self.now))

        # 3) 4 failures -> backoff retry (still pending); 5th failure -> dead + audit alert event
        t = self.now
        for attempt in range(1, 5):
            st = fail_job(self.db, ev_id, "route", f"err-{attempt}", now=t)
            self.assertEqual(st, "pending")
            row = self.db.execute(
                "SELECT status, attempts, next_retry FROM extraction_job WHERE event_id = ? AND stage = 'route'",
                (ev_id,),
            ).fetchone()
            self.assertEqual(row["status"], "pending")
            self.assertEqual(row["attempts"], attempt)
            self.assertIsNotNone(row["next_retry"])
            # Advance past backoff and claim next attempt
            t = datetime.fromisoformat(row["next_retry"]) + timedelta(seconds=1)
            self.assertTrue(claim_job(self.db, ev_id, "route", now=t))

        final_status = fail_job(self.db, ev_id, "route", "err-final", now=t)
        self.assertEqual(final_status, "dead")

        row = self.db.execute(
            "SELECT status, attempts, last_error FROM extraction_job WHERE event_id = ? AND stage = 'route'",
            (ev_id,),
        ).fetchone()
        self.assertEqual(row["status"], "dead")
        self.assertEqual(row["attempts"], 5)
        self.assertEqual(row["last_error"], "err-final")

        # Must emit a kind='audit' alert event (F7)
        alerts = [
            json.loads(r["meta"])
            for r in self.db.execute("SELECT meta FROM event_log WHERE kind = 'audit'").fetchall()
        ]
        matching = [
            m for m in alerts if m.get("alert") == "extraction_job_dead" and m.get("target_event_id") == ev_id
        ]
        self.assertEqual(len(matching), 1)
        self.assertEqual(matching[0]["stage"], "route")

    def test_cross_timezone_next_retry_and_partial_embed_failure(self) -> None:
        """F7: Mixed timezone offsets compare chronologically; partial embed failure never marks done rows failed."""
        ev1 = self._seed_event(10, "第一条事件")
        ev2 = self._seed_event(11, "第二条事件")

        # Cross-timezone next_retry check (+08:00 fail -> UTC claim 2 minutes later)
        tz8 = timezone(timedelta(hours=8))
        enqueue_job(self.db, ev1, "claim", now=datetime(2026, 12, 11, 20, 0, 0, tzinfo=tz8))
        self.assertTrue(claim_job(self.db, ev1, "claim", now=datetime(2026, 12, 11, 20, 0, 0, tzinfo=tz8)))
        fail_job(self.db, ev1, "claim", "temp", now=datetime(2026, 12, 11, 20, 0, 0, tzinfo=tz8))
        # 2 minutes later in UTC (12:02 UTC == 20:02 +08:00) MUST be claimable
        self.assertTrue(claim_job(self.db, ev1, "claim", now=datetime(2026, 12, 11, 12, 2, 0, tzinfo=timezone.utc)))

        # Partial failure during embed write: simulate 2nd vector failing on bad dimension
        class _BadSecondEmbedder(HashNgramEmbedder):
            def embed_batch(self, texts):
                return [self.embed(texts[0]), [1.0, 2.0]]  # 2nd vector wrong dim -> sqlite-vec rejects

        stats = run_embed_jobs(self.db, embedder=_BadSecondEmbedder(), now=self.now)
        self.assertEqual(stats["done"], 1)
        self.assertEqual(stats["retried"], 1)
        st1 = self.db.execute(
            "SELECT status FROM extraction_job WHERE event_id = ? AND stage = 'embed'", (ev1,)
        ).fetchone()["status"]
        st2 = self.db.execute(
            "SELECT status FROM extraction_job WHERE event_id = ? AND stage = 'embed'", (ev2,)
        ).fetchone()["status"]
        self.assertEqual(st1, "done")
        self.assertEqual(st2, "pending")


if __name__ == "__main__":
    unittest.main()
