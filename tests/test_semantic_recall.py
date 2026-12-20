"""M1 real semantic recall tests using sqlite-vec + BAAI/bge-small-zh-v1.5 on paraphrased queries."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.embeddings import DEFAULT_EMBED_MODEL, get_default_embedder
from memservice.ingest import SQLiteIngestor
from memservice.retrieval import Budget, SQLiteRetriever, Scope
from memservice.schema import init_db
from scripts.eval_recall_m1 import run_paraphrase_benchmark


class TestM1SemanticRecall(unittest.TestCase):
    def test_paraphrase_benchmark_passes_ann_only_and_latency_budget(self) -> None:
        """30 §5 & M3 probe gate: Real bge-small-zh-v1.5 + sqlite-vec passes >95% on paraphrased queries and p99 < 200ms."""
        res = run_paraphrase_benchmark()
        self.assertEqual(res["embed_model"], DEFAULT_EMBED_MODEL)
        self.assertEqual(res["embed_dim"], 512)
        self.assertEqual(res["pointer_recall_rate"], 1.0)
        self.assertGreater(res["full_recall_top10_rate"], 0.95)
        self.assertGreater(res["ann_only_top10_rate"], 0.95)
        self.assertGreater(
            res["ann_only_top10_rate"],
            res["tag_only_top10_rate"],
            "Semantic ANN must materially outperform lexical tag-only on paraphrased queries",
        )
        self.assertLess(res["embed_latency_p99_ms"], 200.0)
        self.assertTrue(res["passed"])

    def test_sqlite_vec_tombstone_isolation(self) -> None:
        """30 §1: Tombstoned events indexed in sqlite-vec event_vec must never return from ann_search."""
        db = init_db(":memory:")
        try:
            ingestor = SQLiteIngestor(db)
            embedder = get_default_embedder()
            retriever = SQLiteRetriever(db, embedder=embedder)

            ev_secret = ingestor.on_hook(
                {
                    "hook_name": "UserPromptSubmit",
                    "harness": "cc",
                    "session_id": "cc:vec-tomb",
                    "turn": 1,
                    "ts": "2026-12-10T10:00:00+08:00",
                    "raw": "账单导出时区偏移临时绕过方案",
                }
            )
            ev_keep = ingestor.on_hook(
                {
                    "hook_name": "UserPromptSubmit",
                    "harness": "cc",
                    "session_id": "cc:vec-tomb",
                    "turn": 2,
                    "ts": "2026-12-10T10:01:00+08:00",
                    "raw": "数据库连接池晚高峰超时调大上限",
                }
            )
            retriever.index_event(ev_secret)
            retriever.index_event(ev_keep)

            # Confirm ev_secret is #1 before tombstone
            q_vec = embedder.embed_query("报表下载时间差那个跳过方案")
            before_ids = [c.id for c in retriever.ann_search(q_vec, topk=5)]
            self.assertEqual(before_ids[0], ev_secret)

            # Tombstone ev_secret -> must vanish from both ann_search and full recall
            ingestor.write_tombstone(ev_secret)
            after_ann = [c.id for c in retriever.ann_search(q_vec, topk=5)]
            self.assertNotIn(ev_secret, after_ann)

            after_recall = retriever.recall(
                "报表下载时间差那个跳过方案",
                Scope(),
                Budget(core_tokens=500, sat_tokens=500, max_items=10),
            )
            recall_ids = {eid for h in after_recall["hits"] for eid in h["ev_ids"]}
            self.assertNotIn(ev_secret, recall_ids)
        finally:
            db.close()


if __name__ == "__main__":
    unittest.main()
