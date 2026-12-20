"""Prod/Test DB isolation and 20 §8 historical importer unit tests."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.db_config import open_db, reset_test_db, resolve_db_path
from memservice.importers import import_deepseek_zip, import_gemini_json
from memservice.schema import init_db


class TestImportAndDbIsolation(unittest.TestCase):
    def test_prod_db_blocked_inside_test_runtime(self) -> None:
        """Test runtime must NEVER open or write to the production database."""
        with self.assertRaises(RuntimeError):
            resolve_db_path("prod")
        with self.assertRaises(RuntimeError):
            open_db("prod")

    def test_reset_test_db_isolated_from_prod(self) -> None:
        """reset_test_db recreates test DB cleanly without touching prod DB."""
        with tempfile.TemporaryDirectory() as tmpdir:
            prod_p = Path(tmpdir) / "prod" / "memory.db"
            test_p = Path(tmpdir) / "test" / "memory.db"
            prod_p.parent.mkdir(parents=True, exist_ok=True)
            prod_p.write_text("PROD_SENTINEL", encoding="utf-8")

            with mock.patch.dict(
                os.environ,
                {"MEMSERVICE_PROD_DB": str(prod_p), "MEMSERVICE_TEST_DB": str(test_p)},
                clear=False,
            ):
                created = reset_test_db()
                self.assertEqual(created, test_p.resolve())
                self.assertTrue(test_p.exists())
                # Prod untouched
                self.assertEqual(prod_p.read_text(encoding="utf-8"), "PROD_SENTINEL")

    def test_gemini_importer_enforces_20_8_rules_and_idempotency(self) -> None:
        """20 §8.1 & §8.2: Drops missing timestamps, uses gemini_app namespace, sets meta.imported=True, idempotent."""
        sample = {
            "conversations": [
                {
                    "id": "conv-ok",
                    "title": "测试标题",
                    "url": "https://gemini.google.com/app/conv-ok",
                    "messages": [
                        {"role": "user", "content": "问题原文", "timestamp": "2026-10-01T10:00:00+08:00"},
                        {"role": "model", "content": "回答原文", "timestamp": "2026-10-01T10:00:10+08:00"},
                    ],
                },
                {
                    "id": "conv-no-ts",
                    "title": "缺时间戳",
                    "messages": [
                        {"role": "user", "content": "没有时间的消息"},
                        {"role": "model", "content": "裸时间消息", "timestamp": "2026-10-01T10:00:00"},
                    ],
                },
            ]
        }
        db = init_db(":memory:")
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                p = Path(tmpdir) / "gemini.json"
                p.write_text(json.dumps(sample, ensure_ascii=False), encoding="utf-8")

                st1 = import_gemini_json(db, p)
                self.assertEqual(st1.imported_sessions, 1)
                self.assertEqual(st1.dropped_sessions_no_ts, 1)
                self.assertEqual(st1.inserted_events, 2)
                self.assertEqual(st1.dropped_missing_ts, 2)

                rows = db.execute(
                    "SELECT harness, session_id, ts, role, kind, raw, meta FROM event_log ORDER BY seq"
                ).fetchall()
                self.assertEqual(len(rows), 2)
                self.assertEqual(rows[0]["harness"], "gemini_app")
                self.assertEqual(rows[0]["session_id"], "gemini_app:conv-ok")
                self.assertEqual(rows[0]["ts"], "2026-10-01T10:00:00+08:00")
                self.assertTrue(json.loads(rows[0]["meta"])["imported"])

                # Re-import is strictly idempotent
                st2 = import_gemini_json(db, p)
                self.assertEqual(st2.inserted_events, 0)
                self.assertEqual(st2.duplicate_events, 2)
        finally:
            db.close()

    def test_deepseek_zip_importer_extracts_clean_text_and_is_idempotent(self) -> None:
        """20 §8.1 & §8.2: DeepSeek importer excludes THINK/CONTENT_RISK from raw and preserves original timestamps."""
        sess = {
            "id": "ds-1",
            "title": "DS测试",
            "current_message_id": 2,
            "messages": [
                {
                    "id": 1,
                    "parent_id": None,
                    "role": "USER",
                    "inserted_at": "2026-11-10T08:00:00Z",
                    "fragments": [{"type": "REQUEST", "content": "怎么迁移对话？"}],
                },
                {
                    "id": 2,
                    "parent_id": 1,
                    "role": "ASSISTANT",
                    "inserted_at": "2026-11-10T08:00:05Z",
                    "fragments": [
                        {"type": "THINK", "content": "内部思考不应污染原文"},
                        {"type": "RESPONSE", "content": "先导出再导入。"},
                        {"type": "CONTENT_RISK", "content": "AI-generated disclaimer"},
                    ],
                },
            ],
        }
        db = init_db(":memory:")
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                zp = Path(tmpdir) / "ds.zip"
                with zipfile.ZipFile(zp, "w") as zf:
                    zf.writestr("chat_sessions/ds-1.json", json.dumps(sess, ensure_ascii=False))

                st1 = import_deepseek_zip(db, zp)
                self.assertEqual(st1.imported_sessions, 1)
                self.assertEqual(st1.inserted_events, 2)

                rows = db.execute(
                    "SELECT harness, session_id, ts, role, kind, raw, meta FROM event_log ORDER BY seq"
                ).fetchall()
                self.assertEqual(rows[0]["harness"], "deepseek_app")
                self.assertEqual(rows[0]["session_id"], "deepseek_app:ds-1")
                self.assertEqual(rows[1]["raw"], "先导出再导入。")
                self.assertNotIn("内部思考", rows[1]["raw"])
                meta1 = json.loads(rows[1]["meta"])
                self.assertTrue(meta1["imported"])
                self.assertTrue(meta1["has_thinking"])
                self.assertTrue(meta1["on_active_branch"])

                st2 = import_deepseek_zip(db, zp)
                self.assertEqual(st2.inserted_events, 0)
                self.assertEqual(st2.duplicate_events, 2)
        finally:
            db.close()


if __name__ == "__main__":
    unittest.main()
