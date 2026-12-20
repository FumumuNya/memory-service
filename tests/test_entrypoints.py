# F-COVERAGE: F13
"""F13 entrypoint registry & runtime audit/auth/disable verification (00-CONTRACT.md §4 & §5)."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.schema import init_db
from scripts.ops_purge import purge_event


class TestEntrypointsF13(unittest.TestCase):
    def test_entrypoints_yaml_complete_and_documented(self) -> None:
        """F13: entrypoints.yaml declares trigger/auth/audit/disable/doc and README documents each entry."""
        reg_path = ROOT / "entrypoints.yaml"
        readme_text = (ROOT / "README.md").read_text(encoding="utf-8")
        self.assertTrue(reg_path.exists(), "entrypoints.yaml must exist at repo root")

        entries = re.split(r"(?m)^-\s+id:\s*", reg_path.read_text(encoding="utf-8"))[1:]
        self.assertGreaterEqual(len(entries), 1, "entrypoints.yaml must declare at least one entry")
        for entry in entries:
            entry_id = entry.splitlines()[0].strip()
            for required_key in ("trigger:", "auth:", "audit:", "disable:", "doc:"):
                self.assertIn(
                    required_key,
                    entry,
                    f"F13 violation: entrypoint '{entry_id}' missing '{required_key}'",
                )
            self.assertIn(entry_id, readme_text, f"F13 violation: '{entry_id}' not documented in README.md")

    def test_ops_purge_auth_disable_audit_and_trigger_restore(self) -> None:
        """F13: ops_purge enforces disable switch, token auth, audit logging, and safe trigger restore."""
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(Path(tmpdir) / "test.db")
            conn = init_db(db_path)
            conn.execute(
                "INSERT INTO event_log(event_id,harness,session_id,turn,ts,role,kind,raw,raw_hash,meta)"
                " VALUES('ev-del','cc','cc:1',1,'2026-12-01T00:00:00+08:00','user','prompt','secret','h','{}')"
            )
            conn.execute(
                "INSERT INTO event_log(event_id,harness,session_id,turn,ts,role,kind,raw,raw_hash,meta)"
                " VALUES('ev-ref','cc','cc:1',2,'2026-12-01T00:00:00+08:00','user','prompt','referenced','h','{}')"
            )
            conn.execute(
                "INSERT INTO core_node(node_id,anchor_key,kind,title,gist,first_seen_ev,"
                "last_touch_ts,created_ts,updated_ts) VALUES('n1','ak1','thread','t','g','ev-ref',"
                "'2026-12-01T00:00:00+08:00','2026-12-01T00:00:00+08:00','2026-12-01T00:00:00+08:00')"
            )
            conn.commit()
            conn.close()

            # 1) Disabled via PURGE_ENABLED=0 -> blocked + audited
            with mock.patch.dict(os.environ, {"PURGE_ENABLED": "0", "PURGE_AUTH_TOKEN": "tok-123"}, clear=False):
                rc = purge_event(db_path, "ev-del", provided_token="tok-123", operator="alice")
            self.assertEqual(rc, 2)

            # 2) Invalid token -> blocked + audited
            with mock.patch.dict(os.environ, {"PURGE_ENABLED": "1", "PURGE_AUTH_TOKEN": "tok-123"}, clear=False):
                rc = purge_event(db_path, "ev-del", provided_token="wrong", operator="alice")
            self.assertEqual(rc, 3)

            # 3) Valid token -> purged + audited + trigger restored
            with mock.patch.dict(os.environ, {"PURGE_ENABLED": "1", "PURGE_AUTH_TOKEN": "tok-123"}, clear=False):
                rc = purge_event(db_path, "ev-del", provided_token="tok-123", operator="alice")
            self.assertEqual(rc, 0)

            # 4) FK-referenced event fails cleanly AND still restores ev_no_delete trigger
            with mock.patch.dict(os.environ, {"PURGE_ENABLED": "1", "PURGE_AUTH_TOKEN": "tok-123"}, clear=False):
                rc = purge_event(db_path, "ev-ref", provided_token="tok-123", operator="alice")
            self.assertEqual(rc, 1)

            check = sqlite3.connect(db_path)
            try:
                remaining = check.execute("SELECT event_id FROM event_log WHERE event_id='ev-del'").fetchall()
                self.assertEqual(remaining, [])

                # Trigger ev_no_delete must still be active!
                with self.assertRaises(sqlite3.DatabaseError):
                    check.execute("DELETE FROM event_log WHERE event_id='ev-ref'")

                audits = check.execute(
                    "SELECT meta FROM event_log WHERE kind='audit' ORDER BY seq"
                ).fetchall()
                metas = [json.loads(r[0]) for r in audits]
                results = [m["result"] for m in metas]
                self.assertIn("disabled", results)
                self.assertIn("auth_failed", results)
                self.assertIn("started", results)
                self.assertIn("purged", results)
                self.assertIn("error", results)
                for m in metas:
                    self.assertIn("trigger", m)
                    self.assertIn("scope", m)
                    self.assertIn("result", m)
            finally:
                check.close()


if __name__ == "__main__":
    unittest.main()
