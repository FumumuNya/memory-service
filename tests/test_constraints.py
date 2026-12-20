"""Database-layer constraint tests for F2 / F3 / F9 / F10 / F12 and visible_event."""

from __future__ import annotations

import sqlite3
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.schema import init_db


class TestDatabaseConstraints(unittest.TestCase):
    def setUp(self) -> None:
        self.db = init_db(":memory:")

    def tearDown(self) -> None:
        self.db.close()

    def _seed_event(self, eid: str = "e1", kind: str = "prompt", meta: str | None = None) -> None:
        self.db.execute(
            "INSERT INTO event_log(event_id,harness,session_id,turn,ts,role,kind,raw,raw_hash,meta)"
            " VALUES(?,?,?,?,?,?,?,?,?,?)",
            (eid, "cc", "cc:1", 1, "2026-12-01T00:00:00+08:00", "user", kind, "x", "h", meta),
        )

    def _seed_node(self, nid: str = "n1", ev: str = "e1") -> None:
        self.db.execute(
            "INSERT INTO core_node(node_id,anchor_key,kind,title,gist,first_seen_ev,"
            "last_touch_ts,created_ts,updated_ts) VALUES(?,?,?,?,?,?,?,?,?)",
            (
                nid,
                "ak-" + nid,
                "thread",
                "t",
                "g",
                ev,
                "2026-12-01T00:00:00+08:00",
                "2026-12-01T00:00:00+08:00",
                "2026-12-01T00:00:00+08:00",
            ),
        )

    def test_f9_satellite_empty_ptr_events_rejected(self) -> None:
        self._seed_event()
        self._seed_node()
        with self.assertRaises(sqlite3.DatabaseError):
            self.db.execute(
                "INSERT INTO satellite(sat_id,anchor_id,span_start_ts,span_end_ts,summary,"
                "ptr_events,created_ts) VALUES('s1','n1','t','t','sum','[]','t')"
            )

    def test_f10_satellite_depth_gt_2_rejected(self) -> None:
        self._seed_event()
        self._seed_node()
        with self.assertRaises(sqlite3.DatabaseError):
            self.db.execute(
                "INSERT INTO satellite(sat_id,anchor_id,span_start_ts,span_end_ts,summary,"
                "ptr_events,depth,created_ts) VALUES('s2','n1','t','t','sum','[\"e1\"]',3,'t')"
            )

    def test_f12_core_node_no_delete_and_no_reuse(self) -> None:
        self._seed_event("e1")
        self._seed_node("n1", "e1")
        with self.assertRaises(sqlite3.DatabaseError):
            self.db.execute("DELETE FROM core_node WHERE node_id='n1'")
        self.db.execute(
            "INSERT INTO node_tombstone(node_id,retired_ts,reason) VALUES('n1','2026-12-01T00:00:00+08:00','manual')"
        )
        self._seed_event("e2", "message")
        with self.assertRaises(sqlite3.DatabaseError):
            self._seed_node("n1", "e2")

    def test_f2_event_log_append_only(self) -> None:
        self._seed_event("e1")
        with self.assertRaises(sqlite3.DatabaseError):
            self.db.execute("UPDATE event_log SET raw='y' WHERE event_id='e1'")
        with self.assertRaises(sqlite3.DatabaseError):
            self.db.execute("DELETE FROM event_log WHERE event_id='e1'")

    def test_f3_claim_soft_delete_only(self) -> None:
        self._seed_event("e1")
        self.db.execute(
            "INSERT INTO claim(claim_id,subject,predicate,slot,object,src_ev,valid_from,created_ts)"
            " VALUES('c1','repo','default_branch','branch','main','e1','2026-12-01T00:00:00+08:00','2026-12-01T00:00:00+08:00')"
        )
        with self.assertRaises(sqlite3.DatabaseError):
            self.db.execute("DELETE FROM claim WHERE claim_id='c1'")
        count = self.db.execute("SELECT count(*) FROM claim").fetchone()[0]
        self.assertEqual(count, 1)

    def test_visible_event_filters_tombstoned_event(self) -> None:
        self._seed_event("e1", "prompt")
        self._seed_event("e2", "tombstone", '{"target_event_id":"e1"}')
        visible_ids = [
            row["event_id"] for row in self.db.execute("SELECT event_id FROM visible_event").fetchall()
        ]
        self.assertNotIn("e1", visible_ids)
        self.assertIn("e2", visible_ids)


if __name__ == "__main__":
    unittest.main()
