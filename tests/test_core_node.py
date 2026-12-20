"""M2a Coreline structure acceptance tests (40-M2-CORELINE.md §1, §2, §3.2, §5, §7 M2a)."""

from __future__ import annotations

import hashlib
import json
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.coreline import (
    SQLiteCurator,
    compute_anchor_key,
    normalize_entity,
    upsert_claim,
)
from memservice.ingest import SQLiteIngestor
from memservice.retrieval import HashNgramEmbedder
from memservice.schema import init_db
from memservice.tools import MemoryTools


class TestCoreNodeM2a(unittest.TestCase):
    def setUp(self) -> None:
        self.db = init_db(":memory:")
        self.ingestor = SQLiteIngestor(self.db)
        self.embedder = HashNgramEmbedder(dim=512)
        self.curator = SQLiteCurator(self.db, embedder=self.embedder)
        self.tools = MemoryTools(self.db, self.ingestor)
        self.now = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)

    def tearDown(self) -> None:
        self.db.close()

    def _add_ev(self, raw: str, *, turn: int, days_ago: int = 20, imported: bool = False) -> str:
        ts = (self.now - timedelta(days=days_ago)).isoformat()
        meta = {"agent_type": "main"}
        if imported:
            meta["imported"] = True
        return self.ingestor.on_hook(
            {
                "hook_name": "UserPromptSubmit",
                "harness": "cc",
                "session_id": "cc:m2a",
                "turn": turn,
                "ts": ts,
                "raw": raw,
                "meta": meta,
            }
        )

    def test_40_7_anchor_key_dedup_and_first_seen_ev_traceability(self) -> None:
        """40 §7 ① & ② + 10 §4: Same anchor_key reuses node_id; root parent_id uses ''; first_seen_ev resolves raw."""
        # Verify exact cross-language serialization (10 §4: \x1f separator, None -> "")
        norm = normalize_entity("导出-链路!")
        self.assertEqual(norm, "导出链路")
        expected_key = hashlib.sha256(f"thread\x1f\x1f{norm}".encode("utf-8")).hexdigest()
        self.assertEqual(compute_anchor_key("thread", None, norm), expected_key)
        self.assertNotEqual(
            compute_anchor_key("thread", None, norm),
            hashlib.sha256(f"thread\x1fNone\x1f{norm}".encode("utf-8")).hexdigest(),
        )

        raw_text = "八月我们动过导出链路，当时卡在时区偏移"
        ev1 = self._add_ev(raw_text, turn=1, days_ago=30)
        ev2 = self._add_ev("再次提到导出链路", turn=2, days_ago=10)

        n1 = self.curator.upsert_node(
            ev1, kind="thread", entity="导出链路", title="导出链路", gist="八月导出链路卡在时区，先绕过"
        )
        n2 = self.curator.upsert_node(
            ev2, kind="thread", entity="导出-链路！", title="不同展示标题", gist="另一句提要"
        )
        self.assertEqual(n1, n2)
        self.assertEqual(self.db.execute("SELECT count(*) FROM core_node").fetchone()[0], 1)

        # Re-upserting an older historical event must NOT overwrite last_touch_ts with now_ts
        ev_old = self._add_ev("更早的历史导出记录", turn=99, days_ago=60)
        self.curator.upsert_node(
            ev_old, kind="thread", entity="导出链路", title="导出链路", gist="旧记录", now=self.now
        )
        touch_ts = self.db.execute(
            "SELECT last_touch_ts FROM core_node WHERE node_id = ?", (n1,)
        ).fetchone()["last_touch_ts"]
        expected_ev2_ts = (self.now - timedelta(days=10)).isoformat()
        self.assertEqual(touch_ts, expected_ev2_ts)

        # Every node must trace back to original raw via first_seen_ev in visible_event
        row = self.db.execute(
            "SELECT v.raw FROM core_node n JOIN visible_event v ON v.event_id = n.first_seen_ev WHERE n.node_id = ?",
            (n1,),
        ).fetchone()
        self.assertEqual(row["raw"], raw_text)

    def test_40_7_sink_preserves_gist_creates_satellite_and_audits(self) -> None:
        """40 §7 ③: sink() sets state='sunk', keeps non-empty gist, spills to satellite, writes audit."""
        ev1 = self._add_ev("导出链路首次排查", turn=1, days_ago=25)
        ev2 = self._add_ev("决定先临时绕过时区问题", turn=2, days_ago=20)
        nid = self.curator.upsert_node(
            ev1, kind="thread", entity="导出链路", title="导出链路", gist="导出链路卡在时区，临时绕过"
        )
        self.curator.add_turn(nid, ev2, "决定先临时绕过")

        sat_id = self.curator.sink(nid, trigger="time", sink_score=0.5, tokens_before=100, now=self.now)

        node = self.db.execute("SELECT state, gist FROM core_node WHERE node_id = ?", (nid,)).fetchone()
        self.assertEqual(node["state"], "sunk")
        self.assertTrue(len(node["gist"]) > 0)

        sat = self.db.execute("SELECT ptr_events FROM satellite WHERE sat_id = ?", (sat_id,)).fetchone()
        self.assertEqual(json.loads(sat["ptr_events"]), [ev1, ev2])

        audits = [
            json.loads(r["meta"])
            for r in self.db.execute("SELECT meta FROM event_log WHERE kind = 'audit'").fetchall()
        ]
        self.assertTrue(any(a.get("action") == "core_node_sink" and a.get("node_id") == nid for a in audits))

    def test_fuzzy_gist_sibling_dedup_writes_node_alias(self) -> None:
        """40 §3.2: High-similarity sibling gist (>=0.90) with parent_id IS NULL reuses node and writes node_alias."""
        ev1 = self._add_ev("导出任务时区处理", turn=1, days_ago=10)
        ev2 = self._add_ev("Excel 导出任务时区处理", turn=2, days_ago=5)

        n1 = self.curator.upsert_node(
            ev1, kind="thread", entity="导出", title="导出", gist="账单导出链路时区偏移临时绕过"
        )
        # Different entity name, identical gist -> cosine 1.0 >= 0.90 -> reuses n1 & adds alias
        n2 = self.curator.upsert_node(
            ev2, kind="thread", entity="Excel导出", title="Excel导出", gist="账单导出链路时区偏移临时绕过"
        )
        self.assertEqual(n1, n2)
        alias = self.db.execute(
            "SELECT node_id, source FROM node_alias WHERE alias_norm = ?",
            (normalize_entity("Excel导出"),),
        ).fetchone()
        self.assertEqual(alias["node_id"], n1)
        self.assertEqual(alias["source"], "fuzzy_gist")

    def test_sweep_sink_exemptions_rate_limit_and_hysteresis_float_up(self) -> None:
        """40 §2.1: open_loop & <7d nodes exempt from sink; max 50/sweep; float-up requires 2 hits >= 24h."""
        # 1) Old node WITH open_loop -> MUST NOT sink
        ev_open = self._add_ev("未收尾任务", turn=1, days_ago=30)
        n_open = self.curator.upsert_node(
            ev_open, kind="thread", entity="未收尾话题", title="未收尾", gist="还有回补未定"
        )
        self.curator.add_open_loop(n_open, ev_open, "没说要不要回补", "是否回补尚未确认", now=self.now)

        # 2) Young node (< 7 days) -> MUST NOT sink even if suggested
        ev_young = self._add_ev("新话题", turn=2, days_ago=3)
        n_young = self.curator.upsert_node(
            ev_young, kind="thread", entity="新话题", title="新话题", gist="刚建 3 天"
        )

        # 3) 55 eligible old nodes (> 14 days, no open_loop) -> sweep must cap at 50
        eligible_ids = []
        for i in range(55):
            ev = self._add_ev(f"历史主题 {i}", turn=10 + i, days_ago=20 + (i % 10))
            nid = self.curator.upsert_node(
                ev, kind="thread", entity=f"旧主题{i}", title=f"旧主题{i}", gist=f"旧主题摘要 {i}"
            )
            eligible_ids.append(nid)

        sunk = self.curator.sweep_sink(now=self.now, sink_suggestions={n_young, n_open})
        self.assertEqual(len(sunk), 50)
        self.assertNotIn(n_open, sunk)
        self.assertNotIn(n_young, sunk)

        # Hysteresis float-up: 2 recall hits < 24h apart do NOT float up; >= 24h apart DO float up
        target = sunk[0]
        self.assertFalse(self.curator.record_recall_hit(target, now=self.now))
        self.assertFalse(self.curator.record_recall_hit(target, now=self.now + timedelta(hours=12)))
        self.assertEqual(
            self.db.execute("SELECT state FROM core_node WHERE node_id = ?", (target,)).fetchone()["state"],
            "sunk",
        )
        self.assertTrue(self.curator.record_recall_hit(target, now=self.now + timedelta(hours=25)))
        row = self.db.execute("SELECT state, weight FROM core_node WHERE node_id = ?", (target,)).fetchone()
        self.assertEqual(row["state"], "active")
        self.assertAlmostEqual(float(row["weight"]), 1.2, places=5)

    def test_claim_contradiction_rules_and_imported_caps(self) -> None:
        """40 §5.2 & 20 §8.3: Same condition_key replaces; general+special coexist; imported caps confidence<=0.5 & freezes open_loop."""
        ev1 = self._add_ev("默认分支 main", turn=1, days_ago=30, imported=True)
        ev2 = self._add_ev("默认分支改成 develop", turn=2, days_ago=10)
        ev3 = self._add_ev("财务报表用本地时区", turn=3, days_ago=5)

        # Imported claim confidence capped at 0.5
        c_gen1 = upsert_claim(
            self.db,
            subject="repo",
            predicate="default_branch",
            slot="branch",
            obj="main",
            src_ev=ev1,
            valid_from=(self.now - timedelta(days=30)).isoformat(),
            confidence=0.95,
            now=self.now,
        )
        conf1 = self.db.execute("SELECT confidence FROM claim WHERE claim_id = ?", (c_gen1,)).fetchone()[0]
        self.assertLessEqual(conf1, 0.5)

        # Imported >14d event creates open_loop in 'cooling', NOT 'open'
        nid = self.curator.upsert_node(ev1, kind="project", entity="主仓", title="主仓", gist="主仓库配置")
        lid = self.curator.add_open_loop(nid, ev1, "半年前说要改", "历史待办", now=self.now)
        self.assertEqual(
            self.db.execute("SELECT state FROM open_loop WHERE loop_id = ?", (lid,)).fetchone()["state"],
            "cooling",
        )

        # Same condition_key ('') + newer valid_from -> replaces c_gen1 (soft-delete via valid_to)
        c_gen2 = upsert_claim(
            self.db,
            subject="repo",
            predicate="default_branch",
            slot="branch",
            obj="develop",
            src_ev=ev2,
            valid_from=(self.now - timedelta(days=10)).isoformat(),
            confidence=0.9,
            now=self.now,
        )
        old_row = self.db.execute("SELECT valid_to, invalidated_by FROM claim WHERE claim_id = ?", (c_gen1,)).fetchone()
        self.assertIsNotNone(old_row["valid_to"])
        self.assertEqual(old_row["invalidated_by"], c_gen2)

        # Special condition ('财务报表') MUST NOT replace general ('') -> both coexist (40 §5.2)
        upsert_claim(
            self.db,
            subject="export",
            predicate="uses",
            slot="timezone",
            obj="UTC",
            src_ev=ev2,
            valid_from=(self.now - timedelta(days=10)).isoformat(),
            condition=None,
            now=self.now,
        )
        upsert_claim(
            self.db,
            subject="export",
            predicate="uses",
            slot="timezone",
            obj="Asia/Shanghai",
            src_ev=ev3,
            valid_from=(self.now - timedelta(days=5)).isoformat(),
            condition="财务报表",
            now=self.now,
        )
        branched = self.tools.memory_current("export", "uses", "timezone")
        self.assertEqual(branched["kind"], "branched")
        self.assertEqual(len(branched["branches"]), 2)

        # Tombstoned event cannot create a core_node (40 §1)
        self.ingestor.write_tombstone(ev3)
        with self.assertRaises(ValueError):
            self.curator.upsert_node(ev3, kind="thread", entity="已删事件", title="已删", gist="不应建节点")

    def test_conflict_shadow_only_switch(self) -> None:
        """E2 read-only conflict shadow switch: OFF mutates claim/valid_to; ON writes conflict_shadow ONLY."""
        import os

        ev1 = self._add_ev("默认用 Redis", turn=1, days_ago=5)
        ev2 = self._add_ev("默认改 Valkey", turn=2, days_ago=2)
        ev3 = self._add_ev("离线用 SQLite", turn=3, days_ago=1)

        # Initial seed claim (no conflict yet)
        c1 = upsert_claim(
            self.db,
            subject="gw",
            predicate="uses",
            slot="store",
            obj="Redis",
            src_ev=ev1,
            valid_from=(self.now - timedelta(days=5)).isoformat(),
            conflict_shadow_only=True,
            now=self.now,
        )
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM claim").fetchone()[0], 1)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM conflict_shadow").fetchone()[0], 0)

        # Switch ON (via env MEMSERVICE_CONFLICT_SHADOW_ONLY=1): replacement & branch conflicts MUST NOT touch claim!
        prev_env = os.environ.get("MEMSERVICE_CONFLICT_SHADOW_ONLY")
        os.environ["MEMSERVICE_CONFLICT_SHADOW_ONLY"] = "1"
        try:
            sh_rep = upsert_claim(
                self.db,
                subject="gw",
                predicate="uses",
                slot="store",
                obj="Valkey",
                src_ev=ev2,
                valid_from=(self.now - timedelta(days=2)).isoformat(),
                now=self.now,
            )
            sh_br = upsert_claim(
                self.db,
                subject="gw",
                predicate="uses",
                slot="store",
                obj="SQLite",
                src_ev=ev3,
                valid_from=(self.now - timedelta(days=1)).isoformat(),
                condition="离线单机",
                now=self.now,
            )
        finally:
            if prev_env is None:
                os.environ.pop("MEMSERVICE_CONFLICT_SHADOW_ONLY", None)
            else:
                os.environ["MEMSERVICE_CONFLICT_SHADOW_ONLY"] = prev_env

        self.assertTrue(sh_rep.startswith("csh_"))
        self.assertTrue(sh_br.startswith("csh_"))
        # claim table MUST be untouched (still 1 row, valid_to IS NULL, invalidated_by IS NULL)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM claim").fetchone()[0], 1)
        c1_row = self.db.execute("SELECT object, valid_to, invalidated_by FROM claim WHERE claim_id = ?", (c1,)).fetchone()
        self.assertEqual(c1_row["object"], "Redis")
        self.assertIsNone(c1_row["valid_to"])
        self.assertIsNone(c1_row["invalidated_by"])
        # conflict_shadow recorded both replacement and branch
        kinds = [
            r["conflict_kind"]
            for r in self.db.execute("SELECT conflict_kind FROM conflict_shadow ORDER BY rowid ASC").fetchall()
        ]
        self.assertEqual(kinds, ["replacement", "branch"])

        # Switch OFF (conflict_shadow_only=False): upsert_claim DOES update old valid_to and insert new claim
        c2 = upsert_claim(
            self.db,
            subject="gw",
            predicate="uses",
            slot="store",
            obj="Valkey",
            src_ev=ev2,
            valid_from=(self.now - timedelta(days=2)).isoformat(),
            conflict_shadow_only=False,
            now=self.now,
        )
        self.assertTrue(c2.startswith("clm_"))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM claim").fetchone()[0], 2)
        c1_after = self.db.execute("SELECT valid_to, invalidated_by FROM claim WHERE claim_id = ?", (c1,)).fetchone()
        self.assertIsNotNone(c1_after["valid_to"])
        self.assertEqual(c1_after["invalidated_by"], c2)


if __name__ == "__main__":
    unittest.main()
