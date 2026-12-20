"""M3 Proactive Recall & F6 / F8 / F14 Verification Tests (50-M3-PROACTIVE.md §5, 00-CONTRACT.md §4)."""

from __future__ import annotations

import json
import pathlib
import sys
import time
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import numpy as np

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import memservice.probe as probe_mod
from memservice.coreline import SQLiteCurator
from memservice.ingest import SQLiteIngestor
from memservice.jobs import run_embed_jobs
from memservice.models import Hit, Suggestion
from memservice.probe import SQLiteProber, build_injection_payload, record_probe_response
from memservice.retrieval import Budget, HashNgramEmbedder, SQLiteRetriever, Scope
from memservice.schema import init_db


class _SlowEmbedder(HashNgramEmbedder):
    def __init__(self, delay_sec: float) -> None:
        super().__init__()
        self._delay_sec = delay_sec

    def embed_query(self, text: str) -> np.ndarray:
        time.sleep(self._delay_sec)
        return self.embed(text)


class _SemanticPairEmbedder:
    """Deterministic test embedder mapping paraphrased export/Excel queries to high cosine similarity."""

    dim = 16

    def embed(self, text: str) -> np.ndarray:
        v = np.zeros(self.dim, dtype=np.float32)
        if any(k in text for k in ("导出", "Excel", "表格", "时区", "回补")):
            v[0] = 1.0
        elif any(k in text for k in ("缓存", "Redis", "Valkey")):
            v[1] = 1.0
        else:
            v[2] = 1.0
        return v

    def embed_query(self, text: str) -> np.ndarray:
        return self.embed(text)


class TestM3ProactiveRecall(unittest.TestCase):
    def setUp(self) -> None:
        self.db = init_db(":memory:")
        self.ingestor = SQLiteIngestor(self.db)
        self.now = datetime(2026, 12, 20, 12, 0, 0, tzinfo=timezone.utc)
        self.old_dt = self.now - timedelta(days=5)

    def tearDown(self) -> None:
        self.db.close()

    def _register_tag(self, name: str, node_id: str, aliases: tuple[str, ...] = ()) -> str:
        tid = f"tag_{name}"
        ts = self.old_dt.isoformat()
        self.db.execute(
            "INSERT OR IGNORE INTO tag(tag_id, name, version, scope, decay_half_life_days, definition, created_ts)"
            " VALUES(?, ?, 1, 'global', 30, ?, ?)",
            (tid, name, f"tag for {name}", ts),
        )
        for al in aliases:
            self.db.execute(
                "INSERT OR IGNORE INTO tag_alias(alias, tag_id, source, confidence) VALUES(?, ?, 'manual', 1.0)",
                (al, tid),
            )
        self.db.execute(
            "INSERT OR IGNORE INTO tag_link(tag_id, target_kind, target_id, created_ts)"
            " VALUES(?, 'node', ?, ?)",
            (tid, node_id, ts),
        )
        self.db.commit()
        return tid

    def _seed_export_node(self, embedder: object | None = None, *, ts: datetime | None = None) -> tuple[str, str, str]:
        ref = ts or self.old_dt
        ev_id = self.ingestor.on_hook(
            {
                "harness": "cc",
                "session_id": "cc:m3-seed",
                "turn": 1,
                "ts": ref.isoformat(),
                "role": "user",
                "kind": "prompt",
                "raw": "八月动过导出链路，当时卡在时区问题，还没说要不要回补历史数据。",
            }
        )
        curator = SQLiteCurator(self.db, embedder=embedder)
        nid = curator.upsert_node(
            ev_id,
            kind="project",
            entity="export-pipeline",
            title="导出链路",
            gist="RAW_GIST_INTERNAL_ONLY: 导出链路卡在时区，先绕过。",
            gist_safe="导出链路存在时区兼容问题",
            now=ref,
        )
        lid = curator.add_open_loop(
            nid,
            ev_id,
            "RAW_LOOP_TEXT: 没说要不要回补",
            "是否回补尚未确认",
            now=ref,
        )
        self._register_tag("导出链路", nid, aliases=("导出功能",))
        return ev_id, nid, lid

    def test_f8_probe_never_calls_ann_search(self) -> None:
        """F8"""
        emb = _SemanticPairEmbedder()
        ev_id, nid, lid = self._seed_export_node(embedder=emb, ts=self.now - timedelta(days=5))

        # Also add a recently-touched node (2h ago < 24h cooldown) on a separate topic -> gist channel must skip it
        recent_dt = self.now - timedelta(hours=2)
        ev_recent = self.ingestor.on_hook(
            {
                "harness": "cc",
                "session_id": "cc:m3-recent",
                "turn": 1,
                "ts": recent_dt.isoformat(),
                "role": "user",
                "kind": "prompt",
                "raw": "刚刚调完 Redis 缓存策略。",
            }
        )
        curator = SQLiteCurator(self.db, embedder=emb)
        nid_recent = curator.upsert_node(
            ev_recent,
            kind="project",
            entity="recent-cache",
            title="近期缓存",
            gist="Redis 缓存策略刚改过",
            gist_safe="近期缓存策略更新",
            now=recent_dt,
        )
        self.assertNotEqual(nid, nid_recent)

        prober = SQLiteProber(self.db, embedder=emb, gist_threshold=0.8, cooldown_hours=24.0)

        with patch.object(SQLiteRetriever, "ann_search", wraps=SQLiteRetriever.ann_search) as ann_spy:
            # Pure paraphrase query ("那个 Excel 导不出来") has NO tag overlap -> MUST hit via gist dot product!
            sug = prober.probe("那个 Excel 表格老是导不出来怎么回事", session_id="s1", turn=1, now=self.now)
            # Recently touched node (< 24h cooldown) with no tag match MUST NOT trigger via gist channel
            sug_cooldown = prober.probe("Valkey 缓存超时怎么配", session_id="s1_cd", turn=1, now=self.now)

        self.assertEqual(ann_spy.call_count, 0, "F8 violation: probe() must NEVER call ann_search")
        self.assertIsNone(sug_cooldown, "recently touched node (< cooldown_hours) must not trigger gist channel")
        self.assertIsNotNone(sug)
        assert sug is not None
        self.assertIsInstance(sug, Suggestion)
        self.assertIsInstance(sug, Hit)
        self.assertEqual(sug.anchor_id, nid)
        self.assertEqual(sug.loop_id, lid)
        self.assertEqual(sug.probe_mode, "tag_plus_gist")
        self.assertIn(ev_id, sug.ev_ids)

    def test_embed_timeout_and_budget_exceeded_modes(self) -> None:
        """50 §1.2 & §5: embed timeout -> tag_only_embed_timeout; total budget exhausted -> tag_only_budget_exceeded."""
        ev_id, nid, lid = self._seed_export_node(embedder=HashNgramEmbedder())

        # 1) Slow embedder (> 80ms) -> must time out cleanly and fall back to tag-only with exact probe_mode
        slow_prober = SQLiteProber(
            self.db,
            embedder=_SlowEmbedder(delay_sec=0.35),
            embed_timeout_ms=80.0,
            total_budget_ms=250.0,
        )
        t0 = time.perf_counter()
        sug = slow_prober.probe("查一下导出功能的问题", session_id="s_to", turn=1, now=self.now)
        wall_ms = (time.perf_counter() - t0) * 1000.0

        self.assertIsNotNone(sug)
        assert sug is not None
        self.assertEqual(sug.probe_mode, "tag_only_embed_timeout")
        self.assertEqual(slow_prober.last_probe_mode, "tag_only_embed_timeout")
        self.assertEqual(sug.anchor_id, nid)
        self.assertEqual(sug.loop_id, lid)
        self.assertIn(ev_id, sug.ev_ids)
        self.assertLess(wall_ms, 260.0, f"embed timeout should not block past budget, took {wall_ms:.1f}ms")

        # 2) Total budget exceeded before gist channel -> distinct probe_mode='tag_only_budget_exceeded'
        ticks = iter([0.0, 0.300, 0.305, 0.310])
        budget_prober = SQLiteProber(
            self.db,
            embedder=HashNgramEmbedder(),
            embed_timeout_ms=200.0,
            total_budget_ms=250.0,
            clock=lambda: next(ticks, 0.310),
        )
        sug2 = budget_prober.probe("导出链路又要改了", session_id="s_bgt", turn=1, now=self.now)
        self.assertIsNotNone(sug2)
        assert sug2 is not None
        self.assertEqual(sug2.probe_mode, "tag_only_budget_exceeded")
        self.assertEqual(budget_prober.last_probe_mode, "tag_only_budget_exceeded")

    def test_f6_suggestion_mandatory_narrate_and_25char_no_exemption(self) -> None:
        """F6"""
        ev_id, nid, lid = self._seed_export_node(embedder=HashNgramEmbedder())

        # Hallucinating short LLM output (< 25 chars!) MUST be rejected by verify_narrative & fall back safely
        def hallucinating_llm(_prompt: str) -> str:
            return "昨天用Redis修好了99个bug"

        with patch.object(probe_mod, "narrate", wraps=probe_mod.narrate) as spy:
            sug = probe_mod.probe(
                "看看导出链路",
                conn=self.db,
                embedder=HashNgramEmbedder(),
                llm_fn=hallucinating_llm,
                session_id="s_f6",
                turn=1,
                now=self.now,
            )

        self.assertTrue(spy.called, "F6: probe MUST route Suggestion through narrate()")
        self.assertIsNotNone(sug)
        assert sug is not None
        self.assertIsInstance(sug, Hit)
        self.assertLessEqual(len(sug.rendered), 25)
        self.assertNotIn("Redis", sug.rendered)
        self.assertNotIn("99", sug.rendered)
        self.assertIn("是否回补尚未确认", sug.rendered)

        # Every ev_id in Suggestion must resolve in visible_event
        for eid in sug.ev_ids:
            row = self.db.execute("SELECT 1 FROM visible_event WHERE event_id = ?", (eid,)).fetchone()
            self.assertIsNotNone(row)
        self.assertIn(ev_id, sug.ev_ids)

    def test_f14_injection_uses_only_safe_projection_and_pollution_isolation(self) -> None:
        """F14"""
        # 1) Static contract check directly aligned with 00 §4.1
        src = (REPO_ROOT / "memservice" / "probe.py").read_text(encoding="utf-8")
        for bad in ("node.gist", ".summary", "text=", '["gist"]', "['gist']", '["text"]', "['text']"):
            self.assertNotIn(bad, src, f"F14 violation: non-safe field {bad!r} referenced in probe.py")
        self.assertIn("gist_safe", src)
        self.assertIn("text_safe", src)

        # 2) Runtime pollution isolation: 1 flagged open_loop must be skipped & audited without killing clean open_loop
        emb = HashNgramEmbedder()
        ev_id, nid, clean_lid = self._seed_export_node(embedder=emb)
        curator = SQLiteCurator(self.db, embedder=emb)

        # Write a flagged open_loop (contains credential secret -> write-time rule flags it automatically!)
        ev_secret = self.ingestor.on_hook(
            {
                "harness": "cc",
                "session_id": "cc:m3-seed",
                "turn": 2,
                "ts": (self.old_dt + timedelta(hours=1)).isoformat(),
                "role": "user",
                "kind": "prompt",
                "raw": "临时调试导出链路用到了 api_key=sk-proj1234567890abcdef 需要排查。",
            }
        )
        flagged_lid = curator.add_open_loop(
            nid,
            ev_secret,
            "排查导出链路 api_key=sk-proj1234567890abcdef 过期问题",
            "排查导出链路临时密钥过期问题",
            now=self.old_dt + timedelta(hours=1),
        )
        flagged_val = self.db.execute(
            "SELECT flagged FROM open_loop WHERE loop_id = ?", (flagged_lid,)
        ).fetchone()["flagged"]
        self.assertEqual(int(flagged_val), 1, "write-time rule must mark credential loop as flagged=1")

        prober = SQLiteProber(self.db, embedder=emb)
        sug = prober.probe("导出链路", session_id="s_f14", turn=1, now=self.now)
        self.assertIsNotNone(sug)
        assert sug is not None

        # Must skip flagged loop and pick clean loop (granular isolation: 1 bad item never kills whole probe!)
        self.assertEqual(sug.loop_id, clean_lid)
        self.assertEqual(prober.last_blocked_count, 1)

        payload = build_injection_payload(sug)
        payload_json = json.dumps(payload, ensure_ascii=False)
        self.assertNotIn("RAW_GIST_INTERNAL_ONLY", payload_json)
        self.assertNotIn("RAW_LOOP_TEXT", payload_json)
        self.assertNotIn("sk-proj1234567890abcdef", payload_json)
        self.assertEqual(payload["safe_projection"], "是否回补尚未确认")

        # Audit trail must record injection_blocked (50 §3.3)
        blocked_audits = [
            json.loads(r["meta"])
            for r in self.db.execute(
                "SELECT meta FROM event_log WHERE kind = 'audit' "
                "AND json_extract(meta, '$.action') = 'injection_blocked'"
            ).fetchall()
        ]
        self.assertTrue(
            any(a.get("target_id") == flagged_lid and a.get("reason") == "flagged" for a in blocked_audits),
            f"expected injection_blocked audit for {flagged_lid}, got {blocked_audits}",
        )

        # Explicit retrieval MUST still return the raw event even though auto-injection skipped the flagged loop (50 §3.2)
        run_embed_jobs(self.db, embedder=emb)
        retriever = SQLiteRetriever(self.db, embedder=emb)
        rec = retriever.recall("sk-proj1234567890abcdef", Scope(), Budget())
        recalled_evs = {eid for h in rec["hits"] for eid in h["ev_ids"]}
        self.assertIn(ev_secret, recalled_evs)

    def test_frequency_gating_response_logging_and_two_miss_cooling(self) -> None:
        """50 §2.2 & §5: at most 1 mention per N=5 turns; 2 consecutive unresponded -> open_loop state='cooling'."""
        emb = HashNgramEmbedder()
        _, _, lid = self._seed_export_node(embedder=emb)
        prober = SQLiteProber(self.db, embedder=emb, min_turn_interval=5)

        # Turn 1 -> emits suggestion #1
        s1 = prober.probe("导出链路", session_id="s_freq", turn=1, now=self.now)
        self.assertIsNotNone(s1)
        assert s1 is not None and s1.mention_id is not None

        # Turns 2..5 -> suppressed by N=5 frequency gate
        for t in (2, 3, 4, 5):
            self.assertIsNone(prober.probe("导出链路", session_id="s_freq", turn=t, now=self.now + timedelta(minutes=t)))

        # Record 1st unresponded -> still open (needs 2 consecutive misses)
        r1 = record_probe_response(self.db, s1.mention_id, False, now=self.now + timedelta(minutes=2))
        self.assertFalse(r1["cooled"])
        st1 = self.db.execute("SELECT state FROM open_loop WHERE loop_id = ?", (lid,)).fetchone()["state"]
        self.assertEqual(st1, "open")

        # Turn 6 -> interval == 5 -> emits suggestion #2
        s2 = prober.probe("导出链路", session_id="s_freq", turn=6, now=self.now + timedelta(minutes=6))
        self.assertIsNotNone(s2)
        assert s2 is not None and s2.mention_id is not None
        self.assertEqual(s2.loop_id, lid)

        # Record 2nd consecutive unresponded -> open_loop MUST cool down to state='cooling'
        r2 = record_probe_response(self.db, s2.mention_id, False, now=self.now + timedelta(minutes=7))
        self.assertTrue(r2["cooled"])
        st2 = self.db.execute("SELECT state FROM open_loop WHERE loop_id = ?", (lid,)).fetchone()["state"]
        self.assertEqual(st2, "cooling")

        # Turn 11 -> loop is now cooling, so loop_id is NOT mentioned again
        s3 = prober.probe("导出链路", session_id="s_freq", turn=11, now=self.now + timedelta(minutes=11))
        if s3 is not None:
            self.assertNotEqual(s3.loop_id, lid)

    def test_time_decay_ranking_without_deleting_old_entries(self) -> None:
        """50 §4: fresher node outranks older node via 30 §2 decay, while old node remains retrievable."""
        emb = HashNgramEmbedder()
        curator = SQLiteCurator(self.db, embedder=emb)

        # Older node (90 days ago)
        t_old = self.now - timedelta(days=90)
        ev_old = self.ingestor.on_hook(
            {
                "harness": "cc", "session_id": "cc:old", "turn": 1, "ts": t_old.isoformat(),
                "role": "user", "kind": "prompt", "raw": "三个月前的部署脚本告警问题。",
            }
        )
        n_old = curator.upsert_node(
            ev_old, kind="project", entity="deploy-old", title="旧部署",
            gist="旧部署脚本告警", gist_safe="旧部署脚本告警待查", now=t_old,
        )
        l_old = curator.add_open_loop(n_old, ev_old, "排查旧部署告警", "旧部署告警未闭环", now=t_old)
        self._register_tag("部署", n_old)

        # Fresher node (3 days ago)
        t_new = self.now - timedelta(days=3)
        ev_new = self.ingestor.on_hook(
            {
                "harness": "cc", "session_id": "cc:new", "turn": 1, "ts": t_new.isoformat(),
                "role": "user", "kind": "prompt", "raw": "三天前的部署流水线超时问题。",
            }
        )
        n_new = curator.upsert_node(
            ev_new, kind="project", entity="deploy-new", title="新部署",
            gist="新部署流水线超时", gist_safe="新部署流水线超时待查", now=t_new,
        )
        l_new = curator.add_open_loop(n_new, ev_new, "排查新部署超时", "新部署超时未闭环", now=t_new)
        self._register_tag("部署", n_new)

        prober = SQLiteProber(self.db, embedder=emb)
        sug = prober.probe("部署", session_id="s_decay", turn=1, now=self.now)
        self.assertIsNotNone(sug)
        assert sug is not None
        self.assertEqual(sug.anchor_id, n_new, "fresher node must outrank 90-day-old node under time decay")
        self.assertEqual(sug.loop_id, l_new)

        # Old entry STILL exists and is retrievable on direct query (50 §4: decay affects ranking only!)
        run_embed_jobs(self.db, embedder=emb)
        retriever = SQLiteRetriever(self.db, embedder=emb)
        rec_old = retriever.recall("旧部署脚本告警", Scope(), Budget())
        recalled_old_evs = {eid for h in rec_old["hits"] for eid in h["ev_ids"]}
        self.assertIn(ev_old, recalled_old_evs)

        sug_old = prober.probe("告警", session_id="s_decay_old", turn=1, now=self.now)
        self.assertIsNotNone(sug_old)
        assert sug_old is not None
        self.assertEqual(sug_old.anchor_id, n_old)
        self.assertEqual(sug_old.loop_id, l_old)

    def test_long_safe_projections_and_unspaced_chinese_overlap(self) -> None:
        """Long (>25 char) gist_safe / text_safe and unspaced Chinese open_loop queries still verify within 25 chars."""
        emb = HashNgramEmbedder()
        curator = SQLiteCurator(self.db, embedder=emb)

        # 1) stale_node with > 25 char gist_safe
        ev_long_node = self.ingestor.on_hook(
            {
                "harness": "cc", "session_id": "cc:long1", "turn": 1, "ts": self.old_dt.isoformat(),
                "role": "user", "kind": "prompt",
                "raw": "多租户网关限流器重构，在令牌桶热更新机制上还有待定细节需要确认。",
            }
        )
        nid_long = curator.upsert_node(
            ev_long_node, kind="project", entity="rate-limiter", title="限流器重构",
            gist="多租户网关限流器重构在令牌桶热更新机制上还有待定细节需要后续确认",
            gist_safe="多租户网关限流器重构，令牌桶热更新机制有待后续确认",
            now=self.old_dt,
        )
        self._register_tag("限流器", nid_long)

        # 2) open_loop with > 25 char text_safe
        ev_long_loop = self.ingestor.on_hook(
            {
                "harness": "cc", "session_id": "cc:long2", "turn": 1, "ts": self.old_dt.isoformat(),
                "role": "user", "kind": "prompt",
                "raw": "跨区域容灾切换时是否自动回滚只读副本的延迟告警阈值。",
            }
        )
        nid_dr = curator.upsert_node(
            ev_long_loop, kind="project", entity="dr-failover", title="跨区容灾",
            gist="跨区容灾切换方案", gist_safe="跨区容灾切换方案", now=self.old_dt,
        )
        lid_long = curator.add_open_loop(
            nid_dr, ev_long_loop,
            "确认跨区域容灾切换时是否自动回滚只读副本的延迟告警阈值",
            "确认跨区域容灾切换时是否自动回滚只读副本的延迟告警阈值",
            now=self.old_dt,
        )
        self._register_tag("容灾", nid_dr)

        # 3) unspaced Chinese open_loop query ("回补历史数据" -> "是否回补尚未确认")
        ev_zh, nid_zh, lid_zh = self._seed_export_node(embedder=emb)

        prober = SQLiteProber(self.db, embedder=emb, min_turn_interval=0)

        s_node = prober.probe("限流器", session_id="s_l1", turn=1, now=self.now)
        self.assertIsNotNone(s_node)
        assert s_node is not None
        self.assertEqual(s_node.anchor_id, nid_long)
        self.assertLessEqual(len(s_node.rendered), 25)

        s_loop = prober.probe("容灾", session_id="s_l2", turn=1, now=self.now)
        self.assertIsNotNone(s_loop)
        assert s_loop is not None
        self.assertEqual(s_loop.loop_id, lid_long)
        self.assertLessEqual(len(s_loop.rendered), 25)

        s_zh = prober.probe("今天想讨论回补历史数据", session_id="s_l3", turn=1, now=self.now)
        self.assertIsNotNone(s_zh)
        assert s_zh is not None
        self.assertEqual(s_zh.anchor_id, nid_zh)
        self.assertEqual(s_zh.loop_id, lid_zh)
        self.assertIn(ev_zh, s_zh.ev_ids)

        # 4) Token-safe truncation must NEVER split ASCII model/version tokens like 'Chip-X9000' -> 'Chip-X'
        ev_hw = self.ingestor.on_hook(
            {
                "harness": "cc", "session_id": "cc:hw", "turn": 1, "ts": (self.now - timedelta(days=60)).isoformat(),
                "role": "user", "kind": "prompt",
                "raw": "用户经多轮筛选后基本确定了一套Chip-X9000与GPU-4090的1080p装机配置。",
            }
        )
        nid_hw = curator.upsert_node(
            ev_hw, kind="project", entity="pc-build", title="装机配置",
            gist="用户经多轮筛选后基本确定了一套Chip-X9000与GPU-4090的1080p装机配置。",
            gist_safe="用户经多轮筛选后基本确定了一套Chip-X9000与GPU-4090的1080p装机配置。",
            now=self.now - timedelta(days=60),
        )
        self._register_tag("装机配置", nid_hw)
        s_hw = prober.probe("装机配置", session_id="s_hw", turn=1, now=self.now)
        self.assertIsNotNone(s_hw)
        assert s_hw is not None
        self.assertLessEqual(len(s_hw.rendered), 25)
        self.assertNotIn("Chip-", s_hw.rendered.replace("Chip-X9000", ""), f"ASCII token was sliced: {s_hw.rendered!r}")


if __name__ == "__main__":
    unittest.main()
