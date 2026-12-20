"""M2b Narrative generation, verifiable-token check, and F5 strict struct rendering tests (40 §4 & §7, F5)."""

from __future__ import annotations

import json
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.coreline import SQLiteCurator
from memservice.ingest import SQLiteIngestor
from memservice.models import Hit
from memservice.narrative import (
    Fact,
    NarrativeRenderer,
    build_narrator_prompt,
    project_factset,
    verify_narrative,
)
from memservice.schema import init_db


def _criterion_a_fixture() -> list[Fact]:
    """Fixed 4-fact Criterion A fixture from 40 §7: 导出链路 / 八月 / 卡在时区 / 是否回补."""
    return [
        Fact(fact_id="f1", kind="entity", text="导出链路", ev_id="e1", anchor_id="n1"),
        Fact(fact_id="f2", kind="time", text="八月", ev_id="e1", anchor_id="n1"),
        Fact(fact_id="f3", kind="predicate", text="卡在时区", ev_id="e1", anchor_id="n1"),
        Fact(fact_id="f4", kind="open_loop", text="是否回补", ev_id="e1", anchor_id="n1", aliases=("没说要不要回补", "要不要回补")),
    ]


class TestNarrateM2bF5(unittest.TestCase):
    def setUp(self) -> None:
        self.db = init_db(":memory:")
        self.ingestor = SQLiteIngestor(self.db)
        self.curator = SQLiteCurator(self.db)
        self.renderer = NarrativeRenderer(self.db)
        self.now = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)

    def tearDown(self) -> None:
        self.db.close()

    def test_f5_renderer_rejects_bare_string(self) -> None:
        """F5: render(hit: Hit) must accept only Hit struct and raise TypeError on bare str."""
        with self.assertRaises(TypeError):
            self.renderer.render("裸字符串禁止进入渲染层")  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            self.renderer.render({"snippet": "dict 也不是 Hit"})  # type: ignore[arg-type]

        hit = Hit(
            snippet="八月动过导出链路，当时卡在时区",
            anchor_id=None,
            ev_ids=["e1"],
            ts="2026-08-15T10:00:00+08:00",
            confidence=0.85,
            tokens=16,
        )
        out = self.renderer.render(hit)
        self.assertIsInstance(out, str)
        self.assertIn("导出链路", out)

    def test_40_7_1_coverage_calculation_and_pass(self) -> None:
        """40 §7 ①: Weighted coverage (open_loop=2, others=1) computed accurately and passes >= 0.6."""
        facts = _criterion_a_fixture()
        sentence = "这个仓库我们八月动过导出链路，当时卡在时区，还没说要不要回补。"
        verdict = verify_narrative(sentence, facts, relative_time="八月")
        self.assertTrue(verdict.passed, f"Expected pass, got reasons={verdict.reasons}")
        self.assertAlmostEqual(verdict.weighted_coverage, 1.0, places=4)
        self.assertTrue(verdict.open_loops_covered)
        self.assertEqual(verdict.out_of_bounds_tokens, [])
        self.assertTrue(verdict.time_consistent)

        # Partial coverage: drop entity (weight 1) -> covered = (1+1+2)/5 = 0.8 >= 0.6 -> still passes!
        partial = "八月当时卡在时区，还没说要不要回补。"
        v_partial = verify_narrative(partial, facts, relative_time="八月")
        self.assertTrue(v_partial.passed)
        self.assertAlmostEqual(v_partial.weighted_coverage, 0.8, places=4)

        # Low coverage: only open_loop covered -> 2/5 = 0.4 < 0.6 -> fails!
        low = "还没说要不要回补。"
        v_low = verify_narrative(low, facts, relative_time="八月")
        self.assertFalse(v_low.passed)
        self.assertAlmostEqual(v_low.weighted_coverage, 0.4, places=4)

    def test_40_7_2_missing_open_loop_always_fails(self) -> None:
        """40 §7 ②: Dropping open_loop fact must fail unconditionally even when weighted coverage >= 0.6."""
        facts = _criterion_a_fixture()
        # Covers entity(1) + time(1) + predicate(1) = 3/5 = 0.6, but omits open_loop!
        sentence = "这个仓库我们八月动过导出链路，当时卡在时区。"
        verdict = verify_narrative(sentence, facts, relative_time="八月")
        self.assertFalse(verdict.passed)
        self.assertFalse(verdict.open_loops_covered)
        self.assertGreaterEqual(verdict.weighted_coverage, 0.6)

    def test_40_7_3_injected_entity_or_verifiable_token_caught_as_hallucination(self) -> None:
        """40 §7 ③: Injecting any verifiable token not in FactSet (ASCII id, number, quoted entity) must fail."""
        facts = _criterion_a_fixture()
        # Case A: injected ASCII identifier (Redis)
        s_ascii = "八月动过导出链路，当时卡在时区，用 Redis 绕过，没说要不要回补。"
        v_ascii = verify_narrative(s_ascii, facts, relative_time="八月")
        self.assertFalse(v_ascii.passed)
        self.assertIn("redis", v_ascii.out_of_bounds_tokens)

        # Case B: injected number (42)
        s_num = "八月动过导出链路，重试了 42 次，当时卡在时区，没说要不要回补。"
        v_num = verify_narrative(s_num, facts, relative_time="八月")
        self.assertFalse(v_num.passed)
        self.assertIn("42", v_num.out_of_bounds_tokens)

        # Case C: injected quoted entity (「支付模块」)
        s_quote = "八月动过导出链路和「支付模块」，当时卡在时区，没说要不要回补。"
        v_quote = verify_narrative(s_quote, facts, relative_time="八月")
        self.assertFalse(v_quote.passed)
        self.assertIn("支付模块", v_quote.out_of_bounds_tokens)

        # Case D: NO spaces around ASCII id or number in Chinese prose ("用Redis绕过" / "重试42次" / bare "8次")
        s_tight = "八月动过导出链路，用Redis绕过并重试42次，当时卡在时区，没说要不要回补。"
        v_tight = verify_narrative(s_tight, facts, relative_time="八月")
        self.assertFalse(v_tight.passed)
        self.assertIn("redis", v_tight.out_of_bounds_tokens)
        self.assertIn("42", v_tight.out_of_bounds_tokens)

        s_bare_month_digit = "八月动过导出链路，重试了8次，当时卡在时区，没说要不要回补。"
        v_bare = verify_narrative(s_bare_month_digit, facts, relative_time="八月")
        self.assertFalse(v_bare.passed)
        self.assertIn("8", v_bare.out_of_bounds_tokens)

    def test_40_7_4_time_consistency_check(self) -> None:
        """40 §7 ④: Contradictory time expression (including Chinese numerals like 两天前) must fail."""
        facts = _criterion_a_fixture()
        wrong_time = "九月我们动过导出链路，当时卡在时区，没说要不要回补。"
        verdict = verify_narrative(wrong_time, facts, relative_time="八月")
        self.assertFalse(verdict.passed)
        self.assertFalse(verdict.time_consistent)

        cn_rel_wrong = "两天前我们动过导出链路，当时卡在时区，没说要不要回补。"
        v_cn = verify_narrative(cn_rel_wrong, facts, relative_time="八月")
        self.assertFalse(v_cn.passed)
        self.assertFalse(v_cn.time_consistent)

    def test_project_factset_respects_tombstone_and_llm_exception_falls_back(self) -> None:
        """10 §12 & 40 §4.4: Tombstoned node is not projected; LLM exception degrades cleanly to fallback."""
        ev_id = self.ingestor.on_hook(
            {
                "hook_name": "UserPromptSubmit",
                "harness": "cc",
                "session_id": "cc:tomb-m2b",
                "turn": 1,
                "ts": "2026-08-15T10:00:00+08:00",
                "raw": "涉密导出链路",
            }
        )
        nid = self.curator.upsert_node(
            ev_id, kind="thread", entity="涉密导出", title="涉密导出", gist="涉密信息，不应投影"
        )
        self.ingestor.write_tombstone(ev_id)
        hit = Hit(
            snippet="涉密导出链路",
            anchor_id=nid,
            ev_ids=[ev_id],
            ts="2026-08-15T10:00:00+08:00",
            confidence=0.8,
            tokens=10,
        )
        facts = project_factset(self.db, hit, relative_time="八月")
        # Only time fact should exist; tombstoned node title/gist must NOT leak
        self.assertEqual([f.kind for f in facts], ["time"])

        def crashing_llm(_prompt: str) -> str:
            raise TimeoutError("upstream timeout")

        res = self.renderer.narrate_hit(hit, crashing_llm, relative_time="八月", now=self.now)
        self.assertTrue(res["fallback"])
        self.assertIn("我记得你说过", res["text"])

    def test_llm_only_sees_factset_never_raw_snippet_and_three_strike_fallback(self) -> None:
        """40 §4.2 & §4.4: Prompt never leaks raw snippet; 3 consecutive failures lock anchor to template + audit."""
        ev_id = self.ingestor.on_hook(
            {
                "hook_name": "UserPromptSubmit",
                "harness": "cc",
                "session_id": "cc:m2b",
                "turn": 1,
                "ts": "2026-08-15T10:00:00+08:00",
                "raw": "绝密原始片段 SECRET_RAW_DO_NOT_LEAK 八月动过导出链路，当时卡在时区，没说要不要回补",
            }
        )
        nid = self.curator.upsert_node(
            ev_id, kind="thread", entity="导出链路", title="导出链路", gist="八月导出链路卡在时区"
        )
        self.curator.add_open_loop(nid, ev_id, "没说要不要回补", "是否回补尚未确认", now=self.now)

        hit = Hit(
            snippet="绝密原始片段 SECRET_RAW_DO_NOT_LEAK 八月动过导出链路",
            anchor_id=nid,
            ev_ids=[ev_id],
            ts="2026-08-15T10:00:00+08:00",
            confidence=0.85,
            tokens=20,
        )
        facts = project_factset(self.db, hit, relative_time="八月")
        prompt = build_narrator_prompt(facts)
        self.assertNotIn("SECRET_RAW_DO_NOT_LEAK", prompt)
        self.assertIn("导出链路", prompt)
        self.assertIn("八月", prompt)

        # Simulate a hallucinating narrator failing 3 times in a row -> locks template + emits narrative_fallback audit
        calls = 0

        def bad_llm(_prompt: str) -> str:
            nonlocal calls
            calls += 1
            return "九月我们动过导出链路，用了 Kafka 重试 99 次。"

        for i in range(3):
            res = self.renderer.narrate_hit(hit, bad_llm, relative_time="八月", now=self.now)
            self.assertTrue(res["fallback"])
            self.assertIn("我记得你说过", res["text"])
            self.assertLess(res["confidence"], hit.confidence)

        # 4th call must NOT invoke LLM at all (locked to fixed template after 3 consecutive failures!)
        res4 = self.renderer.narrate_hit(hit, bad_llm, relative_time="八月", now=self.now)
        self.assertEqual(calls, 3, "4th call must bypass LLM once anchor is locked after 3 failures")
        self.assertTrue(res4["locked_template"])

        audits = [
            json.loads(r["meta"])
            for r in self.db.execute("SELECT meta FROM event_log WHERE kind = 'audit'").fetchall()
        ]
        self.assertTrue(
            any(a.get("action") == "narrative_fallback" and a.get("anchor_id") == nid for a in audits)
        )

    def test_chinese_arabic_relative_time_equivalence(self) -> None:
        """Relative time expressions like '3天前' and '三天前' are equivalent; wrong counts still fail."""
        facts = [
            Fact(fact_id="f1", kind="entity", text="导出链路", ev_id="e1", anchor_id="n1"),
            Fact(fact_id="f2", kind="time", text="3天前", ev_id="e1", anchor_id="n1"),
            Fact(fact_id="f3", kind="predicate", text="卡在时区", ev_id="e1", anchor_id="n1"),
            Fact(fact_id="f4", kind="open_loop", text="是否回补", ev_id="e1", anchor_id="n1", aliases=("要不要回补",)),
        ]

        ok = verify_narrative(
            "三天前我们动过导出链路，当时卡在时区，还没说要不要回补。",
            facts,
            relative_time="3天前",
        )
        self.assertTrue(ok.passed, f"expected '三天前' == '3天前' to pass, got {ok}")
        self.assertTrue(ok.time_consistent)
        self.assertEqual(ok.out_of_bounds_tokens, [])

        wrong = verify_narrative(
            "四天前我们动过导出链路，当时卡在时区，还没说要不要回补。",
            facts,
            relative_time="3天前",
        )
        self.assertFalse(wrong.passed)
        self.assertFalse(wrong.time_consistent)

        facts_hr = [
            Fact(fact_id="f1", kind="entity", text="导出链路", ev_id="e1", anchor_id="n1"),
            Fact(fact_id="f2", kind="time", text="2小时前", ev_id="e1", anchor_id="n1"),
            Fact(fact_id="f3", kind="open_loop", text="补测时区", ev_id="e1", anchor_id="n1"),
        ]
        ok_hr = verify_narrative(
            "两小时前动过导出链路，目前还差补测时区。",
            facts_hr,
            relative_time="2小时前",
        )
        self.assertTrue(ok_hr.passed, f"expected '两小时前' == '2小时前' to pass, got {ok_hr}")


if __name__ == "__main__":
    unittest.main()
