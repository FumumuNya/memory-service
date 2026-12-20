"""Live 5-trial M2b Criterion A acceptance benchmark against local OpenAI-compatible LLM (40 §7).

Usage:
    python scripts/eval_narrate_m2b.py
    python scripts/eval_narrate_m2b.py --model gemini/gemini-3.8-flash --trials 5
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.narrative import (
    Fact,
    NARRATOR_SYSTEM_PROMPT,
    build_narrator_prompt,
    verify_narrative,
)


def call_openai_compat(
    user_prompt: str,
    *,
    base_url: str,
    api_key: str,
    model: str,
    temperature: float = 0.4,
) -> str:
    url = base_url.rstrip("/") + "/v1/chat/completions"
    payload = {
        "model": model,
        "temperature": temperature,
        "messages": [
            {"role": "system", "content": NARRATOR_SYSTEM_PROMPT},
            {"role": "user", "content": user_prompt},
        ],
    }
    req = urllib.request.Request(
        url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    return str(data["choices"][0]["message"]["content"]).strip()


def main() -> int:
    parser = argparse.ArgumentParser(description="Live M2b Criterion A 5-trial acceptance benchmark (40 §7)")
    parser.add_argument("--base-url", default=os.environ.get("MEMSERVICE_LLM_BASE_URL", "http://127.0.0.1:8000"))
    parser.add_argument("--api-key", default=os.environ.get("MEMSERVICE_LLM_API_KEY", ""))
    parser.add_argument("--model", default=os.environ.get("MEMSERVICE_NARRATOR_MODEL", "antigravity-bridge/gemini-3.8-flash"))
    parser.add_argument("--trials", type=int, default=5)
    args = parser.parse_args()

    # Fixed 40 §7 Criterion A fixture
    facts = [
        Fact(fact_id="f1", kind="entity", text="导出链路", ev_id="e1", anchor_id="n1"),
        Fact(fact_id="f2", kind="time", text="八月", ev_id="e1", anchor_id="n1"),
        Fact(fact_id="f3", kind="predicate", text="卡在时区", ev_id="e1", anchor_id="n1"),
        Fact(
            fact_id="f4",
            kind="open_loop",
            text="是否回补",
            ev_id="e1",
            anchor_id="n1",
            aliases=("没说要不要回补", "要不要回补"),
        ),
    ]
    prompt = build_narrator_prompt(facts)

    passed_count = 0
    results = []
    for i in range(1, args.trials + 1):
        sentence = call_openai_compat(
            prompt,
            base_url=args.base_url,
            api_key=args.api_key,
            model=args.model,
        )
        verdict = verify_narrative(sentence, facts, relative_time="八月")
        if verdict.passed:
            passed_count += 1
        results.append(
            {
                "trial": i,
                "passed": verdict.passed,
                "coverage": verdict.weighted_coverage,
                "open_loops_covered": verdict.open_loops_covered,
                "out_of_bounds": verdict.out_of_bounds_tokens,
                "time_consistent": verdict.time_consistent,
                "reasons": verdict.reasons,
                "sentence": sentence,
            }
        )

    dod_passed = passed_count >= 3
    report = {
        "model": args.model,
        "trials": args.trials,
        "passed_count": passed_count,
        "dod_threshold": "at least 3 / 5 (40 §7)",
        "dod_passed": dod_passed,
        "results": results,
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if dod_passed else 1


if __name__ == "__main__":
    sys.exit(main())
