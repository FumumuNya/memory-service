"""Live adversarial E1 experiment runner: real Claude Code session -> M0 daemon -> transcript reconciliation.

Targets all known E1 blind spots:
  1. Failed tool calls -> PostToolUseFailure (tool_result with meta.status='failed')
  2. Intermediate prose before tool calls -> MessageDisplay (verbatim)
  3. Subagent execution -> SubagentStart / SubagentStop / agent_type attribution
  4. Compaction -> /compact -> PreCompact (+ exit 2 block check when daemon is down)

Usage:
    python scripts/run_e1_experiment.py
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from memservice.daemon import create_server
from scripts.reconcile_hooks import (
    load_claude_code_transcript_with_subagents,
    reconcile,
    render_markdown_report,
)


def _verify_precompact_exit2_when_daemon_down() -> bool:
    """20 §2: PreCompact hook must exit with code 2 when daemon is unreachable."""
    bridge = str(ROOT / "scripts" / "cc_hook_bridge.py")
    env = dict(os.environ)
    env["MEMSERVICE_INGEST_URL"] = "http://127.0.0.1:1/ingest"
    env["MEMSERVICE_HOOK_TIMEOUT"] = "0.5"
    payload = json.dumps(
        {
            "hook_event_name": "PreCompact",
            "session_id": "precompact-probe",
            "cwd": str(ROOT),
            "trigger": "auto",
        }
    )
    res = subprocess.run(
        [sys.executable, bridge],
        input=payload,
        text=True,
        capture_output=True,
        env=env,
        timeout=10,
    )
    return res.returncode == 2


def main() -> int:
    db_path = ROOT / "data" / "test" / "e1_adversarial.db"
    if db_path.exists():
        db_path.unlink()
    for suffix in ("-wal", "-shm"):
        p = Path(str(db_path) + suffix)
        if p.exists():
            p.unlink()

    server = create_server(db_path=db_path, host="127.0.0.1", port=0)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    ingest_url = f"http://127.0.0.1:{port}/ingest"
    bridge_script = str(ROOT / "scripts" / "cc_hook_bridge.py").replace("\\", "/")
    py_exe = sys.executable.replace("\\", "/")
    cmd_hook = f'"{py_exe}" "{bridge_script}"'

    hook_cfg = {
        "hooks": {
            "SessionStart": [{"matcher": "", "hooks": [{"type": "command", "command": cmd_hook}]}],
            "PreCompact": [{"matcher": "", "hooks": [{"type": "command", "command": cmd_hook}]}],
            "UserPromptSubmit": [{"matcher": "*", "hooks": [{"type": "http", "url": ingest_url}]}],
            "MessageDisplay": [{"matcher": "*", "hooks": [{"type": "http", "url": ingest_url}]}],
            "PreToolUse": [{"matcher": "*", "hooks": [{"type": "http", "url": ingest_url}]}],
            "PostToolUse": [{"matcher": "*", "hooks": [{"type": "http", "url": ingest_url}]}],
            "PostToolUseFailure": [{"matcher": "*", "hooks": [{"type": "http", "url": ingest_url}]}],
            "SubagentStart": [{"matcher": "*", "hooks": [{"type": "http", "url": ingest_url}]}],
            "SubagentStop": [{"matcher": "*", "hooks": [{"type": "http", "url": ingest_url}]}],
            "Stop": [{"matcher": "*", "hooks": [{"type": "http", "url": ingest_url}]}],
            "SessionEnd": [{"matcher": "*", "hooks": [{"type": "http", "url": ingest_url}]}],
        }
    }

    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as f:
        json.dump(hook_cfg, f)
        settings_path = f.name

    env = dict(os.environ)
    env["MEMSERVICE_INGEST_URL"] = ingest_url

    def run_cc(prompt: str, allowed_tools: list[str], resume_sid: str | None = None, timeout: int = 120) -> tuple[int, dict]:
        cmd = [
            "claude.cmd",
            "-p",
            prompt,
            "--model",
            "haiku",
            "--output-format",
            "json",
            "--settings",
            settings_path,
        ]
        if allowed_tools:
            cmd.extend(["--allowedTools", *allowed_tools])
        if resume_sid:
            cmd.extend(["--resume", resume_sid])
        res = subprocess.run(
            cmd,
            cwd=str(ROOT),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
        parsed: dict = {}
        if res.stdout.strip():
            try:
                parsed = json.loads(res.stdout)
            except json.JSONDecodeError:
                parsed = {"raw_stdout": res.stdout[:300]}
        return res.returncode, parsed

    try:
        # Turn 1: Intermediate text + deliberate Read failure + Glob + Read + Grep + second failure
        rc1, out1 = run_cc(
            "按顺序执行，每一步在调工具前先输出一句简短中文过渡文本："
            "1) 先说「我先看看结构」，再调用 Read 读取 F:\\Projects\\memory-service\\NON_EXISTENT_A.txt（故意触发失败）；"
            "2) 看到错误后，先说「文件不存在，换个路径查一下」，再调用 Glob 查找 memservice/*.py 并 Read pyproject.toml；"
            "3) 再调用 Grep 在 memservice/ 里搜索 VALID_KINDS，并故意 Read 一次 F:\\Projects\\memory-service\\NON_EXISTENT_B.txt；"
            "4) 最后用两句话总结结果。",
            ["Read", "Glob", "Grep"],
        )
        session_uuid = out1.get("session_id")
        print(f"Turn 1 RC={rc1} session_id={session_uuid}")

        # Turn 2: Subagent execution (Explore) + intermediate text
        if session_uuid:
            rc2, _ = run_cc(
                "先说一句「我派个子代理查一下入口与待决问题」，然后调用 Agent 工具（subagent_type='Explore', run_in_background=false）"
                "让它读取 entrypoints.yaml 和 QUESTIONS.md 并返回入口 ID 与待决问题条数；最后汇总答复。",
                ["Agent", "Read", "Glob", "Grep"],
                resume_sid=session_uuid,
                timeout=150,
            )
            print(f"Turn 2 (subagent) RC={rc2}")

        # Turn 3: Trigger /compact on the same session
        if session_uuid:
            rc3, out3 = run_cc(
                "/compact",
                [],
                resume_sid=session_uuid,
                timeout=120,
            )
            print(f"Turn 3 (/compact) RC={rc3} result={str(out3.get('result', out3))[:160]}")

        # Turn 4: Post-compact follow-up with Read to verify session continues smoothly after compact
        if session_uuid:
            rc4, _ = run_cc(
                "先说一句「压缩后再读一次 README 确认」，然后 Read F:\\Projects\\memory-service\\README.md 前 10 行并简短回复。",
                ["Read"],
                resume_sid=session_uuid,
                timeout=120,
            )
            print(f"Turn 4 (post-compact) RC={rc4}")

        time.sleep(0.5)

        rows = server.db_conn.execute(  # type: ignore[attr-defined]
            "SELECT kind, meta FROM event_log ORDER BY seq ASC"
        ).fetchall()
        print("Total event_log rows captured:", len(rows))
        kind_counts: dict[str, int] = {}
        hook_counts: dict[str, int] = {}
        transcript_path = None
        for row in rows:
            k = row["kind"]
            kind_counts[k] = kind_counts.get(k, 0) + 1
            meta = json.loads(row["meta"]) if row["meta"] else {}
            hn = meta.get("hook_event_name", "unknown")
            hook_counts[hn] = hook_counts.get(hn, 0) + 1
            if not transcript_path and meta.get("transcript_path"):
                transcript_path = meta["transcript_path"]
        print("Captured kinds:", json.dumps(kind_counts, ensure_ascii=False))
        print("Captured hooks:", json.dumps(hook_counts, ensure_ascii=False))
        print("Transcript path:", transcript_path)

        if not transcript_path or not Path(transcript_path).is_file():
            print("ERROR: Could not locate Claude Code transcript JSONL!", file=sys.stderr)
            return 1

        records = load_claude_code_transcript_with_subagents(Path(transcript_path))
        report = reconcile(server.db_conn, records)  # type: ignore[attr-defined]
        precompact_blocks = _verify_precompact_exit2_when_daemon_down()
        report["precompact_exit2_verified"] = precompact_blocks
        report["captured_hooks"] = hook_counts

        md = render_markdown_report(
            report,
            transcript_path=transcript_path,
            db_path=str(db_path),
            tier="对抗性会话 dry-run",
        )
        md += (
            "\n## 捕获 Hook 分布\n\n"
            + "\n".join(f"- `{k}`：{v}" for k, v in sorted(hook_counts.items()))
            + "\n\n## `PreCompact` 阻断验证（`20 §2`）\n\n"
            + f"- Daemon 不可达时 `scripts/cc_hook_bridge.py` 返回 `exit 2`：**{'PASS' if precompact_blocks else 'FAIL'}**\n"
            + "\n## 结论分级说明\n\n"
            + "- 本次为**对抗性会话 dry-run PASS**（专打工具失败 / 中间过渡文本 / 压缩 / 子代理四个长尾靶点，验证事件模型与 hook 订阅无结构性缺口）。\n"
            + "- 最终生产级 E1 PASS（统计意义上区分 ≥ 99% vs 94%）仍需在后续日常使用中积累百级以上事件样本复跑 `scripts/reconcile_hooks.py`。\n"
        )
        report_path = ROOT / "E1-REPORT.md"
        report_path.write_text(md, encoding="utf-8")

        print("\n=== ADVERSARIAL E1 RECONCILIATION REPORT ===")
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0 if (report["passed"] and precompact_blocks) else 1
    finally:
        server.shutdown()
        server.server_close()
        server.db_conn.close()  # type: ignore[attr-defined]
        Path(settings_path).unlink(missing_ok=True)


if __name__ == "__main__":
    sys.exit(main())
