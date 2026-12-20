"""Command-hook bridge for Claude Code SessionStart & PreCompact (20-M0-INGEST.md §2).

Reads Claude Code hook JSON from stdin, ensures the local daemon is running
(auto-starting detached under an OS file lock if unreachable), attaches the random
auth token from ~/.memory-service/config.json, and forwards the payload to /ingest.

- For PreCompact: exits with code 2 on delivery failure to BLOCK compaction (20 §2).
- For SessionStart (or other command hooks): exits with code 0 after forwarding.
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any


def _load_config_and_ensure_daemon() -> tuple[str, str]:
    """Return (ingest_url, token), auto-starting the local daemon if unreachable."""
    explicit_url = os.environ.get("MEMSERVICE_INGEST_URL")
    explicit_token = os.environ.get("MEMSERVICE_TOKEN", "")
    if explicit_url and os.environ.get("MEMSERVICE_NO_AUTOSTART") == "1":
        return explicit_url, explicit_token

    try:
        from memservice.daemon_client import ensure_daemon_running
        from memservice.runtime_config import load_or_init_config

        cfg = load_or_init_config()
        if explicit_url:
            return explicit_url, explicit_token or str(cfg.get("token") or "")
        ok, _reason, cfg = ensure_daemon_running(cfg)
        url = f"http://{cfg['host']}:{cfg['port']}/ingest"
        token = explicit_token or str(cfg.get("token") or "")
        if not ok:
            return url, token
        return url, token
    except Exception:
        return explicit_url or "http://127.0.0.1:7717/ingest", explicit_token


def main() -> int:
    timeout = float(os.environ.get("MEMSERVICE_HOOK_TIMEOUT", "3.0"))

    raw_stdin = sys.stdin.read()
    if not raw_stdin.strip():
        return 0

    try:
        payload = json.loads(raw_stdin)
    except json.JSONDecodeError as exc:
        print(f"cc_hook_bridge: invalid JSON on stdin: {exc}", file=sys.stderr)
        return 0

    hook_event = payload.get("hook_event_name", "") if isinstance(payload, dict) else ""
    url, token = _load_config_and_ensure_daemon()

    headers: dict[str, str] = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"

    req = urllib.request.Request(
        url,
        data=raw_stdin.encode("utf-8"),
        headers=headers,
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if 200 <= resp.status < 300:
                print("{}")
                return 0
            err = f"daemon returned HTTP {resp.status}"
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        err = str(exc)

    print(f"cc_hook_bridge: failed to persist {hook_event} to {url}: {err}", file=sys.stderr)
    if hook_event == "PreCompact":
        # 20 §2: PreCompact supports exit 2 to block compaction when persistence fails.
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
