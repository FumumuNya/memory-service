"""Client-side daemon health probe, file-locked detached auto-start, and authenticated HTTP helper.

Kept strictly outside daemon.py / ingest.py so M0 stays F1-pure.
"""

from __future__ import annotations

import contextlib
import http.client
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Iterator

from memservice.runtime_config import load_or_init_config


@contextlib.contextmanager
def _exclusive_file_lock(lock_path: Path) -> Iterator[None]:
    """Cross-platform OS file lock preventing concurrent daemon double-spawn."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fp = open(lock_path, "a+b")
    try:
        fp.seek(0)
        if fp.read(1) == b"":
            fp.write(b"0")
            fp.flush()
        fp.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(fp.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(fp.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fp.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(fp.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(fp.fileno(), fcntl.LOCK_UN)
    finally:
        fp.close()


def probe_health(host: str, port: int, *, timeout: float = 0.5) -> dict[str, Any] | None:
    """Return parsed /health JSON if daemon is alive, else None."""
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        conn.request("GET", "/health")
        resp = conn.getresponse()
        body = resp.read()
        if resp.status == 200:
            return json.loads(body.decode("utf-8"))
        return None
    except Exception:
        return None
    finally:
        conn.close()


def ensure_daemon_running(
    config: dict[str, Any] | None = None,
    *,
    home_dir: str | Path | None = None,
    startup_timeout: float = 12.0,
    no_warmup: bool = False,
) -> tuple[bool, str, dict[str, Any]]:
    """Probe /health; if unreachable, acquire file lock and spawn detached daemon once."""
    cfg = config or load_or_init_config(home_dir=home_dir)
    host = str(cfg["host"])
    port = int(cfg["port"])

    if probe_health(host, port, timeout=0.4) is not None:
        return True, "already_running", cfg

    lock_path = Path(cfg["lock_path"])
    log_path = Path(cfg["log_path"])
    log_path.parent.mkdir(parents=True, exist_ok=True)

    with _exclusive_file_lock(lock_path):
        # Double-checked locking: another concurrent hook/MCP process may have started it
        if probe_health(host, port, timeout=0.4) is not None:
            return True, "started_by_peer", cfg

        cmd = [
            sys.executable,
            "-m",
            "memservice.daemon",
            "--db",
            str(cfg["db_path"]),
            "--host",
            host,
            "--port",
            str(port),
            "--config",
            str(cfg["config_path"]),
        ]
        if no_warmup or os.environ.get("MEMSERVICE_NO_WARMUP") == "1":
            cmd.append("--no-warmup")

        env = dict(os.environ)
        env["MEMSERVICE_HOME"] = str(cfg["home_dir"])
        env["MEMSERVICE_CONFIG"] = str(cfg["config_path"])
        env["MEMSERVICE_TOKEN"] = str(cfg["token"])
        if cfg.get("conflict_shadow_only"):
            env.setdefault("MEMSERVICE_CONFLICT_SHADOW_ONLY", "1")

        popen_kwargs: dict[str, Any] = {
            "stdin": subprocess.DEVNULL,
            "env": env,
            "close_fds": True,
        }
        if os.name == "nt":
            DETACHED_PROCESS = 0x00000008
            CREATE_NEW_PROCESS_GROUP = 0x00000200
            CREATE_NO_WINDOW = 0x08000000
            popen_kwargs["creationflags"] = DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW
        else:
            popen_kwargs["start_new_session"] = True

        with open(log_path, "ab") as log_fp:
            popen_kwargs["stdout"] = log_fp
            popen_kwargs["stderr"] = log_fp
            subprocess.Popen(cmd, **popen_kwargs)

        deadline = time.monotonic() + startup_timeout
        while time.monotonic() < deadline:
            if probe_health(host, port, timeout=0.4) is not None:
                return True, "started", cfg
            time.sleep(0.15)

        return False, f"daemon did not become healthy on {host}:{port} within {startup_timeout}s", cfg


def daemon_request(
    method: str,
    path: str,
    *,
    config: dict[str, Any] | None = None,
    body: dict[str, Any] | bytes | None = None,
    timeout: float = 10.0,
    auto_start: bool = True,
) -> tuple[int, dict[str, Any]]:
    """Send an authenticated HTTP request to the local daemon (auto-starting if requested)."""
    cfg = config or load_or_init_config()
    if auto_start:
        ok, reason, cfg = ensure_daemon_running(cfg)
        if not ok:
            raise ConnectionError(reason)

    host = str(cfg["host"])
    port = int(cfg["port"])
    token = str(cfg.get("token") or "")

    headers: dict[str, str] = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"

    raw_bytes: bytes | None = None
    if isinstance(body, bytes):
        raw_bytes = body
    elif isinstance(body, dict):
        raw_bytes = json.dumps(body, ensure_ascii=False).encode("utf-8")

    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        conn.request(method, path, body=raw_bytes, headers=headers)
        resp = conn.getresponse()
        raw = resp.read()
        try:
            parsed = json.loads(raw.decode("utf-8")) if raw else {}
        except json.JSONDecodeError:
            parsed = {"raw": raw.decode("utf-8", errors="replace")}
        return resp.status, parsed
    finally:
        conn.close()
