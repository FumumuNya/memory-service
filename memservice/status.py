"""CLI status & setup helper for memory-service plugin (/memory-setup & /memory-status)."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from memservice.daemon_client import daemon_request, ensure_daemon_running, probe_health
from memservice.runtime_config import load_or_init_config
from memservice.schema import init_db


def cmd_setup(args: argparse.Namespace) -> int:
    cfg = load_or_init_config(home_dir=args.home, port=args.port, db_path=args.db)
    conn = init_db(cfg["db_path"])
    conn.close()
    print(f"[1/3] Initialized DB: {cfg['db_path']}")
    print(f"      Config & token: {cfg['config_path']} (port={cfg['port']})")

    if not args.skip_model:
        from memservice.embeddings import warmup_embedder

        ms = warmup_embedder()
        print(f"[2/3] Model BAAI/bge-small-zh-v1.5 ready (warmup={ms:.1f}ms)")
    else:
        print("[2/3] Model download/warmup skipped (--skip-model)")

    if not args.no_start:
        ok, status, cfg = ensure_daemon_running(cfg, no_warmup=args.skip_model)
        print(f"[3/3] Daemon status: {'OK' if ok else 'FAILED'} ({status}) at http://{cfg['host']}:{cfg['port']}")
        if not ok:
            return 1
    else:
        print("[3/3] Daemon start skipped (--no-start)")

    print(f"\nExport token for HTTP hooks (or set in shell profile):\n  MEMSERVICE_TOKEN={cfg['token']}")
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    cfg = load_or_init_config(home_dir=args.home, port=args.port, db_path=args.db)
    health = probe_health(str(cfg["host"]), int(cfg["port"]), timeout=1.0)
    if health is None and not args.no_start:
        ensure_daemon_running(cfg)
        health = probe_health(str(cfg["host"]), int(cfg["port"]), timeout=1.0)

    if health is not None:
        code, data = daemon_request("GET", "/status", config=cfg, auto_start=False, timeout=5.0)
        if code == 200:
            if args.json:
                print(json.dumps(data, ensure_ascii=False, indent=2))
                return 0
            print(f"Daemon : ONLINE (http://{cfg['host']}:{cfg['port']})")
            print(f"DB     : {data.get('db_path')}")
            print(f"Events : {data.get('events')} (visible={data.get('visible_events')}, vec={data.get('event_vectors')})")
            print(f"Nodes  : active={data.get('active_nodes')}, sunk={data.get('sunk_nodes')}")
            print(f"Claims : total={data.get('claims')} (live={data.get('live_claims')}, conflict_shadow={data.get('conflict_shadow')})")
            print(f"Loops  : {json.dumps(data.get('open_loops_by_state', {}), ensure_ascii=False)}")
            print(f"Jobs   : {json.dumps(data.get('jobs_by_status', {}), ensure_ascii=False)}")
            print(f"Recent probes ({len(data.get('recent_probes', []))}):")
            for p in data.get("recent_probes", []):
                print(f"  - [{p['created_ts']}] ({p['probe_mode']}, responded={p['responded']}): {p['rendered']}")
            return 0

    print(f"Daemon : OFFLINE (http://{cfg['host']}:{cfg['port']})")
    return 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Memory Service setup & status CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_setup = sub.add_parser("setup", help="Initialize ~/.memory-service DB, download model, start daemon")
    p_setup.add_argument("--home", default=None)
    p_setup.add_argument("--port", type=int, default=None)
    p_setup.add_argument("--db", default=None)
    p_setup.add_argument("--skip-model", action="store_true")
    p_setup.add_argument("--no-start", action="store_true")

    p_stat = sub.add_parser("status", help="Print events / nodes / claims / recent probes")
    p_stat.add_argument("--home", default=None)
    p_stat.add_argument("--port", type=int, default=None)
    p_stat.add_argument("--db", default=None)
    p_stat.add_argument("--no-start", action="store_true")
    p_stat.add_argument("--json", action="store_true")

    args = parser.parse_args()
    if args.cmd == "setup":
        return cmd_setup(args)
    return cmd_status(args)


if __name__ == "__main__":
    raise SystemExit(main())
