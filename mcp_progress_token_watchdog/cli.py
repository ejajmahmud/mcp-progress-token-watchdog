"""CLI entrypoint for mcp-progress-token-watchdog."""
import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from .core import ProgressWatchdog, WatchdogError, WatchdogPolicy


def _run_demo() -> Dict[str, Any]:
    dog = ProgressWatchdog(WatchdogPolicy(heartbeat_timeout_s=10.0, max_duration_s=60.0))
    events = [
        {"ts": 100.0, "params": {"progressToken": "job-ok", "progress": 20, "total": 100, "message": "Fetch"}},
        {"ts": 102.0, "params": {"progressToken": "job-ok", "progress": 100, "total": 100, "message": "Done"}},
        {"ts": 100.0, "params": {"progressToken": "job-regress", "progress": 50, "total": 100}},
        {"ts": 101.0, "params": {"progressToken": "job-regress", "progress": 30, "total": 100}},
        {"ts": 100.0, "params": {"progressToken": "job-stall", "progress": 10, "total": 100}},
    ]
    for ev in events:
        dog.ingest(ev["params"], now=ev["ts"])
    dog.sweep_stalls(now=115.0)
    return {"demo": True, "summary": dog.summary()}


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="mcp-progress-token-watchdog", description="Monitor MCP notifications/progress streams.")
    parser.add_argument("--demo", action="store_true", help="Run built-in progress watchdog demo")
    parser.add_argument("--input", type=str, help="Path to JSON file containing list of {ts, params} events")
    parser.add_argument("--heartbeat-timeout", type=float, default=15.0, help="Heartbeat timeout in seconds")
    parser.add_argument("--sweep-at", type=float, default=None, help="Optional Unix timestamp to run stall sweep")
    args = parser.parse_args(argv)

    if args.demo:
        print(json.dumps(_run_demo(), indent=2))
        return 0

    if not args.input:
        parser.error("Provide --input <events.json> or --demo")

    try:
        events = json.loads(Path(args.input).read_text(encoding="utf-8"))
        dog = ProgressWatchdog(WatchdogPolicy(heartbeat_timeout_s=args.heartbeat_timeout))
        last_ts = 0.0
        for item in events:
            ts = float(item.get("ts", last_ts + 1.0))
            last_ts = ts
            dog.ingest(item["params"], now=ts)
        dog.sweep_stalls(now=args.sweep_at if args.sweep_at is not None else last_ts)
    except (OSError, KeyError, TypeError, json.JSONDecodeError, WatchdogError) as exc:
        print(json.dumps({"error": str(exc)}, indent=2), file=sys.stderr)
        return 1

    summary = dog.summary()
    print(json.dumps(summary, indent=2))
    has_bad = summary["status_counts"]["stalled"] > 0 or summary["status_counts"]["violated"] > 0
    return 1 if has_bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
