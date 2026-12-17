"""Unit tests for mcp-progress-token-watchdog."""
import io
import json
import math
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from mcp_progress_token_watchdog import ProgressWatchdog, WatchdogError, WatchdogPolicy
from mcp_progress_token_watchdog.cli import main as cli_main


class TestMcpProgressTokenWatchdog(unittest.TestCase):
    def test_happy_path_and_eta(self) -> None:
        dog = ProgressWatchdog()
        dog.ingest({"progressToken": "t1", "progress": 25, "total": 100}, now=10.0)
        state, alerts = dog.ingest({"progressToken": "t1", "progress": 50, "total": 100}, now=15.0)
        self.assertEqual(alerts, [])
        self.assertEqual(state.status, "active")
        self.assertAlmostEqual(state.eta_seconds(), 10.0, places=2)
        done_state, _ = dog.ingest({"progressToken": "t1", "progress": 100, "total": 100}, now=25.0)
        self.assertEqual(done_state.status, "completed")

    def test_detects_non_monotonic_and_total_mutation(self) -> None:
        dog = ProgressWatchdog()
        dog.ingest({"progressToken": 42, "progress": 60, "total": 100}, now=1.0)
        state, alerts = dog.ingest({"progressToken": 42, "progress": 40, "total": 200}, now=2.0)
        codes = {a.code for a in alerts}
        self.assertIn("NON_MONOTONIC_PROGRESS", codes)
        self.assertIn("TOTAL_MUTATED_MID_STREAM", codes)
        self.assertEqual(state.status, "violated")

    def test_detects_token_reuse_after_completion(self) -> None:
        dog = ProgressWatchdog()
        dog.ingest({"progressToken": "done-tok", "progress": 10, "total": 10}, now=1.0)
        state, alerts = dog.ingest({"progressToken": "done-tok", "progress": 10, "total": 10}, now=2.0)
        self.assertEqual(alerts[0].code, "TOKEN_REUSED_AFTER_COMPLETION")
        self.assertEqual(state.status, "violated")

    def test_sweep_stalls_heartbeat_and_max_duration(self) -> None:
        dog = ProgressWatchdog(WatchdogPolicy(heartbeat_timeout_s=5.0, max_duration_s=12.0))
        dog.ingest({"progressToken": "s1", "progress": 10, "total": 100}, now=0.0)
        dog.ingest({"progressToken": "s2", "progress": 10, "total": 100}, now=0.0)
        dog.ingest({"progressToken": "s2", "progress": 20, "total": 100}, now=4.0)
        dog.ingest({"progressToken": "s2", "progress": 30, "total": 100}, now=8.0)
        dog.ingest({"progressToken": "s2", "progress": 40, "total": 100}, now=11.0)
        alerts = dog.sweep_stalls(now=13.0)
        codes_by_tok = {a.token: a.code for a in alerts}
        self.assertEqual(codes_by_tok["s1"], "HEARTBEAT_TIMEOUT")
        self.assertEqual(codes_by_tok["s2"], "MAX_DURATION_EXCEEDED")

    def test_rejects_nan_and_invalid_tokens(self) -> None:
        dog = ProgressWatchdog()
        with self.assertRaises(WatchdogError):
            dog.ingest({"progressToken": True, "progress": 1}, now=1.0)
        with self.assertRaises(WatchdogError):
            dog.ingest({"progressToken": "t", "progress": math.nan}, now=1.0)

    def test_cli_demo_and_input(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli_main(["--demo"])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["summary"]["status_counts"]["completed"], 1)
        self.assertEqual(data["summary"]["status_counts"]["stalled"], 1)

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "events.json"
            p.write_text(json.dumps([
                {"ts": 1, "params": {"progressToken": "a", "progress": 5, "total": 10}},
                {"ts": 2, "params": {"progressToken": "a", "progress": 10, "total": 10}},
            ]), encoding="utf-8")
            out = io.StringIO()
            with redirect_stdout(out):
                rc2 = cli_main(["--input", str(p)])
            self.assertEqual(rc2, 0)
            self.assertEqual(json.loads(out.getvalue())["status_counts"]["completed"], 1)
