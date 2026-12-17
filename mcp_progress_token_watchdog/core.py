"""Core watchdog for MCP notifications/progress streams."""
import math
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple, Union


TokenKey = Union[str, int]


class WatchdogError(ValueError):
    """Raised when a notifications/progress event has an invalid progressToken."""


@dataclass(frozen=True)
class WatchdogPolicy:
    """Timeout and validation policy for MCP progress streams."""

    heartbeat_timeout_s: float = 15.0
    max_duration_s: float = 300.0
    ema_alpha: float = 0.4
    allow_total_change: bool = False
    allow_zero_delta_heartbeat: bool = True


@dataclass(frozen=True)
class WatchdogAlert:
    """Structured alert emitted for stream anomalies or timeouts."""

    code: str
    severity: str
    token: str
    timestamp: float
    message: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "code": self.code,
            "severity": self.severity,
            "token": self.token,
            "timestamp": self.timestamp,
            "message": self.message,
        }


@dataclass
class ProgressStreamState:
    """Live state of a tracked MCP progressToken stream."""

    token: str
    started_at: float
    last_seen_at: float
    last_progress: float
    total: Optional[float]
    status: str = "active"  # active | completed | stalled | violated
    updates: int = 0
    ema_rate_per_s: Optional[float] = None
    last_message: str = ""

    def eta_seconds(self) -> Optional[float]:
        if self.total is None or self.ema_rate_per_s is None or self.ema_rate_per_s <= 0:
            return None
        remaining = max(0.0, self.total - self.last_progress)
        return round(remaining / self.ema_rate_per_s, 3)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "token": self.token,
            "started_at": self.started_at,
            "last_seen_at": self.last_seen_at,
            "last_progress": self.last_progress,
            "total": self.total,
            "status": self.status,
            "updates": self.updates,
            "ema_rate_per_s": round(self.ema_rate_per_s, 4) if self.ema_rate_per_s is not None else None,
            "eta_seconds": self.eta_seconds(),
            "last_message": self.last_message,
        }


class ProgressWatchdog:
    """Monitors MCP notifications/progress events for regressions, bounds, and stalls."""

    def __init__(self, policy: Optional[WatchdogPolicy] = None) -> None:
        self.policy = policy or WatchdogPolicy()
        self._streams: Dict[str, ProgressStreamState] = {}
        self.alerts: List[WatchdogAlert] = []

    @staticmethod
    def _normalize_token(raw_token: Any) -> str:
        if isinstance(raw_token, bool) or raw_token is None or not isinstance(raw_token, (str, int)):
            raise WatchdogError("notifications/progress requires a string or integer progressToken")
        tok = str(raw_token).strip()
        if not tok:
            raise WatchdogError("progressToken cannot be empty")
        return tok

    def get_stream(self, token: TokenKey) -> Optional[ProgressStreamState]:
        return self._streams.get(str(token))

    def ingest(self, params: Dict[str, Any], now: Optional[float] = None) -> Tuple[ProgressStreamState, List[WatchdogAlert]]:
        """Ingest one notifications/progress params dict and return stream state + new alerts."""
        if not isinstance(params, dict):
            raise WatchdogError("Progress params must be a dict")

        ts = time.time() if now is None else float(now)
        tok = self._normalize_token(params.get("progressToken"))
        raw_prog = params.get("progress")
        raw_total = params.get("total")
        msg = str(params.get("message", ""))

        new_alerts: List[WatchdogAlert] = []
        if isinstance(raw_prog, bool) or not isinstance(raw_prog, (int, float)) or not math.isfinite(float(raw_prog)):
            raise WatchdogError(f"Invalid non-finite progress value '{raw_prog}' for token '{tok}'")
        prog = float(raw_prog)

        total: Optional[float] = None
        if raw_total is not None:
            if isinstance(raw_total, bool) or not isinstance(raw_total, (int, float)) or not math.isfinite(float(raw_total)):
                raise WatchdogError(f"Invalid non-finite total value '{raw_total}' for token '{tok}'")
            total = float(raw_total)

        state = self._streams.get(tok)
        if state is None:
            state = ProgressStreamState(
                token=tok,
                started_at=ts,
                last_seen_at=ts,
                last_progress=prog,
                total=total,
                updates=1,
                last_message=msg,
            )
            self._streams[tok] = state
            if prog < 0:
                alert = WatchdogAlert("NEGATIVE_PROGRESS", "high", tok, ts, f"Initial progress {prog} < 0")
                new_alerts.append(alert)
                state.status = "violated"
            if total is not None and (total <= 0 or prog > total):
                alert = WatchdogAlert("PROGRESS_EXCEEDS_TOTAL", "high", tok, ts, f"Progress {prog} exceeds total {total}")
                new_alerts.append(alert)
                state.status = "violated"
            elif total is not None and prog == total:
                state.status = "completed"
            self.alerts.extend(new_alerts)
            return state, new_alerts

        if state.status == "completed":
            alert = WatchdogAlert("TOKEN_REUSED_AFTER_COMPLETION", "high", tok, ts, f"Token '{tok}' received progress after completion")
            new_alerts.append(alert)
            state.status = "violated"

        if total is not None and state.total is not None and total != state.total and not self.policy.allow_total_change:
            alert = WatchdogAlert("TOTAL_MUTATED_MID_STREAM", "medium", tok, ts, f"Total changed from {state.total} to {total}")
            new_alerts.append(alert)
        elif total is not None and state.total is None:
            state.total = total

        effective_total = total if total is not None else state.total
        if prog < state.last_progress:
            alert = WatchdogAlert(
                "NON_MONOTONIC_PROGRESS",
                "high",
                tok,
                ts,
                f"Progress regressed from {state.last_progress} to {prog}",
            )
            new_alerts.append(alert)
            state.status = "violated"
        elif prog == state.last_progress and not self.policy.allow_zero_delta_heartbeat:
            alert = WatchdogAlert("ZERO_DELTA_HEARTBEAT", "low", tok, ts, f"Progress stalled at {prog}")
            new_alerts.append(alert)

        if effective_total is not None and prog > effective_total:
            alert = WatchdogAlert(
                "PROGRESS_EXCEEDS_TOTAL",
                "high",
                tok,
                ts,
                f"Progress {prog} exceeds total {effective_total}",
            )
            new_alerts.append(alert)
            state.status = "violated"

        dt = ts - state.last_seen_at
        dp = prog - state.last_progress
        if dt > 0 and dp > 0:
            inst_rate = dp / dt
            if state.ema_rate_per_s is None:
                state.ema_rate_per_s = inst_rate
            else:
                a = self.policy.ema_alpha
                state.ema_rate_per_s = a * inst_rate + (1.0 - a) * state.ema_rate_per_s

        state.last_progress = max(state.last_progress, prog)
        state.last_seen_at = ts
        state.updates += 1
        if msg:
            state.last_message = msg

        if state.status == "active" and effective_total is not None and prog >= effective_total:
            state.status = "completed"

        self.alerts.extend(new_alerts)
        return state, new_alerts

    def sweep_stalls(self, now: Optional[float] = None) -> List[WatchdogAlert]:
        """Scan active streams for heartbeat timeouts and max duration breaches."""
        ts = time.time() if now is None else float(now)
        emitted: List[WatchdogAlert] = []
        for state in self._streams.values():
            if state.status != "active":
                continue
            idle = ts - state.last_seen_at
            elapsed = ts - state.started_at
            if idle > self.policy.heartbeat_timeout_s:
                state.status = "stalled"
                emitted.append(
                    WatchdogAlert(
                        "HEARTBEAT_TIMEOUT",
                        "critical",
                        state.token,
                        ts,
                        f"Stream idle for {idle:.2f}s > {self.policy.heartbeat_timeout_s}s",
                    )
                )
            elif elapsed > self.policy.max_duration_s:
                state.status = "stalled"
                emitted.append(
                    WatchdogAlert(
                        "MAX_DURATION_EXCEEDED",
                        "critical",
                        state.token,
                        ts,
                        f"Stream duration {elapsed:.2f}s > {self.policy.max_duration_s}s",
                    )
                )
        self.alerts.extend(emitted)
        return emitted

    def summary(self) -> Dict[str, Any]:
        counts: Dict[str, int] = {"active": 0, "completed": 0, "stalled": 0, "violated": 0}
        for s in self._streams.values():
            counts[s.status] = counts.get(s.status, 0) + 1
        return {
            "total_streams": len(self._streams),
            "status_counts": counts,
            "total_alerts": len(self.alerts),
            "streams": [s.to_dict() for s in self._streams.values()],
            "alerts": [a.to_dict() for a in self.alerts],
        }
