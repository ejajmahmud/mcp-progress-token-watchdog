"""MCP Progress Token Watchdog: monitors notifications/progress streams for stalls and violations."""
from .core import (
    ProgressStreamState,
    ProgressWatchdog,
    WatchdogAlert,
    WatchdogError,
    WatchdogPolicy,
)

__version__ = "0.1.0"
__all__ = [
    "ProgressStreamState",
    "ProgressWatchdog",
    "WatchdogAlert",
    "WatchdogError",
    "WatchdogPolicy",
]
