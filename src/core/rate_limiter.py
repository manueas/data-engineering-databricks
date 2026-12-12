"""Thread-safe rate limiter for outbound API requests."""

from __future__ import annotations

import time
from collections.abc import Callable
from threading import Lock


class RateLimiter:
    """Thread-safe token-spacing rate limiter that sleeps outside the lock."""

    def __init__(
        self,
        calls_per_minute: int,
        *,
        time_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if calls_per_minute <= 0:
            raise ValueError("calls_per_minute must be > 0")
        self._interval = 60.0 / float(calls_per_minute)
        self._time_fn = time_fn
        self._sleep_fn = sleep_fn
        self._lock = Lock()
        self._next_allowed_at = 0.0

    def acquire(self) -> float:
        """Reserve the next request slot and sleep outside the lock if needed."""
        with self._lock:
            now = self._time_fn()
            scheduled = max(now, self._next_allowed_at)
            wait_seconds = max(0.0, scheduled - now)
            self._next_allowed_at = scheduled + self._interval

        if wait_seconds > 0:
            self._sleep_fn(wait_seconds)
        return wait_seconds

    def throttle(self, cooldown_seconds: float) -> None:
        """Push the next allowed slot forward after an HTTP 429 rate-limit signal."""
        if cooldown_seconds <= 0:
            return
        with self._lock:
            now = self._time_fn()
            self._next_allowed_at = max(self._next_allowed_at, now + cooldown_seconds)
