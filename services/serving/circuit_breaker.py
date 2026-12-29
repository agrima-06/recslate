"""Circuit breaker protecting the serving path from cascading Stage-2 ranker faults."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
import time

STATE_CLOSED = "closed"
STATE_OPEN = "open"
STATE_HALF_OPEN = "half_open"


@dataclass(frozen=True)
class CircuitBreakerSnapshot:
    state: str
    consecutive_failures: int
    failure_threshold: int
    recovery_timeout_seconds: float
    total_trips: int
    total_short_circuits: int


class CircuitBreaker:
    """Tracks consecutive Stage-2 failures/timeouts and trips cleanly with cooldown."""

    def __init__(
        self,
        *,
        failure_threshold: int = 3,
        recovery_timeout_seconds: float = 30.0,
        clock: Callable[[], float] | None = None,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        if recovery_timeout_seconds < 0:
            raise ValueError("recovery_timeout_seconds must be >= 0")

        self.failure_threshold = failure_threshold
        self.recovery_timeout_seconds = float(recovery_timeout_seconds)
        self._clock = clock or time.monotonic

        self._state = STATE_CLOSED
        self._consecutive_failures = 0
        self._opened_at: float | None = None
        self.total_trips = 0
        self.total_short_circuits = 0

    @property
    def state(self) -> str:
        if self._state == STATE_OPEN and self._opened_at is not None:
            if (self._clock() - self._opened_at) >= self.recovery_timeout_seconds:
                self._state = STATE_HALF_OPEN
        return self._state

    def allow_request(self) -> bool:
        current = self.state
        if current == STATE_OPEN:
            self.total_short_circuits += 1
            return False
        return True

    def record_success(self) -> None:
        self._consecutive_failures = 0
        self._opened_at = None
        self._state = STATE_CLOSED

    def record_failure(self) -> None:
        self._consecutive_failures += 1
        if self._state == STATE_HALF_OPEN or self._consecutive_failures >= self.failure_threshold:
            if self._state != STATE_OPEN:
                self.total_trips += 1
            self._state = STATE_OPEN
            self._opened_at = self._clock()

    def reset(self) -> None:
        self._state = STATE_CLOSED
        self._consecutive_failures = 0
        self._opened_at = None

    def snapshot(self) -> CircuitBreakerSnapshot:
        return CircuitBreakerSnapshot(
            state=self.state,
            consecutive_failures=self._consecutive_failures,
            failure_threshold=self.failure_threshold,
            recovery_timeout_seconds=self.recovery_timeout_seconds,
            total_trips=self.total_trips,
            total_short_circuits=self.total_short_circuits,
        )
