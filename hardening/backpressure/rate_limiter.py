"""Rate limiting and load shedding for event consumers.

Provides token-bucket rate limiting and priority-based load shedding to
protect downstream systems from burst traffic.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from fooddash.domain import DomainEvent


# ---------------------------------------------------------------------------
# Token Bucket Rate Limiter
# ---------------------------------------------------------------------------


class TokenBucketRateLimiter:
    """Classic token-bucket algorithm for rate limiting.

    Tokens are added at *rate* tokens/second, up to a maximum of *burst*.
    Each ``acquire()`` consumes one token, blocking if none are available.
    ``try_acquire()`` is the non-blocking variant.
    """

    def __init__(self, rate: float, burst: int | None = None):
        self._rate = rate                       # tokens per second
        self._burst = burst if burst is not None else int(rate)
        self._tokens = float(self._burst)       # start full
        self._last_refill = time.monotonic()
        self._lock = asyncio.Lock()

    def _refill(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_refill
        self._tokens = min(self._burst, self._tokens + elapsed * self._rate)
        self._last_refill = now

    async def acquire(self) -> None:
        """Wait until a token is available, then consume it."""
        while True:
            async with self._lock:
                self._refill()
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return
            # Sleep just long enough for ~1 token to appear
            await asyncio.sleep(1.0 / self._rate)

    def try_acquire(self) -> bool:
        """Try to consume a token without blocking. Returns True on success."""
        self._refill()
        if self._tokens >= 1.0:
            self._tokens -= 1.0
            return True
        return False


# ---------------------------------------------------------------------------
# Rate-Limited Consumer
# ---------------------------------------------------------------------------

@dataclass
class ConsumerMetrics:
    events_accepted: int = 0
    events_throttled: int = 0


class RateLimitedConsumer:
    """Wraps any async consumer function with token-bucket rate limiting.

    The consumer is invoked only after a token is acquired, ensuring the
    downstream processing rate never exceeds the configured limit.
    """

    def __init__(
        self,
        handler: Callable[[DomainEvent], Awaitable[None]],
        rate_limiter: TokenBucketRateLimiter,
    ):
        self._handler = handler
        self._limiter = rate_limiter
        self.metrics = ConsumerMetrics()

    async def process(self, event: DomainEvent) -> None:
        """Rate-limit, then invoke the handler."""
        await self._limiter.acquire()
        self.metrics.events_accepted += 1
        await self._handler(event)

    def try_process_sync_check(self, event: DomainEvent) -> bool:
        """Check if processing would be allowed right now (non-blocking).

        Does NOT actually process; use for metric tracking only.
        """
        if self._limiter.try_acquire():
            self.metrics.events_accepted += 1
            return True
        self.metrics.events_throttled += 1
        return False


# ---------------------------------------------------------------------------
# Load Shedder
# ---------------------------------------------------------------------------

@dataclass
class LoadShedderMetrics:
    events_shed: int = 0
    events_processed: int = 0


class LoadShedder:
    """Priority-based load shedder.

    When the current queue depth exceeds *threshold*, events whose priority
    (as determined by *priority_fn*) is 0 (low) are dropped. High-priority
    events (priority >= 1) are always processed.

    *priority_fn* receives a DomainEvent and returns an int:
        0 = low priority (sheddable)
        1 = high priority (always processed)
    """

    def __init__(
        self,
        priority_fn: Callable[[DomainEvent], int],
        threshold: int,
        handler: Callable[[DomainEvent], Awaitable[None]],
    ):
        self._priority_fn = priority_fn
        self._threshold = threshold
        self._handler = handler
        self.metrics = LoadShedderMetrics()

    async def process(self, event: DomainEvent, current_queue_depth: int) -> bool:
        """Process an event, shedding low-priority ones when overloaded.

        Returns True if the event was processed, False if shed.
        """
        priority = self._priority_fn(event)

        if current_queue_depth > self._threshold and priority == 0:
            self.metrics.events_shed += 1
            return False

        self.metrics.events_processed += 1
        await self._handler(event)
        return True
