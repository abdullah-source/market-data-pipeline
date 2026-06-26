"""Consumers: coroutines that drain a subscription and compute analytics.

A consumer is intentionally tiny. It owns one RollingAnalytics per symbol it
cares about and loops forever pulling ticks off its private queue. The hub has
already done the routing and backpressure, so the consumer's only job is: take a
tick, fold it into the right window, emit a snapshot, optionally hand that
snapshot to a callback (the dashboard logs through this).

Keeping the analytics object per-consumer (rather than shared/global) means two
consumers can watch the same symbol with different window sizes without
interfering, and there is no shared mutable state to lock.
"""

from __future__ import annotations

import asyncio
from typing import Awaitable, Callable

from .analytics import RollingAnalytics
from .hub import Subscription
from .models import Analytics, Tick

# A sink is any callback the consumer pushes finished snapshots to. It may be a
# plain function or a coroutine function; we support both. Returning None keeps
# the contract dead simple.
Sink = Callable[[Analytics], None] | Callable[[Analytics], Awaitable[None]]


class AnalyticsConsumer:
    """Drains a subscription and maintains rolling analytics per symbol."""

    def __init__(
        self,
        subscription: Subscription,
        window: int = 50,
        sigma_threshold: float = 3.0,
        sink: Sink | None = None,
        work_delay: float = 0.0,
    ) -> None:
        self.sub = subscription
        self.window = window
        self.sigma_threshold = sigma_threshold
        self.sink = sink
        # `work_delay` simulates a slow consumer (heavy analytics, a downstream
        # write, GC pauses). It is what the backpressure tests use to force a
        # queue to fill. In production this is just however long real work takes.
        self.work_delay = work_delay
        self._analytics: dict[str, RollingAnalytics] = {}
        self._processed = 0
        self.latest: dict[str, Analytics] = {}

    @property
    def processed(self) -> int:
        return self._processed

    def _analytics_for(self, symbol: str) -> RollingAnalytics:
        ra = self._analytics.get(symbol)
        if ra is None:
            ra = RollingAnalytics(symbol, self.window, self.sigma_threshold)
            self._analytics[symbol] = ra
        return ra

    async def handle(self, tick: Tick) -> Analytics:
        """Process exactly one tick and return its analytics snapshot.

        Exposed separately from `run` so tests can drive a single tick through a
        consumer without spinning up the whole event loop.
        """
        snapshot = self._analytics_for(tick.symbol).update(tick)
        self._processed += 1
        self.latest[tick.symbol] = snapshot

        if self.work_delay:
            await asyncio.sleep(self.work_delay)

        if self.sink is not None:
            result = self.sink(snapshot)
            if asyncio.iscoroutine(result):
                await result
        return snapshot

    async def run(self) -> None:
        """Loop forever pulling ticks off the queue. Cancel the task to stop."""
        try:
            while True:
                tick = await self.sub.queue.get()
                await self.handle(tick)
        except asyncio.CancelledError:
            # Graceful shutdown: drain whatever is already queued so we do not
            # silently discard ticks that were delivered before cancellation.
            while not self.sub.queue.empty():
                await self.handle(self.sub.queue.get_nowait())
            raise
