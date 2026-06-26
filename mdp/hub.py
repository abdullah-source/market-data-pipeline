"""An async publish/subscribe hub with explicit backpressure.

WHY THIS EXISTS
---------------
Producers and consumers run at different speeds. A producer can emit ticks far
faster than a consumer can analyze them, especially if the consumer does heavy
work or stalls. If you naively hand every tick straight to every consumer you
get one of two failures:

  * unbounded memory growth (you buffer forever and eventually fall over), or
  * the fast producer being dragged down to the speed of the slowest consumer.

Backpressure is how a streaming system stays alive under load. Each subscriber
gets its own bounded `asyncio.Queue`. When that queue is full, a policy decides
what happens:

  * BLOCK       -> the publisher waits (awaits) until the slow consumer makes
                   room. Correct and lossless, but a slow consumer now throttles
                   the producer (and, transitively, every other consumer waiting
                   on the same publish call). Choose this when you cannot drop
                   data: order entry, billing, anything where every event counts.

  * DROP_OLDEST -> the publisher evicts the oldest queued item to make room for
                   the new one, and never waits. The producer stays fast; a slow
                   consumer simply sees gaps. Choose this for analytics and
                   dashboards, where the freshest data matters more than a
                   complete history. We make this the default because the whole
                   product here is *live* analytics.

This is the single most important design decision in the file, so it is a
first-class, configurable enum rather than a buried magic number.

WHY A QUEUE PER SUBSCRIBER
--------------------------
Fan-out with one shared queue would mean consumers steal ticks from each other
(work-queue semantics). We want broadcast semantics: every subscriber to a
symbol sees every tick for that symbol. A queue per subscriber also isolates
backpressure: one slow consumer fills only its own queue and cannot block or
starve a healthy one (under DROP_OLDEST), or only blocks publishes itself
(under BLOCK).
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from dataclasses import dataclass, field
from enum import Enum

from .models import Tick


class Backpressure(str, Enum):
    """What a full subscriber queue should do to the publisher."""

    BLOCK = "block"            # lossless: publisher awaits until there is room
    DROP_OLDEST = "drop_oldest"  # lossy but live: evict oldest, never wait


@dataclass
class Subscription:
    """A handle returned to a subscriber.

    Holds the subscriber's private queue plus bookkeeping. `dropped` counts how
    many ticks this subscriber lost to the DROP_OLDEST policy, which is exactly
    the kind of number you want surfaced on a dashboard so a slow consumer is
    visible instead of silently lossy.
    """

    symbols: frozenset[str]
    queue: asyncio.Queue[Tick]
    policy: Backpressure
    dropped: int = 0
    _id: int = field(default=0)

    def matches(self, symbol: str) -> bool:
        return symbol in self.symbols


class Hub:
    """In-memory broadcast pub/sub keyed by symbol.

    The default backend is a plain dict of subscriptions. The README documents
    how a Redis pub/sub backend would slot in behind the same publish/subscribe
    interface without changing any consumer code; we deliberately do not require
    Redis so the project runs with zero external services.
    """

    def __init__(
        self,
        maxsize: int = 1000,
        policy: Backpressure = Backpressure.DROP_OLDEST,
    ) -> None:
        self.maxsize = maxsize
        self.policy = policy
        # symbol -> set of subscription ids interested in it. Using an index by
        # symbol keeps publish O(number of interested subscribers), not O(total
        # subscribers), which matters once you have many symbols.
        self._by_symbol: dict[str, set[int]] = defaultdict(set)
        self._subs: dict[int, Subscription] = {}
        self._next_id = 0
        self._published = 0

    @property
    def published(self) -> int:
        """Total ticks accepted by the hub (useful for tests and dashboards)."""
        return self._published

    def subscribe(
        self,
        symbols: list[str] | set[str],
        maxsize: int | None = None,
        policy: Backpressure | None = None,
    ) -> Subscription:
        """Register interest in one or more symbols.

        Each subscriber may override the queue size and backpressure policy; if
        not given, the hub defaults apply. The returned Subscription is the thing
        the consumer reads from.
        """
        sub_id = self._next_id
        self._next_id += 1
        sub = Subscription(
            symbols=frozenset(symbols),
            queue=asyncio.Queue(maxsize=maxsize or self.maxsize),
            policy=policy or self.policy,
            _id=sub_id,
        )
        self._subs[sub_id] = sub
        for sym in sub.symbols:
            self._by_symbol[sym].add(sub_id)
        return sub

    def unsubscribe(self, sub: Subscription) -> None:
        """Remove a subscription so it stops receiving ticks."""
        self._subs.pop(sub._id, None)
        for sym in sub.symbols:
            ids = self._by_symbol.get(sym)
            if ids:
                ids.discard(sub._id)
                if not ids:
                    del self._by_symbol[sym]

    async def publish(self, tick: Tick) -> None:
        """Deliver a tick to every subscriber interested in its symbol.

        Delivery is per-subscriber and respects each subscriber's own policy.
        Crucially, a tick is only delivered to subscribers of *that symbol*:
        subscribers to other symbols never see it. That guarantee is tested.
        """
        self._published += 1
        interested = self._by_symbol.get(tick.symbol)
        if not interested:
            return

        # Snapshot the ids: a BLOCK publish can await, and we do not want to trip
        # over a set mutated by a concurrent (un)subscribe during that await.
        for sub_id in list(interested):
            sub = self._subs.get(sub_id)
            if sub is None:
                continue
            await self._deliver(sub, tick)

    async def _deliver(self, sub: Subscription, tick: Tick) -> None:
        if sub.policy is Backpressure.BLOCK:
            # Lossless: wait for room. This is the line that lets a slow consumer
            # throttle the producer.
            await sub.queue.put(tick)
            return

        # DROP_OLDEST: never wait. Try to enqueue without blocking; if the queue
        # is full, evict the oldest item and retry. We loop because, in principle,
        # another coroutine could refill the queue between our get and put, though
        # in this single-threaded event loop that race does not actually occur.
        while True:
            try:
                sub.queue.put_nowait(tick)
                return
            except asyncio.QueueFull:
                try:
                    sub.queue.get_nowait()
                    sub.dropped += 1
                except asyncio.QueueEmpty:
                    # Drained out from under us; loop and try the put again.
                    pass
