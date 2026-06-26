"""Tick sources and the producer that pumps them into the hub.

DESIGN: SOURCE BEHIND AN INTERFACE
----------------------------------
The pipeline should not care *where* ticks come from. So we define an async
iterator protocol, `TickSource`, and write everything downstream against it. The
default implementation is a deterministic random-walk simulator. A real source
(a websocket feed from an exchange) would implement the exact same `ticks()`
method and drop straight in; a sketch of that adapter lives at the bottom of
this file and is documented in the README. Nothing in the hub, consumers, or CLI
would change.

WHY A RANDOM WALK
-----------------
Real prices are, to a first approximation, a random walk with drift: the next
price is the current price times a small random multiplicative shock. Modeling
the *log* price as a random walk keeps prices strictly positive and makes
returns roughly normal, which is the standard geometric-Brownian-motion intuition
without the heavy machinery. Seeding the RNG makes an entire run reproducible,
which is what lets the tests assert on exact analytics values.
"""

from __future__ import annotations

import asyncio
import math
import random
from typing import AsyncIterator, Protocol, runtime_checkable

from .hub import Hub
from .models import Tick


@runtime_checkable
class TickSource(Protocol):
    """Anything that can asynchronously yield ticks.

    Implemented as an async generator method so a source can `await` (e.g. read
    from a socket) between ticks. `runtime_checkable` lets tests assert that a
    concrete source satisfies the protocol.
    """

    def ticks(self) -> AsyncIterator[Tick]:
        ...


class RandomWalkSource:
    """Deterministic multi-symbol random-walk tick generator.

    Given a seed, the sequence of ticks is fully reproducible. Each symbol owns
    its own price state so symbols wander independently.
    """

    def __init__(
        self,
        symbols: list[str],
        rate_hz: float = 50.0,
        seed: int = 42,
        start_price: float = 100.0,
        volatility: float = 0.002,
        drift: float = 0.0,
        max_ticks: int | None = None,
        clock_start: float = 0.0,
    ) -> None:
        if rate_hz <= 0:
            raise ValueError("rate_hz must be positive")
        self.symbols = symbols
        self.rate_hz = rate_hz
        self.interval = 1.0 / rate_hz   # seconds between ticks
        self.volatility = volatility    # per-tick stddev of the log-return shock
        self.drift = drift              # per-tick deterministic log-return push
        self.max_ticks = max_ticks
        self._rng = random.Random(seed)
        self._prices = {s: start_price for s in symbols}
        # We advance a synthetic clock rather than reading wall-clock time so the
        # timestamps are deterministic too. Real wall-clock pacing is handled by
        # the asyncio.sleep in the producer, separately from this logical clock.
        self._clock = clock_start

    async def ticks(self) -> AsyncIterator[Tick]:
        emitted = 0
        while self.max_ticks is None or emitted < self.max_ticks:
            for sym in self.symbols:
                # Geometric random walk: new_price = price * exp(drift + shock).
                # Using exp() guarantees the price never goes negative no matter
                # how large the shock, which a plain additive walk cannot promise.
                shock = self._rng.gauss(0.0, self.volatility)
                self._prices[sym] *= math.exp(self.drift + shock)
                price = round(self._prices[sym], 4)
                # Sizes are positive integers from a small lognormal-ish draw so
                # VWAP has something non-uniform to weight.
                size = float(self._rng.randint(1, 500))
                yield Tick(symbol=sym, price=price, size=size, ts=self._clock)
                emitted += 1
                if self.max_ticks is not None and emitted >= self.max_ticks:
                    return
            self._clock += self.interval
            # Yield control so consumers can run. The producer (below) is what
            # actually paces real time; here we only need to not hog the loop.
            await asyncio.sleep(0)


class Producer:
    """Pulls ticks from a TickSource and publishes them into a Hub at a rate.

    The producer owns wall-clock pacing: it sleeps `1/rate_hz` between ticks so a
    50 Hz source actually emits ~50 ticks/sec in real time. The source itself is
    rate-agnostic; separating "what to emit" (source) from "how fast in real
    time" (producer) keeps both simple and independently testable.
    """

    def __init__(self, source: TickSource, hub: Hub, rate_hz: float | None = None) -> None:
        self.source = source
        self.hub = hub
        # If the source advertises a rate, honor it; otherwise go as fast as the
        # loop allows (rate=None -> no sleep).
        self.rate_hz = rate_hz if rate_hz is not None else getattr(source, "rate_hz", None)
        self._count = 0

    @property
    def count(self) -> int:
        return self._count

    async def run(self) -> None:
        """Publish ticks until the source is exhausted or the task is cancelled."""
        interval = (1.0 / self.rate_hz) if self.rate_hz else 0.0
        async for tick in self.source.ticks():
            await self.hub.publish(tick)
            self._count += 1
            if interval:
                await asyncio.sleep(interval)


# --- Sketch: how a real websocket source would look (not wired up) ------------
#
# class WebsocketSource:
#     """Adapter for a live exchange feed. Implements the same TickSource
#     protocol, so the rest of the pipeline is unchanged. Left as a documented
#     stub because the project must run with zero external services."""
#
#     def __init__(self, url: str, symbols: list[str]) -> None:
#         self.url = url
#         self.symbols = symbols
#
#     async def ticks(self) -> AsyncIterator[Tick]:
#         import websockets  # optional dependency, not installed by default
#         async with websockets.connect(self.url) as ws:
#             await ws.send(subscribe_payload(self.symbols))
#             async for raw in ws:
#                 msg = parse(raw)
#                 yield Tick(symbol=msg.sym, price=msg.px, size=msg.sz, ts=msg.ts)
