"""Run the pipeline for a few seconds and print live analytics.

Examples:
  python -m mdp.cli                              # default symbols, 3 seconds
  python -m mdp.cli --symbols AAPL,MSFT --secs 5 --rate 100 --window 50
"""

from __future__ import annotations

import argparse
import asyncio

from .consumer import AnalyticsConsumer
from .hub import Backpressure, Hub
from .models import Analytics
from .producer import Producer, RandomWalkSource


async def _run(symbols: list[str], secs: float, rate: float, window: int) -> None:
    hub = Hub(maxsize=1000, policy=Backpressure.DROP_OLDEST)
    sub = hub.subscribe(symbols)

    # Print every Nth snapshot per symbol so the console is readable, and always
    # print detected events.
    counter = {s: 0 for s in symbols}

    def sink(a: Analytics) -> None:
        counter[a.symbol] += 1
        if a.is_event:
            print(f"  EVENT {a.symbol}: {a.last_price:.2f}  z={a.z_score:+.1f}")
        elif counter[a.symbol] % 25 == 0:
            print(
                f"  {a.symbol}: last={a.last_price:8.2f}  vwap={a.vwap:8.2f}  "
                f"ma={a.moving_average:8.2f}  vol={a.volatility:.4f}  n={a.n}"
            )

    consumer = AnalyticsConsumer(sub, window=window, sink=sink)
    source = RandomWalkSource(symbols, rate_hz=rate, seed=7)
    producer = Producer(source, hub, rate_hz=rate)

    print(f"streaming {symbols} for {secs}s at {rate} Hz (window={window})...")
    prod_task = asyncio.create_task(producer.run())
    cons_task = asyncio.create_task(consumer.run())
    await asyncio.sleep(secs)
    for t in (prod_task, cons_task):
        t.cancel()
    await asyncio.gather(prod_task, cons_task, return_exceptions=True)

    print(
        f"\ndone. published={hub.published}  processed={consumer.processed}  "
        f"dropped={sub.dropped}"
    )


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Real-time market data pipeline demo")
    p.add_argument("--symbols", default="AAPL,MSFT,NVDA")
    p.add_argument("--secs", type=float, default=3.0)
    p.add_argument("--rate", type=float, default=200.0, help="ticks/sec per source cycle")
    p.add_argument("--window", type=int, default=50)
    args = p.parse_args(argv)
    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    asyncio.run(_run(symbols, args.secs, args.rate, args.window))


if __name__ == "__main__":
    main()
