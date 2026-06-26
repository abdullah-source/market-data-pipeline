# market-data-pipeline

A real-time streaming market-data pipeline in Python with `asyncio`: a producer
emits ticks, an async pub/sub hub fans them out with explicit backpressure, and
consumers compute rolling analytics (VWAP, moving average, volatility) with O(1)
updates and flag outlier moves.

Runs with no external services (in-memory pub/sub). A Redis backend is documented
for the distributed case.

Built by Abdullah Ali.

## Architecture

```
  RandomWalkSource ──► Producer ──► Hub ──► per-subscriber bounded queues ──► Consumer(s)
   (or a real feed)     (paces       │        (backpressure: drop-oldest        (RollingAnalytics
                         the rate)   │         or block)                          per symbol)
                                     └─ routes each tick only to subscribers of that symbol
```

| Module | Role |
|--------|------|
| `models.py` | `Tick` and `Analytics` (frozen pydantic value objects) |
| `producer.py` | `TickSource` protocol + deterministic random-walk source + rate-pacing `Producer` |
| `hub.py` | async broadcast pub/sub, one bounded queue per subscriber, backpressure policy |
| `analytics.py` | `RollingAnalytics`: O(1) VWAP / MA / volatility over a sliding window |
| `consumer.py` | drains a subscription, folds ticks into analytics, emits snapshots |
| `cli.py` | runs the whole pipeline live for N seconds |

## Quickstart

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest                                  # 9 tests
python -m mdp.cli --symbols AAPL,MSFT --secs 3 --rate 300
```

Example tail:

```
  AAPL: last=  101.18  vwap=  100.79  ma=  100.80  vol=0.0020  n=30
done. published=258  processed=258  dropped=0
```

## What I learned building this

See [`docs/EXPLAINER.md`](docs/EXPLAINER.md): why streaming systems need
backpressure (and the drop-oldest vs block trade-off), why each subscriber gets
its own queue, the O(1) rolling-statistics trick (keep running sums, not the
data), VWAP vs a plain mean, log returns and volatility, and how a real websocket
feed drops in behind the same `TickSource` interface.
