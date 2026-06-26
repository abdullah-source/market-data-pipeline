# market-data-pipeline — the explainer

The "teach me" doc. After this you can explain how a streaming system stays alive
under load and how rolling analytics are computed cheaply, which spans the quant
and systems sides interviewers care about.

---

## 1. What the pipeline does

Market data arrives as a fast stream of trade prints ("ticks"). We want live
analytics per symbol (average price, volume-weighted average, volatility) and to
flag unusual moves, all updated as each tick lands. The pipeline is the plumbing
that carries ticks from a source to the analytics without falling over when the
source is faster than the math.

---

## 2. Async, not threads

The work here is IO-shaped (waiting on a feed, fanning out to consumers), not
CPU-bound. Python's `asyncio` runs many coroutines cooperatively on one thread:
each `await` is a point where a coroutine yields control so others can run. That
gives high concurrency without locks or the overhead of OS threads, which is the
right model for a streaming fan-out.

---

## 3. The hub and the central idea: backpressure

Producers and consumers run at different speeds. If a producer emits faster than
a consumer can process, and you just hand every tick over, you get one of two
failures: unbounded memory growth (buffer forever, then crash) or the fast
producer being dragged to the speed of the slowest consumer. **Backpressure** is
how a streaming system copes. Each subscriber gets its own bounded queue, and
when that queue is full a policy decides:

- **BLOCK**: the publisher awaits until the slow consumer makes room. Lossless,
  but a slow consumer now throttles the producer. Use it when every event must be
  kept (orders, billing).
- **DROP_OLDEST**: the publisher evicts the oldest queued tick and never waits.
  The producer stays fast; a slow consumer just sees gaps. Use it for live
  analytics and dashboards, where the freshest data matters more than a complete
  history. It is the default here, and the `dropped` counter surfaces exactly how
  lossy a slow consumer is being (a great dashboard signal).

This choice is a first-class enum, not a buried constant, because it is the most
important decision in the system. Tests pin both behaviours: drop-oldest bounds
the queue and counts drops; block makes a publish time out when the queue is full.

### One queue per subscriber
Fan-out with a single shared queue would give *work-queue* semantics (consumers
steal ticks from each other). We want *broadcast*: every subscriber to a symbol
sees every tick for that symbol. A queue per subscriber also isolates
backpressure, so one slow consumer fills only its own queue and cannot starve a
healthy one. Publish is indexed by symbol, so a tick only reaches subscribers of
that symbol (tested), and delivery is O(interested subscribers), not O(all).

---

## 4. Rolling analytics in O(1) per tick

The naive dashboard recomputes the mean, VWAP, and variance over the whole window
on every tick: O(w) per tick, O(w*N) overall. In a stream that is the wrong
shape. The trick is to keep **running sums, not the data**:

- A `collections.deque(maxlen=w)` holds the last w values and evicts the oldest
  automatically in O(1) on append.
- On each tick we add the new value to running sums and subtract the value that
  fell off the left end. Every statistic is then a cheap arithmetic combination
  of those sums, O(1) per tick.

The statistics:
- **Moving average** = Σprice / n.
- **VWAP** (volume-weighted average price) = Σ(price*size) / Σsize. It answers
  "what was the average price actually paid", weighting big trades more than tiny
  ones. Execution desks benchmark against VWAP precisely because a plain mean
  treats a 1-share and a 10,000-share print equally and VWAP does not.
- **Volatility** = sample standard deviation of per-tick **log returns**, via the
  running-sums identity `Var = (Σr² - (Σr)²/n) / (n-1)`. Log returns (`ln(p_t /
  p_{t-1})`) are time-additive and symmetric, the standard choice for volatility.
- **Event detection**: the z-score of the latest return, `(r - mean) / stddev`.
  If `|z|` exceeds a sigma threshold, flag an event. With zero volatility (too
  little data or a flat market) sigmas are undefined, so no event is reported.

Tests check VWAP, MA, and the eviction against hand-computed values, that constant
returns give zero volatility, and that a large jump trips the event flag while
ordinary moves do not.

---

## 5. Source behind an interface

Downstream code should not care where ticks come from. A `TickSource` protocol
defines `ticks()` as an async iterator; the default is a deterministic random-walk
simulator (geometric walk via `exp` so prices stay positive, seeded for
reproducible tests). A real exchange websocket feed would implement the same
`ticks()` and drop straight in with no change to the hub, consumers, or CLI. The
adapter sketch lives at the bottom of `producer.py`. Pacing real time (sleep
1/rate between ticks) is the producer's job, kept separate from "what to emit",
so each is simple and independently testable.

---

## 6. Data structures and concepts recap

- **asyncio coroutines + `asyncio.Queue`**: cooperative concurrency, bounded
  buffering.
- **Producer-consumer with broadcast fan-out** and per-subscriber backpressure.
- **`collections.deque(maxlen)`**: O(1) sliding window with automatic eviction.
- **Running-sums (incremental) statistics**: the streaming-aggregation pattern.
- **Welford-style variance identity** for one-pass volatility.
- **Protocol-based source abstraction** for swapping simulator and live feed.

---

## 7. SWE judgment calls

- **Backpressure as a configurable policy**, defaulting to drop-oldest for live
  analytics, with the drop count exposed.
- **Frozen `Tick`**: a past trade is a fact, never mutated; frozen models are also
  hashable and cheap.
- **Per-consumer analytics state** (no shared globals), so two consumers can watch
  the same symbol with different windows and need no locks.
- **Deterministic, seeded simulator** so the whole pipeline and its analytics are
  reproducible and unit-testable to exact values.

---

## 8. Honest limitations

- In-memory single-process hub. The README documents the Redis pub/sub backend
  for multi-process fan-out; it is not implemented so the project runs with zero
  services.
- Running sums can accumulate floating-point drift over millions of updates; a
  long-running production system would periodically re-anchor the sums from the
  deque.
- Static window size, no late/out-of-order tick handling, no persistence. Those
  are the next steps a production feed handler adds.

The async fan-out, the backpressure policy, and the O(1) rolling analytics are the
substance and are correct; the distributed backend and numerical re-anchoring are
the named next steps.
