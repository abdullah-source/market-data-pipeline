"""Rolling analytics over a fixed-size window of recent ticks.

The whole point of this module is O(1) updates. A naive dashboard recomputes the
mean / VWAP / variance over the entire window on every new tick, which is O(w)
per tick and O(w * N) overall. In a streaming system where ticks arrive faster
than you can blink, that is exactly the wrong shape.

Instead we keep a `collections.deque` with `maxlen=window`. When a new tick
arrives we:

  1. read whatever is about to fall off the left end (the oldest tick),
  2. append the new tick (the deque evicts the oldest automatically, O(1)),
  3. update a handful of running sums by adding the new value and subtracting
     the evicted one.

Every statistic below is then a cheap arithmetic combination of those running
sums. That is the trick: keep sums, not the data, hot.

A note on numerical stability: subtracting from a running sum can accumulate
floating-point error over millions of updates. For a teaching / portfolio
pipeline running for seconds this is a non-issue, and we call it out honestly in
the explainer. A production system that runs for days would periodically
recompute the sums from the deque to re-anchor them.
"""

from __future__ import annotations

import math
from collections import deque

from .models import Analytics, Tick


class RollingAnalytics:
    """Maintains rolling stats for a single symbol over the last `window` ticks.

    Not async and not thread-safe on purpose: each consumer owns one of these and
    drives it from its own single coroutine, so there is no concurrent access to
    guard against. Keeping it plain makes it trivial to unit-test against
    hand-computed values.
    """

    def __init__(self, symbol: str, window: int, sigma_threshold: float = 3.0) -> None:
        if window < 2:
            # Need at least two prices to define a single return, and returns are
            # what volatility and the event detector are built on.
            raise ValueError("window must be >= 2")
        self.symbol = symbol
        self.window = window
        self.sigma_threshold = sigma_threshold

        # Prices and (price * size) are summed for the moving average and VWAP.
        self._prices: deque[float] = deque(maxlen=window)
        self._sizes: deque[float] = deque(maxlen=window)

        # Running sums kept in lockstep with the deques above.
        self._sum_price = 0.0          # Σ price          -> moving average
        self._sum_pv = 0.0             # Σ price * size   -> VWAP numerator
        self._sum_size = 0.0           # Σ size           -> VWAP denominator

        # Volatility is computed on per-tick log returns, so we keep a parallel
        # window of returns plus the running sums needed for variance.
        self._returns: deque[float] = deque(maxlen=window)
        self._sum_ret = 0.0            # Σ r
        self._sum_ret_sq = 0.0         # Σ r^2

        self._last_price: float | None = None

    def update(self, tick: Tick) -> Analytics:
        """Fold one tick into the window and return a fresh analytics snapshot."""
        price, size = tick.price, tick.size

        # --- prices / sizes window (drives MA and VWAP) ---
        if len(self._prices) == self.window:
            # The deque is full; appending will evict the leftmost element. We
            # must subtract that element from the running sums *before* it goes.
            old_price = self._prices[0]
            old_size = self._sizes[0]
            self._sum_price -= old_price
            self._sum_pv -= old_price * old_size
            self._sum_size -= old_size

        self._prices.append(price)
        self._sizes.append(size)
        self._sum_price += price
        self._sum_pv += price * size
        self._sum_size += size

        # --- returns window (drives volatility and the event detector) ---
        # A return needs a previous price. The very first tick has none, so we
        # skip it; the window of returns is therefore at most window-1 long but
        # we cap it at `window` which is harmless.
        z_score = 0.0
        is_event = False
        if self._last_price is not None:
            # Log return: ln(p_t / p_{t-1}). Log returns are time-additive and
            # symmetric (a +10% then -10% nets to roughly zero), which makes them
            # the standard choice for volatility math.
            r = math.log(price / self._last_price)

            if len(self._returns) == self._returns.maxlen:
                old_r = self._returns[0]
                self._sum_ret -= old_r
                self._sum_ret_sq -= old_r * old_r

            self._returns.append(r)
            self._sum_ret += r
            self._sum_ret_sq += r * r

            vol = self._volatility()
            # The event detector: how many standard deviations is this move? If
            # volatility is still zero (not enough data, or perfectly flat), we
            # cannot define sigmas, so we report no event.
            if vol > 0.0:
                mean_r = self._sum_ret / len(self._returns)
                z_score = (r - mean_r) / vol
                is_event = abs(z_score) >= self.sigma_threshold

        self._last_price = price

        return Analytics(
            symbol=self.symbol,
            last_price=price,
            n=len(self._prices),
            vwap=self._vwap(),
            moving_average=self._moving_average(),
            volatility=self._volatility(),
            is_event=is_event,
            z_score=z_score,
        )

    # --- the cheap O(1) reads, all derived from running sums ---

    def _moving_average(self) -> float:
        n = len(self._prices)
        return self._sum_price / n if n else 0.0

    def _vwap(self) -> float:
        # VWAP = Σ(price * size) / Σ(size). It answers "what was the average
        # price actually paid", weighting big trades more than tiny ones. A plain
        # mean treats a 1-share print and a 10,000-share print equally; VWAP does
        # not, which is why execution desks benchmark against it.
        return self._sum_pv / self._sum_size if self._sum_size else 0.0

    def _volatility(self) -> float:
        # Sample standard deviation of returns via the running-sums identity:
        #   Var = (Σr² - (Σr)²/n) / (n - 1)
        # We use n-1 (Bessel's correction) because we are estimating the spread
        # of a population from a sample. With fewer than two returns, variance is
        # undefined, so we report 0.0.
        n = len(self._returns)
        if n < 2:
            return 0.0
        var = (self._sum_ret_sq - (self._sum_ret * self._sum_ret) / n) / (n - 1)
        # Guard against tiny negative values from floating-point cancellation.
        return math.sqrt(var) if var > 0.0 else 0.0
