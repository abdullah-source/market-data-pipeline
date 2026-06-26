"""Core data models shared across the pipeline.

We use pydantic for the public-facing shapes (Tick, Analytics) because it gives
us validation, clean reprs, and immutability almost for free. Ticks are
`frozen` because a tick is a fact about the past: once it happened, nothing in
the pipeline should mutate it. Frozen models are also hashable, which is handy
if a consumer ever wants to dedupe.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class Tick(BaseModel):
    """A single market trade print.

    `ts` is a monotonic-ish wall-clock timestamp in seconds (float). We keep it
    as a plain float rather than a datetime so the analytics math stays cheap
    and so synthetic runs are fully deterministic given a seed.
    """

    model_config = ConfigDict(frozen=True)

    symbol: str
    price: float = Field(gt=0, description="trade price, must be positive")
    size: float = Field(gt=0, description="trade size / volume, must be positive")
    ts: float = Field(description="event timestamp, seconds")


class Analytics(BaseModel):
    """A snapshot of rolling analytics for one symbol at one instant.

    This is what a consumer emits after folding in a new tick. It is a value
    object: a photograph of the rolling state, safe to log, serialize, or hand
    to a dashboard.
    """

    symbol: str
    last_price: float
    n: int = Field(description="number of ticks currently inside the window")
    vwap: float = Field(description="volume-weighted average price over the window")
    moving_average: float = Field(description="simple mean price over the window")
    volatility: float = Field(description="stddev of per-tick returns in the window")
    is_event: bool = Field(description="True if the last move exceeded the sigma threshold")
    z_score: float = Field(description="how many sigmas the last return was, signed")
