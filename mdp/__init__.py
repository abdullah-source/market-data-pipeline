"""market-data-pipeline (mdp): a small real-time streaming market-data pipeline.

Producers publish ticks, an async pub/sub hub fans them out by symbol, and
consumers compute rolling analytics (VWAP, moving average, volatility, sigma
events). Everything runs in-memory on asyncio with no external services.
"""

__version__ = "0.1.0"
