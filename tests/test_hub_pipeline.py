import asyncio

import pytest

from mdp.consumer import AnalyticsConsumer
from mdp.hub import Backpressure, Hub
from mdp.models import Tick
from mdp.producer import Producer, RandomWalkSource


def mk(symbol, price=100.0):
    return Tick(symbol=symbol, price=price, size=1.0, ts=0.0)


async def test_delivers_to_subscriber():
    hub = Hub()
    sub = hub.subscribe(["AAPL"])
    await hub.publish(mk("AAPL", 101.0))
    got = sub.queue.get_nowait()
    assert got.symbol == "AAPL" and got.price == 101.0


async def test_other_symbols_not_delivered():
    hub = Hub()
    sub = hub.subscribe(["AAPL"])
    await hub.publish(mk("MSFT"))
    assert sub.queue.empty(), "a subscriber must not receive symbols it didn't subscribe to"


async def test_drop_oldest_bounds_queue_and_counts_drops():
    hub = Hub(maxsize=2, policy=Backpressure.DROP_OLDEST)
    sub = hub.subscribe(["AAPL"])
    for i in range(5):  # nobody is draining
        await hub.publish(mk("AAPL", 100.0 + i))
    assert sub.queue.qsize() == 2          # never grows past maxsize
    assert sub.dropped == 3                 # the 3 oldest were evicted
    # The queue holds the two most recent ticks.
    remaining = [sub.queue.get_nowait().price for _ in range(2)]
    assert remaining == [103.0, 104.0]


async def test_block_policy_waits_when_full():
    hub = Hub(maxsize=1, policy=Backpressure.BLOCK)
    hub.subscribe(["AAPL"])
    await hub.publish(mk("AAPL"))           # fills the single slot
    # With no consumer draining, a second publish must block; assert it times out.
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(hub.publish(mk("AAPL")), timeout=0.05)


async def test_end_to_end_producer_hub_consumer():
    hub = Hub(maxsize=1000, policy=Backpressure.DROP_OLDEST)
    sub = hub.subscribe(["AAPL"])
    source = RandomWalkSource(["AAPL"], rate_hz=1000.0, seed=1, max_ticks=20)
    producer = Producer(source, hub, rate_hz=None)  # as fast as possible

    await producer.run()                    # finishes when the source is exhausted
    assert hub.published == 20 and sub.queue.qsize() == 20

    consumer = AnalyticsConsumer(sub, window=10)
    while not sub.queue.empty():            # drain deterministically
        await consumer.handle(sub.queue.get_nowait())

    assert consumer.processed == 20
    assert consumer.latest["AAPL"].n > 0
