import math

from mdp.analytics import RollingAnalytics
from mdp.models import Tick


def t(symbol, price, size, ts):
    return Tick(symbol=symbol, price=price, size=size, ts=ts)


def test_vwap_and_moving_average_match_hand_computed():
    ra = RollingAnalytics("X", window=3)
    ra.update(t("X", 100.0, 10.0, 0.0))
    ra.update(t("X", 110.0, 20.0, 1.0))
    snap = ra.update(t("X", 121.0, 30.0, 2.0))

    # MA = mean of [100, 110, 121]
    assert math.isclose(snap.moving_average, 331.0 / 3.0, rel_tol=1e-9)
    # VWAP = Σ(price*size)/Σ(size) = (1000 + 2200 + 3630) / 60
    assert math.isclose(snap.vwap, 6830.0 / 60.0, rel_tol=1e-9)
    assert snap.n == 3


def test_constant_returns_have_zero_volatility():
    # Each step is exactly +10%, so the log returns are identical and their
    # standard deviation is zero.
    ra = RollingAnalytics("X", window=5)
    snap = None
    for i, price in enumerate([100.0, 110.0, 121.0, 133.1]):
        snap = ra.update(t("X", price, 1.0, float(i)))
    assert math.isclose(snap.volatility, 0.0, abs_tol=1e-12)
    assert snap.is_event is False  # no volatility -> no sigma event


def test_window_evicts_old_ticks():
    ra = RollingAnalytics("X", window=2)
    ra.update(t("X", 100.0, 1.0, 0.0))
    ra.update(t("X", 200.0, 1.0, 1.0))
    snap = ra.update(t("X", 300.0, 1.0, 2.0))  # 100 should fall out
    # Only [200, 300] remain in the window.
    assert math.isclose(snap.moving_average, 250.0, rel_tol=1e-9)
    assert snap.n == 2


def test_large_move_is_flagged_as_event():
    ra = RollingAnalytics("X", window=50, sigma_threshold=3.0)
    # Build up some volatility with small alternating moves...
    price = 100.0
    for i in range(20):
        price = 101.0 if price == 100.0 else 100.0
        snap = ra.update(t("X", price, 1.0, float(i)))
        assert snap.is_event is False  # ordinary moves are not events
    # ...then a huge jump should exceed the sigma threshold.
    snap = ra.update(t("X", 130.0, 1.0, 100.0))
    assert snap.is_event is True
    assert abs(snap.z_score) >= 3.0
