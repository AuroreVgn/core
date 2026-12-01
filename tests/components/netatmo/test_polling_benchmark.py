"""Measure periodic polling demand using the actual coordinator scheduler."""

from collections import deque
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from homeassistant.components.netatmo import coordinator
from homeassistant.components.netatmo.coordinator import NetatmoDataHandler


async def test_daily_polling_benchmark(monkeypatch):
    """Measure dispatch count and refresh gaps under identical publisher demand."""
    clock = 10000.0
    monkeypatch.setattr(coordinator, "time", lambda: clock)
    monkeypatch.setattr(coordinator, "monotonic", lambda: clock)
    handler = Mock(spec=NetatmoDataHandler)
    handler.auth = SimpleNamespace()
    handler._calls = deque()
    handler._rate_limit = coordinator.DEV_LIMIT
    handler._interval_factor = coordinator.DEV_FACTOR
    handler.publisher = {
        name: SimpleNamespace(name=name, interval=60, next_scan=clock)
        for name in ("home_a", "home_b", "home_c")
    }
    handler._queue = deque(handler.publisher.values())
    handler._calls_in_the_last_hour.side_effect = (
        lambda: NetatmoDataHandler._calls_in_the_last_hour(handler)
    )
    samples = {name: [] for name in handler.publisher}
    window = deque()
    peak = 0

    async def fetch(name):
        nonlocal peak
        handler._calls.append(clock)
        samples[name].append(clock)
        window.append(clock)
        while window[0] <= clock - 3600:
            window.popleft()
        peak = max(peak, len(window))
        return False

    handler.async_fetch_data = AsyncMock(side_effect=fetch)
    for minute in range(24 * 60):
        clock = 10000.0 + minute * 60
        await NetatmoDataHandler.async_update(handler, datetime.now())

    total = sum(map(len, samples.values()))
    max_gap = max(
        right - left
        for times in samples.values()
        for left, right in zip(times, times[1:], strict=False)
    )
    assert all(len(times) > 1 for times in samples.values())
    if hasattr(NetatmoDataHandler, "api_calls_in_last_hour"):
        assert peak <= coordinator.DEV_LIMIT
        assert total < 4320
        assert max_gap <= 300
    else:
        assert total == 4320
        assert peak == 180
        assert max_gap == 60
    print(
        f"polls={total} peak_hour={peak} max_refresh_gap_seconds={max_gap}"
    )
