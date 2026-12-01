"""Measure periodic polling demand using the actual coordinator scheduler."""

from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime
from itertools import pairwise
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pyatmo
from pyatmo.auth import AbstractAsyncAuth

from homeassistant.components.netatmo import coordinator
from homeassistant.components.netatmo.coordinator import NetatmoDataHandler


class BenchmarkAuth(AbstractAsyncAuth):
    """Provide a synthetic access token."""

    async def async_get_access_token(self) -> str:
        """Return the synthetic token."""
        return "benchmark"


class Response:
    """Minimal successful API response."""

    status = 200
    ok = True
    headers = {"content-type": "application/json"}

    async def read(self):
        """Return the encoded response."""
        return b'{"status": "ok"}'

    async def json(self):
        """Return the response payload."""
        return {"status": "ok"}


class Transport:
    """Record HTTP dispatches without using the network."""

    def __init__(self):
        """Initialize the dispatch counter."""
        self.calls = 0

    @asynccontextmanager
    async def post(self, url, **kwargs):
        """Record an HTTP dispatch and return a synthetic response."""
        self.calls += 1
        yield Response()


async def test_daily_polling_benchmark(monkeypatch):
    """Measure dispatch count and refresh gaps under identical publisher demand."""
    clock = 10000.0
    monkeypatch.setattr(coordinator, "time", lambda: clock)
    monkeypatch.setattr(coordinator, "monotonic", lambda: clock)
    handler = Mock(spec=NetatmoDataHandler)
    transport = Transport()
    handler.auth = BenchmarkAuth(websession=transport)
    if hasattr(handler.auth, "request_statistics"):
        monkeypatch.setattr("pyatmo.auth.monotonic", lambda: clock)
    handler._calls = deque()
    handler._rate_limit = coordinator.DEV_LIMIT
    handler._interval_factor = coordinator.DEV_FACTOR
    handler.publisher = {
        name: SimpleNamespace(name=name, interval=60, next_scan=clock)
        for name in ("home_a", "home_b", "home_c")
    }
    handler._queue = deque(handler.publisher.values())
    handler._calls_in_the_last_hour.side_effect = lambda: (
        NetatmoDataHandler._calls_in_the_last_hour(handler)
    )
    samples = {name: [] for name in handler.publisher}
    window = deque()
    peak = 0
    rejected = 0

    async def fetch(name):
        nonlocal peak, rejected
        try:
            await handler.auth.async_post_api_request(endpoint="api/homestatus")
        except pyatmo.ApiError:
            rejected += 1
            return False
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
        for left, right in pairwise(times)
    )
    assert all(len(times) > 1 for times in samples.values())
    assert transport.calls == total
    if hasattr(NetatmoDataHandler, "api_calls_in_last_hour"):
        assert peak <= coordinator.DEV_LIMIT
        assert total < 4320
        assert max_gap <= 300
    elif not hasattr(handler.auth, "request_statistics"):
        assert total == 4320
        assert peak == 180
        assert max_gap == 60
    else:
        assert peak <= 90
        assert rejected > 0
    print(  # noqa: T201 - benchmark output for CI
        f"HTTP={total} rejected={rejected} peak_hour={peak} "
        f"max_refresh_gap_seconds={max_gap}"
    )
