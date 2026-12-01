"""Tests for Netatmo polling budget coordination."""

from collections import deque
from datetime import datetime
from unittest.mock import AsyncMock, Mock

import pytest

from homeassistant.components.netatmo.coordinator import NetatmoDataHandler


@pytest.mark.parametrize(("calls", "delay"), [(70, 0), (0, 120)])
async def test_polling_pauses_at_budget_or_cooldown(calls, delay):
    """Do not dispatch periodic refreshes while the API is blocked."""
    handler = Mock(spec=NetatmoDataHandler)
    publisher = Mock()
    handler._queue = deque([publisher])
    publisher.interval = 300
    handler.publisher = {"home": publisher}
    handler._interval_factor = 1
    handler._rate_limit = 70
    handler._calls_in_the_last_hour.return_value = calls
    handler.auth = Mock()
    handler.auth.request_retry_after.return_value = delay
    handler.async_fetch_data = AsyncMock()

    await NetatmoDataHandler.async_update(handler, datetime.now())

    handler.async_fetch_data.assert_not_awaited()
