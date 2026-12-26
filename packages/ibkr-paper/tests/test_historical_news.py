from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from algo_trader_broker_adapter_ibkr_paper.client import IBAsyncClient
from algo_trader_broker_adapter_ibkr_paper.exceptions import IBScreenerError
from algo_trader_broker_adapter_ibkr_paper.settings import IBGatewaySettings
from algo_trader_broker_sdk import BrokerHistoricalNewsRequest


def fixture_client(result):
    ib = SimpleNamespace(reqHistoricalNewsAsync=AsyncMock(return_value=result))
    client = IBAsyncClient(IBGatewaySettings(client_id=20))
    client.ensure_connected = AsyncMock(return_value=ib)
    return client, ib


def request(microsecond=0):
    end = datetime(2026, 12, 24, 12, 59, 59, microsecond, tzinfo=timezone(timedelta(hours=-5)))
    return BrokerHistoricalNewsRequest(123, ("DJ-N", "BRFG"), end - timedelta(minutes=5), end, 100)


@pytest.mark.asyncio
@pytest.mark.parametrize("fraction,expected", [(0, "17:59:59"), (1, "18:00:00")])
async def test_news_uses_one_reverse_utc_cursor_at_upper_bound(fraction, expected):
    client, ib = fixture_client([])
    assert await client.request_historical_news(request(fraction)) == []
    ib.reqHistoricalNewsAsync.assert_awaited_once_with(123, "DJ-N+BRFG", f"2026-12-24 {expected}", "", 100)


@pytest.mark.asyncio
@pytest.mark.parametrize("response,code", [
    (None, "screener_news_timeout"),
    ([SimpleNamespace(articleId="", providerCode="DJ-N")], "screener_news_payload_invalid"),
])
async def test_incomplete_news_is_not_an_empty_page(response, code):
    client, _ = fixture_client(response)
    with pytest.raises(IBScreenerError) as error:
        await client.request_historical_news(request())
    assert error.value.code == code
