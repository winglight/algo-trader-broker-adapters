from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from algo_trader_broker_adapter_ibkr_paper import historical_news
from algo_trader_broker_adapter_ibkr_paper.client import IBAsyncClient
from algo_trader_broker_adapter_ibkr_paper.exceptions import IBScreenerError
from algo_trader_broker_adapter_ibkr_paper.settings import IBGatewaySettings
from algo_trader_broker_sdk import BrokerHistoricalNewsRequest


def request(age=0):
    end = datetime.now(timezone.utc) - timedelta(seconds=age)
    return BrokerHistoricalNewsRequest(123, ("DJ-N",), end - timedelta(minutes=5), end, 100)


@pytest.fixture
def setup(monkeypatch):
    ib = SimpleNamespace(reqHistoricalNewsAsync=AsyncMock(return_value=None))
    client = IBAsyncClient(IBGatewaySettings(client_id=20))
    client.ensure_connected = AsyncMock(return_value=ib)
    clock = [1000.0]
    monkeypatch.setattr(historical_news, "monotonic", lambda: clock[0])
    return client, ib.reqHistoricalNewsAsync, clock


async def timeout(client):
    with pytest.raises(IBScreenerError) as error:
        await client.request_historical_news(request())
    assert error.value.code == "screener_news_timeout"


@pytest.mark.asyncio
async def test_undated_probe_is_paced_and_remembered_only_on_this_connection(setup):
    client, native, clock = setup
    await timeout(client)
    await timeout(client)
    with pytest.raises(IBScreenerError) as error:
        await client.request_historical_news(request())
    assert error.value.code == "screener_news_cooldown"
    assert native.await_count == 2 and all(call.args[2] for call in native.await_args_list)
    clock[0] += 30
    native.return_value = []
    for age, dated in [(0, False), (1, False), (120, True), (-60, True)]:
        assert await client.request_historical_news(request(age)) == []
        assert bool(native.await_args.args[2]) is dated
        assert native.await_args.args[3] == ""
    assert native.await_count == 6
    client._connected_since = datetime.now(timezone.utc)
    await client.request_historical_news(request())
    assert native.await_args.args[2]


@pytest.mark.asyncio
async def test_current_probe_alternates_without_a_second_request(setup):
    client, native, clock = setup
    for delay in (0, 0, 30, 60, 120, 120):
        clock[0] += delay
        await timeout(client)
    assert [bool(call.args[2]) for call in native.await_args_list] == [True, True, False, True, False, True]


@pytest.mark.asyncio
async def test_historical_probe_always_keeps_cursor(setup):
    client, native, clock = setup
    await timeout(client)
    await timeout(client)
    clock[0] += 30
    native.return_value = []
    await client.request_historical_news(request(3600))
    assert native.await_args.args[2] and native.await_count == 3


@pytest.mark.asyncio
async def test_undated_recovery_rejects_whole_page_if_any_row_crosses_cutoff(setup):
    client, native, clock = setup
    await timeout(client)
    await timeout(client)
    clock[0] += 30
    page = request()
    native.return_value = [
        SimpleNamespace(articleId=str(i), providerCode="DJ-N", time=page.end_at - timedelta(seconds=i))
        for i in [1, 0]
    ]
    with pytest.raises(IBScreenerError) as error:
        await client.request_historical_news(page)
    assert error.value.code == "screener_news_payload_invalid"
    native.assert_awaited_with(123, "DJ-N", "", "", 100)
    native.return_value = []
    await client.request_historical_news(request())
    assert native.await_args.args[2]
