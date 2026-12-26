import asyncio
import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from ib_async import IB
from algo_trader_broker_adapter_ibkr_paper import historical_news
from algo_trader_broker_adapter_ibkr_paper import client as client_module
from algo_trader_broker_adapter_ibkr_paper.client import IBAsyncClient
from algo_trader_broker_adapter_ibkr_paper.exceptions import IBScreenerError
from algo_trader_broker_adapter_ibkr_paper.native_requests import request_future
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


def socket():
    # Real ib_async request registry and callbacks, no network or Gateway.
    ib = IB()
    ib.client.getReqId = Mock(side_effect=iter(range(42, 99)))
    ib.client.reqHistoricalNews = Mock()
    return ib


def bound():
    client, _ = fixture_client([])
    ib = socket()
    client.ensure_connected.return_value = ib
    return client, ib


@pytest.mark.asyncio
@pytest.mark.parametrize("partial", [False, True])
@pytest.mark.parametrize("raises", [False, True])
async def test_native_refusal_never_returns_success_or_a_partial_page(partial, raises):
    client, ib = bound()
    ib.RaiseRequestErrors = raises
    before = len(ib.errorEvent)

    def send(key, *_):
        if partial:
            ib.wrapper.historicalNews(key, "2026-12-24 12:00:00.0", "DJ-N", "fixture", "test")
        ib.wrapper.error(key, 354, "No permission for private-id", "")

    ib.client.reqHistoricalNews.side_effect = send
    with pytest.raises(IBScreenerError) as error:
        await client.request_historical_news(request())
    assert error.value.code == "screener_news_permission_denied"
    assert error.value.details["nativeCode"] == 354
    assert "private-id" not in str(error.value)
    assert request_future(ib.wrapper, 42) is None
    assert len(ib.errorEvent) == before
    ib.client.reqHistoricalNews.assert_called_once_with(42, 123, "DJ-N+BRFG", "2026-12-24 17:59:59", "", 100, [])


@pytest.mark.asyncio
async def test_competing_session_is_not_an_entitlement_failure():
    client, ib = bound()
    ib.client.reqHistoricalNews.side_effect = lambda key, *_: ib.wrapper.error(
        key, 10197, "Not allowed: competing live session", "")
    with pytest.raises(IBScreenerError) as error:
        await client.request_historical_news(request())
    assert error.value.code == "screener_market_data_competing_session"
    assert error.value.details["nativeCode"] == 10197


@pytest.mark.asyncio
async def test_provider_timeout_does_not_leave_the_read_running_or_mask_competing_session(monkeypatch):
    client, ib = bound()
    monkeypatch.setattr(client_module, "PROVIDER_TIMEOUT", .01)
    pending = asyncio.get_running_loop().create_future()
    ib.reqNewsProvidersAsync = Mock(return_value=pending)
    with pytest.raises(IBScreenerError) as error:
        await client.request_news_providers()
    assert error.value.code == "screener_news_timeout"
    assert pending.cancelled()
    competing = RuntimeError("News permission denied")
    competing.code = 10197
    ib.reqNewsProvidersAsync = AsyncMock(side_effect=competing)
    with pytest.raises(IBScreenerError) as error:
        await client.request_news_providers()
    assert error.value.code == "screener_market_data_competing_session"


@pytest.mark.asyncio
async def test_send_error_leaves_no_request_or_handler():
    client, ib = bound()
    before = len(ib.errorEvent)
    ib.client.reqHistoricalNews.side_effect = ConnectionError("fixture")
    with pytest.raises(IBScreenerError) as error:
        await client.request_historical_news(request())
    assert error.value.code == "screener_news_failed"
    assert request_future(ib.wrapper, 42) is None
    assert len(ib.errorEvent) == before


@pytest.mark.asyncio
async def test_end_marker_keeps_empty_and_populated_pages_distinct_from_denial():
    client, ib = bound()

    def send(key, *_):
        ib.errorEvent.emit(key + 1, 354, "No permission", None)
        if key == 43:
            ib.wrapper.historicalNews(key, "2026-12-24 12:00:00.0", "DJ-N", "fixture", "test")
        ib.wrapper.historicalNewsEnd(key, False)

    ib.client.reqHistoricalNews.side_effect = send
    assert await client.request_historical_news(request()) == []
    item, = await client.request_historical_news(request())
    assert item.article_id == "fixture" and item.provider_code == "DJ-N"


@pytest.mark.asyncio
async def test_outage_bounded_two_in_flight_then_one_recovery_probe(monkeypatch):
    now = [100.0]
    monkeypatch.setattr(historical_news, "monotonic", lambda: now[0])
    monkeypatch.setattr(historical_news, "HEADLINE_TIMEOUT", .02)
    client, ib = bound()
    before = len(ib.errorEvent)
    results = await asyncio.gather(*(client.request_historical_news(request()) for _ in range(13)),
                                   return_exceptions=True)
    assert [e.code for e in results].count("screener_news_timeout") == 2
    assert [e.code for e in results].count("screener_news_busy") == 11
    assert ib.client.reqHistoricalNews.call_count == 2
    for req_id in (42, 43):
        assert request_future(ib.wrapper, req_id) is None
        if hasattr(ib.wrapper, "requests"):
            assert ib.wrapper.requests.owedReqIdKey(req_id) is None
    with pytest.raises(IBScreenerError) as blocked:
        await client.request_historical_news(request())
    assert blocked.value.code == "screener_news_cooldown"
    now[0] += 31
    monkeypatch.setattr(historical_news, "HEADLINE_TIMEOUT", 1)
    first = asyncio.create_task(client.request_historical_news(request()))
    await asyncio.sleep(0)
    with pytest.raises(IBScreenerError) as retry:
        await client.request_historical_news(request())
    assert retry.value.code == "screener_news_cooldown"
    ib.wrapper.historicalNewsEnd(42, False)  # Late answer to a timed-out read.
    assert not request_future(ib.wrapper, 44).done()
    ib.wrapper.historicalNewsEnd(44, False)
    assert await first == []
    ib.client.reqHistoricalNews.side_effect = lambda key, *_: ib.wrapper.historicalNewsEnd(key, False)
    assert await client.request_historical_news(request()) == []
    assert ib.client.reqHistoricalNews.call_count == 4
    assert len(ib.errorEvent) == before


@pytest.mark.asyncio
async def test_cancel_and_socket_replacement_release_old_reads_without_cooling_new_connection(monkeypatch):
    client, ib = bound()
    before = len(ib.errorEvent)
    pending = asyncio.create_task(client.request_historical_news(request()))
    await asyncio.sleep(0)
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    assert request_future(ib.wrapper, 42) is None
    assert len(ib.errorEvent) == before
    monkeypatch.setattr(historical_news, "HEADLINE_TIMEOUT", .01)
    for _ in range(2):
        with pytest.raises(IBScreenerError) as error:
            await client.request_historical_news(request())
        assert error.value.code == "screener_news_timeout"
    second = socket()
    client.ensure_connected.return_value = second
    second.client.reqHistoricalNews.side_effect = lambda key, *_: second.wrapper.historicalNewsEnd(key, False)
    assert await client.request_historical_news(request()) == []
    second.client.reqHistoricalNews.side_effect = None
    pending = asyncio.create_task(client.request_historical_news(request()))
    await asyncio.sleep(0)
    client._connected_since = datetime.now(timezone.utc)
    second.wrapper.historicalNewsEnd(43, False)
    with pytest.raises(IBScreenerError) as changed:
        await pending
    assert changed.value.code == "screener_news_connection_changed"


@pytest.mark.asyncio
async def test_fixed_poll_order_rotates_actual_probes_only_after_full_backoff(monkeypatch, caplog):
    now = [100.0]
    monkeypatch.setattr(historical_news, "monotonic", lambda: now[0])
    caplog.set_level(logging.INFO, logger=historical_news.__name__)
    reads = historical_news.HistoricalNewsReads("private-session")
    contracts = (111111, 222222, 333333)
    args = ("private-provider", "private-cursor", "", 100)
    sent = []

    async def send(contract, *params):
        sent.append((contract, params))
        now[0] += .25
        return None if len(sent) <= 7 else []

    ib = SimpleNamespace(reqHistoricalNewsAsync=send)

    async def fail(contract, expected):
        with pytest.raises(IBScreenerError) as error:
            await reads.fetch(ib, contract, *args)
        assert error.value.code == expected

    for _ in range(2):
        await fail(contracts[0], "screener_news_timeout")
    for index, delay in enumerate((30, 60, 120, 120, 120)):
        assert reads.recovery_probe and reads.timeouts == index + 2
        due = now[0] + delay
        now[0] = due - .01
        for contract in contracts:
            await fail(contract, "screener_news_cooldown")
        assert len(sent) == index + 2
        now[0] = due
        chosen = (index + 1) % len(contracts)
        for contract in contracts[:chosen]:
            await fail(contract, "screener_news_cooldown")
        await fail(contracts[chosen], "screener_news_timeout")
    assert [contract for contract, _ in sent] == [111111, 111111, 222222, 333333, 111111, 222222, 333333]
    assert all(params == args for _, params in sent)
    assert reads.timeouts == 7 and reads.recovery_probe
    now[0] += 120
    assert await reads.fetch(ib, contracts[0], *args) == []
    assert reads.timeouts == 0 and not reads.recovery_probe
    assert caplog.text.count("IB historical news cooldown") == 6
    assert "recovered timeouts=7 elapsed_ms=250 rows=0 suppressed=" in caplog.text
    assert "private-" not in caplog.text and not any(str(key) in caplog.text for key in contracts)


@pytest.mark.asyncio
async def test_single_caller_can_probe_even_if_preferred_peer_stops_polling(monkeypatch):
    now = [0.0]
    monkeypatch.setattr(historical_news, "monotonic", lambda: now[0])
    reads = historical_news.HistoricalNewsReads("fixture")
    ib = SimpleNamespace(reqHistoricalNewsAsync=AsyncMock(side_effect=[None, None, None, []]))
    for stamp in (0, 0, 30):
        now[0] = stamp
        with pytest.raises(IBScreenerError) as error:
            await reads.fetch(ib, 123)
        assert error.value.code == "screener_news_timeout"
    for stamp, contract in ((89, 456), (90, 123)):
        now[0] = stamp
        with pytest.raises(IBScreenerError) as error:
            await reads.fetch(ib, contract)
        assert error.value.code == "screener_news_cooldown"
    now[0] = 110
    assert await reads.fetch(ib, 123) == []
    assert ib.reqHistoricalNewsAsync.await_count == 4
