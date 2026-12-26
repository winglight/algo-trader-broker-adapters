"""Native reply tests with an unconnected socket and in-memory callbacks."""

import asyncio
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from ib_async import IB
from algo_trader_broker_sdk import BrokerNewsArticleRequest
from algo_trader_broker_adapter_ibkr_paper import news_article
from algo_trader_broker_adapter_ibkr_paper.adapter import IBKRPaperAdapter
from algo_trader_broker_adapter_ibkr_paper.client import IBAsyncClient
from algo_trader_broker_adapter_ibkr_paper.native_requests import request_future
from algo_trader_broker_adapter_ibkr_paper.settings import IBGatewaySettings

QUERY = BrokerNewsArticleRequest("DJ-N", "DJ-N$123")


def _adapter():
    ib = IB()
    ib.client.getReqId = Mock(side_effect=iter(range(42, 50)))
    ib.client.reqNewsArticle = Mock()
    client = IBAsyncClient(IBGatewaySettings(client_id=20))
    client.ensure_connected = AsyncMock(return_value=ib)
    return IBKRPaperAdapter({}, client=client), ib


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,raw,status,text", [
    (0, "<head>ignore</head><p>Earnings &amp; guidance<br> $100m</p><script>bad</script>", "OK", "Earnings & guidance\n$100m"),
    (0, "Growth < 10%  and\t> 1%.\r\n Next", "OK", "Growth < 10% and > 1%.\nNext"),
    (0, "<style>no</style>  ", "EMPTY", None),
    (0, "x" * 16001, "TRUNCATED", "x" * 16000),
    (1, "encoded PDF", "UNSUPPORTED", None),
    (2, "unknown", "INVALID", None),
])
async def test_article_normalized_and_owned_by_exact_request(kind, raw, status, text):
    adapter, ib = _adapter()
    before = len(ib.errorEvent)

    def send(key, *_):
        ib.errorEvent.emit(key + 1, 354, "No permission", None)
        ib.wrapper.newsArticle(key, kind, raw)

    ib.client.reqNewsArticle.side_effect = send
    result = await adapter.request_news_article(QUERY)
    ib.client.reqNewsArticle.assert_called_once_with(42, "DJ-N", "DJ-N$123", [])
    assert (result.provider_code, result.article_id, result.body_status, result.content) == (
        "DJ-N", "DJ-N$123", status, text,
    )
    assert len(ib.errorEvent) == before
    assert request_future(ib.wrapper, 42) is None
    assert 42 not in getattr(ib.wrapper, "_results", {})


@pytest.mark.asyncio
async def test_article_native_denial_does_not_expose_native_errors_or_masquerade_as_empty():
    adapter, ib = _adapter()

    def deny(key, *_):
        future = request_future(ib.wrapper, key)
        future.set_result([])
        ib.errorEvent.emit(key, 1234, "Provider subscription required for sensitive-id", None)

    ib.client.reqNewsArticle.side_effect = deny
    result = await adapter.request_news_article(QUERY)
    assert result.body_status == "DENIED" and result.content is None
    assert "sensitive-id" not in repr(result)


@pytest.mark.asyncio
async def test_article_timeout_and_cancellation_release_only_their_request(monkeypatch):
    adapter, ib = _adapter()
    before = len(ib.errorEvent)
    monkeypatch.setattr(news_article, "ARTICLE_TIMEOUT", 0.01)
    assert (await adapter.request_news_article(QUERY)).body_status == "TIMEOUT"
    assert request_future(ib.wrapper, 42) is None
    monkeypatch.setattr(news_article, "ARTICLE_TIMEOUT", 10)
    pending = asyncio.create_task(adapter.request_news_article(QUERY))
    await asyncio.sleep(0)
    assert request_future(ib.wrapper, 43) is not None
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    assert request_future(ib.wrapper, 43) is None
    assert len(ib.errorEvent) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout", [False, True])
async def test_typed_article_registry_uses_its_own_table_and_withdraws_cancelled_request(timeout, monkeypatch):
    adapter, ib = _adapter()
    registry = SimpleNamespace(newsArticle=object(), withdraw=Mock())
    ib.wrapper = SimpleNamespace(requests=registry)
    pending = SimpleNamespace(reqId=42, key=object(), withdrawn=False,
                              future=asyncio.get_running_loop().create_future())

    @contextmanager
    def open_request(table):
        assert table is registry.newsArticle
        yield pending

    ib._reqIdRequest = open_request
    if timeout:
        monkeypatch.setattr(news_article, "ARTICLE_TIMEOUT", .01)
        assert (await adapter.request_news_article(QUERY)).body_status == "TIMEOUT"
        registry.withdraw.assert_called_once_with(pending.key)
    else:
        ib.client.reqNewsArticle.side_effect = lambda *args: pending.future.set_result(
            SimpleNamespace(articleType=0, articleText="typed"))
        assert (await adapter.request_news_article(QUERY)).content == "typed"
        registry.withdraw.assert_not_called()
    ib.client.reqNewsArticle.assert_called_once_with(42, "DJ-N", "DJ-N$123", [])
