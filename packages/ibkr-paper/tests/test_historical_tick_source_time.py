"""Native historical callbacks never manufacture a missing provider clock."""
from datetime import datetime, timezone
import asyncio
from types import SimpleNamespace as N

import pytest

from ._native_fixture import market_contracts, requests, settle_request
from algo_trader_broker_adapter_ibkr_paper.native_requests import start_request

from algo_trader_broker_adapter_ibkr_paper.adapter import IBKRPaperAdapter
from algo_trader_broker_adapter_ibkr_paper.client import _build_historical_tick, _build_tick_by_tick, IBAsyncClient
from algo_trader_broker_adapter_ibkr_paper.settings import IBGatewaySettings


@pytest.mark.parametrize('value', [None, '', 'garbage', '2026-11-13', datetime(2026,11,13),
    float('nan'), float('inf'), True])
def test_missing_or_ambiguous_source_time_is_not_replaced_by_receipt(value):
    tick=N(priceBid=600, priceAsk=601, sizeBid=1, sizeAsk=2)
    if value is not None:tick.time=value
    assert _build_historical_tick(tick) is None
    tick.price, tick.size = 600, 1
    assert _build_tick_by_tick(tick) is None


@pytest.mark.parametrize('value', [datetime(2026,11,13,22,tzinfo=timezone.utc),
    '2026-11-13T22:00:00Z', 1794607200])
def test_provider_time_survives_pair_conversion(value):
    tick=_build_historical_tick(N(time=value,priceBid=600,priceAsk=601,sizeBid=1,sizeAsk=2))
    assert tick.time==datetime(2026,11,13,22,tzinfo=timezone.utc)
    assert (tick.bid_price,tick.ask_price,tick.bid_size,tick.ask_size)==(600,601,1,2)
    real_trade=_build_tick_by_tick(N(time=value,price=600,size=1))
    assert real_trade.time==tick.time and real_trade.price==600


@pytest.mark.asyncio
async def test_tick_by_tick_adapter_returns_a_lazy_native_stream(monkeypatch):
    contract = {"conId":42, "secType":"FUT", "localSymbol":"MNQZ6"}
    adapter = object.__new__(IBKRPaperAdapter)
    requested = []

    async def qualify(value):
        assert value == contract
        return contract

    async def native(value, **kwargs):
        requested.append((value, kwargs))
        yield "native trade"

    adapter._client = N(stream_tick_by_tick_data=native)
    monkeypatch.setattr(adapter, '_qualify_contract_object', qualify)
    stream = await adapter.stream_tick_by_tick_data(contract, tick_type="Last", number_of_ticks=0)
    assert requested == []
    assert await anext(stream) == "native trade"
    await stream.aclose()
    assert requested == [(contract, {"tick_type":"Last", "number_of_ticks":0})]


@pytest.mark.asyncio
async def test_actual_client_callback_discards_missing_clock_and_requests_native_bid_ask(monkeypatch):
    from ib_async import Stock
    at=datetime(2026,11,13,22,tzinfo=timezone.utc)
    seen=[]
    async def ticks(*args,**kwargs):
        seen.append((args,kwargs))
        return [N(priceBid=700,priceAsk=701,sizeBid=9,sizeAsk=9),
            N(time=at,priceBid=600,priceAsk=601,sizeBid=1,sizeAsk=2)]
    client=IBAsyncClient(IBGatewaySettings())
    async def run(fn):return await fn(N(reqHistoricalTicksAsync=ticks))
    monkeypatch.setattr(client,'_run_with_ib_async',run)
    result=await client.get_historical_ticks(Stock('QQQ','SMART','USD'),end_datetime=at,
        number_of_ticks=1000,what_to_show='BID_ASK',use_rth=False)
    assert len(result)==1 and result[0].time==at and result[0].bid_price==600
    assert seen[0][0][3:]==(1000,'BID_ASK') and seen[0][1]['useRth'] is False


@pytest.mark.asyncio
@pytest.mark.parametrize('cancel',[False,True])
async def test_canceled_native_read_releases_only_its_own_wrapper_request(monkeypatch,cancel):
    from ib_async import IB,Stock
    ib=IB();stock=Stock('QQQ','SMART','USD')
    other=start_request(ib.wrapper, 900,stock)
    requested=asyncio.Event()
    monkeypatch.setattr(ib.client,'getReqId',lambda:1000)
    monkeypatch.setattr(ib.client,'reqHistoricalTicks',lambda *args:requested.set())
    client=IBAsyncClient(IBGatewaySettings())
    async def run(fn):return await fn(ib)
    monkeypatch.setattr(client,'_run_with_ib_async',run)
    task=asyncio.create_task(client.get_historical_ticks(stock,number_of_ticks=1000,what_to_show='BID_ASK',use_rth=False))
    await requested.wait()
    if cancel:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):await task
    else:
        with pytest.raises(TimeoutError):await asyncio.wait_for(task,.01)
    assert requests(ib.wrapper)=={900:other}
    if hasattr(ib.wrapper, "_results"):
        assert 1000 not in ib.wrapper._results and 1000 not in market_contracts(ib.wrapper)
    ib.wrapper.historicalTicksBidAsk(1000,[],True)
    assert requests(ib.wrapper)=={900:other}
    settle_request(ib.wrapper, 900)


@pytest.mark.asyncio
async def test_tick_stream_reports_overflow_instead_of_replaying_a_partial_sequence(monkeypatch):
    from eventkit import Event
    from ib_async import Future
    from algo_trader_broker_adapter_ibkr_paper.exceptions import IBMarketDataError

    ticker = N(tickByTicks=[], updateEvent=Event("native-callback"))
    ib = N(pendingTickersEvent=None, disconnectedEvent=Event("disconnected"),
           reqTickByTickData=lambda *_: ticker, cancelTickByTickData=lambda *_: None)
    client = IBAsyncClient(IBGatewaySettings(market_data_queue_size=1))

    async def connected():
        return ib

    async def call(operation):
        return operation(ib)

    monkeypatch.setattr(client, "ensure_connected", connected)
    monkeypatch.setattr(client, "_run_with_ib", call)
    stream = client.stream_tick_by_tick_data(Future("MNQ", "202612", "CME"), tick_type="Last")
    waiting = asyncio.create_task(anext(stream))
    await asyncio.sleep(0)
    at = datetime(2026, 12, 1, 15, tzinfo=timezone.utc)
    ticker.tickByTicks = [N(time=at, price=100, size=1), N(time=at, price=101, size=1)]
    ticker.updateEvent.emit(ticker)
    with pytest.raises(IBMarketDataError, match="continuity lost"):
        await waiting
