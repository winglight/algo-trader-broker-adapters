import asyncio

import pytest
from ib_async import IB
from ._native_fixture import requests
from algo_trader_broker_adapter_ibkr_paper.options_account_native import (
    CompletedOrderHistoryUnavailable, completed_orders, open_orders,
)
from algo_trader_broker_adapter_ibkr_paper.client import IBAsyncClient
from algo_trader_broker_adapter_ibkr_paper.native_requests import start_request


@pytest.mark.asyncio
async def test_connection_startup_preserves_account_reads_without_order_downloads():
    from ib_async import StartupFetch
    from algo_trader_broker_adapter_ibkr_paper.settings import IBGatewaySettings
    observed = []
    class Native:
        async def connectAsync(self, host, port, *, clientId, timeout, readonly, fetchFields):
            observed.append(fetchFields)
    client = IBAsyncClient(IBGatewaySettings(client_id=40))
    native = Native()
    client._ib_factory = lambda: native
    await client.connect()
    order_reads = StartupFetch.ORDERS_OPEN | StartupFetch.ORDERS_COMPLETE | StartupFetch.EXECUTIONS
    assert observed == [~order_reads]
    assert not observed[0] & order_reads
    assert observed[0] & StartupFetch.ACCOUNT_UPDATES


@pytest.mark.asyncio
@pytest.mark.parametrize('reader,key,method',[
    (open_orders,'openOrders','reqAllOpenOrders'),
])
async def test_timed_out_download_releases_its_actual_native_future_and_allows_recovery(monkeypatch,reader,key,method):
    ib=IB()
    monkeypatch.setattr(ib.client,method,lambda *args:None)
    with pytest.raises(asyncio.TimeoutError):
        await reader(ib,'DU_SYNTHETIC',timeout=0.001)
    if hasattr(ib.wrapper, 'requests'):
        assert not requests(ib.wrapper)[key].done()
        ib.wrapper.openOrderEnd()
    else:
        assert key not in ib.wrapper._futures and key not in ib.wrapper._results
    monkeypatch.setattr(ib.client,method,lambda *args:ib.wrapper.openOrderEnd())
    result=await reader(ib,'DU_SYNTHETIC',timeout=1)
    assert result['orders']==[] and key not in requests(ib.wrapper)


@pytest.mark.asyncio
async def test_completed_timeout_keeps_native_channel_until_real_end_before_next_capture(monkeypatch):
    ib = IB(); calls = []
    monkeypatch.setattr(ib.client, 'reqCompletedOrders', lambda *_: calls.append('request'))
    with pytest.raises(asyncio.TimeoutError):
        await completed_orders(ib, 'DU_SYNTHETIC', timeout=.001)
    pending = requests(ib.wrapper)['completedOrders']
    assert not pending.done()
    with pytest.raises(asyncio.TimeoutError):
        await completed_orders(ib, 'DU_SYNTHETIC', timeout=.001)
    assert calls == ['request'], 'No second unnumbered download can mix with the timed-out source.'
    ib.wrapper.completedOrdersEnd()
    monkeypatch.setattr(ib.client, 'reqCompletedOrders', lambda *_: ib.wrapper.completedOrdersEnd())
    assert (await completed_orders(ib, 'DU_SYNTHETIC', timeout=1))['orders'] == []


@pytest.mark.asyncio
async def test_download_cleanup_does_not_end_a_replaced_consumer_future(monkeypatch):
    ib=IB();other=None
    def replace(*args):
        nonlocal other
        ib.wrapper.completedOrdersEnd()
        other = start_request(ib.wrapper, 'completedOrders')
    monkeypatch.setattr(ib.client,'reqCompletedOrders',replace)
    await completed_orders(ib,'DU_SYNTHETIC',timeout=1)
    assert requests(ib.wrapper)['completedOrders'] is other and not other.done()
    ib.wrapper.completedOrdersEnd()


@pytest.mark.asyncio
async def test_account_reader_drains_old_download_before_starting_a_complete_capture(monkeypatch):
    ib=IB();pending=start_request(ib.wrapper, 'completedOrders');calls=[]
    def start(api_only):
        assert pending.done() and api_only is False
        calls.append('new-full-window')
        ib.wrapper.completedOrdersEnd()
    monkeypatch.setattr(ib.client,'reqCompletedOrders',start)
    asyncio.get_running_loop().call_soon(ib.wrapper.completedOrdersEnd)
    result=await completed_orders(ib,'DU_SYNTHETIC',timeout=1)
    assert calls==['new-full-window'] and result['orders']==[]


@pytest.mark.asyncio
async def test_ordinary_collector_does_not_replace_account_reader_request(monkeypatch):
    ib=IB();pending=start_request(ib.wrapper, 'completedOrders')
    def forbidden(*args,**kwargs):raise AssertionError('Would orphan native account request')
    monkeypatch.setattr(ib,'reqCompletedOrdersAsync',forbidden)
    client=object.__new__(IBAsyncClient)
    async def run(operation):return await operation(ib)
    monkeypatch.setattr(client,'_run_with_ib_async',run)
    asyncio.get_running_loop().call_soon(ib.wrapper.completedOrdersEnd)
    assert await client.request_completed_orders()==[]
    assert pending.done()


@pytest.mark.asyncio
async def test_cancelled_startup_history_is_not_request_cancellation_or_a_complete_page(monkeypatch):
    ib = IB()
    if hasattr(ib.wrapper, 'requests'):
        pytest.skip('covers the legacy wrapper retaining an already-cancelled future')
    pending = ib.wrapper.startReq('completedOrders')
    pending.cancel()  # connectAsync startup timeout leaves this native identity.
    calls = []
    monkeypatch.setattr(ib.client, 'reqCompletedOrders', lambda *_: calls.append('new'))
    with pytest.raises(CompletedOrderHistoryUnavailable):
        await completed_orders(ib, 'DU_SYNTHETIC', timeout=1)
    assert not calls
    assert ib.wrapper._futures['completedOrders'] is pending
    # Only the real late native end marker retires the outstanding download.
    ib.wrapper.completedOrdersEnd()
    monkeypatch.setattr(ib.client, 'reqCompletedOrders', lambda *_: ib.wrapper.completedOrdersEnd())
    assert (await completed_orders(ib, 'DU_SYNTHETIC', timeout=1))['orders'] == []


@pytest.mark.asyncio
async def test_http_caller_cancellation_still_propagates_without_cancelling_shared_history():
    ib = IB()
    pending = start_request(ib.wrapper, 'completedOrders')
    task = asyncio.create_task(completed_orders(ib, 'DU_SYNTHETIC', timeout=1))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not pending.done() and requests(ib.wrapper)['completedOrders'] is pending
    ib.wrapper.completedOrdersEnd()


@pytest.mark.asyncio
async def test_ordinary_collector_keeps_running_after_cancelled_startup_history(monkeypatch):
    ib = IB()
    if hasattr(ib.wrapper, 'requests'):
        pytest.skip('covers the legacy wrapper retaining an already-cancelled future')
    pending = ib.wrapper.startReq('completedOrders')
    pending.cancel()
    client = object.__new__(IBAsyncClient)
    async def run(operation):
        return await operation(ib)
    monkeypatch.setattr(client, '_run_with_ib_async', run)
    assert await client.request_completed_orders() == []
    assert ib.wrapper._futures['completedOrders'] is pending
    ib.wrapper.completedOrdersEnd()
