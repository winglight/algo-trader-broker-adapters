"""Exercise ib_async's actual lazy summary cache without a broker connection."""
import asyncio
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from algo_trader_broker_adapter_ibkr_paper.client import IBAsyncClient
from algo_trader_broker_adapter_ibkr_paper.settings import IBGatewaySettings
from ib_async import IB, Future
from ib_async.objects import AccountValue


def native():
    ib = IB()
    ib.managedAccounts = lambda: ['fixture-a', 'fixture-b']
    return ib


def client_for(ib):
    client = IBAsyncClient(IBGatewaySettings(client_id=20))
    client.ensure_connected = AsyncMock(return_value=ib)
    return client


def value(account, amount):
    return AccountValue(account, 'NetLiquidation', str(amount), 'USD', '')


def test_native_account_pnl_publishes_total_and_realized_samples_independently():
    ib = IB()
    client = client_for(ib)
    client._dispatch_account_summary = Mock()
    assert client._install_pnl_listener(ib)

    pnl = SimpleNamespace(account='fixture-a', modelCode='', dailyPnL=-17.38,
                          realizedPnL=0, unrealizedPnL=213.37)
    ib.pnlEvent.emit(pnl)
    assert client._pnl_snapshots[('fixture-a', '')]['DailyPnL'] == -17.38
    summary = client._dispatch_account_summary.call_args.args[0]
    assert [(item.account, item.tag, item.value) for item in summary] == [
        ('fixture-a', 'DailyPnL', '-17.38'),
        ('fixture-a', 'RealizedPnLToday', '0.0'),
    ]
    pnl.modelCode = 'partial-model'
    ib.pnlEvent.emit(pnl)
    pnl.modelCode = ''
    pnl.dailyPnL = sys.float_info.max
    pnl.realizedPnL = -280.0
    ib.pnlEvent.emit(pnl)
    assert client._pnl_snapshots[('fixture-a', '')]['DailyPnL'] is None
    realized, = client._dispatch_account_summary.call_args.args[0]
    assert (realized.tag, realized.value) == ('RealizedPnLToday', '-280.0')
    pnl.realizedPnL = sys.float_info.max
    ib.pnlEvent.emit(pnl)
    assert client._dispatch_account_summary.call_count == 2


@pytest.mark.asyncio
async def test_position_reads_need_the_subscription_end_and_never_download_positions():
    from algo_trader_broker_adapter_ibkr_paper.client import IBConnectionError
    from algo_trader_broker_adapter_ibkr_paper.options_account_native import PortfolioSubscription

    ib = native()
    ib.isConnected = lambda: True
    ib.client.reqPositions = Mock()
    ib.client.reqAccountUpdates = Mock()
    client = client_for(ib)
    client._ib = ib
    client._connected.set()
    recover = Mock()
    ib.ati_positions = PortfolioSubscription(ib, 'fixture-a', lambda: None, recover)
    with pytest.raises(IBConnectionError, match="no complete observation"):
        await client.get_positions()
    contract = Future("MNQ", "202612", "CME", conId=42)
    ib.wrapper.updatePortfolio(contract, -1, 100, -100, 100, 0, 0, 'fixture-a')
    ib.wrapper.accountDownloadEnd('fixture-b')
    with pytest.raises(IBConnectionError, match="no complete observation"):
        await client.get_positions()
    ib.wrapper.accountDownloadEnd('fixture-a')
    assert (await client.get_positions())[0].position == -1
    ib.wrapper.updatePortfolio(contract, 10, 100, 1000, 100, 0, 0, 'fixture-b')
    assert (await client.get_positions())[0].position == -1
    ib.wrapper.updatePortfolio(contract, -2, 100, -200, 100, 0, 0, 'fixture-a')
    assert (await client.get_positions())[0].position == -2
    ib.wrapper.updatePortfolio(contract, 0, 100, 0, 100, 0, 0, 'fixture-a')
    assert await client.get_positions() == []
    ib.wrapper.updateAccountValue('accountReady', 'false', '', 'fixture-a')
    ib.wrapper.accountDownloadEnd('fixture-a')
    with pytest.raises(IBConnectionError, match="no complete observation"):
        await client.get_positions()
    recover.assert_not_called()
    ib.wrapper.updateAccountValue('accountReady', 'true', '', 'fixture-a')
    ib.wrapper.updateAccountValue('accountReady', 'true', '', 'fixture-a')
    recover.assert_called_once_with()
    ib.client.reqPositions.assert_not_called()
    ib.client.reqAccountUpdates.assert_called_once_with(True, 'fixture-a')


@pytest.mark.asyncio
@pytest.mark.parametrize('initial_image_complete', [False, True])
async def test_invalid_portfolio_push_never_certifies_positions_or_retries_an_incomplete_login(initial_image_complete):
    from algo_trader_broker_adapter_ibkr_paper.client import IBConnectionError
    from algo_trader_broker_adapter_ibkr_paper.options_account_native import PortfolioSubscription

    ib = native()
    ib.isConnected = lambda: True
    ib.client.reqPositions = Mock()
    ib.client.reqExecutions = Mock()
    ib.client.reqAccountUpdates = Mock()
    client = client_for(ib)
    client._ib = ib
    client._connected.set()
    changed, recover = Mock(), Mock()
    ib.ati_positions = PortfolioSubscription(ib, 'fixture-a', changed, recover)
    contract = Future("MNQ", "202612", "CME", conId=42)
    ib.wrapper.updatePortfolio(contract, 2, 100, 200, 100, 0, 0, 'fixture-a')
    if initial_image_complete:
        ib.wrapper.accountDownloadEnd('fixture-a')
        assert (await client.get_positions())[0].position == 2

    ib.wrapper.updatePortfolio(contract, float('nan'), 100, 0, 100, 0, 0, 'fixture-a')
    # Later valid deltas and an end marker on the compromised stream cannot
    # restore the missing pre-gap holdings.
    ib.wrapper.updatePortfolio(contract, 1, 100, 100, 100, 0, 0, 'fixture-a')
    ib.wrapper.accountDownloadEnd('fixture-a')
    ib.wrapper.updatePortfolio(contract, float('inf'), 100, 0, 100, 0, 0, 'fixture-a')
    with pytest.raises(IBConnectionError, match="no complete observation"):
        await client.get_positions()
    assert changed.call_count == int(initial_image_complete)
    assert recover.call_count == int(initial_image_complete)
    ib.client.reqPositions.assert_not_called()
    ib.client.reqExecutions.assert_not_called()
    ib.client.reqAccountUpdates.assert_called_once_with(True, 'fixture-a')


@pytest.mark.asyncio
async def test_concurrent_first_reads_and_cancelled_caller_share_one_native_subscription():
    ib, started = native(), asyncio.Event()
    request_id = 901
    ib.client.getReqId = lambda: request_id

    def request_summary(*_args):
        started.set()

    ib.client.reqAccountSummary = Mock(side_effect=request_summary)
    client = client_for(ib)
    cancelled = asyncio.create_task(client.get_account_summary('fixture-a'))
    await started.wait()
    cancelled.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancelled
    reads = [asyncio.create_task(client.get_account_summary('fixture-a' if n % 2 == 0 else 'fixture-b')) for n in range(100)]
    await asyncio.sleep(0)
    ib.client.reqAccountSummary.assert_called_once()
    ib.wrapper.accountSummary(request_id, 'fixture-a', 'NetLiquidation', '10', 'USD')
    ib.wrapper.accountSummary(request_id, 'fixture-b', 'NetLiquidation', '20', 'USD')
    ib.wrapper.accountSummaryEnd(request_id)
    results = await asyncio.gather(*reads)
    assert [rows[0].value for rows in results] == ['10' if n % 2 == 0 else '20' for n in range(100)]
    # Native subscription updates remain live; no copied response cache.
    ib.wrapper.accountSummary(request_id, 'fixture-a', 'NetLiquidation', '30', 'USD')
    assert (await client.get_account_summary('fixture-a'))[0].value == '30'
    ib.client.reqAccountSummary.assert_called_once()


@pytest.mark.asyncio
async def test_partial_native_cache_does_not_bypass_the_initial_completion_barrier():
    ib, finish, started = native(), asyncio.Event(), asyncio.Event()
    async def load():
        ib.wrapper.acctSummary['a'] = value('fixture-a', 10)
        started.set()
        await finish.wait()
        ib.wrapper.acctSummary['b'] = value('fixture-b', 20)
    ib.reqAccountSummaryAsync = AsyncMock(side_effect=load)
    client = client_for(ib)
    first = asyncio.create_task(client.get_account_summary('fixture-a'))
    await started.wait()
    second = asyncio.create_task(client.get_account_summary('fixture-b'))
    await asyncio.sleep(0)
    assert not second.done()
    finish.set()
    assert (await second)[0].value == '20'
    await first
    assert ib.reqAccountSummaryAsync.await_count == 1


@pytest.mark.asyncio
async def test_cleared_native_cache_cannot_replay_completed_summary_as_fresh_data():
    ib = native()
    async def load():
        ib.wrapper.acctSummary['a'] = value('fixture-a', 10)
    ib.reqAccountSummaryAsync = AsyncMock(side_effect=load)
    client = client_for(ib)
    assert (await client.get_account_summary('fixture-a'))[0].value == '10'
    ib.wrapper.acctSummary.clear()
    assert await client.get_account_summary('fixture-a') == []
    assert await client.get_account_summary('fixture-b') == []
    assert ib.reqAccountSummaryAsync.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('failed', [False, True])
async def test_empty_or_failed_load_does_not_repeatedly_subscribe_until_new_connection(failed):
    ib = native()
    ib.reqAccountSummaryAsync = AsyncMock(side_effect=RuntimeError('native failure') if failed else None)
    client = client_for(ib)
    for _ in range(3):
        if failed:
            with pytest.raises(RuntimeError, match='native failure'):
                await client.get_account_summary()
        else:
            assert await client.get_account_summary() == []
    assert ib.reqAccountSummaryAsync.await_count == 1
    replacement = native()
    async def load_new():
        replacement.wrapper.acctSummary['a'] = value('fixture-a', 40)
    replacement.reqAccountSummaryAsync = AsyncMock(side_effect=load_new)
    client.ensure_connected.return_value = replacement
    assert (await client.get_account_summary())[0].value == '40'
    replacement.reqAccountSummaryAsync.assert_awaited_once()
