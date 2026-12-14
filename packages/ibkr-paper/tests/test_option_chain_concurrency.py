"""Exercise native chain I/O overlap without an IB connection."""
import asyncio
from dataclasses import asdict, replace
from itertools import count
from types import SimpleNamespace

import pytest
from ib_async import IB, Option

from algo_trader_broker_adapter_ibkr_paper import IBKRPaperAdapter
from algo_trader_broker_adapter_ibkr_paper.options_history import session_bars
from algo_trader_broker_sdk.options import (
    BrokerOptionBinding, OptionContractQuery, OptionHistoryRequest, OptionScope, timestamp,
)
from ._native_fixture import requests, settle_request

SCOPE = OptionScope('options/1.0', 'a' * 64, 'fixture', 1, 'account', 'paper')


def history(index):
    binding = BrokerOptionBinding('ibkr', '1', 'paper', SCOPE.account, f'opt_{index:064x}', str(index),
                                  'fixture', 'SMART', '2025-12-01T12:00:00Z', '1')
    return OptionHistoryRequest(**asdict(SCOPE), bindings=(binding,), feed='provider_native',
        purpose='RESEARCH', max_age_ms=30000, max_leg_skew_ms=2000, data_kind='BAR',
        time_from='2025-12-01T14:30:00Z', time_to='2025-12-01T21:00:00Z',
        adjustment='raw', cursor=None, limit=1500, timeframe='15Min')


@pytest.mark.parametrize('start, close', [
    ('2025-07-02T13:30:00Z', '2025-07-02T20:15:00Z'),
    ('2025-11-28T14:30:00Z', '2025-11-28T18:00:00Z'),
    ('2025-11-28T14:30:00Z', '2025-11-28T18:15:00Z'),
])
def test_late_and_short_sessions_follow_new_york_time(start, close):
    query = replace(history(1), time_from=start, time_to=close)
    assert session_bars(query, timestamp(start), timestamp(close))


@pytest.mark.parametrize('change', [
    {'timeframe': '1Min'}, {'data_kind': 'TRADE'}, {'data_kind': 'QUOTE'}, {'limit': 5},
    {'time_from': '2025-12-01T14:00:00Z'}, {'time_to': '2025-12-02T21:00:00Z'},
    {'cursor': 'another-page'}, {'purpose': 'PROTECTION'}, {'purpose': 'ENTRY'},
])
def test_only_whole_session_research_bars_use_volume_slots(change):
    query = replace(history(1), **change)
    assert not session_bars(query, timestamp(query.time_from), timestamp(query.time_to))


@pytest.mark.asyncio
async def test_volume_connection_reuses_a_market_only_handshake(monkeypatch):
    from algo_trader_broker_adapter_ibkr_paper.options_volume_connection import OptionVolumeConnection

    ib = IB()
    active = SimpleNamespace(client=SimpleNamespace(host='gateway', port=4004))
    calls = []

    async def handshake(host, port, client_id, *, timeout):
        assert (host, port, timeout) == ('gateway', 4004, 2)
        assert client_id != 0 and ib.wrapper.clientId == client_id
        calls.append('handshake')

    def unexpected_account_read(*args, **kwargs):
        pytest.fail('A historical volume connection must not download positions, orders or executions')

    monkeypatch.setattr('ib_async.IB', lambda: ib)
    monkeypatch.setattr(ib.client, 'connectAsync', handshake)
    monkeypatch.setattr(ib.client, 'isReady', lambda: True)
    monkeypatch.setattr(ib, 'managedAccounts', lambda: ['owner'])
    monkeypatch.setattr(ib, 'disconnect', lambda: calls.append('disconnect'))
    monkeypatch.setattr(ib, 'connectAsync', unexpected_account_read)
    for name in ('reqPositions', 'reqOpenOrders', 'reqAllOpenOrders', 'reqCompletedOrders', 'reqExecutions'):
        monkeypatch.setattr(ib.client, name, unexpected_account_read)

    async def read(connection):
        assert connection is ib
        calls.append('historical_volume')
        return 'volume'

    pool = OptionVolumeConnection()
    try:
        assert await pool.run(active, 'owner', read) == 'volume'
        assert await pool.run(active, 'owner', read) == 'volume'
    finally:
        pool.close()
    assert calls == ['handshake', 'historical_volume', 'historical_volume', 'disconnect']


@pytest.mark.asyncio
async def test_volume_slots_bound_parallel_requests_and_preserve_tick_pacing(monkeypatch):
    ib, adapter = IB(), IBKRPaperAdapter({})
    ids = count(1)
    sent, cancelled = [], []
    full, replaced = asyncio.Event(), asyncio.Event()

    async def connection(_, operation):
        return await operation(ib, SimpleNamespace(scope=SCOPE, native_account_ref="test-account"))

    def bars(req_id, contract, end, duration, interval, what, rth, *_):
        assert (duration, interval, what, rth) == ('1 D', '15 mins', 'TRADES', True)
        sent.append(req_id)
        if len(sent) == 8:
            full.set()
        if len(sent) == 9:
            replaced.set()

    async def volume_connection(active, account, operation):
        assert account == 'test-account'
        return await operation(ib)
    monkeypatch.setattr(adapter, '_option_read', connection)
    monkeypatch.setattr(adapter._option_volume_connection, 'run', volume_connection)
    monkeypatch.setattr(adapter, '_option_bound_contracts', lambda r: [
        Option('QQQ', '20991218', 500, 'C', conId=int(r.bindings[0].broker_contract_id))])
    monkeypatch.setattr(ib.client, 'getReqId', lambda: next(ids))
    monkeypatch.setattr(ib.client, 'reqHistoricalData', bars)
    monkeypatch.setattr(ib.client, 'cancelHistoricalData', cancelled.append)
    adapter._option_history_next = next_tick = asyncio.get_running_loop().time() + 60
    tasks = [asyncio.create_task(adapter.option_history(history(i))) for i in range(1, 10)]
    tick = asyncio.create_task(adapter.option_history(replace(history(10), data_kind='TRADE')))
    try:
        await asyncio.wait_for(full.wait(), 1)
        assert len(sent) == len(requests(ib.wrapper)) == 8 and not tick.done()
        assert adapter._option_history_next == next_tick
        tasks[0].cancel()
        await asyncio.wait_for(replaced.wait(), 1)
        assert cancelled == [sent[0]] and len(requests(ib.wrapper)) == 8
        for req_id in sent[1:]:
            settle_request(ib.wrapper, req_id, [])
        pages = await asyncio.gather(*tasks[1:])
        assert all(page.complete and not page.bars for page in pages)
        assert not requests(ib.wrapper) and not tick.done()
    finally:
        for task in [*tasks, tick]:
            task.cancel()
        await asyncio.gather(*tasks, tick, return_exceptions=True)


@pytest.mark.asyncio
async def test_completed_session_volume_timeout_cancels_the_native_bar_request(monkeypatch):
    from algo_trader_broker_sdk import BrokerConnectionError
    from algo_trader_broker_adapter_ibkr_paper import options_history

    ib, adapter = IB(), IBKRPaperAdapter({})
    sent, cancelled = [], []
    monkeypatch.setattr(options_history, 'SESSION_VOLUME_TIMEOUT', .01)
    monkeypatch.setattr(ib.client, 'getReqId', lambda: 42)
    monkeypatch.setattr(ib.client, 'reqHistoricalData', lambda req_id, *args: sent.append(req_id))
    monkeypatch.setattr(ib.client, 'cancelHistoricalData', cancelled.append)
    request = history(1)
    with pytest.raises(BrokerConnectionError) as stopped:
        await options_history.native_page(adapter, ib, Option('QQQ','20991218',500,'C'), request,
            timestamp(request.time_from), timestamp(request.time_to), rth=True)
    assert stopped.value.details['operation'] == 'OPTION_SESSION_VOLUME'
    assert sent == cancelled == [42] and not requests(ib.wrapper)


@pytest.mark.asyncio
@pytest.mark.parametrize('listed', [True, False])
async def test_exact_listing_overlaps_cold_directory_and_obeys_membership(monkeypatch, listed):
    adapter = IBKRPaperAdapter({})
    started, finished = asyncio.Event(), asyncio.Event()
    query = OptionContractQuery(**asdict(SCOPE), underlying='QQQ', expiry_from='2099-12-18',
        expiry_to='2099-12-18', right=None, strike_min=None, strike_max=None, cursor=None, limit=40)

    async def connection(_, operation):
        return await operation(None, SimpleNamespace(scope=SCOPE))

    async def directory(_, symbol):
        await asyncio.wait_for(started.wait(), 1)
        return 100, SimpleNamespace(expirations={'20991218'} if listed else set())

    async def listing(_, bound, symbol, expiry):
        assert (symbol, expiry) == ('QQQ', '20991218')
        started.set()
        try:
            if not listed:
                await asyncio.Future()
            return (), '2025-12-01T12:00:00Z', 0, 0, False
        finally:
            finished.set()

    monkeypatch.setattr(adapter, '_option_read', connection)
    monkeypatch.setattr(adapter, '_option_chain_parameters', directory)
    monkeypatch.setattr(adapter, '_option_expiry_listing', listing)
    page = await adapter.list_option_contracts(query)
    assert page.complete and not page.contracts and finished.is_set()


@pytest.mark.asyncio
async def test_directory_and_known_unlisted_date_skip_native_listing(monkeypatch):
    adapter = IBKRPaperAdapter({})
    query = OptionContractQuery(**asdict(SCOPE), underlying='QQQ', expiry_from='2099-12-18',
        expiry_to='2099-12-18', right=None, strike_min=None, strike_max=None, cursor=None, limit=40)
    calls = []

    async def connection(_, operation):
        return await operation(None, SimpleNamespace(scope=SCOPE))

    async def directory(_, symbol):
        return 100, SimpleNamespace(expirations=set())

    async def listing(*args):
        calls.append(args)

    monkeypatch.setattr(adapter, '_option_read', connection)
    monkeypatch.setattr(adapter, '_option_chain_parameters', directory)
    monkeypatch.setattr(adapter, '_option_expiry_listing', listing)
    assert (await adapter.list_option_contracts(replace(query, expirations_only=True))).listed_expirations == ()
    assert not (await adapter.list_option_contracts(query)).contracts
    assert not calls


def centered_query(symbol='SPY', **changes):
    query = OptionContractQuery(**asdict(SCOPE), underlying=symbol, expiry_from='2099-12-18',
        expiry_to='2099-12-18', right=None, strike_min='490', strike_max='510', strike_center='500',
        cursor=None, limit=40)
    return replace(query, **changes)


@pytest.mark.asyncio
@pytest.mark.parametrize('symbol, ambiguous', [('SPY', False), ('QQQ', True), ('GLD', False)])
async def test_bounded_cold_window_verifies_every_exact_key_without_wildcard(monkeypatch, symbol, ambiguous):
    from ib_async import ContractDetails

    adapter = IBKRPaperAdapter({})
    checked, active, peak = [], 0, 0

    async def connection(_, operation):
        return await operation(None, SimpleNamespace(scope=SCOPE))

    async def directory(_, root, *, max_age=60):
        assert max_age == (300 if root in {'SPY', 'QQQ'} else 60)
        return 100, SimpleNamespace(expirations={'20991218'}, strikes={400, *range(490, 510), 550})

    async def listing(*args):
        pytest.fail('a bounded workbench query must not submit a wildcard')

    async def details(_, key, *, both_rights=False):
        nonlocal active, peak
        assert both_rights
        active += 1
        peak = max(peak, active)
        checked.append(key.strike)
        await asyncio.sleep(0)
        active -= 1
        strike = int(key.strike)
        rows = []
        for right in ('C', 'P'):
            contract = Option(symbol, '20991218', strike, right, 'SMART', multiplier='100',
                              currency='USD', tradingClass=symbol, conId=2 * strike + int(right == 'P'),
                              localSymbol=f'{symbol:<6}991218{right}{strike * 1000:08d}')
            rows.append(ContractDetails(contract=contract, underConId=100, underSymbol=symbol,
                                        underSecType='STK', validExchanges='SMART', minTick=.01))
        return [*rows, rows[0]] if ambiguous and key.strike == '500' else rows

    monkeypatch.setattr(adapter, '_option_read', connection)
    monkeypatch.setattr(adapter, '_option_chain_parameters', directory)
    monkeypatch.setattr(adapter, '_option_expiry_listing', listing)
    monkeypatch.setattr(adapter, '_details', details)
    page = await asyncio.wait_for(adapter.list_option_contracts(centered_query(symbol)), 1)
    assert peak == 16 and checked[:4] == ['500', '499', '501', '498']
    assert len(set(checked)) == 20 and page.checked_candidates == 40
    assert len(page.contracts) == len(page.bindings) == (39 if ambiguous else 40)
    assert page.complete == (not ambiguous) and page.next_cursor is None


@pytest.mark.asyncio
async def test_cold_workbench_overlaps_bounded_strike_hints_with_native_parameters(monkeypatch):
    from ib_async import ContractDetails

    adapter = IBKRPaperAdapter({})
    hints_started = asyncio.Event()
    calls = []

    async def connection(_, operation):
        return await operation(None, SimpleNamespace(scope=SCOPE))

    async def parameters(_, symbol, *, max_age):
        assert max_age == 300
        await hints_started.wait()
        assert sorted(calls) == ['499', '500', '501']
        return 100, SimpleNamespace(expirations={'20991218'}, strikes={500, 500.5})

    async def details(_, key, *, both_rights=False):
        assert both_rights
        calls.append(key.strike)
        if len(calls) == 3:
            hints_started.set()
        strike = float(key.strike)
        return [ContractDetails(contract=Option('QQQ', '20991218', strike, right, 'SMART',
            multiplier='100', currency='USD', tradingClass='QQQ', conId=int(strike * 2) * 2 + index,
            localSymbol=f'QQQ   991218{right}{int(strike * 1000):08d}'),
            underConId=100, underSymbol='QQQ', underSecType='STK', validExchanges='SMART', minTick=.01)
            for index, right in enumerate(('C', 'P'))]

    monkeypatch.setattr(adapter, '_option_read', connection)
    monkeypatch.setattr(adapter, '_option_chain_parameters', parameters)
    monkeypatch.setattr(adapter, '_details', details)
    request = centered_query('QQQ', strike_min='499', strike_max='501')
    page = await asyncio.wait_for(adapter.list_option_contracts(request), 1)
    assert calls == ['499', '500', '501', '500.5']
    assert page.complete and page.checked_candidates == 4
    assert {(row.key.strike, row.key.right) for row in page.contracts} == {
        ('500','C'), ('500','P'), ('500.5','C'), ('500.5','P')}


@pytest.mark.asyncio
@pytest.mark.parametrize('change', [{'limit': 4}, {'strike_page': 0}, {'right': 'C'}, {'underlying': 'IWM'}])
async def test_narrow_queries_do_not_start_a_speculative_listing(monkeypatch, change):
    adapter = IBKRPaperAdapter({})
    calls = []

    async def connection(_, operation):
        return await operation(None, SimpleNamespace(scope=SCOPE))

    async def directory(_, symbol):
        await asyncio.sleep(0)
        return 100, SimpleNamespace(expirations={'20991218'}, strikes={499, 500})

    async def listing(*args):
        calls.append(args)

    async def details(*args, **kwargs):
        return []

    monkeypatch.setattr(adapter, '_option_read', connection)
    monkeypatch.setattr(adapter, '_option_chain_parameters', directory)
    monkeypatch.setattr(adapter, '_option_expiry_listing', listing)
    monkeypatch.setattr(adapter, '_details', details)
    assert (await adapter.list_option_contracts(centered_query(**change))).complete
    assert not calls


@pytest.mark.asyncio
@pytest.mark.parametrize('options', [{'strike_min': '450', 'strike_max': '550'}, {'strike_min': None, 'strike_max': None, 'strike_center': None}])
async def test_large_or_unbounded_listing_timeout_never_reports_a_partial_page(monkeypatch, options):
    adapter = IBKRPaperAdapter({})

    async def connection(_, operation):
        return await operation(None, SimpleNamespace(scope=SCOPE))

    async def directory(_, symbol, **_kwargs):
        return 100, SimpleNamespace(expirations={'20991218'}, strikes=set(range(400, 601)))

    async def listing(*args):
        raise TimeoutError

    async def details(*args):
        pytest.fail('must not truncate a larger universe to the first 40 contracts')

    monkeypatch.setattr(adapter, '_option_read', connection)
    monkeypatch.setattr(adapter, '_option_chain_parameters', directory)
    monkeypatch.setattr(adapter, '_option_expiry_listing', listing)
    monkeypatch.setattr(adapter, '_details', details)
    with pytest.raises(TimeoutError):
        await adapter.list_option_contracts(centered_query(**options))
