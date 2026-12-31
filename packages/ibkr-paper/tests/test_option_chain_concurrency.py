"""Exercise native chain I/O overlap without an IB connection."""
import asyncio
from copy import copy
from dataclasses import asdict, replace
from itertools import count
from types import SimpleNamespace

import pytest
from ib_async import IB, ContractDetails, Option, OptionChain, Stock

from algo_trader_broker_adapter_ibkr_paper import IBKRPaperAdapter, options_reads
from algo_trader_broker_adapter_ibkr_paper.options_history import session_bars
from algo_trader_broker_sdk import BrokerConnectionError, BrokerContractError
from algo_trader_broker_sdk.options import (
    BrokerOptionBinding, OptionContractQuery, OptionHistoryRequest, OptionScope, OptionVerifiedAccount, timestamp,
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


def full_catalog(monkeypatch):
    ib = IB()
    monkeypatch.setattr(ib, 'isConnected', lambda: True)
    monkeypatch.setattr(ib, 'managedAccounts', lambda: ['DU-OPTIONS-FIXTURE'])

    async def on_connection(read):
        return await read(ib)

    async def parameters(*args):
        return [OptionChain('SMART', '100', 'NVDA', '100', {'20991218'}, {500.})]

    async def stock(instrument):
        assert instrument.secType == 'STK'
        return [ContractDetails(contract=Stock('NVDA', 'SMART', 'USD', conId=100))]

    monkeypatch.setattr(ib, 'reqSecDefOptParamsAsync', parameters)
    monkeypatch.setattr(ib, 'reqContractDetailsAsync', stock)
    client = SimpleNamespace(connection_state_snapshot=lambda: dict(connected=True, connected_since=1),
                             read_options=on_connection)
    adapter = IBKRPaperAdapter({}, client=client)
    adapter.bind_option_account(OptionVerifiedAccount(SCOPE, 'IBKR', 'DU-OPTIONS-FIXTURE'))
    query = centered_query('NVDA', strike_min=None, strike_max=None, strike_center=None, limit=1)
    return ib, adapter, query


def expiry_rows():
    return [ContractDetails(contract=Option('NVDA', '20991218', 500, side, 'SMART', multiplier='100',
                currency='USD', tradingClass='NVDA', conId=number, localSymbol=f'NVDA  991218{side}00500000'),
                underConId=100, underSymbol='NVDA', underSecType='STK', validExchanges='SMART', minTick=.01)
            for number, side in enumerate(('C', 'P'), 1)]


@pytest.mark.asyncio
async def test_full_expiry_owns_a_bounded_budget_and_shares_only_a_completed_result(monkeypatch):
    ib, adapter, query = full_catalog(monkeypatch)
    assert adapter._qualification_timeout < options_reads.NATIVE_EXPIRY_LISTING_TIMEOUT < 20
    await adapter.list_option_contracts(replace(query, expirations_only=True))
    adapter._qualification_timeout = .002
    calls = []

    async def slow(instrument):
        calls.append(instrument)
        await asyncio.sleep(.02)
        # A different request with identical economics is not this request.
        ib.errorEvent.emit(22, 10197, 'unrelated live data', copy(instrument))
        return expiry_rows()

    monkeypatch.setattr(ib, 'reqContractDetailsAsync', slow)
    first, duplicate = await asyncio.gather(*(adapter.list_option_contracts(query) for _ in range(2)))
    assert len(calls) == 1 and first.contracts == duplicate.contracts
    last = await adapter.list_option_contracts(replace(query, cursor=first.next_cursor))
    assert not first.complete and last.complete
    assert first.observed_at == last.observed_at == duplicate.observed_at
    assert [row.key.right for row in first.contracts + last.contracts] == ['C', 'P']


@pytest.mark.asyncio
@pytest.mark.parametrize('stage,kind', [
    ('OPTION_UNDERLYING', TimeoutError), ('OPTION_PARAMETERS', ConnectionError),
    ('OPTION_EXPIRY_QUEUE', TimeoutError), ('OPTION_EXPIRY_LISTING', TimeoutError),
    ('OPTION_EXPIRY_LISTING', ConnectionError), ('OPTION_CONNECTION', ConnectionError),
])
async def test_catalog_failure_preserves_stage_and_redacts_native_content(monkeypatch, caplog, stage, kind):
    ib, adapter, query = full_catalog(monkeypatch)
    listeners = len(ib.errorEvent)

    async def fail(*args):
        if stage == 'OPTION_EXPIRY_LISTING' and kind is TimeoutError:
            await asyncio.Future()
        raise kind('private-native-body')

    if stage in ('OPTION_UNDERLYING', 'OPTION_PARAMETERS'):
        query = replace(query, expirations_only=True)
        monkeypatch.setattr(ib, 'reqContractDetailsAsync' if stage == 'OPTION_UNDERLYING'
                            else 'reqSecDefOptParamsAsync', fail)
    elif stage == 'OPTION_CONNECTION':
        monkeypatch.setattr(adapter._client, 'read_options', fail)
    else:
        await adapter.list_option_contracts(replace(query, expirations_only=True))
        monkeypatch.setattr(options_reads, 'NATIVE_EXPIRY_LISTING_TIMEOUT', .02)
        if stage == 'OPTION_EXPIRY_QUEUE':
            monkeypatch.setattr(adapter, '_option_contract_detail_slots', asyncio.Semaphore(0))
        else:
            monkeypatch.setattr(ib, 'reqContractDetailsAsync', fail)
    with pytest.raises(BrokerConnectionError) as caught:
        await asyncio.wait_for(adapter.list_option_contracts(query), 1)
    details = caught.value.details
    assert details['resource_kind'] == 'OPTION_CONTRACTS' and details['operation'] == stage
    assert details['expiry'] == query.expiry_from and details['error_type'] == kind.__name__
    assert stage in caplog.text and 'expiry=2099-12-18' in caplog.text
    assert not any(secret in (caplog.text + str(caught.value.to_payload()))
                   for secret in ('private-native-body', 'DU-OPTIONS-FIXTURE', SCOPE.execution_target))
    assert not adapter._option_expiry_listings and not adapter._option_expiry_pages
    assert not adapter._option_catalog and len(ib.errorEvent) == listeners
    if stage == 'OPTION_EXPIRY_QUEUE':
        assert details['native_ms'] == 0


@pytest.mark.asyncio
async def test_real_native_refusal_after_first_row_does_not_publish_a_partial_page(monkeypatch):
    ib, adapter, query = full_catalog(monkeypatch)
    await adapter.list_option_contracts(replace(query, expirations_only=True))
    listeners = len(ib.errorEvent)

    def refuse(req_id, instrument):
        ib.wrapper.contractDetails(req_id, expiry_rows()[0])
        ib.wrapper.error(req_id, 10197, 'request rejected', '')

    monkeypatch.setattr(ib, 'RaiseRequestErrors', False)
    monkeypatch.setattr(ib, 'reqContractDetailsAsync', IB.reqContractDetailsAsync.__get__(ib))
    monkeypatch.setattr(ib.client, 'getReqId', lambda: 101)
    monkeypatch.setattr(ib.client, 'reqContractDetails', refuse)
    with pytest.raises(BrokerContractError, match='listing was refused'):
        await adapter.list_option_contracts(query)
    assert not adapter._option_expiry_listings and not adapter._option_expiry_pages
    assert not adapter._option_catalog and len(ib.errorEvent) == listeners


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['changed', 'cancelled'])
async def test_lost_binding_or_cancelled_read_cannot_populate_a_catalog(monkeypatch, failure):
    ib, adapter, query = full_catalog(monkeypatch)
    await adapter.list_option_contracts(replace(query, expirations_only=True))
    listeners = len(ib.errorEvent)

    async def incomplete(instrument):
        if failure == 'changed':
            adapter._option_connection = 2
        else:
            raise asyncio.CancelledError
        return expiry_rows()[:1]

    monkeypatch.setattr(ib, 'reqContractDetailsAsync', incomplete)
    with pytest.raises(asyncio.CancelledError if failure == 'cancelled' else BrokerContractError):
        await adapter.list_option_contracts(query)
    assert not adapter._option_expiry_listings and not adapter._option_expiry_pages
    assert not adapter._option_catalog and len(ib.errorEvent) == listeners


@pytest.mark.asyncio
async def test_closed_volume_group_uses_one_page_and_keeps_missing_contracts_empty(monkeypatch):
    from datetime import datetime, timezone
    from algo_trader_broker_adapter_ibkr_paper import options_history

    adapter = IBKRPaperAdapter({})
    all_started = asyncio.Event()
    seen = []

    async def connection(_, operation):
        return await operation(None, SimpleNamespace(native_account_ref='test'))

    async def read(_, account, operation):
        return await operation(None)

    async def bars(adapter, ib, contract, request, start, end, *, rth):
        assert rth and len(request.bindings) == 1
        seen.append(contract.conId)
        if len(seen) == 8:
            all_started.set()
        await asyncio.wait_for(all_started.wait(), 1)
        if contract.conId == 4:
            return []
        return [SimpleNamespace(date=datetime(2025, 12, 1, 14, 30, tzinfo=timezone.utc),
            open=1, close=1, high=1, low=1, volume=contract.conId)]

    monkeypatch.setattr(adapter, '_option_read', connection)
    monkeypatch.setattr(adapter, '_option_bound_contracts', lambda r: [
        Option('QQQ', '20991218', 500, 'C', conId=int(b.broker_contract_id)) for b in r.bindings])
    monkeypatch.setattr(adapter._option_volume_connection, 'run', read)
    monkeypatch.setattr(options_history, 'native_page', bars)
    bindings = tuple(history(i).bindings[0] for i in range(1, 9))
    page = await adapter.option_history(replace(history(1), bindings=bindings, prefer_closed_reference=True))
    assert page.complete and page.next_cursor is None and page.coverage == 'PARTIAL'
    assert [(b.canonical_id, b.volume) for b in page.bars] == [
        (b.canonical_id, i) for i, b in enumerate(bindings, 1) if i != 4]
    assert adapter._option_session_bar_slots._value == 8


@pytest.mark.asyncio
@pytest.mark.parametrize('missing', [False, True])
async def test_dense_expiry_joins_both_rights_before_paging(monkeypatch, missing):
    ib, adapter, query = full_catalog(monkeypatch)
    started = set()
    ready = asyncio.Event()

    async def params(*args):
        return 100, SimpleNamespace(expirations={'20991218'})

    async def detail(instrument):
        started.add(instrument.right)
        if started == {'C', 'P'}:
            ready.set()
        await asyncio.wait_for(ready.wait(), 1)
        if instrument.right == 'P' and missing:
            return []
        row = expiry_rows()[int(instrument.right == 'P')]
        row.contract.symbol = row.contract.tradingClass = row.underSymbol = 'SPY'
        row.contract.localSymbol = row.contract.localSymbol.replace('NVDA ', 'SPY  ')
        return [row]

    monkeypatch.setattr(ib, 'reqContractDetailsAsync', detail)
    monkeypatch.setattr(adapter, '_option_chain_parameters', params)
    query = replace(query, underlying='SPY')
    if missing:
        with pytest.raises(BrokerContractError, match='Incomplete IB expiry'):
            await adapter.list_option_contracts(query)
        assert not adapter._option_expiry_listings and not adapter._option_catalog
    else:
        first = await adapter.list_option_contracts(query)
        last = await adapter.list_option_contracts(replace(query, cursor=first.next_cursor))
        assert [c.key.right for c in first.contracts + last.contracts] == ['C', 'P']
        assert first.observed_at == last.observed_at and last.complete


@pytest.mark.asyncio
@pytest.mark.parametrize('recovery', [False, True])
async def test_sparse_bar_window_keeps_only_the_requested_session(monkeypatch, recovery):
    from datetime import timedelta
    adapter, ib = IBKRPaperAdapter({}), IB()
    query = replace(history(1), prefer_closed_reference=recovery)

    async def connection(_, operation):
        return await operation(ib, SimpleNamespace(native_account_ref='test'))

    async def read(_, account, operation):
        return await operation(ib)

    def send(req_id, contract, until, duration, interval, kind, rth, *args):
        assert (duration, interval, kind, rth) == ('1 W' if recovery else '1 D', '15 mins', 'TRADES', True)
        settle_request(ib.wrapper, req_id, [SimpleNamespace(date=timestamp(query.time_from) - timedelta(days=days),
            open=1, close=1, high=1, low=1, volume=days+7) for days in (3, 0)])

    monkeypatch.setattr(adapter, '_option_read', connection)
    monkeypatch.setattr(adapter, '_option_bound_contracts', lambda _: [Option('SPY', '20991218', 500, 'C', conId=1)])
    monkeypatch.setattr(adapter._option_volume_connection, 'run', read)
    monkeypatch.setattr(ib.client, 'getReqId', lambda: 42)
    monkeypatch.setattr(ib.client, 'reqHistoricalData', send)
    page = await adapter.option_history(query)
    assert page.complete and len(page.bars) == 1
    assert page.bars[0].time == query.time_from and page.bars[0].volume == 7


@pytest.mark.asyncio
@pytest.mark.parametrize('case', ['valid', 'outside', 'empty', 'full'])
async def test_empty_trade_history_checks_reverse_without_inventing_zero(monkeypatch, case):
    adapter, ib = IBKRPaperAdapter({}), IB()
    query = replace(history(1), data_kind='TRADE', prefer_closed_reference=True)

    async def connection(_, operation):
        return await operation(ib, SimpleNamespace(native_account_ref='test'))

    def ticks(req_id, contract, begin, end, count, kind, rth, *args):
        adapter._option_history_next = 0
        assert (count, kind) == (1000, 'TRADES')
        if begin:
            assert not end and not rth
            settle_request(ib.wrapper, req_id, [])
        else:
            assert end == '20251201-21:00:00' and rth
            at = timestamp(query.time_from if case != 'outside' else query.time_to)
            settle_request(ib.wrapper, req_id, [SimpleNamespace(time=at, price=1, size=3)]
                           * {'empty':0, 'full':1000}.get(case, 2))

    monkeypatch.setattr(adapter, '_option_read', connection)
    monkeypatch.setattr(adapter, '_option_bound_contracts', lambda _: [Option('SPY', '20991218', 500, 'C', conId=1)])
    monkeypatch.setattr(ib.client, 'getReqId', iter([42, 43]).__next__)
    monkeypatch.setattr(ib.client, 'reqHistoricalTicks', ticks)
    page = await adapter.option_history(query)
    assert page.complete and len(page.trades) == (2 if case == 'valid' else 0)
    assert page.coverage == ('COMPLETE' if case == 'valid' else 'UNAVAILABLE')

@pytest.fixture
def session_reader(monkeypatch):
    from algo_trader_broker_adapter_ibkr_paper import options_history

    adapter, ib = IBKRPaperAdapter({}), IB()
    cancelled, paced = [], []

    async def connection(_, operation):
        return await operation(ib, SimpleNamespace(native_account_ref='owner'))

    async def read(active, account, operation):
        assert active is ib and account == 'owner'
        paced.append(account)
        return await operation(ib)

    monkeypatch.setattr(adapter, '_option_read', connection)
    monkeypatch.setattr(adapter, '_option_bound_contracts', lambda _: [Option('SPY', '20991218', 500, 'C', conId=1)])
    monkeypatch.setattr(adapter._option_volume_connection, 'run', read)
    monkeypatch.setattr(ib.client, 'getReqId', count(41).__next__)
    monkeypatch.setattr(ib.client, 'cancelHistoricalData', cancelled.append)
    monkeypatch.setattr(options_history, 'SESSION_VOLUME_TIMEOUT', .015)
    monkeypatch.setattr(options_history, 'SPARSE_TICK_TIMEOUT', .015)
    return adapter, ib, cancelled, paced


@pytest.mark.asyncio
@pytest.mark.parametrize('close,seconds', [('21:00', 23400), ('21:15', 24300), ('18:00', 12600), ('18:15', 13500)])
async def test_timeout_cancels_before_paced_exact_session_read(monkeypatch, session_reader, close, seconds):
    adapter, ib, cancelled, paced = session_reader
    q = replace(history(1), time_to=f'2025-12-01T{close}:00Z')
    sent = []

    def bars(req_id, contract, end, duration, interval, what, rth, *_):
        assert (contract.conId, interval, what, rth) == (1, '15 mins', 'TRADES', True)
        sent.append((req_id, duration, end))
        if req_id == 42:
            assert cancelled == [41] and 41 not in requests(ib.wrapper)
            settle_request(ib.wrapper, req_id, [
                SimpleNamespace(date=timestamp(at), open=1, close=1, high=1, low=1, volume=n)
                for at, n in [(q.time_from, 7), (q.time_to, 99)]])

    monkeypatch.setattr(ib.client, 'reqHistoricalData', bars)
    page = await adapter.option_history(q)
    assert [(i, d) for i, d, _ in sent] == [(41, '1 D'), (42, f'{seconds} S')]
    assert sent[0][2] == sent[1][2] and len(paced) == 2
    assert page.complete and [bar.volume for bar in page.bars] == [7]
    assert not requests(ib.wrapper) and adapter._option_session_bar_slots._value == 8


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', ['timeout', 'permission', 'cancel', 'changed'])
async def test_volume_recovery_never_masks_failed_or_obsolete_read(monkeypatch, session_reader, failure):
    from algo_trader_broker_adapter_ibkr_paper import options_history
    adapter, ib, cancelled, paced = session_reader
    monkeypatch.setattr(options_history, 'SESSION_RECOVERY_TIMEOUT', .015)

    def send(req_id, *_):
        if failure == 'permission':
            ib.errorEvent.emit(req_id, 162, 'No market data permissions')
            settle_request(ib.wrapper, req_id, [])
        if failure == 'changed':
            adapter._option_volume_connection.close()

    monkeypatch.setattr(ib.client, 'reqHistoricalData', send)
    task = asyncio.create_task(adapter.option_history(history(1)))
    if failure == 'cancel':
        await asyncio.sleep(0)
        task.cancel()
    with pytest.raises({'permission': BrokerContractError, 'cancel': asyncio.CancelledError}.get(
            failure, BrokerConnectionError)) as caught:
        await task
    if failure == 'timeout':
        assert caught.value.details['operation'] == 'OPTION_SESSION_VOLUME'
        assert cancelled == [41, 42]
    assert len(paced) == (2 if failure == 'timeout' else 1)
    assert not requests(ib.wrapper) and adapter._option_session_bar_slots._value == 8


@pytest.mark.asyncio
@pytest.mark.parametrize('case', ['valid', 'empty', 'full', 'outside', 'timeout'])
async def test_sparse_trade_timeout_requires_independent_complete_reverse_evidence(monkeypatch, session_reader, case):
    adapter, ib, _, paced = session_reader
    q = replace(history(1), data_kind='TRADE', prefer_closed_reference=True)
    sent = []

    def ticks(req_id, contract, begin, end, count, kind, rth, *_):
        adapter._option_history_next = 0
        sent.append(req_id)
        if req_id == 42:
            assert not begin and end == '20251201-21:00:00' and rth and count == 1000
            if case != 'timeout':
                at = timestamp(q.time_to if case == 'outside' else q.time_from)
                settle_request(ib.wrapper, req_id, [SimpleNamespace(time=at, price=1, size=2)]
                               * {'empty': 0, 'full': 1000}.get(case, 1))

    monkeypatch.setattr(ib.client, 'reqHistoricalTicks', ticks)
    if case == 'valid':
        page = await adapter.option_history(q)
        assert page.complete and [t.contracts for t in page.trades] == [2]
    else:
        with pytest.raises(TimeoutError):
            await adapter.option_history(q)
    assert sent == [41, 42] and not requests(ib.wrapper) and not paced


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["success", "empty", "refusal", "changed", "suffix"])
async def test_tick_timeout_cancels_and_retries_only_the_unanswered_position(monkeypatch, session_reader, case):
    from algo_trader_broker_adapter_ibkr_paper import options_history
    adapter, ib, cancelled, paced = session_reader
    monkeypatch.setattr(options_history, 'TICK_FIRST_TIMEOUT', .02)
    monkeypatch.setattr(ib.client, 'isConnected', lambda: True)
    monkeypatch.setattr(ib.client, 'cancelHistoricalTicks', cancelled.append, raising=False)
    sent = []
    query = replace(history(1), data_kind='QUOTE')

    def ticks(req_id, contract, begin, end, n, kind, *_):
        adapter._option_history_next = 0
        sent.append((begin, n))
        assert kind == 'BID_ASK' and (not end if req_id == 41 else end == '20251201-14:30:05')
        if req_id == 41:
            if case == 'refusal':
                ib.errorEvent.emit(req_id, 162, 'Permission denied')
            if case == 'changed':
                adapter._option_connection = 'different'
            return
        assert cancelled == [41] and 41 not in requests(ib.wrapper)
        row = SimpleNamespace(time=timestamp(query.time_from), priceBid=1, priceAsk=2, sizeBid=3, sizeAsk=4)
        if case == 'suffix':
            from datetime import timedelta
            row.time += timedelta(seconds=1)
            settle_request(ib.wrapper, req_id, [row]*1000)
        else:
            settle_request(ib.wrapper, req_id, [] if case == 'empty' else [row, row])

    monkeypatch.setattr(ib.client, 'reqHistoricalTicks', ticks)
    if case == 'success':
        page = await adapter.option_history(query)
        assert len(page.quotes) == 2 and page.next_cursor and not page.complete
    else:
        with pytest.raises(dict(empty=TimeoutError, suffix=TimeoutError, refusal=BrokerContractError, changed=BrokerConnectionError)[case]):
            await adapter.option_history(query)
    retried = case in ('success', 'empty', 'suffix')
    assert sent == [('20251201-14:30:00', 1000)] + ([('', 1000)] if retried else [])
    assert cancelled == [41] and not requests(ib.wrapper)
    assert paced == (['owner'] if retried else [])


@pytest.mark.asyncio
async def test_slow_native_response_does_not_block_next_contract(monkeypatch, session_reader):
    adapter, ib, cancelled, _ = session_reader
    monkeypatch.setattr(ib.client, 'isConnected', lambda: True)
    monkeypatch.setattr(ib.client, 'cancelHistoricalTicks', cancelled.append, raising=False)
    first = asyncio.Event()

    def ticks(req_id, *_):
        if req_id == 41:
            adapter._option_history_next = 0
            first.set()
        else:
            settle_request(ib.wrapper, req_id, [])

    monkeypatch.setattr(ib.client, 'reqHistoricalTicks', ticks)
    stalled = asyncio.create_task(adapter.option_history(replace(history(1), data_kind='QUOTE')))
    try:
        await asyncio.wait_for(first.wait(), 1)
        await asyncio.wait_for(adapter.option_history(replace(history(2), data_kind='TRADE')), 1)
        assert not stalled.done()
    finally:
        stalled.cancel()
        await asyncio.gather(stalled, return_exceptions=True)
    assert cancelled == [41] and not requests(ib.wrapper)


@pytest.mark.asyncio
async def test_tick_wait_uses_history_not_contract_timeout(monkeypatch, session_reader):
    adapter, ib, cancelled, paced = session_reader
    adapter._qualification_timeout = .01
    query = replace(history(1), data_kind='TRADE')

    def send(req_id, *_):
        row = SimpleNamespace(time=timestamp(query.time_from), price=1, size=1)
        asyncio.get_running_loop().call_later(.04, settle_request, ib.wrapper, req_id, [row])

    monkeypatch.setattr(ib.client, 'reqHistoricalTicks', send)
    page = await adapter.option_history(query)
    assert len(page.trades) == 1 and not paced and not cancelled


@pytest.mark.asyncio
async def test_tick_page_budget_includes_queued_time(monkeypatch, session_reader):
    from algo_trader_broker_adapter_ibkr_paper import options_history
    adapter, ib, _, _ = session_reader
    monkeypatch.setattr(options_history, 'TICK_PAGE_BUDGET', .03)
    adapter._option_history_next = asyncio.get_running_loop().time() + 30
    with pytest.raises(TimeoutError):
        await adapter.option_history(replace(history(1), data_kind='QUOTE'))
    assert not requests(ib.wrapper) and not adapter._option_history_lock.locked()
