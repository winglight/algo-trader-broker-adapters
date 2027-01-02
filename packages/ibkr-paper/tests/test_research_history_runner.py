import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from ib_async import IB, Stock
from algo_trader_broker_sdk import BrokerConnectionError, BrokerError

from algo_trader_broker_adapter_ibkr_paper.research_history import bars, contracts, read_native


@pytest.mark.asyncio
async def test_runner_history_uses_request_owned_callbacks_and_keeps_exact_wire_arguments(monkeypatch):
    ib = IB()
    stock = Stock('QQQ', 'SMART', 'USD', conId=123)
    end = datetime(2026, 12, 11, 21, tzinfo=UTC)
    native_bar = SimpleNamespace(date=str(int(end.timestamp())), open=10, high=12, low=9, close=11, volume=100)
    requests = []
    monkeypatch.setattr(ib.client, 'getReqId', Mock(side_effect=[301, 302]))

    def contract_details(req_id, contract):
        requests.append((req_id, contract.conId))
        ib.wrapper.contractDetails(req_id, SimpleNamespace(contract=contract))
        ib.wrapper.contractDetailsEnd(req_id)

    def historical(req_id, *args):
        requests.append((req_id, *args[1:]))
        ib.errorEvent.emit(req_id + 1, 354, 'unrelated request rejection', None)
        ib.errorEvent.emit(-1, 2106, 'ready', None)
        ib.wrapper.historicalData(req_id, native_bar)
        ib.wrapper.historicalDataEnd(req_id, '', '')

    monkeypatch.setattr(ib.client, 'reqContractDetails', contract_details)
    monkeypatch.setattr(ib.client, 'reqHistoricalData', historical)
    assert [row.contract.conId for row in await contracts(ib, stock, 1)] == [123]
    assert await bars(ib, stock, end='20261211-21:00:00', duration='3600 S', bar_size='1 min',
                      what_to_show='TRADES', use_rth=True, timeout=1) == [native_bar]
    assert native_bar.date == end
    assert requests == [(301, 123), (302, '20261211-21:00:00', '3600 S', '1 min', 'TRADES', True, 2, False, [])]


@pytest.mark.asyncio
@pytest.mark.parametrize(('code', 'message', 'kind'), [
    (162, 'HMDS query returned no data: QQQ', 'empty'),
    (162, 'Held account DU1234567 token=fixture-private', 'error'),
    (2172, 'First provider response', 'error'),
    (None, '', 'timeout'),
])
async def test_runner_history_distinguishes_empty_from_failed_or_interrupted_read(monkeypatch, code, message, kind):
    ib = IB()
    stock = Stock('QQQ', 'SMART', 'USD', conId=123)
    monkeypatch.setattr(ib.client, 'getReqId', lambda: 303)
    cancel = Mock()

    def send(req_id, _contract):
        if code is not None:
            ib.errorEvent.emit(req_id, code, message, None)
            ib.errorEvent.emit(req_id, 165, 'Later message must be ignored', None)
            ib.wrapper.historicalDataEnd(req_id, '', '')

    call = read_native(ib, stock, send, 0.01, cancel=cancel, operation='history')
    if kind == 'empty':
        assert await call == []
    elif kind == 'error':
        with pytest.raises(BrokerError) as caught:
            await call
        assert caught.value.details['request_id'] == 303 and caught.value.details['provider_code'] == code
        assert 'fixture-private' not in str(caught.value) and 'DU1234567' not in str(caught.value)
        assert 'Later message' not in str(caught.value)
    else:
        with pytest.raises(BrokerConnectionError, match='timed out'):
            await call
        cancel.assert_called_once_with(303)
    await asyncio.sleep(0)


@pytest.mark.parametrize("identity", [{}, {"conId": 123}, {"lastTradeDateOrContractMonth": "202612"},
                                     {"localSymbol": "MNQZ6", "conId": 123}])
def test_research_future_never_infers_trading_contract(identity):
    from algo_trader_broker_adapter_ibkr_paper.adapter import IBKRPaperAdapter

    adapter = object.__new__(IBKRPaperAdapter)
    request = dict(symbol="MNQ", secType="FUT", exchange="CME", currency="USD", includeExpired=True)
    contract = adapter._research_contract({**request, **identity})
    assert contract.secType == "FUT" and contract.symbol == "MNQ" and contract.includeExpired
    assert contract.conId == identity.get("conId", 0)
    assert contract.lastTradeDateOrContractMonth == identity.get("lastTradeDateOrContractMonth", "")
    assert contract.localSymbol == identity.get("localSymbol", "")
    assert adapter._build_contract(request).lastTradeDateOrContractMonth
