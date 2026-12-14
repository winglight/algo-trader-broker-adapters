import asyncio
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from ib_async import IB, ContractDetails, Option, Order, OrderState, Stock

from algo_trader_broker_adapter_ibkr_paper import IBKRPaperAdapter
from algo_trader_broker_adapter_ibkr_paper.client import IBAsyncClient, IBOrderError
from algo_trader_broker_adapter_ibkr_paper.cash_control import validate_close
from algo_trader_broker_adapter_ibkr_paper.options_events import IBOptionEventStream
from algo_trader_broker_sdk import BrokerContractError, SubmissionGate
from algo_trader_broker_sdk.options import (
    BrokerOptionBinding, OptionCancelRequest, OptionExecutionRequest, OptionLegIntent,
    OptionScope, OptionVerifiedAccount,
)
from algo_trader_broker_sdk.options_events import OptionNativeOrderQuery


class OrderStatusEvent:
    def __init__(self):
        self.listeners = []

    def __iadd__(self, listener):
        self.listeners.append(listener)
        return self

    def __isub__(self, listener):
        self.listeners.remove(listener)
        return self

    def emit(self, trade):
        for listener in tuple(self.listeners):
            listener(trade)


@pytest.mark.asyncio
@pytest.mark.parametrize('terminal', ['Cancelled', 'Filled'])
async def test_concurrent_cancellations_send_once_and_wait_for_the_native_outcome(terminal):
    trade = SimpleNamespace(order=SimpleNamespace(orderId=4, permId=54, clientId=7),
                            orderStatus=SimpleNamespace(status='Submitted'))
    wire = Mock()
    broker = SimpleNamespace(trades=lambda: [trade], wrapper=SimpleNamespace(clientId=7),
        client=SimpleNamespace(cancelOrder=wire), orderStatusEvent=OrderStatusEvent(),
        reqOpenOrdersAsync=AsyncMock(side_effect=AssertionError('No active result collection')))

    async def run(operation):
        return await operation(broker)

    client = IBAsyncClient.__new__(IBAsyncClient)
    client._cancel_session = None
    client._cancel_sent = set()
    client._run_with_ib_async = run
    commands = [asyncio.create_task(client.cancel_order(4)) for _ in range(2)]
    await asyncio.sleep(0)
    assert not any(command.done() for command in commands)
    wire.assert_called_once_with(4, '')
    broker.orderStatusEvent.emit(SimpleNamespace(orderStatus=SimpleNamespace(status='Cancelled')))
    await asyncio.sleep(0)
    assert not any(command.done() for command in commands)
    trade.orderStatus.status = terminal
    broker.orderStatusEvent.emit(trade)
    results = await asyncio.gather(*commands, return_exceptions=True)
    assert all(isinstance(result, IBOrderError) if terminal == 'Filled' else result is None for result in results)
    broker.reqOpenOrdersAsync.assert_not_awaited()
    assert broker.orderStatusEvent.listeners == []


@pytest.mark.asyncio
@pytest.mark.parametrize('terminal_during_prepare', [False, True])
async def test_option_cancel_uses_only_current_pushed_order(monkeypatch, terminal_during_prepare):
    ib = IB()
    ib.client.clientId = ib.wrapper.clientId = 7
    monkeypatch.setattr(ib, 'isConnected', lambda: True)
    monkeypatch.setattr(ib, 'managedAccounts', lambda: ['DU-FIXTURE'])
    snapshot = AsyncMock(side_effect=AssertionError('No order download during cancellation'))
    monkeypatch.setattr(ib, 'reqAllOpenOrdersAsync', snapshot)
    wire = Mock()
    monkeypatch.setattr(ib.client, 'cancelOrder', wire)
    scope = OptionScope('options/1.0', 'a' * 64, 'profile', 1, 'fixture-account', 'paper')
    bound = OptionVerifiedAccount(scope, 'IBKR', 'DU-FIXTURE')
    now = datetime.now(timezone.utc)
    expiry = (now + timedelta(minutes=1)).isoformat().replace('+00:00', 'Z')
    binding = BrokerOptionBinding('ibkr_paper', 'fixture', 'paper', scope.account, 'opt_' + 'b' * 64,
        '456', 'QQQ FIXTURE', 'SMART', now.isoformat().replace('+00:00', 'Z'), 'fixture')
    original = OptionExecutionRequest(**asdict(scope), command_id='open', client_order_id='open-ref',
        plan_hash='c' * 64, authorization_ref='risk', quote_snapshot_ref='quote', valid_until=expiry,
        capability_revision='fixture', groups=1, order_type='LMT', signed_limit='1.25', tif='DAY', max_slippage='0',
        legs=(OptionLegIntent('L1', binding, 'BUY', 'OPEN', 1),))
    request = OptionCancelRequest(**asdict(scope), command_id='cancel', parent_order_ref='54',
        authorization_ref='orders', valid_until=expiry)
    order = Order(orderId=4, clientId=7, permId=54, account=bound.native_account_ref, orderRef=original.client_order_id,
        action='BUY', totalQuantity=1, orderType='LMT', lmtPrice=1.25, tif='DAY', openClose='O')
    contract = Option('QQQ', '20261218', 500, 'C', 'SMART', currency='USD', conId=456, localSymbol=binding.local_symbol)
    callbacks = IBOptionEventStream(ib, bound, AsyncMock())
    adapter = IBKRPaperAdapter({})
    adapter._option_events = callbacks
    adapter._option_event_binding = adapter._option_account_binding = bound
    adapter._option_connection = now
    monkeypatch.setattr(adapter._client, 'connection_state_snapshot', lambda: {'connected_since': now})

    async def read(_request, operation, *, physical=False):
        assert physical is isinstance(_request, OptionCancelRequest)
        return await operation(ib, bound)

    monkeypatch.setattr(adapter, '_option_read', read)
    async def retain(_raw):
        if terminal_during_prepare:
            callbacks.completed(contract, order, OrderState(status='Filled'))
            await callbacks.flush()

    try:
        callbacks.opened(order.orderId, contract, order, OrderState(status='Submitted'))
        evidence = await adapter.read_option_order_evidence(OptionNativeOrderQuery(**asdict(scope), order_id='54'))
        assert evidence.delivery == 'PUSH' and evidence.raw_payload == callbacks.orders['54']
        gate = SubmissionGate(AsyncMock(), Mock(), retain_native=retain)
        if terminal_during_prepare:
            with pytest.raises(BrokerContractError, match='callback'):
                await adapter.cancel_option_order_guarded(request, gate, original=original)
            wire.assert_not_called()
        else:
            result = await adapter.cancel_option_order_guarded(request, gate, original=original)
            assert result.status == 'REQUESTED' and gate.consumed
            wire.assert_called_once_with(4, '')
        snapshot.assert_not_called()
    finally:
        callbacks.close()


@pytest.mark.asyncio
async def test_cash_close_uses_held_native_position_updates(monkeypatch):
    from algo_trader_broker_adapter_ibkr_paper.options_account_native import PortfolioSubscription

    ib = IB()
    contract = Stock('QQQ', 'SMART', 'USD', conId=101)
    order = Order(account='DU-FIXTURE', action='SELL', totalQuantity=2)
    monkeypatch.setattr(ib, 'reqContractDetailsAsync', AsyncMock(return_value=[ContractDetails(contract=contract)]))
    position_read = Mock(side_effect=AssertionError('Cash close may not download positions'))
    monkeypatch.setattr(ib.client, 'reqPositionsMulti', position_read)
    monkeypatch.setattr(ib.client, 'reqAccountUpdates', Mock())
    ib.ati_positions = PortfolioSubscription(ib, order.account, lambda: None)
    ib.wrapper.updatePortfolio(contract, 2, 400, 800, 400, 0, 0, order.account)
    with pytest.raises(BrokerContractError, match='complete native portfolio observation'):
        await validate_close(ib, contract, order)
    ib.wrapper.accountDownloadEnd(order.account)
    assert await validate_close(ib, contract, order) == contract
    ib.wrapper.updatePortfolio(contract, 1, 400, 400, 400, 0, 0, order.account)
    with pytest.raises(BrokerContractError, match='exceeds the native position'):
        await validate_close(ib, contract, order)
    position_read.assert_not_called()
