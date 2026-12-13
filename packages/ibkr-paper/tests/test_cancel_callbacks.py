import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from algo_trader_broker_adapter_ibkr_paper.client import IBAsyncClient, IBOrderError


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
