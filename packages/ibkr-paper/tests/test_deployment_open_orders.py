import asyncio
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from algo_trader_broker_adapter_ibkr_paper.client import IBAsyncClient, IBConnectionError
from algo_trader_broker_adapter_ibkr_paper.settings import IBGatewaySettings


@pytest.mark.parametrize("outcome", ["current", "disconnect", "fail"])
@pytest.mark.parametrize("operation", ["deployment", "quantity-limit"])
def test_open_orders_use_only_current_connected_observations(outcome, operation):
    async def scenario():
        client = IBAsyncClient(IBGatewaySettings())
        client._connected.set()
        client._connected_since = object()
        ib = SimpleNamespace(isConnected=lambda: client._connected.is_set())
        client._ib = ib

        def observed():
            if outcome == "fail":
                raise TimeoutError("callback view unavailable")
            if outcome == "disconnect":
                client._connected.clear()
            return [SimpleNamespace(order=SimpleNamespace(whatIf=what_if, clientId=1, orderId=42),
                                    contract=SimpleNamespace(symbol="MNQ", secType="FUT"))
                    for what_if in (False, True)]

        ib.openTrades = Mock(side_effect=observed)
        ib.reqAllOpenOrdersAsync = Mock(side_effect=AssertionError("broker download"))
        ib.reqOpenOrdersAsync = Mock(side_effect=AssertionError("broker download"))
        read = (client.count_open_orders_for_deployment if operation == "deployment"
                else client.request_open_orders_for_quantity_limit)
        if outcome == "current":
            result = await read()
            if operation == "deployment":
                assert result == 1
            else:
                assert len(result) == 1
                assert result[0].message["order"]["clientId"] == 1
                assert result[0].message["contract"]["symbol"] == "MNQ"
        else:
            with pytest.raises(TimeoutError if outcome == "fail" else IBConnectionError):
                await read()
        ib.openTrades.assert_called_once()
        ib.reqAllOpenOrdersAsync.assert_not_called()
        ib.reqOpenOrdersAsync.assert_not_called()

    asyncio.run(scenario())
