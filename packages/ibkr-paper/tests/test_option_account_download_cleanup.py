from unittest.mock import AsyncMock, Mock

import pytest
from ib_async import IB, Stock
from algo_trader_broker_adapter_ibkr_paper.client import IBAsyncClient, IBConnectionError
from algo_trader_broker_adapter_ibkr_paper.settings import IBGatewaySettings


@pytest.mark.asyncio
@pytest.mark.parametrize(('selected_account', 'accounts', 'expected_account'), [
    (None, ['DU-SINGLE'], 'DU-SINGLE'),
    ('DU-BOUND', ['DU-OTHER', 'DU-BOUND'], 'DU-BOUND'),
    (None, ['DU-ONE', 'DU-TWO'], None),
    ('DU-UNBOUND', ['DU-OTHER'], None),
])
async def test_connection_starts_only_the_bound_account_push_without_trade_downloads(
    monkeypatch, selected_account, accounts, expected_account,
):
    ib = IB()
    observed = []

    async def handshake(host, port, client_id, timeout):
        observed.append((host, port, client_id, timeout))

    def forbidden(*args, **kwargs):
        pytest.fail('Trading startup must only open a native socket and subscribe to the bound account stream')

    monkeypatch.setattr(ib, 'connectAsync', forbidden)
    monkeypatch.setattr(ib.client, 'connectAsync', handshake)
    monkeypatch.setattr(ib.client, 'isReady', lambda: True)
    monkeypatch.setattr(ib, 'isConnected', lambda: True)
    monkeypatch.setattr(ib, 'managedAccounts', lambda: accounts)
    for name in ('reqPositions', 'reqPositionsMulti', 'reqOpenOrders', 'reqAllOpenOrders',
                 'reqCompletedOrders', 'reqExecutions', 'reqAutoOpenOrders', 'reqAccountUpdatesMulti'):
        monkeypatch.setattr(ib.client, name, forbidden)
    subscription = Mock()
    monkeypatch.setattr(ib.client, 'reqAccountUpdates', subscription)
    client = IBAsyncClient(IBGatewaySettings(client_id=0, account=selected_account), ib_factory=lambda: ib)
    try:
        await client.connect()
        assert observed == [('127.0.0.1', 4001, 0, 15)]
        if expected_account is None:
            subscription.assert_not_called()
        else:
            subscription.assert_called_once_with(True, expected_account)
            assert ib.wrapper.clientId == 0
            ib.wrapper.accountDownloadEnd(expected_account)
            assert await client.get_positions() == []
            client.set_account_update_handler(None)
            subscription.assert_called_once_with(True, expected_account)
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_reconnected_socket_needs_its_own_portfolio_start_boundary(monkeypatch):
    original, replacement = IB(), IB()
    account = 'DU-FIXTURE'
    for ib in (original, replacement):
        monkeypatch.setattr(ib.client, 'connectAsync', AsyncMock())
        monkeypatch.setattr(ib.client, 'reqAccountUpdates', Mock())
        monkeypatch.setattr(ib.client, 'isReady', lambda: True)
        monkeypatch.setattr(ib, 'isConnected', lambda: True)
        monkeypatch.setattr(ib, 'managedAccounts', lambda: [account])
    sockets = iter((original, replacement))
    client = IBAsyncClient(IBGatewaySettings(account=account), ib_factory=lambda: next(sockets))
    try:
        await client.connect()
        contract = Stock('QQQ', 'SMART', 'USD', conId=101)
        original.wrapper.updatePortfolio(contract, 2, 400, 800, 400, 0, 0, account)
        original.wrapper.accountDownloadEnd(account)
        assert [item.position for item in await client.get_positions()] == [2]
        await client.disconnect()
        await client.connect()

        original.wrapper.updatePortfolio(contract, 0, 400, 0, 400, 0, 0, account)
        original.wrapper.accountDownloadEnd(account)
        with pytest.raises(IBConnectionError, match='no complete observation'):
            await client.get_positions()

        replacement.wrapper.updatePortfolio(contract, 1, 400, 400, 400, 0, 0, account)
        replacement.wrapper.accountDownloadEnd(account)
        assert [item.position for item in await client.get_positions()] == [1]
        original.client.reqAccountUpdates.assert_called_once_with(True, account)
        replacement.client.reqAccountUpdates.assert_called_once_with(True, account)
    finally:
        await client.disconnect()
