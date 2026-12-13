import pytest

from algo_trader_broker_adapter_ibkr_paper.client import IBAsyncClient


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
