"""Read-only HMDS connection for completed-session option volume bars."""
import asyncio
from secrets import randbelow

from algo_trader_broker_sdk import BrokerConnectionError
from algo_trader_broker_sdk.options import check


SEND_INTERVAL = 0.08


class OptionVolumeConnection:
    def __init__(self):
        self._lock = asyncio.Lock()
        self._connection = None
        self._generation = 0
        self._idle = None
        self._users = 0
        self._next_send = 0.0

    def close(self):
        self._generation += 1
        self._next_send = 0.0
        if self._idle is not None:
            self._idle.cancel()
            self._idle = None
        if self._connection is not None:
            self._connection.disconnect()
            self._connection = None

    async def run(self, active, account, read):
        from ib_async import IB, StartupFetch

        loop = asyncio.get_running_loop()
        generation = self._generation
        async with self._lock:
            if generation != self._generation:
                raise BrokerConnectionError('Option volume context changed while queued')
            if self._idle is not None:
                self._idle.cancel()
                self._idle = None
            ib = self._connection
            if ib is None or not ib.isConnected():
                ib = IB()
                try:
                    await ib.connectAsync(active.client.host, active.client.port,
                        clientId=300000000 + randbelow(100000000), timeout=2, readonly=True,
                        fetchFields=StartupFetch(0))
                    check(generation == self._generation and account in ib.managedAccounts(),
                          'Option volume connection context changed')
                except BaseException:
                    ib.disconnect()
                    raise
                self._connection = ib
            self._users += 1
            send_at = max(loop.time(), self._next_send)
            self._next_send = send_at + SEND_INTERVAL
        try:
            delay = send_at - loop.time()
            if delay > 0:
                await asyncio.sleep(delay)
            if self._connection is not ib or generation != self._generation:
                raise BrokerConnectionError('Option volume context changed before dispatch')
            return await read(ib)
        finally:
            self._users -= 1
            if not self._users and self._connection is not None and self._idle is None:
                self._idle = asyncio.get_running_loop().call_later(60, self.close)
