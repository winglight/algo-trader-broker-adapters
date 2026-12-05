"""Broker frozen top of book for display, on a separate read-only connection."""

import asyncio
from decimal import Decimal
from secrets import randbelow
from uuid import uuid4

from algo_trader_broker_sdk.options import OptionMarketSnapshot, OptionQuote, check

from .options_quotes import amount, size
from .options_reads import now_wire


FROZEN_FEED = 'IBKR_FROZEN'


async def read_frozen_snapshot(active, bound, request, contracts, closed, *, timeout):
    from ib_async import IB, StartupFetch

    selected = [(binding, contract) for binding, contract in zip(request.bindings, contracts, strict=True)
                if binding.canonical_id in closed]
    rows = []
    if selected:
        ib = IB()
        changed = asyncio.Event()
        ib.pendingTickersEvent += lambda _: changed.set()
        try:
            async with asyncio.timeout(timeout):
                # Changing the data type on the execution socket would affect
                # live quote subscriptions on that connection.
                await ib.connectAsync(active.client.host, active.client.port,
                    clientId=100000000 + randbelow(100000000), timeout=min(timeout, 3),
                    readonly=True, fetchFields=StartupFetch(0))
                check(bound.native_account_ref in ib.managedAccounts(), 'IB frozen quote account changed')
                ib.reqMarketDataType(2)
                rows = [(binding, ib.reqMktData(contract, '', False, False)) for binding, contract in selected]
                while any(frozen_book(ticker) is None for _, ticker in rows):
                    changed.clear()
                    await changed.wait()
        except OSError:
            pass  # Preserve any sides received before the display deadline.
        finally:
            ib.disconnect()

    received = now_wire()
    quotes = []
    for binding, ticker in rows:
        book = frozen_book(ticker)
        if book is not None:
            # Frozen callbacks lack the original exchange bid/ask clock.
            # This feed's timestamp is its receipt, never a pricing reference.
            bid, ask = book
            quotes.append(OptionQuote(binding.canonical_id, bid, ask, size(ticker.bidSize), size(ticker.askSize),
                received, received, 'IBKR', FROZEN_FEED, 'RESEARCH_ONLY', request.account,
                None, None, None, None, None, None, None, None, None, reference_pricing_allowed=False))
    present = {quote.canonical_id for quote in quotes}
    missing = tuple(binding.canonical_id for binding in request.bindings if binding.canonical_id not in present)
    return OptionMarketSnapshot(str(uuid4()), tuple(quotes), missing, not missing, 0, received)


def frozen_book(ticker):
    if ticker.marketDataType != 2:
        return None
    bid, ask = amount(ticker.bid), amount(ticker.ask)
    return (bid, ask) if bid is not None and ask is not None and 0 <= Decimal(bid) <= Decimal(ask) and Decimal(ask) > 0 else None
