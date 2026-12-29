"""Broker frozen top of book for display, on a separate read-only connection."""

import asyncio
from datetime import datetime, timezone
from decimal import Decimal
from secrets import randbelow
from uuid import uuid4

from algo_trader_broker_sdk.options import OptionMarketSnapshot, OptionQuote, check

from .native_requests import connect_native_socket, find_ticker_request, retain_quote_observations
from .options_greeks import GreekCapture, normalized_greeks
from .options_quotes import amount, capture_observations, size
from .options_reads import now_wire


FROZEN_FEED = 'IBKR_FROZEN'


async def read_frozen_snapshot(active, bound, request, contracts, closed, *, timeout):
    from ib_async import IB

    selected = [(binding, contract) for binding, contract in zip(request.bindings, contracts, strict=True)
                if binding.canonical_id in closed]
    rows = []
    observations, native_greeks, books = {}, {}, {}
    by_ticker = {}
    models_ready = set()
    if selected:
        ib = IB()
        retain_quote_observations(ib.wrapper)
        greeks = GreekCapture(ib)
        changed = asyncio.Event()
        started = datetime.now(timezone.utc)

        def update(tickers):
            for ticker in tickers:
                identity = id(ticker)
                mode = ticker.marketDataType
                if mode not in (1, 2) or identity not in by_ticker:
                    continue
                binding, req_id = by_ticker[identity]
                # Gateway can answer a frozen request with type 1 and still
                # supply valid model computation (tick 13). Keep that evidence
                # with its actual mode. Only type 2 supplies a frozen book.
                previous = native_greeks.get(identity)
                # Bid/size callbacks need not serialize the previous model
                # again. Only a new tick 13 can advance its own clock.
                tick = greeks.rows.get(req_id)
                if tick and (previous is None or tick[0] > previous.observed_at):
                    native = greeks.observation(req_id, binding, mode)
                    fields = normalized_greeks(native)[:5]
                    if any(value is not None for value in fields):
                        native_greeks[identity] = native
                        if None not in fields and fields[4] != '0':
                            models_ready.add(identity)
                        else:
                            models_ready.discard(identity)
                if mode != 2:
                    continue
                capture_observations(ticker, observations.setdefault(identity, {}), started)
                if (book := frozen_book(ticker)) is not None:
                    # Preserve a valid frozen pair at receipt. The gateway
                    # can subsequently send missing sides or a type change.
                    books[identity] = (*book, size(ticker.bidSize), size(ticker.askSize), now_wire())
            changed.set()

        ib.pendingTickersEvent += update
        try:
            async with asyncio.timeout(timeout):
                # Changing the data type on the execution socket would affect
                # live quote subscriptions on that connection.
                await connect_native_socket(ib, active.client.host, active.client.port,
                    client_id=100000000 + randbelow(100000000), timeout=min(timeout, 3))
                check(bound.native_account_ref in ib.managedAccounts(), 'IB frozen quote account changed')
                ib.reqMarketDataType(2)
                for binding, contract in selected:
                    ticker = ib.reqMktData(contract, '', False, False)
                    ticker.marketDataType = 0  # Wait for Gateway's type callback.
                    req_id = find_ticker_request(ib.wrapper, ticker, contract)
                    greeks.register(req_id)
                    rows.append((binding, ticker))
                    by_ticker[id(ticker)] = (binding, req_id)
                # A single illiquid contract must not hold every frozen
                # price until the socket's full timeout.
                try:
                    async with asyncio.timeout(1.5 if not request.prefer_closed_reference else None):
                        while any(id(ticker) not in books for _, ticker in rows):
                            changed.clear()
                            await changed.wait()
                except TimeoutError:
                    pass
                # Tick 8 on a frozen socket has no session date. Keep any
                # observation already received but never wait for it to
                # complete the dated volume supplied independently by HMDS.
                def metrics_pending():
                    return len(models_ready) < len(rows)

                if metrics_pending():
                    try:
                        async with asyncio.timeout(4 if request.prefer_closed_reference else 0.35):
                            while metrics_pending():
                                changed.clear()
                                await changed.wait()
                    except TimeoutError:
                        pass
        except OSError:
            pass  # Preserve any sides received before the display deadline.
        finally:
            greeks.close()
            ib.disconnect()

    received = now_wire()
    quotes = []
    for binding, ticker in rows:
        identity = id(ticker)
        native = native_greeks.get(identity)
        metrics = observations.get(identity, {})
        book = books.get(identity)
        if book is None and native is None and 'volume' not in metrics:
            continue
        # Frozen callbacks lack the exchange clock. The pair's own receipt
        # stays separate from a later refresh of the model Greeks.
        bid, ask, bid_size, ask_size, book_received = book or (None, None, None, None, received)
        quotes.append(OptionQuote(binding.canonical_id, bid, ask, bid_size, ask_size,
            book_received, received, 'IBKR', FROZEN_FEED, 'RESEARCH_ONLY', request.account,
            *normalized_greeks(native), None, None, native, reference_pricing_allowed=False,
            volume=metrics.get('volume'), volume_as_of=metrics.get('volume_as_of')))
    present = {quote.canonical_id for quote in quotes}
    missing = tuple(binding.canonical_id for binding in request.bindings if binding.canonical_id not in present)
    return OptionMarketSnapshot(str(uuid4()), tuple(quotes), missing, not missing, 0, received)


def frozen_book(ticker):
    if ticker.marketDataType != 2:
        return None
    bid, ask = amount(ticker.bid), amount(ticker.ask)
    return (bid, ask) if bid is not None and ask is not None and 0 <= Decimal(bid) <= Decimal(ask) and Decimal(ask) > 0 else None
