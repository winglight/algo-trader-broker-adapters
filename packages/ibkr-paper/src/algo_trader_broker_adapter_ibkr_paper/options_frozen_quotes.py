"""Broker frozen top of book for display, on a separate read-only connection."""

import asyncio
import logging
from time import monotonic
from datetime import datetime, timezone
from decimal import Decimal
from secrets import randbelow
from uuid import uuid4

from algo_trader_broker_sdk.options import OptionMarketSnapshot, OptionQuote, check

from .native_requests import connect_native_socket, find_ticker_request, retain_quote_observations
from .options_display_reads import wait_for_page
from .options_greeks import GreekCapture, normalized_greeks
from .options_quotes import amount, capture_observations, size
from .options_reads import now_wire


LOG = logging.getLogger(__name__)
FROZEN_FEED = 'IBKR_FROZEN'


async def read_frozen_snapshot(active, bound, request, contracts, closed, *, timeout, publish=None):
    from ib_async import IB

    selected = [(binding, contract) for binding, contract in zip(request.bindings, contracts, strict=True)
                if binding.canonical_id in closed]
    rows = []
    observations, native_greeks, books = {}, {}, {}
    by_ticker = {}
    models_ready = set()
    def snapshot(ready_only=False):
        received = now_wire()
        quotes = []
        for binding, ticker in rows:
            identity = id(ticker)
            if ready_only and (identity not in books or identity not in models_ready):
                continue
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

    if selected:
        ib = IB()
        retain_quote_observations(ib.wrapper)
        greeks = GreekCapture(ib)
        changed = asyncio.Event()
        started = datetime.now(timezone.utc)
        began = monotonic()
        connected = sent = first_ms = released_ms = None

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
                    sides = (*book, size(ticker.bidSize), size(ticker.askSize))
                    if identity not in books or books[identity][:4] != sides:
                        books[identity] = (*sides, now_wire())
            changed.set()

        ib.pendingTickersEvent += update
        try:
            async with asyncio.timeout(timeout):
                # Changing the data type on the execution socket would affect
                # live quote subscriptions on that connection.
                await connect_native_socket(ib, active.client.host, active.client.port,
                    client_id=100000000 + randbelow(100000000), timeout=min(timeout, 3))
                check(bound.native_account_ref in ib.managedAccounts(), 'IB frozen quote account changed')
                connected = monotonic()
                ib.reqMarketDataType(2)
                for binding, contract in selected:
                    ticker = ib.reqMktData(contract, '', False, False)
                    ticker.marketDataType = 0  # Wait for Gateway's type callback.
                    req_id = find_ticker_request(ib.wrapper, ticker, contract)
                    greeks.register(req_id)
                    rows.append((binding, ticker))
                    by_ticker[id(ticker)] = (binding, req_id)
                sent = monotonic()
                # The workbench requests both book and model in one pass.
                # A missing side must not eat the whole recovery deadline.
                if request.prefer_closed_reference:
                    first_ms, released_ms = await wait_for_page(
                        changed, lambda: len(books.keys() & models_ready), len(rows),
                        publish, lambda: snapshot(ready_only=True), seconds=3.5)
                else:
                    try:
                        async with asyncio.timeout(1.5):
                            while len(books) < len(rows):
                                changed.clear()
                                await changed.wait()
                    except TimeoutError:
                        pass
                    async with asyncio.timeout(.35):
                        while len(models_ready) < len(rows):
                            changed.clear()
                            await changed.wait()
        except OSError:
            pass  # Preserve any sides received before the display deadline.
        finally:
            greeks.close()
            ib.disconnect()
            LOG.info("IB frozen batch requested=%d books=%d models=%d connect_ms=%s sent_ms=%s first_ms=%s released_ms=%s elapsed_ms=%d",
                     len(selected), len(books), len(models_ready),
                     round(1000*(connected-began)) if connected else None,
                     round(1000*(sent-began)) if sent else None, first_ms, released_ms, round(1000*(monotonic()-began)))

    return snapshot()


def frozen_book(ticker):
    if ticker.marketDataType != 2:
        return None
    bid, ask = amount(ticker.bid), amount(ticker.ask)
    return (bid, ask) if bid is not None and ask is not None and 0 <= Decimal(bid) <= Decimal(ask) and Decimal(ask) > 0 else None
