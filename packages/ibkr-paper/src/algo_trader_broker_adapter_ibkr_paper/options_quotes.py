"""Bounded IB live snapshots with request-owned tickers and subscriptions."""

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import uuid4

from algo_trader_broker_sdk import BrokerContractError
from algo_trader_broker_sdk.options import OptionMarketSnapshot, OptionQuote, timestamp

from .native_requests import register_ticker, unregister_ticker
from .options_reads import native_decimal, now_wire
from .options_display_reads import wait_for_page
from .options_greeks import GreekCapture, normalized_greeks


CLOSED_GREEKS_GRACE_SECONDS = 0.35
OPEN_INTEREST_FEED = "IBKR_OPEN_INTEREST"


def amount(value):
    try:
        return native_decimal(value)
    except BrokerContractError:
        return None


def size(value):
    number = amount(value)
    if number is None:
        return None
    number = Decimal(number)
    return int(number) if number == number.to_integral_value() else None


async def read_snapshot(ib, request, contracts, *, timeout, closed=frozenset(), open_interest_only=False, publish=None):
    from ib_async import Ticker

    subscriptions, ticks, observations, changed = [], {}, {}, asyncio.Event()
    started = datetime.now(timezone.utc)
    greeks = GreekCapture(ib)
    loop = asyncio.get_running_loop()
    protection = request.purpose == 'PROTECTION'
    # Scheduled live screening uses OI and model ticks. Volume is only
    # descriptive here. A thin contract may have no volume event at all.
    volume_optional = (request.purpose == 'RESEARCH' and not closed and not open_interest_only
                       and getattr(request, 'volume_optional', False) is True)
    generic_ticks = '' if protection else '101' if open_interest_only or volume_optional else '100,101'

    async def wait_until(ready, deadline):
        while not ready():
            remaining = deadline - loop.time()
            if remaining <= 0:
                return
            changed.clear()
            try:
                await asyncio.wait_for(changed.wait(), remaining)
            except TimeoutError:
                return

    def update(ticker):
        sides = ticks[id(ticker)]
        for tick in ticker.ticks:
            # These are IB socket receipt timestamps, not exchange timestamps.
            # A model/last update must not refresh an older bid or ask.
            if tick.tickType in {0, 1, 2, 3} and tick.time.tzinfo is not None and tick.time >= started:
                side = "bid" if tick.tickType in {0, 1} else "ask"
                sides[side] = (amount(tick.price), size(tick.size), tick.time)
        capture_observations(ticker, observations[id(ticker)], started)
        changed.set()

    try:
        for contract in contracts:
            req_id = ib.client.getReqId()
            # ib.reqMktData/startTicker reuses a ticker by contract hash. Give
            # this finite read its own request ID and ticker so cleanup cannot
            # cancel an existing strategy's subscription for the same conId.
            ticker = Ticker(contract=contract, defaults=ib.wrapper.defaults)
            ticker.marketDataType = 0  # Require a received native type callback.
            ticks[id(ticker)] = {}
            observations[id(ticker)] = {}
            ticker.updateEvent += update
            register_ticker(ib.wrapper, req_id, ticker, contract)
            subscriptions.append((req_id, ticker))
            greeks.register(req_id)
            ib.client.reqMktData(req_id, contract, generic_ticks, False, False, [])
        deadline = loop.time() + timeout
        bound_subscriptions = tuple(zip(request.bindings, subscriptions, strict=True))
        # IB may first deliver -1/NaN sides (including when changing to frozen
        # data), then the actual quote. Missing-side callbacks are not a final
        # snapshot; retain the request until both prices arrive or time expires.
        def native_book(ticker):
            sides = ticks[id(ticker)]
            return len(sides) == 2 and all(side[0] is not None for side in sides.values())

        def books_ready():
            if protection or request.purpose == 'ENTRY':
                now = datetime.now(timezone.utc)
                clocks = []
                for binding, (req_id, ticker) in bound_subscriptions:
                    sides = ticks[id(ticker)]
                    if ticker.marketDataType != 1 or not native_book(ticker):
                        return False
                    bid, bid_size, bid_at = sides["bid"]
                    ask, ask_size, ask_at = sides["ask"]
                    if None in (bid_size, ask_size) or not 0 <= Decimal(bid) <= Decimal(ask) or Decimal(ask) <= 0:
                        return False
                    if not protection:
                        # Model callbacks can follow an initial zero-size,
                        # stale or crossed book. Keep this same subscription
                        # until all ENTRY legs are usable at the same time.
                        if not bid_size or not ask_size or Decimal(bid) <= 0:
                            return False
                        if None in normalized_greeks(greeks.observation(req_id, binding, ticker.marketDataType))[:4]:
                            return False
                    clocks.extend((bid_at, ask_at))
                return (max(clocks) <= now
                        and now - min(clocks) < timedelta(milliseconds=request.max_age_ms)
                        and max(clocks) - min(clocks) <= timedelta(milliseconds=request.max_leg_skew_ms))
            return all((request.purpose == 'RESEARCH' and binding.canonical_id in closed)
                       or native_book(ticker)
                       for binding, (_, ticker) in bound_subscriptions)

        def observed_interest(ticker):
            return ticker.marketDataType == 1 and 'oi' in observations[id(ticker)]

        if open_interest_only:
            def interest_snapshot():
                received = now_wire()
                quotes, missing = [], []
                for binding, (_, ticker) in bound_subscriptions:
                    if not observed_interest(ticker):
                        missing.append(binding.canonical_id)
                        continue
                    metrics = observations[id(ticker)]
                    # Only tick 27/28 for this right, including explicit zero.
                    quotes.append(quote_from_sides(binding, ticker, {}, request, received=received,
                        observations={key: metrics[key] for key in ('oi', 'oi_observed_at')}))
                return OptionMarketSnapshot(str(uuid4()), tuple(quotes), tuple(missing), not missing, 0, received)

            first_ms, released_ms = await wait_for_page(
                changed, lambda: sum(observed_interest(t) for _, t in subscriptions),
                len(subscriptions), publish, interest_snapshot, seconds=timeout)
            result = interest_snapshot()
            logging.getLogger(__name__).info(
                'IB interest batch requested=%d observed=%d first_ms=%s released_ms=%s elapsed_ms=%d',
                len(subscriptions), len(result.quotes), first_ms, released_ms, round((loop.time()+timeout-deadline)*1000))
            return result
        else:
            await wait_until(books_ready, deadline)
        # BBO can precede generic OI/volume callbacks. Let research hydration
        # receive those observations within the original request deadline.
        if request.purpose == 'RESEARCH' and not open_interest_only:
            # Closed books are acquired concurrently through historical BID_ASK.
            # Keep the metrics budget, then release the quote lines promptly
            # when the broker has sent OI and volume, even without model ticks.
            all_closed = len(closed) == len(bound_subscriptions)
            def metrics_ready():
                if volume_optional:
                    return all(observed_interest(ticker) for _, ticker in subscriptions)
                return all('oi' in observations[id(ticker)] and 'volume' in observations[id(ticker)]
                           for _, ticker in subscriptions)

            metrics_deadline = deadline if request.prefer_closed_reference else min(deadline, loop.time() + 1)
            if all_closed:
                # Some venues still send a usable book outside regular hours.
                # Keep the ordinary post-book budget if those sides arrive.
                await wait_until(lambda: metrics_ready() or all(native_book(ticker) for _, ticker in subscriptions), deadline)
                metrics_deadline = deadline if request.prefer_closed_reference else min(deadline, loop.time() + 1)
            await wait_until(metrics_ready, metrics_deadline)
            greeks_deadline = min(metrics_deadline, loop.time() + CLOSED_GREEKS_GRACE_SECONDS) if all_closed else metrics_deadline
            def models_ready():
                for binding, (req_id, ticker) in bound_subscriptions:
                    fields = normalized_greeks(greeks.observation(req_id, binding, ticker.marketDataType))
                    if fields[4] is None or (volume_optional and None in fields[:4]):
                        return False
                return True

            await wait_until(models_ready, greeks_deadline)
        received, quotes, missing = now_wire(), [], []
        all_side_times = []
        for binding, (req_id, ticker) in bound_subscriptions:
            sides = ticks[id(ticker)]
            native = greeks.observation(req_id, binding, ticker.marketDataType)
            metrics = observations[id(ticker)]
            quote = quote_from_sides(binding, ticker, sides, request, received=received,
                native_greeks=native, observations=metrics)
            if quote is None:
                missing.append(binding.canonical_id)
                continue
            if len(sides) == 2:
                all_side_times.extend((sides["bid"][2], sides["ask"][2]))
            quotes.append(quote)
        skew = int((max(all_side_times) - min(all_side_times)).total_seconds() * 1000) if all_side_times else 0
        return OptionMarketSnapshot(str(uuid4()), tuple(quotes), tuple(missing), not missing, skew, received)
    finally:
        greeks.close()
        cleanup_error = None
        for req_id, ticker in subscriptions:
            ticker.updateEvent -= update
            try:
                ib.client.cancelMktData(req_id)
            except Exception as exc:
                cleanup_error = exc
            finally:
                unregister_ticker(ib.wrapper, req_id)
                ib.wrapper.pendingTickers.discard(ticker)
        if cleanup_error is not None:
            raise cleanup_error


def capture_observations(ticker, target, started):
    """Volume uses its tick receipt clock; last trade retains the provider clock."""
    for tick in ticker.ticks:
        right = getattr(ticker.contract, 'right', None)
        if tick.tickType == ({'C':27,'P':28}.get(right)) and tick.time.tzinfo is not None and tick.time >= started:
            oi = size(tick.size)
            if oi is not None and oi >= 0:
                # IB reports an OI value but no business-date attribution here.
                # Keep that date unknown instead of treating receipt as OI date.
                target.update(oi=oi, oi_observed_at=tick.time.isoformat().replace('+00:00', 'Z'))
        # Tick 8 is the exact subscribed contract. Generic call/put volume
        # is a separate field and must not overwrite its observation.
        if tick.tickType == 8 and tick.time.tzinfo is not None and tick.time >= started:
            volume = size(tick.size)
            if volume is not None and volume >= 0:
                target.update(volume=volume, volume_as_of=tick.time.isoformat().replace('+00:00', 'Z'))
    at = getattr(ticker, 'lastTimestamp', None)
    price = amount(getattr(ticker, 'last', None))
    if price is not None and at is not None and at.tzinfo is not None:
        target.update(last_trade_price=price, last_trade_at=at.isoformat().replace('+00:00', 'Z'))


def quote_from_sides(binding, ticker, sides, request, *, received=None, native_greeks=None, observations=None):
    received = received or now_wire()
    if len(sides) != 2:
        if request.purpose != "RESEARCH" or not (native_greeks or observations):
            return None
        # Independent metric receipts may precede either option side.
        observed = timestamp(native_greeks.observed_at) if native_greeks else timestamp(received)
        sides = {key: sides.get(key, (None, None, observed)) for key in ("bid", "ask")}
    bid, bs, bid_time = sides["bid"]
    ask, az, ask_time = sides["ask"]
    at = min(bid_time, ask_time)
    age = (timestamp(received) - at).total_seconds() * 1000
    quality = "EXECUTABLE"
    if None in (bid, ask, bs, az):
        quality = "MISSING"
    elif Decimal(bid) > Decimal(ask):
        quality = "CROSSED"
    elif age < 0 or age > request.max_age_ms:
        quality = "STALE"
    elif ticker.marketDataType != 1:
        quality = "RESEARCH_ONLY"
    observations = dict(observations or {})
    oi = observations.pop('oi', None)
    return OptionQuote(binding.canonical_id, bid, ask, bs, az,
        at.isoformat().replace("+00:00", "Z"), received, "IBKR", request.feed,
        quality, request.account, *normalized_greeks(native_greeks), oi, None, native_greeks, **observations)
