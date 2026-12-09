"""Last native BID_ASK ticks for closed-session research, never execution."""
import asyncio
import logging
from dataclasses import replace
from decimal import Decimal
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from algo_trader_broker_sdk import BrokerContractError
from algo_trader_broker_sdk.options import OptionQuote, timestamp
from .native_requests import start_request, finish_request, request_future
from .options_calendar import session
from .options_quotes import amount, size
from .options_reads import now_wire

log = logging.getLogger(__name__)
LAST_BBO_TICK_LIMIT = 32


def closed_bindings(adapter, request, now):
    if request.purpose != 'RESEARCH':
        return set()
    result = set()
    day = now.astimezone(ZoneInfo('America/New_York')).date().isoformat()
    for binding in request.bindings:
        detail = adapter._option_catalog[binding.broker_contract_id][2]
        try:
            native = session(binding, detail, SimpleNamespace(trade_date=day))
            if not native.is_trading_day or not timestamp(native.session_open_at) <= now < timestamp(native.session_close_at):
                result.add(binding.canonical_id)
        except (BrokerContractError, ValueError, AttributeError):
            # Unknown calendar is not permission to substitute old prices.
            continue
    return result


async def last_bbo(adapter, ib, contract, deadline, *, max_wait=None):
    loop = asyncio.get_running_loop()
    now = datetime.now(timezone.utc)
    connection = adapter._option_connection
    # A verified closed read uses the broker's regular-session history. Key
    # by native contract and exchange date, not by request/visible page.
    key = (connection, now.astimezone(ZoneInfo('America/New_York')).date(), contract.conId)
    cached = adapter._option_reference_quotes.get(key)
    if (cached and loop.time() - cached[0] < 300
            and timedelta(0) <= now - cached[1][4] <= timedelta(days=7)):
        adapter._option_reference_quotes.move_to_end(key)
        return cached[1]
    remaining = deadline - loop.time()
    if max_wait is not None:
        remaining = min(remaining, max_wait)
    if remaining <= 0:
        return None

    flights = adapter._option_reference_reads
    flight = flights.get(key)
    if flight is None:
        flight = SimpleNamespace(waiters=0, dispatched=False)
        flight.task = asyncio.create_task(_regular_bbo(adapter, ib, contract, key, flight, deadline))
        flights[key] = flight

        def finished(task):
            if flights.get(key) is flight:
                flights.pop(key, None)
            if not task.cancelled():
                task.exception()  # An abandoned display caller may have timed out.

        flight.task.add_done_callback(finished)
    flight.waiters += 1
    try:
        # Give fast UI callers their own timeout without discarding a native
        # request already on the wire. Its eventual result can fill the next
        # pass without sending an identical historical request to IB.
        return await asyncio.wait_for(asyncio.shield(flight.task), remaining)
    except TimeoutError:
        return None
    finally:
        flight.waiters -= 1
        if not flight.waiters and not flight.dispatched and not flight.task.done():
            if flights.get(key) is flight:
                flights.pop(key)
            flight.task.cancel()


async def _regular_bbo(adapter, ib, contract, key, flight, deadline):
    loop = asyncio.get_running_loop()
    queued = loop.time()
    async with adapter._option_reference_slots:
        started = loop.time()
        remaining = min(deadline - started, 6.0)
        if remaining <= 0 or adapter._option_connection != key[0]:
            return None
        now = datetime.now(timezone.utc)
        req_id = ib.client.getReqId()
        future = start_request(ib.wrapper, req_id, contract)
        errors = []
        outcome = 'EMPTY'
        def error(received_id, code, message, *args):
            if received_id == req_id:
                errors.append(code)
        ib.errorEvent += error
        try:
            # Historical ticks cannot span sessions. An all-hours query can
            # finish entirely in the overnight session, even when yesterday's
            # regular book exists. Ask for RTH directly; never relabel a tick.
            flight.dispatched = True
            ib.client.reqHistoricalTicks(req_id, contract, '', now.strftime('%Y%m%d-%H:%M:%S'),
                LAST_BBO_TICK_LIMIT, 'BID_ASK', True, False, [])
            rows = await asyncio.wait_for(asyncio.shield(future), remaining)
            if errors:
                outcome = 'BROKER_ERROR'
                log.warning('Closed-session option BID_ASK unavailable; native codes=%s', errors)
                return None
            valid = []
            for row in rows:
                at = row.time
                bid, ask, bs, az = amount(row.priceBid), amount(row.priceAsk), size(row.sizeBid), size(row.sizeAsk)
                if (isinstance(at, datetime) and at.tzinfo is not None
                        and timedelta(0) <= now - at <= timedelta(days=7)
                        and None not in (bid, ask, bs, az) and 0 <= Decimal(bid) <= Decimal(ask) and Decimal(ask) > 0):
                    valid.append((bid, ask, bs, az, at))
            latest = max(valid, key=lambda value: value[4]) if valid else None
            if latest and adapter._option_connection == key[0]:
                outcome = 'FILLED'
                adapter._option_reference_quotes[key] = (loop.time(), latest)
                while len(adapter._option_reference_quotes) > 20000:
                    adapter._option_reference_quotes.popitem(last=False)
                return latest
            return None
        except (TimeoutError, BrokerContractError):
            outcome = 'UNAVAILABLE'
            return None
        finally:
            ib.errorEvent -= error
            if request_future(ib.wrapper, req_id) is future:
                finish_request(ib.wrapper, req_id)
            log.debug('IB option regular reference symbol=%s expiry=%s queue_ms=%d provider_ms=%d result=%s',
                      contract.symbol, contract.lastTradeDateOrContractMonth, round((started-queued)*1000),
                      round((loop.time()-started)*1000), outcome)


def start_reference_reads(adapter, ib, request, contracts, closed, deadline, *, max_wait=None):
    selected = [(binding, contract) for binding, contract in zip(request.bindings, contracts)
                if binding.canonical_id in closed]
    options = {'max_wait': max_wait} if max_wait is not None else {}
    tasks = [asyncio.create_task(last_bbo(adapter, ib, contract, deadline, **options)) for _, contract in selected]
    return selected, tasks


async def cancel_reference_reads(pending):
    for task in pending[1]:
        if not task.done(): task.cancel()
    await asyncio.gather(*pending[1], return_exceptions=True)


async def with_references(adapter, ib, request, contracts, snapshot, closed, deadline, *, pending=None):
    if request.purpose != 'RESEARCH' or not closed:
        return snapshot
    selected, tasks = pending or start_reference_reads(adapter, ib, request, contracts, closed, deadline)
    try:
        async with asyncio.timeout(max(0, deadline - asyncio.get_running_loop().time())):
            results = await asyncio.gather(*tasks, return_exceptions=True)
    except TimeoutError:
        results = [task.result() if task.done() and not task.cancelled() and task.exception() is None else None for task in tasks]
    finally:
        await cancel_reference_reads((selected, tasks))
    references = {binding.canonical_id: value for (binding, _), value in zip(selected, results)
                  if value is not None and not isinstance(value, BaseException)}
    received = now_wire()
    quotes = {quote.canonical_id: quote for quote in snapshot.quotes}
    for cid, value in references.items():
        fields = dict(bid=value[0], ask=value[1], bid_size=value[2], ask_size=value[3],
            quote_at=value[4].astimezone(timezone.utc).isoformat().replace('+00:00', 'Z'), received_at=received,
            quality='RESEARCH_ONLY', reference_pricing_allowed=True)
        quotes[cid] = (replace(quotes[cid], **fields) if cid in quotes else OptionQuote(
            canonical_id=cid, provider='IBKR', feed=request.feed, entitlement_scope=request.account,
            delta=None, gamma=None, vega_per_vol_point=None, theta_per_day=None, iv_decimal=None,
            greeks_source=None, greeks_as_of=None, oi=None, oi_date=None, **fields))
    quotes = tuple(quotes.values())
    missing = tuple(cid for cid in snapshot.missing_contract_ids if cid not in references)
    times = [timestamp(quote.quote_at) for quote in quotes]
    skew = int((max(times) - min(times)).total_seconds() * 1000) if times else 0
    return replace(snapshot, quotes=quotes, missing_contract_ids=missing, complete=not missing,
        max_leg_skew_ms=skew, observed_at=received)
