"""Bounded native intraday bars and historical ticks; never archive coverage."""

import asyncio
import logging
from dataclasses import asdict, replace
from datetime import datetime, time, timedelta, timezone
from uuid import uuid4
from zoneinfo import ZoneInfo

from algo_trader_broker_sdk import BrokerCapabilityError, BrokerConnectionError
from algo_trader_broker_sdk.options import (
    OptionHistoryRequest, OptionHistoryPage, OptionBar, OptionTrade, OptionQuote, check, timestamp,
)

from .native_requests import start_request, finish_request, request_future
from .options_reads import native_decimal, now_wire
from .options_quotes import size

BAR_SIZES = {**{f"{n}Min": f"{n} min" + ("s" if n != 1 else "") for n in (1, 2, 3, 5, 10, 15, 20, 30)},
             **{f"{n}Hour": f"{n} hour" + ("s" if n != 1 else "") for n in (1, 2, 3, 4, 8)}}
SESSION_VOLUME_TIMEOUT = 3.25
SESSION_RECOVERY_TIMEOUT = 1.75
SPARSE_TICK_TIMEOUT = 2.25
TICK_FIRST_TIMEOUT = 13.0
TICK_PAGE_BUDGET = 18.0
TICK_RECOVERY_TIMEOUT = 6.0
LOG = logging.getLogger(__name__)


class _TickWaitExpired(TimeoutError):
    """Only a wait on an unanswered historical tick request can be retried."""


def wire(at):
    return at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def next_day(at):
    local = at.astimezone(ZoneInfo("America/New_York"))
    return (local.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)).astimezone(timezone.utc)


def session_bars(request, start, end):
    # Only a completed, single-page US options session can bypass the
    # ordinary chart/tick lane. Include half days and late-closing ETFs.
    if (request.purpose != "RESEARCH" or request.data_kind != "BAR" or request.timeframe != "15Min"
            or request.cursor is not None or len(request.bindings) != 1 or end > datetime.now(timezone.utc)):
        return False
    ny = ZoneInfo("America/New_York")
    opening, close = start.astimezone(ny), end.astimezone(ny)
    return (opening.date() == close.date() and opening.weekday() < 5 and opening.time() == time(9, 30)
            and close.time() in (time(13), time(13, 15), time(16), time(16, 15))
            and request.limit * timedelta(minutes=15) >= end - start)


def sparse_session(request, start, end):
    """A bounded recovery read cannot change ordinary chart pagination."""
    return (request.prefer_closed_reference is True and request.data_kind in ('TRADE', 'BAR')
            and request.timeframe == '15Min' and request.limit == 1500
            and session_bars(replace(request, data_kind='BAR'), start, end))


async def native_page(adapter, ib, contract, request, start, end, *, rth=False, backwards=False,
                      exact_window=False, small_page=False):
    from ib_async.wrapper import RequestError
    # IB's small-bar pacing rules apply to bars <=30s. Session bars have
    # their own connection-wide bound and still use the client's send queue.
    loop = asyncio.get_running_loop()
    queued = loop.time()
    generation = adapter._option_connection
    if not rth:
        async with adapter._option_history_lock:
            await asyncio.sleep(max(0, adapter._option_history_next - loop.time()))
            if generation != adapter._option_connection:
                raise BrokerConnectionError("Option history connection changed while queued")
            adapter._option_history_next = loop.time() + 1
    dispatched = loop.time()
    count = 32 if small_page else 1000
    outcome = 'interrupted'
    req_id = ib.client.getReqId()
    future = start_request(ib.wrapper, req_id, contract)
    errors = []
    def error(received_id, code, message, *args):
        if received_id == req_id:
            errors.append((code, message))
    ib.errorEvent += error
    try:
        if request.data_kind == "BAR":
            until = end.replace(microsecond=0) + (timedelta(seconds=1) if end.microsecond else timedelta())
            duration = "1 W" if sparse_session(request, start, end) else "1 D"
            if exact_window:
                duration = f"{int((end - start).total_seconds())} S"
            ib.client.reqHistoricalData(req_id, contract, until.strftime("%Y%m%d-%H:%M:%S"), duration,
                BAR_SIZES[request.timeframe], "TRADES", rth, 2, False, [])
        elif backwards:
            ib.client.reqHistoricalTicks(req_id, contract, "", end.strftime("%Y%m%d-%H:%M:%S"),
                                         count, "BID_ASK" if request.data_kind == "QUOTE" else "TRADES", True, False, [])
        else:
            ib.client.reqHistoricalTicks(req_id, contract, start.strftime("%Y%m%d-%H:%M:%S"), "", count,
                "BID_ASK" if request.data_kind == "QUOTE" else "TRADES", False, False, [])
        def no_data():
            return bool(errors) and all(code == 162 and "hmds query returned no data:" in message.lower()
                                        for code, message in errors)
        try:
            timeout = adapter._qualification_timeout
            if rth:
                timeout = min(SESSION_RECOVERY_TIMEOUT if exact_window else SESSION_VOLUME_TIMEOUT, timeout)
            elif request.data_kind == 'TRADE' and sparse_session(request, start, end):
                timeout = min(SPARSE_TICK_TIMEOUT, timeout)
            elif request.data_kind != 'BAR':
                # Contract qualification and historical tick delivery are
                # different operations. Bound HMDS by its own configured
                # timeout and the remaining end-to-end Market page budget.
                configured = getattr(getattr(adapter, '_settings', None), 'historical_timeout', TICK_PAGE_BUDGET)
                timeout = min(TICK_RECOVERY_TIMEOUT if small_page or backwards else TICK_FIRST_TIMEOUT,
                              float(configured))
            # Keep the native registration until cleanup can cancel the bar request.
            rows = await asyncio.wait_for(asyncio.shield(future), timeout)
        except TimeoutError as exc:
            outcome = 'timeout'
            check(not errors, f"IB option history failed: {errors[0][0]}" if errors else "Invalid history response")
            if future.done():
                raise  # A socket failure is not a silent native wait.
            if not rth:
                if request.data_kind != 'BAR' and not small_page and not backwards:
                    raise _TickWaitExpired from exc
                raise
            raise BrokerConnectionError('IBKR did not complete the session volume read.',
                details={'resource_kind':'OPTION_HISTORY', 'error_type':'TimeoutError',
                         'operation':'OPTION_SESSION_VOLUME'}) from exc
        except RequestError:
            if not no_data():
                raise
            rows = []
        # IB uses 162 for both an empty trade interval and genuine failures
        # (permissions, session conflict). Only its explicit no-data response
        # is an empty page; no bars or substitute prices are manufactured.
        if not rows and no_data():
            return []
        check(not errors, f"IB option history failed: {errors[0][0]}" if errors else "Invalid history response")
        check(len(rows) <= 100000, "Narrow the IB history query: native batch exceeded bound")
        outcome = len(rows)
        return rows
    finally:
        ib.errorEvent -= error
        try:
            if request.data_kind != "BAR":
                level = logging.WARNING if errors or outcome == 'timeout' or loop.time()-dispatched > 2 else logging.INFO
                LOG.log(level, "IB option tick symbol=%s kind=%s count=%d backwards=%s queue_ms=%d native_ms=%d result=%s codes=%s",
                         contract.symbol, request.data_kind, count, backwards, round((dispatched-queued)*1000),
                         round((loop.time()-dispatched)*1000), outcome, [code for code, _ in errors])
            if request_future(ib.wrapper, req_id) is future and not future.done():
                if request.data_kind == "BAR":
                    ib.client.cancelHistoricalData(req_id)
                elif getattr(ib.client, "cancelHistoricalTicks", None) and ib.client.isConnected():
                    ib.client.cancelHistoricalTicks(req_id)
        finally:
            finish_request(ib.wrapper, req_id)


async def recover_prefix(adapter, ib, contract, request, position, end):
    # An end-anchored regular-session request avoids an unanswered forward
    # search through later sessions. Use it only inside the regular window,
    # and only accept evidence spanning the exact start of our cursor.
    local = position.astimezone(ZoneInfo("America/New_York"))
    if local.weekday() >= 5 or not time(9, 30) <= local.time() < time(16):
        return await native_page(adapter, ib, contract, request, position, end, small_page=True)
    until = min(end, position.replace(microsecond=0) + timedelta(seconds=5),
                local.replace(hour=16, minute=0, second=0, microsecond=0).astimezone(timezone.utc))
    rows = await native_page(adapter, ib, contract, request, position, until, backwards=True)
    if not rows:
        return []
    check(all(isinstance(row.time, datetime) and row.time.tzinfo is not None for row in rows)
          and all(a.time <= b.time for a,b in zip(rows, rows[1:])), "Unordered IB reverse ticks")
    # IB fills the last second in full. A capped reverse page starting later
    # than our cursor is a suffix only. Never treat that as forward progress.
    if (len(rows) >= 1000 and rows[0].time > position) or until <= position:
        return []
    return [row for row in rows if position <= row.time < until]


async def session_page(adapter, ib, account, contract, request, start, end):
    """One paced second attempt on the original socket, inside the caller's six seconds."""
    pool = adapter._option_volume_connection
    generation = pool.generation
    loop = asyncio.get_running_loop()
    started = loop.time()
    original = None

    async def first(connection):
        nonlocal original
        original = connection
        return await native_page(adapter, connection, contract, request, start, end, rth=True)

    async def exact(connection):
        if connection is not original or generation != pool.generation:
            raise BrokerConnectionError("Option history connection changed during recovery")
        return await native_page(adapter, connection, contract, request, start, end,
                                 rth=True, exact_window=True)

    try:
        return await pool.run(ib, account, first)
    except BrokerConnectionError as exc:
        # The workbench already gives the explicit week probe only four seconds.
        # Never retry broker refusals, disconnects or changes of account.
        if (exc.details.get('operation') != 'OPTION_SESSION_VOLUME'
                or sparse_session(request, start, end) or generation != pool.generation):
            raise
        deadline = started + min(5.1, adapter._qualification_timeout)
        if deadline - loop.time() < .25:
            raise
        try:
            async with asyncio.timeout_at(deadline):
                rows = await pool.run(ib, account, exact)
        except TimeoutError:
            raise exc from None
        LOG.info("IB option session history recovered window_seconds=%d native_rows=%d elapsed_ms=%d",
                 (end-start).total_seconds(), len(rows), round(1000*(loop.time()-started)))
        return rows


def normalize(row, request, canonical_id, at):
    if request.data_kind == "BAR":
        volume = size(row.volume)
        check(volume is not None, "IB option bar volume must be whole contracts")
        return OptionBar(canonical_id, wire(at), *(native_decimal(getattr(row, name))
                         for name in ("open", "high", "low", "close")), volume)
    if request.data_kind == "TRADE":
        count = size(row.size)
        check(count is not None and count > 0, "IB option trade size must be positive whole contracts")
        return OptionTrade(canonical_id, wire(at), native_decimal(row.price), count)
    bid, ask = native_decimal(row.priceBid), native_decimal(row.priceAsk)
    bs, az = size(row.sizeBid), size(row.sizeAsk)
    check(bs is not None and az is not None, "IB historical quote sizes must be whole contracts")
    return OptionQuote(canonical_id, bid, ask, bs, az, wire(at), now_wire(), "IBKR", request.feed,
        "RESEARCH_ONLY", request.account, None, None, None, None, None, None, None, None, None)


async def read_history(adapter, request):
    check(type(request) is OptionHistoryRequest and request.feed == "provider_native",
          "IB historical data requires explicit provider_native feed")
    start, end = timestamp(request.time_from), timestamp(request.time_to)
    if request.data_kind == "BAR" and request.timeframe not in BAR_SIZES:
        raise BrokerCapabilityError("IB option history supports native intraday bar sizes only", code="HISTORY_TIMEFRAME_UNSUPPORTED")
    query = asdict(request)
    query.pop("cursor")

    # Only the explicit closed-session display request opts into a single
    # page for several contracts. Regular charts keep their original cursors.
    if request.prefer_closed_reference and 1 < len(request.bindings) <= 8:
        singles = [replace(request, bindings=(binding,), prefer_closed_reference=None) for binding in request.bindings]
        if (session_bars(singles[0], start, end)
                and request.limit * timedelta(minutes=15) >= (end - start) * len(singles)):
            # Each read still goes through the bound connection, the shared
            # eight request semaphore, and the HMDS send pacing queue.
            tasks = [asyncio.create_task(read_history(adapter, item)) for item in singles]
            try:
                pages = await asyncio.gather(*tasks)
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            check(all(page.complete and not page.next_cursor for page in pages),
                  "Incomplete IB session volume batch")
            bars = tuple(bar for page in pages for bar in page.bars)
            check(len(bars) <= request.limit, "IB session volume batch exceeded its bound")
            return OptionHistoryPage("BAR", bars, (), (), None, True,
                "PARTIAL" if bars else "UNAVAILABLE", "IBKR_NATIVE_HISTORICAL", now_wire())

    rth = session_bars(request, start, end)

    async def read(ib, bound):
        generation = adapter._option_connection
        async with (adapter._option_session_bar_slots if rth else adapter._option_history_slots):
            if generation != adapter._option_connection:
                raise BrokerConnectionError("Option history connection changed while queued")
            contracts = adapter._option_bound_contracts(request)
            if request.cursor is None:
                index, position, pending = 0, start, ()
            else:
                cached = adapter._option_history_pages.get(request.cursor)
                check(cached is not None and cached[0] == query and timestamp(now_wire()) < cached[1],
                      "Invalid or expired IB history cursor")
                _, _, index, position, pending = cached
            if not pending and index < len(contracts):
                contract = contracts[index]
                expiry = datetime.strptime(contract.lastTradeDateOrContractMonth, "%Y%m%d").date()
                if expiry < datetime.now(ZoneInfo("America/New_York")).date():
                    raise BrokerCapabilityError("IB does not provide expired option history", code="EXPIRED_OPTION_HISTORY_UNAVAILABLE")
                chunk_end = min(position + timedelta(days=1), end)
                stalled = None
                if rth:
                    rows = await session_page(adapter, ib, bound.native_account_ref, contract, request, position, chunk_end)
                else:
                    try:
                        rows = await native_page(adapter, ib, contract, request, position, chunk_end)
                    except _TickWaitExpired as exc:
                        if request.data_kind == 'TRADE' and sparse_session(request, start, end):
                            stalled, rows = exc, []
                        else:
                            # Recover only a proven prefix of the original page.
                            # Never jump over the unresolved start of a dense interval.
                            if generation != adapter._option_connection:
                                raise BrokerConnectionError("Option history connection changed during recovery")
                            # Use Runner's existing account-verified HMDS pool for
                            # the second attempt, never a second live subscription.
                            pool = adapter._option_volume_connection
                            pool_generation = pool.generation

                            async def recover(connection):
                                if generation != adapter._option_connection or pool_generation != pool.generation:
                                    raise BrokerConnectionError("Option history recovery scope changed")
                                recovered = await recover_prefix(adapter, connection, contract, request,
                                                                 position, chunk_end)
                                if generation != adapter._option_connection or pool_generation != pool.generation:
                                    raise BrokerConnectionError("Option history recovery scope changed")
                                return recovered

                            rows = await pool.run(ib, bound.native_account_ref, recover)
                            if not rows:
                                raise exc
                if not rows and request.data_kind == 'TRADE' and sparse_session(request, start, end):
                    # Only a sparse first page can use the reverse probe.
                    # A full 1000-tick page might cut off earlier trades, so
                    # never publish it as the total. Keep other sessions out.
                    reverse = await native_page(adapter, ib, contract, request, start, end, backwards=True)
                    if (0 < len(reverse) < 1000 and all(isinstance(row.time, datetime)
                            and row.time.tzinfo is not None and start <= row.time < end for row in reverse)):
                        check(all(a.time <= b.time for a, b in zip(reverse, reverse[1:])),
                              "Unordered IB reverse trades")
                        trades = tuple(normalize(row, request, request.bindings[0].canonical_id, row.time)
                                       for row in reverse)
                        return OptionHistoryPage("TRADE", (), (), trades, None, True,
                            "COMPLETE", "IBKR_NATIVE_HISTORICAL", now_wire())
                if stalled is not None:
                    raise stalled  # Missing reverse evidence cannot turn a timeout into an empty page.
                observed = []
                previous = None
                for row in rows:
                    at = row.date if request.data_kind == "BAR" else row.time
                    check(isinstance(at, datetime) and at.tzinfo is not None, "IB intraday history needs UTC timestamps")
                    check(previous is None or previous <= at, "IB historical response is out of order")
                    previous = at
                    if position <= at < (chunk_end if request.data_kind == "BAR" else end):
                        observed.append(normalize(row, request, request.bindings[index].canonical_id, at))
                pending = tuple(observed)
                if request.data_kind == "BAR":
                    position = chunk_end
                elif rows:
                    # IB completes the final second even when it exceeds 1000
                    # records. Keep all records in the cursor before advancing.
                    position = max(position, rows[-1].time) + timedelta(seconds=1)
                else:
                    position = next_day(position)
                if position >= end:
                    index, position = index + 1, start
            output, pending = pending[:request.limit], pending[request.limit:]
            cursor = None
            if pending or index < len(contracts):
                cursor = str(uuid4())
                adapter._option_history_pages[cursor] = (query, timestamp(now_wire()) + timedelta(minutes=5),
                                                         index, position, pending)
                while len(adapter._option_history_pages) > 32:
                    adapter._option_history_pages.popitem(last=False)
            return OptionHistoryPage(request.data_kind,
                output if request.data_kind == "BAR" else (), output if request.data_kind == "QUOTE" else (),
                output if request.data_kind == "TRADE" else (), cursor, cursor is None,
                "PARTIAL" if output else "UNAVAILABLE", "IBKR_NATIVE_HISTORICAL", now_wire())
    if request.data_kind != 'BAR' and not sparse_session(request, start, end):
        # Includes admission, dispatch spacing, both native waits and cleanup.
        # Leave room for Market to transport the page before its client expires.
        async def bounded_page(ib, bound):
            async with asyncio.timeout(TICK_PAGE_BUDGET):
                return await read(ib, bound)
        return await adapter._option_read(request, bounded_page)
    return await adapter._option_read(request, read)
