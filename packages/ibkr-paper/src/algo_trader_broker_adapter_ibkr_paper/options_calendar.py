"""Fresh native option contract hours for the regular and supported early sessions."""

import asyncio
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
import json
from zoneinfo import ZoneInfo

from algo_trader_broker_sdk.errors import BrokerContractError
from algo_trader_broker_sdk.options import check, timestamp
from algo_trader_broker_sdk.options_calendar import (
    OptionCalendarQuery, OptionCalendar, OptionCalendarSource, OptionEarlySession, OptionTradingSession,
)

from .options_reads import now_wire
from .session_calendar import _local_boundary, parse_broker_session_windows

SOURCE = "https://interactivebrokers.github.io/tws-api/classIBApi_1_1ContractDetails.html"
NEW_YORK = ZoneInfo("America/New_York")
CHICAGO = ZoneInfo("America/Chicago")
SESSION_ZONES = {
    "US/Eastern": NEW_YORK, "America/New_York": NEW_YORK, "EST5EDT": NEW_YORK,
    "Canada/Eastern": ZoneInfo("Canada/Eastern"), "America/Toronto": ZoneInfo("America/Toronto"),
    "US/Central": CHICAGO, "America/Chicago": CHICAGO, "CST6CDT": CHICAGO,
}
# Match the equity-option early session supported by the workbench. Restrict
# the broker's interval to the exchange matching hours, including the 09:25 break.
# https://www.cboe.com/about/hours/us-options
EARLY_START_DATE = date(2026, 10, 19)
EARLY_SYMBOLS = {"QQQ", "SPY"}


def early_session(detail, request, regular_open):
    day = date.fromisoformat(request.trade_date)
    contract = getattr(detail, "contract", None)
    if (contract is None or contract.symbol not in EARLY_SYMBOLS
            or contract.exchange != "SMART" or day < EARLY_START_DATE):
        return None
    key = day.strftime("%Y%m%d")
    rows = [row for row in detail.tradingHours.split(";") if row.startswith(key + ":")]
    if not rows or key + ":CLOSED" in rows:
        return None
    try:
        sessions = parse_broker_session_windows({"timeZoneId": detail.timeZoneId, "tradingHours": ";".join(rows)},
                                                session="ETH", symbol=contract.symbol)
    except BrokerContractError:
        return None
    open_at = datetime.combine(day, time(7, 30), NEW_YORK)
    close_at = min(datetime.combine(day, time(9, 25), NEW_YORK), regular_open)
    overlaps = []
    for hours in sessions:
        for interval in hours.get("matchingIntervals", [hours]):
            start = max(open_at, datetime.fromisoformat(interval["startTime"]))
            end = min(close_at, datetime.fromisoformat(interval.get("endTime", hours["sessionClose"])))
            if start < end:
                overlaps.append(OptionEarlySession(format_boundary(start), format_boundary(end)))
    return overlaps[0] if len(overlaps) == 1 else None


def format_boundary(value):
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def session(binding, detail, request):
    raw_zone = getattr(detail, "timeZoneId", None)
    zone = SESSION_ZONES.get(raw_zone.strip()) if isinstance(raw_zone, str) else None
    if zone is None:
        contract = getattr(detail, "contract", None)
        raise BrokerContractError("IB option calendar did not supply a supported explicit exchange timezone",
            details={"calendar_reason": "OPTION_CALENDAR_TIMEZONE_UNAVAILABLE",
                     "native_timezone": raw_zone[:80] if isinstance(raw_zone, str) else None,
                     "native_contract": getattr(contract, "conId", None),
                     "exchange": getattr(contract, "exchange", None), "trade_date": request.trade_date})
    key = request.trade_date.replace("-", "")
    rows = [row for row in detail.liquidHours.split(";") if row.startswith(key + ":")]
    if not rows:
        raise BrokerContractError("Requested date is outside the supplied IB liquidHours coverage",
                                  details={"calendar_reason": "OPTION_CALENDAR_DATE_UNAVAILABLE"})
    if len(rows) > 1:
        raise BrokerContractError("Requested date has multiple entries in IB liquidHours",
                                  details={"calendar_reason": "OPTION_CALENDAR_DATE_AMBIGUOUS"})
    if rows[0] == key + ":CLOSED":
        return OptionTradingSession(binding.canonical_id, request.trade_date, False,
            None, None, None, None, None, ("MARKET_CLOSED",))
    # P0 has one continuous RTH interval. Do not combine split sessions across
    # a break into a tradable interval or substitute stock market hours.
    values = rows[0].split("-")
    check(len(values) == 2 and "," not in rows[0], "Unsupported split IB option session")
    boundaries = [_local_boundary(value, key, zone) for value in values]
    if any(value.astimezone(NEW_YORK).date().isoformat() != request.trade_date for value in boundaries):
        raise BrokerContractError("IB option session falls outside the requested New York date",
                                  details={"calendar_reason": "OPTION_CALENDAR_DATE_UNAVAILABLE"})
    times = [format_boundary(value) for value in boundaries]
    # The regular session still determines the day's policy deadlines.
    # Exercise is a separate unsupported operation; no exercise cutoff is
    # invented or made a prerequisite for an ordinary open/close order.
    return OptionTradingSession(binding.canonical_id, request.trade_date, True, *times,
        times[1], times[1], None, (), early_session(detail, request, boundaries[0]))


async def read_calendar(adapter, request):
    check(type(request) is OptionCalendarQuery, "Expected an exact option calendar query")
    async def read(ib, bound):
        contracts = adapter._option_bound_contracts(request)
        connection = getattr(adapter, '_option_connection', None)
        if getattr(adapter, '_option_calendar_connection', None) != connection or not hasattr(adapter, '_option_calendar_rows'):
            adapter._option_calendar_connection = connection
            adapter._option_calendar_rows, adapter._option_calendar_reads = {}, {}
        cache, pending = adapter._option_calendar_rows, adapter._option_calendar_reads

        async def contract_hours(contract):
            key = contract.conId, contract.exchange
            current = cache.get(key)
            now = timestamp(now_wire())
            # _option_bound_contracts has verified this exact native identity.
            # A fresh ContractDetails already contains the native hours. Keep
            # its own observation time and fall back for missing date coverage.
            binding, known, detail = adapter._option_catalog[str(contract.conId)]
            observed = timestamp(binding.qualified_at)
            day = request.trade_date.replace("-", "") + ":"
            if (known is not None and known.canonical_id == binding.canonical_id
                    and timedelta() <= now - observed < timedelta(seconds=30)
                    and (current is None or timestamp(current[1]) < observed)
                    and (detail.timeZoneId or "").strip() in SESSION_ZONES and detail.tradingHours
                    and any(row.startswith(day) for row in (detail.liquidHours or "").split(";"))):
                current = cache[key] = detail, binding.qualified_at, observed + timedelta(minutes=5)
                if len(cache) > 2048:
                    cache.pop(next(iter(cache)))
            if (current is not None and now + timedelta(seconds=20) < current[2]
                    and any(row.startswith(day) for row in (current[0].liquidHours or "").split(";"))):
                return current

            async def fetch():
                details = await asyncio.wait_for(ib.reqContractDetailsAsync(contract), adapter._qualification_timeout)
                check(len(details) == 1 and details[0].contract == contract, "IB calendar contract changed")
                observed = now_wire()
                result = details[0], observed, timestamp(observed) + timedelta(minutes=5)
                # Do not pin absent/unsupported metadata for the lifetime of
                # an otherwise valid native observation after source recovery.
                if (details[0].timeZoneId or "").strip() in SESSION_ZONES:
                    cache[key] = result
                if len(cache) > 2048:
                    cache.pop(next(iter(cache)))
                return result

            task = pending.get(key)
            if task is None:
                task = pending[key] = asyncio.create_task(fetch())
                def finished(completed):
                    pending.pop(key, None)
                    if not completed.cancelled():
                        completed.exception()
                task.add_done_callback(finished)
            return await asyncio.shield(task)

        hours = await asyncio.gather(*(contract_hours(contract) for contract in contracts))
        sessions = [session(binding, detail, request) for binding, (detail, _, _) in zip(request.bindings, hours)]
        evidence = [dict(conId=contract.conId, tradingHours=detail.tradingHours,
                         liquidHours=detail.liquidHours, timeZoneId=detail.timeZoneId)
                    for contract,(detail, _, _) in zip(contracts, hours)]
        observed = max((observed for _,observed,_ in hours),key=timestamp)
        expires = min(expires for _,_,expires in hours).isoformat().replace("+00:00", "Z")
        revision = "ib-native-sessions-v1:" + sha256(json.dumps(evidence, sort_keys=True).encode()).hexdigest()
        return OptionCalendar(bound.scope, request.trade_date, "America/New_York", observed, expires,
            revision, (OptionCalendarSource(SOURCE, observed, observed, expires, revision),), tuple(sessions))
    return await adapter._option_read(request, read)
