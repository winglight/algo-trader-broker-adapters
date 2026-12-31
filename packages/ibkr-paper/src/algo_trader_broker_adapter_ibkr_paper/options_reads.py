"""Scoped IB option discovery and quotes on the adapter's existing connection.

Economics use exact native standard OCC identities. IB does not
return a full deliverable record; adjusted roots and nonstandard classes are
excluded. A read is not account permission, calendar or trading certification.
"""

import asyncio
from collections import OrderedDict, deque
from dataclasses import asdict, replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import json
import logging
from math import ceil, floor
import re
from time import perf_counter
from uuid import uuid4
from weakref import WeakValueDictionary
from zoneinfo import ZoneInfo

from algo_trader_broker_sdk import BrokerConnectionError, BrokerContractError
from algo_trader_broker_sdk.options import (
    BrokerOptionBinding, ContractPage, OptionContract, OptionContractKey, OptionContractQuery,
    OptionScope, OptionVerifiedAccount, QualificationBatch,
    QualificationRequest, QualificationResult, SnapshotRequest, OptionExecutionRequest, check, decimal_wire,
    option_contract_id, timestamp,
)
from algo_trader_broker_sdk.options_capabilities import OptionCapabilities, OptionCapability, OptionShapeCapability

from ._version import VERSION
STANDARD_RULE = "ib-spy-qqq-standard-occ-v1"
STANDARD_SOURCE = "https://www.cboe.com/exchange-traded-stock/etp-options-spec"
STANDARD_CHECKED_AT = "2026-10-08"
FEED = "IBKR_LIVE"
OPTION_EXPIRY_ZONE = ZoneInfo("America/New_York")
LOG = logging.getLogger(__name__)
CENTERED_EXPIRY_BULK_MIN_CANDIDATES = 12
BOUNDED_EXACT_CANDIDATES = 80
WORKBENCH_SPECULATIVE_STRIKES = 16
OPTION_PARAMETERS_TTL = 60
WORKBENCH_PARAMETERS_TTL = 300
NATIVE_EXPIRY_LISTING_TTL = 90
# A directory needs room for the remaining cohorts and the scheduled tick.
# Shorten reuse for bulk preparation only. Never re-date a cached response.
BULK_QUALIFICATION_REUSE = 6
# A wildcard request streams both ladders through contractDetailsEnd. Bound
# the lock, local slots and native I/O together below Market's 20s read limit.
NATIVE_EXPIRY_LISTING_TIMEOUT = 15.0
# Native OPT/BAG support is selected by exact standard contract metadata.
# Software support does not attest account approval or guarantee acceptance.
# Penny prices: https://listingcenter.nasdaq.com/RuleBook/Nasdaq/rules/nasdaq-options-3
NATIVE_SHAPES = {
    "LONG_CALL": (1, 1), "LONG_PUT": (1, 1),
    "CASH_SECURED_PUT": (1, 1),
    "CALL_DEBIT_VERTICAL": (2, 1), "PUT_DEBIT_VERTICAL": (2, 1),
    "CALL_CREDIT_VERTICAL": (2, 1), "PUT_CREDIT_VERTICAL": (2, 1),
    "CALL_BUTTERFLY": (3, 2), "IRON_CONDOR": (4, 1), "IRON_BUTTERFLY": (4, 1),
    "LONG_STRADDLE": (2, 1), "LONG_STRANGLE": (2, 1),
}


def now_wire():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def option_session_date(now):
    # Keep 0DTE valid on its exchange date, including when UTC has rolled over.
    return now.astimezone(OPTION_EXPIRY_ZONE).date().isoformat()


class _CatalogFailure(BrokerConnectionError):
    """Only local stage names and timings may reach the Runner diagnostic."""

    def __init__(self, cause, operation, started=None, dispatched=None):
        details = dict(resource_kind="OPTION_CONTRACTS", operation=operation,
                       error_type="TimeoutError" if isinstance(cause, TimeoutError) else "ConnectionError")
        if started is not None:
            now = perf_counter()
            sent = now if dispatched is None else dispatched
            details.update(queue_ms=round((sent-started)*1000), native_ms=round((now-sent)*1000))
        super().__init__("IB option read did not complete on its bound connection", details=details)


async def _expiry_details(ib, instrument):
    # With RaiseRequestErrors off, ib_async may settle a refused request
    # with the rows accumulated so far. errorEvent carries the exact original
    # request object. Never accept those rows as a complete expiry or confuse
    # an unrelated market-data subscription error with this metadata read.
    no_definition = []

    def on_error(req_id, code, message, contract):
        if contract is instrument:
            no_definition.append(code == 200 and 'no security definition' in str(message).lower())

    event = getattr(ib, "errorEvent", None)
    if event is not None:
        event += on_error
    try:
        rows = tuple(await ib.reqContractDetailsAsync(instrument))
        check(not no_definition or (not rows and all(no_definition)), "IB option expiry listing was refused")
        return rows
    finally:
        if event is not None:
            event -= on_error


def native_decimal(value):
    # IB's API supplies doubles. Preserve their decimal representation without
    # rounding into a tick or accepting NaN, infinity or unset sentinel values.
    check(type(value) in (float, int, str, Decimal), "Invalid IB numeric value")
    try:
        number = Decimal(str(value))
        check(number.is_finite(), "Non-finite IB numeric value")
        wire = format(number, "f")
        if "." in wire:
            wire = wire.rstrip("0").rstrip(".")
        decimal_wire(wire, nonnegative=True)
        return wire
    except (InvalidOperation, ValueError) as exc:
        raise BrokerContractError("Invalid IB numeric value") from exc


def native_contract(key):
    from ib_async import Option
    strike = float(Decimal(key.strike))
    check(Decimal(str(strike)) == Decimal(key.strike), "Strike loses precision at IB boundary")
    return Option(key.underlying, key.expiry.replace("-", ""), strike, key.right,
                  "SMART", multiplier="100", currency="USD", tradingClass=key.underlying)


def standard_key(key):
    return (bool(re.fullmatch(r"[A-Z][A-Z0-9.]{0,5}", key.underlying))
            and (key.currency, key.multiplier, key.exercise_style, key.settlement, key.deliverable_id)
            == ("USD", 100, "AMERICAN", "PHYSICAL", "STANDARD_100_SHARES"))


def contract_from_details(detail, underlying, under_con_id):
    c = detail.contract
    check(c.secType == "OPT" and c.symbol == underlying and c.tradingClass == underlying
          and c.currency == "USD" and native_decimal(c.multiplier) == "100"
          and detail.underConId == under_con_id and detail.underSymbol == underlying
          and detail.underSecType == "STK" and type(c.conId) is int and c.conId > 0,
          "IB contract is outside the standard equity option universe")
    check(c.exchange == "SMART" and "SMART" in detail.validExchanges.split(","), "SMART option route missing")
    expiry = c.lastTradeDateOrContractMonth
    check(bool(re.fullmatch(r"\d{8}", expiry)), "IB option expiry must be an exact date")
    key = OptionContractKey(underlying, f"{expiry[:4]}-{expiry[4:6]}-{expiry[6:]}", c.right,
                           native_decimal(c.strike), "USD", 100, "AMERICAN", "PHYSICAL", "STANDARD_100_SHARES")
    strike = Decimal(key.strike) * 1000
    check(strike == strike.to_integral_value() and strike < 100000000, "Unsupported OCC strike")
    occ = f"{underlying:<6}{expiry[2:]}{c.right}{int(strike):08d}"
    check(c.localSymbol == occ, "Adjusted or mismatched native OCC symbol")
    # ContractDetails is not an active/tradable permission nor a full calendar.
    return OptionContract(option_contract_id(key), key, None, None, None, "UNKNOWN")


class IBOptionReads:
    async def option_account_identities(self):
        """Handshake account identities; no summary subscription or reconnect."""
        from .exceptions import IBConnectionError
        async def read(ib):
            return tuple(sorted(set(ib.managedAccounts())))
        try:
            return await self._client.read_options(read)
        except IBConnectionError as exc:
            raise BrokerConnectionError('IB account identity requires the current connection') from exc

    def _init_option_reads(self):
        self._option_account_binding = None
        self._option_recovery_bindings = {}
        self._option_connection = None
        self._option_catalog = OrderedDict()
        self._option_pages = OrderedDict()
        self._option_expiry_pages = OrderedDict()
        self._option_catalog_reads = asyncio.Semaphore(8)
        self._option_contract_detail_slots = asyncio.Semaphore(16)
        self._option_bulk_catalog_reads = asyncio.Semaphore(6)
        self._option_parameters = OrderedDict()
        self._option_parameter_keys = WeakValueDictionary()
        self._option_parameter_reads = asyncio.Semaphore(2)
        self._option_expiry_listings = OrderedDict()
        self._option_expiry_listing_keys = WeakValueDictionary()
        self._option_history_pages = OrderedDict()
        # Serialize dispatch spacing, not the wait for a native response.
        self._option_history_lock = asyncio.Lock()
        self._option_history_slots = asyncio.Semaphore(4)
        self._option_session_bar_slots = asyncio.Semaphore(8)
        from .options_volume_connection import OptionVolumeConnection
        self._option_volume_connection = OptionVolumeConnection()
        self._option_history_next = 0.0
        self._option_account_read_lock = asyncio.Lock()
        self._option_account_evidence = deque(maxlen=32)
        self._option_live_observed = None
        self._option_live_books = OrderedDict()
        self._option_bar_registry = {}
        self._option_bar_owner_tokens = set()
        self._option_reference_quotes = OrderedDict()
        self._option_reference_reads = {}
        self._option_reference_slots = asyncio.Semaphore(8)
        from .options_display_reads import DisplayReads
        self._option_display_reads = DisplayReads()
        self._option_frozen_read = asyncio.Lock()
        self._option_research_snapshots = asyncio.Condition()
        self._option_research_lines = 0
        self._option_research_reads = 0

    def bind_option_account(self, verified):
        from .settings import native_account_is_exact
        check(type(verified) is OptionVerifiedAccount and verified.broker == "IBKR"
              and verified.scope.environment == self._option_environment
              and native_account_is_exact(verified.native_account_ref)
              and (self._configured_account is None or verified.native_account_ref == self._configured_account),
              "Option read requires the configured verified IB account and environment")
        state = self._client.connection_state_snapshot()
        check(state.get("connected") and state.get("connected_since") is not None,
              "Option read requires an observed IB connection")
        if (self._option_recovery_bindings.get(verified) == self._option_account_binding
                and self._option_connection == state['connected_since']):
            return
        if self._option_account_binding != verified or self._option_connection != state["connected_since"]:
            self._option_recovery_bindings.clear()
            self._option_display_reads.close()
            self._option_volume_connection.close()
            for entry in self._option_bar_registry.values():
                entry.fail(BrokerConnectionError("IB option bar binding invalidated"))
                entry.task.cancel()
            self._option_catalog.clear()
            self._option_pages.clear()
            self._option_expiry_pages.clear()
            self._option_expiry_listings.clear()
            self._option_parameters.clear()
            self._option_history_pages.clear()
            self._option_live_observed = None
            self._option_live_books.clear()
            for flight in self._option_reference_reads.values():
                flight.task.cancel()
            self._option_reference_reads.clear()
            self._option_reference_quotes.clear()
        self._option_account_binding = verified
        self._option_connection = state["connected_since"]

    def register_option_recovery(self, original, current):
        check(type(original) is OptionVerifiedAccount and type(current) is OptionVerifiedAccount
              and original.broker == current.broker == 'IBKR'
              and original.scope.environment == current.scope.environment == 'paper'
              and original.native_account_ref == current.native_account_ref
              and (original.scope.account, original.scope.profile_id, original.scope.execution_target) ==
                  (current.scope.account, current.scope.profile_id, current.scope.execution_target)
              and original.scope.expected_generation < current.scope.expected_generation,
              'Recovery requires the same native IB PAPER account and a newer connection')
        self.bind_option_account(current)
        self._option_recovery_bindings[original] = current

    async def _option_read(self, request, operation, *, physical=False):
        scope = OptionScope(**{name: getattr(request, name) for name in OptionScope.__dataclass_fields__})
        bound, connected = self._option_account_binding, self._option_connection
        logical = bound if bound is not None and bound.scope == scope else next(
            (old for old, current in self._option_recovery_bindings.items()
             if old.scope == scope and current == bound), None)
        check(bound is not None and logical is not None, "Option read differs from verified account scope")
        if physical and logical != bound and isinstance(request, OptionExecutionRequest):
            check(all(leg.position_effect == 'CLOSE' for leg in request.legs), 'Recovered IB scope is reduce-only')

        def current(ib):
            state = self._client.connection_state_snapshot()
            check(self._option_account_binding == bound and state.get("connected")
                  and state.get("connected_since") == connected and ib.isConnected()
                  and bound.native_account_ref in ib.managedAccounts(),
                  "Verified option account or IB connection changed")

        async def read(ib):
            current(ib)
            result = await operation(ib, bound if physical else logical)
            current(ib)
            return result

        try:
            return await self._client.read_options(read)
        except (ConnectionError, asyncio.TimeoutError) as exc:
            raise BrokerConnectionError("IB option read did not complete on its bound connection") from exc

    async def _underlying(self, ib, symbol):
        from ib_async import Stock
        check(bool(re.fullmatch(r"[A-Z][A-Z0-9.]{0,5}", symbol)), "Standard OCC underlying symbol required")
        details = await asyncio.wait_for(ib.reqContractDetailsAsync(Stock(symbol, "SMART", "USD")),
                                         self._qualification_timeout)
        check(len(details) == 1, "Underlying must qualify uniquely")
        c = details[0].contract
        check(c.secType == "STK" and c.symbol == symbol and c.currency == "USD" and c.conId > 0,
              "Underlying qualification changed economics")
        return c.conId

    async def _details(self, ib, key, *, both_rights=False):
        if key.expiry < option_session_date(datetime.now(timezone.utc)):
            return ()
        contract = native_contract(key)
        if both_rights:
            contract.right = ''
        return await asyncio.wait_for(ib.reqContractDetailsAsync(contract), self._qualification_timeout)

    async def _catalog_details(self, ib, key, *, foreground=False):
        if foreground:
            async with self._option_catalog_reads, self._option_contract_detail_slots:
                return await self._details(ib, key)
        async with self._option_bulk_catalog_reads, self._option_catalog_reads, self._option_contract_detail_slots:
            return await self._details(ib, key)

    async def _workbench_strike_details(self, ib, key):
        async with self._option_contract_detail_slots:
            return await self._details(ib, key, both_rights=True)

    async def _paired_strike_details(self, ib, keys, prefetched):
        # A fixed strike and expiry can return both rights in one request.
        # Every candidate still passes the same exact per-right validation.
        strikes = {(key.expiry, key.strike): key for key in keys}
        responses = await asyncio.gather(*(prefetched.get(identity) or self._workbench_strike_details(ib, key)
            for identity, key in strikes.items()), return_exceptions=True)
        by_strike = dict(zip(strikes, responses, strict=True))
        results = []
        for key in keys:
            details = by_strike[(key.expiry, key.strike)]
            results.append(details if isinstance(details, BaseException) else
                           [detail for detail in details if detail.contract.right == key.right])
        return results

    def _workbench_strike_hints(self, request, native_expiry):
        low, high = Decimal(request.strike_min), Decimal(request.strike_max)
        count = floor(high) - ceil(low) + 1
        if not 0 < count <= WORKBENCH_SPECULATIVE_STRIKES:
            return ()
        known = self._option_parameters.get((self._option_connection, request.underlying))
        if known is not None:
            clock, _, chain = known
            # A fresh parameter cache makes speculation unnecessary.
            if asyncio.get_running_loop().time() - clock < WORKBENCH_PARAMETERS_TTL or native_expiry not in chain.expirations:
                return ()
            return tuple(sorted(Decimal(str(strike)) for strike in chain.strikes
                if low <= Decimal(str(strike)) <= high))[:WORKBENCH_SPECULATIVE_STRIKES]
        # For dense ETF windows, overlap tentative whole-dollar strikes with
        # reqSecDefOptParams. The verified parameter set decides the actual
        # candidates and includes additional strikes absent from these hints.
        return range(ceil(low), floor(high) + 1)

    async def _option_chain_parameters(self, ib, symbol, *, max_age=OPTION_PARAMETERS_TTL):
        connection, account = self._option_connection, self._option_account_binding
        cache_key = (connection, symbol)
        loop = asyncio.get_running_loop()

        def cached():
            value = self._option_parameters.get(cache_key)
            if value is not None and loop.time() - value[0] < max_age:
                self._option_parameters.move_to_end(cache_key)
                return value[1:]
            return None

        value = cached()
        if value is not None:
            return value
        # An upstream read for one symbol must not hold another symbol's
        # cached directory or head-of-line block all other cold directories.
        guard = self._option_parameter_keys.setdefault(cache_key, asyncio.Lock())
        async with guard:
            check(self._option_connection == connection and self._option_account_binding == account,
                  "Verified option context changed before parameter discovery")
            value = cached()
            if value is not None:
                return value
            started = perf_counter()
            async with self._option_parameter_reads:
                dispatched = perf_counter()
                stage = 'OPTION_UNDERLYING'
                try:
                    under_id = await self._underlying(ib, symbol)
                    qualified = perf_counter()
                    stage = 'OPTION_PARAMETERS'
                    chains = await asyncio.wait_for(ib.reqSecDefOptParamsAsync(symbol, "", "STK", under_id),
                                                   self._qualification_timeout)
                except (ConnectionError, TimeoutError) as exc:
                    raise _CatalogFailure(exc, stage, started, dispatched) from exc
            LOG.info("IB option parameters symbol=%s queue_ms=%d underlying_ms=%d parameters_ms=%d",
                     symbol, round((dispatched-started)*1000), round((qualified-dispatched)*1000),
                     round((perf_counter()-qualified)*1000))
            check(self._option_connection == connection and self._option_account_binding == account,
                  "Verified option context changed during parameter discovery")
            chains = [chain for chain in chains if chain.exchange == "SMART" and str(chain.underlyingConId) == str(under_id)
                      and chain.tradingClass == symbol and str(chain.multiplier) == "100"]
            check(len(chains) == 1, "Standard SMART option parameters must be unique")
            chain = chains[0]
            self._option_parameters[cache_key] = (loop.time(), under_id, chain)
            self._option_parameters.move_to_end(cache_key)
            while len(self._option_parameters) > 64:
                self._option_parameters.popitem(last=False)
            return under_id, chain

    def _remember_contract(self, bound, detail, contract, *, qualified_at=None):
        c = detail.contract
        metadata = dict(rule=STANDARD_RULE, source_url=STANDARD_SOURCE, checked_at=STANDARD_CHECKED_AT,
                        conId=c.conId, localSymbol=c.localSymbol, key=asdict(contract.key),
                        underConId=detail.underConId, tradingClass=c.tradingClass, validExchanges=detail.validExchanges,
                        minTick=native_decimal(detail.minTick), marketRuleIds=detail.marketRuleIds)
        if contract.key.underlying not in {"SPY", "QQQ"}:
            # Preserve historical SPY/QQQ qualification metadata hashes.
            metadata.update(rule="ib-standard-equity-occ-v1",
                source_url="https://www.theocc.com/clearance-and-settlement/clearing/equity-options-product-specifications",
                checked_at="2026-11-04")
        version = sha256(json.dumps(metadata, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        if qualified_at:
            previous = self._option_catalog.get(str(c.conId))
            if previous is not None:
                existing, known, _ = previous
                if ((existing.account_scope, existing.environment) == (bound.scope.account, bound.scope.environment)
                        and known == contract and timestamp(existing.qualified_at) >= timestamp(qualified_at)):
                    # A newer individual qualification must not advance an
                    # older cached expiry observation or replace its identity.
                    check(existing.metadata_version == version,
                          "IB cached expiry metadata differs from current qualification")
                    return replace(existing, qualified_at=qualified_at)
        binding = BrokerOptionBinding(self.adapter_id, VERSION, bound.scope.environment, bound.scope.account,
            contract.canonical_id, str(c.conId), c.localSymbol, "SMART", qualified_at or now_wire(), version)
        self._option_catalog[str(c.conId)] = (binding, contract, detail)
        self._option_catalog.move_to_end(str(c.conId))
        while len(self._option_catalog) > 20000:
            self._option_catalog.popitem(last=False)
        return binding

    async def _option_expiry_listing(self, ib, bound, underlying, native_expiry):
        """Reuse native metadata across strike windows, not across expiries or sessions."""
        from ib_async import Option
        from ib_async.wrapper import RequestError

        if native_expiry < option_session_date(datetime.now(timezone.utc)).replace('-', ''):
            return (), now_wire(), 0, 0, False
        connection, account = self._option_connection, self._option_account_binding
        key = (connection, bound.scope, underlying, native_expiry)
        loop = asyncio.get_running_loop()

        def cached():
            value = self._option_expiry_listings.get(key)
            if value is not None and loop.time()-value[0] < NATIVE_EXPIRY_LISTING_TTL:
                self._option_expiry_listings.move_to_end(key)
                return value[1], value[2], 0, 0, True
            return None

        value = cached()
        if value is not None:
            return value
        guard = self._option_expiry_listing_keys.setdefault(key, asyncio.Lock())
        started, dispatched = perf_counter(), None
        try:
            deadline = loop.time() + NATIVE_EXPIRY_LISTING_TIMEOUT
            async with asyncio.timeout_at(deadline), guard:
                check(self._option_connection == connection and self._option_account_binding == account,
                      "Verified option context changed before expiry discovery")
                value = cached()
                if value is not None:
                    return value
                async def ladder(right):
                    nonlocal dispatched
                    instrument = Option(underlying, native_expiry, right=right,
                                        exchange='SMART', multiplier='100', currency='USD', tradingClass=underlying)
                    async with self._option_catalog_reads, self._option_contract_detail_slots:
                        if native_expiry < option_session_date(datetime.now(timezone.utc)).replace('-', ''):
                            return ()
                        check(self._option_connection == connection and self._option_account_binding == account,
                              "Verified option context changed while queueing expiry discovery")
                        if loop.time() >= deadline:
                            raise TimeoutError
                        dispatched = dispatched or perf_counter()
                        try:
                            rows = await _expiry_details(ib, instrument)
                        except RequestError as error:
                            if error.code == 200 and 'no security definition' in error.message.lower():
                                return ()
                            raise
                        check(not right or all(row.contract.right == right for row in rows),
                              "IB expiry ladder changed option right")
                        return rows

                if underlying in {'SPY', 'QQQ'}:
                    # A long SMART wildcard is serialized by Gateway. Ask
                    # for each right on the same Runner connection, using two
                    # existing slots. Never cache or page a partial ladder.
                    tasks = [asyncio.create_task(ladder(side)) for side in ('C', 'P')]
                    try:
                        calls, puts = await asyncio.gather(*tasks)
                    finally:
                        for task in tasks:
                            task.cancel()
                        await asyncio.gather(*tasks, return_exceptions=True)
                    check(bool(calls) == bool(puts), "Incomplete IB expiry ladders")
                    details = calls + puts
                else:
                    details = await ladder('')
                received = perf_counter()
                if dispatched is None:
                    return (), now_wire(), 0, 0, False
                if loop.time() >= deadline:
                    raise TimeoutError
                check(self._option_connection == connection and self._option_account_binding == account,
                      "Verified option context changed during expiry discovery")
                check(len(details) <= 10000, 'Narrow the IB contract query bounds')
                observed = now_wire()
                if 0 < len(details) <= 4096:
                    self._option_expiry_listings[key] = (loop.time(), details, observed)
                    self._option_expiry_listings.move_to_end(key)
                    while len(self._option_expiry_listings) > 12:
                        self._option_expiry_listings.popitem(last=False)
                return details, observed, round((dispatched-started)*1000), round((received-dispatched)*1000), False
        except (ConnectionError, TimeoutError) as exc:
            stage = 'OPTION_EXPIRY_QUEUE' if dispatched is None else 'OPTION_EXPIRY_LISTING'
            raise _CatalogFailure(exc, stage, started, dispatched) from exc
        except RequestError as error:
            if error.code != 200 or 'no security definition' not in error.message.lower():
                raise
            return (), now_wire(), 0, 0, False

    def _listed_expiry_page(self, bound, request, *, under_id=None, listing=None):
        query = replace(request, cursor=None)
        if request.cursor is None:
            details, observed, queue_ms, native_ms, reused = listing
            mapped = perf_counter()
            exact = {}
            matches_expiry = False
            low = Decimal(request.strike_min) if request.strike_min is not None else None
            high = Decimal(request.strike_max) if request.strike_max is not None else None
            for detail in details:
                try:
                    contract = contract_from_details(detail, request.underlying, under_id)
                except BrokerContractError:
                    continue  # Adjusted contracts and non-SMART routes are outside this universe.
                if contract.key.expiry != request.expiry_from:
                    continue
                matches_expiry = True
                if request.right and contract.key.right != request.right:
                    continue
                strike = Decimal(contract.key.strike)
                if (low is not None and strike < low) or (high is not None and strike > high):
                    continue
                previous = exact.get(contract)
                check(previous is None or previous.contract.conId == detail.contract.conId,
                      'IB expiry catalog returned ambiguous native contracts')
                exact[contract] = detail
            check(not details or matches_expiry, 'IB expiry catalog returned no valid standard contracts')
            center = Decimal(request.strike_center) if request.strike_center is not None else None

            def order(contract):
                strike = Decimal(contract.key.strike)
                return (abs(strike-center) if center is not None else 0, strike, contract.key.right)

            ordered = sorted(exact, key=order)
            entries = tuple((contract, self._remember_contract(bound, exact[contract], contract, qualified_at=observed))
                            for contract in ordered)
            LOG.info("IB option expiry catalog symbol=%s expiry=%s queue_ms=%d native_ms=%d map_ms=%d native=%d matched=%d cache_hit=%s",
                     request.underlying, request.expiry_from, queue_ms, native_ms,
                     round((perf_counter()-mapped)*1000), len(details), len(entries), reused)
            offset, expires = 0, timestamp(now_wire()) + timedelta(minutes=2)
        else:
            page = self._option_expiry_pages.get(request.cursor)
            check(page is not None and page[0] == query and timestamp(now_wire()) < page[4],
                  'Invalid or expired IB catalog cursor')
            _, entries, offset, observed, expires = page

        contracts, bindings = [], []
        for contract, binding in entries[offset:offset + request.limit]:
            contracts.append(contract)
            bindings.append(binding)
        offset += request.limit
        cursor = None
        if offset < len(entries):
            cursor = str(uuid4())
            self._option_expiry_pages[cursor] = (query, entries, offset, observed, expires)
            while len(self._option_expiry_pages) > 32:
                self._option_expiry_pages.popitem(last=False)
        return ContractPage(tuple(contracts), cursor, cursor is None, observed, bindings=tuple(bindings))

    async def list_option_contracts(self, request):
        check(type(request) is OptionContractQuery, "Expected an exact option contract query")
        # The SDK also accepts compact ISO dates. Canonicalize both bounds
        # before catalog membership, cache identity and local expiry checks.
        request = replace(request, expiry_from=date.fromisoformat(request.expiry_from).isoformat(),
                          expiry_to=date.fromisoformat(request.expiry_to).isoformat())
        exact_expiry = not request.expirations_only and request.expiry_from == request.expiry_to
        unbounded = request.strike_min is None and request.strike_max is None and request.strike_center is None
        centered = exact_expiry and request.strike_center is not None and request.strike_page is None
        bounded_window = (centered and request.limit == 40 and request.right is None
                          and request.strike_min is not None and request.strike_max is not None)
        workbench_window = bounded_window and request.underlying in {'SPY', 'QQQ'}

        async def read_catalog(ib, bound, prefetched):
            if request.expiry_to < option_session_date(datetime.now(timezone.utc)):
                return ContractPage((), None, True, now_wire(),
                                    listed_expirations=() if request.expirations_only else None)
            if exact_expiry and request.cursor in self._option_expiry_pages:
                return self._listed_expiry_page(bound, request)
            query = asdict(request)
            query.pop("cursor")
            observed = now_wire()
            if request.cursor is not None:
                page = self._option_pages.get(request.cursor)
                check(page is not None and page[0] == query and timestamp(observed) < page[4], "Invalid or expired IB catalog cursor")
                _, under_id, candidates, offset, _, unresolved = page
            else:
                # IB has no cancellation for a dispatched contract-details
                # request. Avoid a wildcard request for a bounded window:
                # it can keep delaying specific strikes after its caller leaves.
                native_expiry = request.expiry_from.replace('-', '')
                listing = (asyncio.create_task(self._option_expiry_listing(ib, bound, request.underlying, native_expiry))
                           if exact_expiry and unbounded else None)
                if workbench_window:
                    for strike in self._workbench_strike_hints(request, native_expiry):
                        key = OptionContractKey(request.underlying, request.expiry_from, "C",
                            native_decimal(strike), "USD", 100, "AMERICAN", "PHYSICAL", "STANDARD_100_SHARES")
                        prefetched[(key.expiry,key.strike)] = asyncio.create_task(self._workbench_strike_details(ib, key))
                try:
                    if workbench_window:
                        under_id, chain = await self._option_chain_parameters(ib, request.underlying,
                            max_age=WORKBENCH_PARAMETERS_TTL)
                        # Discover newly listed expiries on the ordinary
                        # clock. All matched strikes still qualify natively.
                        if native_expiry not in chain.expirations:
                            under_id, chain = await self._option_chain_parameters(ib, request.underlying)
                    else:
                        under_id, chain = await self._option_chain_parameters(ib, request.underlying)
                    first_date = max(request.expiry_from, option_session_date(timestamp(observed))).replace("-", "")
                    expiries = sorted(expiry for expiry in chain.expirations if re.fullmatch(r"\d{8}", expiry)
                                      and first_date <= expiry <= request.expiry_to.replace("-", ""))
                    if request.expirations_only:
                        listed = tuple(f"{value[:4]}-{value[4:6]}-{value[6:]}" for value in expiries)
                        return ContractPage((), None, True, now_wire(), listed_expirations=listed)
                    if not expiries:
                        return ContractPage((), None, True, now_wire(),
                                            checked_candidates=0 if request.strike_center is not None else None)
                    if unbounded and exact_expiry:
                        return self._listed_expiry_page(bound, request, under_id=under_id, listing=await listing)
                    strikes = sorted({native_decimal(strike) for strike in chain.strikes}, key=Decimal)
                    strikes = [strike for strike in strikes if Decimal(strike) > 0
                               and (request.strike_min is None or Decimal(strike) >= Decimal(request.strike_min))
                               and (request.strike_max is None or Decimal(strike) <= Decimal(request.strike_max))]
                    if request.strike_center is not None:
                        center = Decimal(request.strike_center)
                        strikes.sort(key=lambda strike: (abs(Decimal(strike) - center), Decimal(strike)))
                    rights = (request.right,) if request.right else ("C", "P")
                    check(len(expiries) * len(strikes) * len(rights) <= 10000, "Narrow the IB contract query bounds")
                    candidates = [(expiry, strike, right) for expiry in expiries for strike in strikes for right in rights]
                    if (centered and min(len(candidates), request.limit) >= CENTERED_EXPIRY_BULK_MIN_CANDIDATES
                            and not (bounded_window and len(candidates) <= BOUNDED_EXACT_CANDIDATES)):
                        rows = await self._option_expiry_listing(ib, bound, request.underlying, native_expiry)
                        return self._listed_expiry_page(bound, request, under_id=under_id, listing=rows)
                finally:
                    if listing is not None and not listing.done():
                        listing.cancel()
                        await asyncio.gather(listing, return_exceptions=True)
                    elif listing is not None and not listing.cancelled():
                        listing.exception()  # A rejected directory can finish after the listing failed.
                offset, unresolved = (request.strike_page or 0) * request.limit, False
            contracts, bindings = [], []
            unverified = 0
            keys = [
                OptionContractKey(request.underlying, f"{expiry[:4]}-{expiry[4:6]}-{expiry[6:]}", right,
                                  strike, "USD", 100, "AMERICAN", "PHYSICAL", "STANDARD_100_SHARES")
                for expiry, strike, right in candidates[offset:offset + request.limit]
            ]
            # Exact matches avoid IB's broad-query throttling. Bound in-flight
            # contract requests across pages on this adapter's connection.
            started = perf_counter()
            paired_window = bounded_window and len(candidates) <= BOUNDED_EXACT_CANDIDATES
            if paired_window:
                results = await self._paired_strike_details(ib, keys, prefetched)
            else:
                results = await asyncio.gather(*(self._catalog_details(
                    ib, key, foreground=request.strike_center is not None) for key in keys), return_exceptions=True)
            log = LOG.info if paired_window else LOG.debug
            log("IB bounded option catalog symbol=%s expiry=%s candidates=%d paired=%s prefetched=%d elapsed_ms=%d",
                      request.underlying, request.expiry_from, len(keys), paired_window, len(prefetched),
                      round((perf_counter()-started)*1000))
            for key, details in zip(keys, results, strict=True):
                if isinstance(details, TimeoutError) and request.strike_page is not None:
                    unverified += 1
                    continue
                if isinstance(details, (ConnectionError, TimeoutError)):
                    raise _CatalogFailure(details, 'OPTION_CONTRACT_DETAIL') from details
                if isinstance(details, BaseException):
                    raise details
                # IB's parameter cross-product includes nonexistent contracts.
                if not details:
                    continue
                if len(details) != 1:
                    unverified += 1
                    continue
                try:
                    contract = contract_from_details(details[0], request.underlying, under_id)
                    check(contract.key == key, "IB qualification changed requested economics")
                    binding=self._remember_contract(bound, details[0], contract)
                except BrokerContractError:
                    unverified += 1
                    continue
                contracts.append(contract)
                bindings.append(binding)
            unresolved = unresolved or unverified > 0
            offset += request.limit
            cursor, next_strike_page = None, None
            if offset < len(candidates):
                if request.strike_page is not None:
                    if request.strike_page < 2500:
                        next_strike_page = request.strike_page + 1
                else:
                    cursor = str(uuid4())
                    self._option_pages[cursor] = (query, under_id, candidates, offset,
                                                 timestamp(observed) + timedelta(minutes=2), unresolved)
                    while len(self._option_pages) > 32:
                        self._option_pages.popitem(last=False)
            return ContractPage(tuple(contracts), cursor, offset >= len(candidates) and not unresolved, now_wire(),
                                bindings=tuple(bindings),
                                checked_candidates=len(keys) if request.strike_center is not None else None,
                                next_strike_page=next_strike_page,
                                unverified_candidates=unverified if request.strike_page is not None else None)

        async def read(ib, bound):
            prefetched = {}
            try:
                return await read_catalog(ib, bound, prefetched)
            finally:
                for task in prefetched.values():
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*prefetched.values(), return_exceptions=True)

        try:
            return await self._option_read(request, read)
        except BrokerConnectionError as exc:
            failure = exc if isinstance(exc, _CatalogFailure) else _CatalogFailure(
                exc.__cause__ or exc, 'OPTION_CONNECTION')
            details = failure.details
            details['expiry'] = request.expiry_from if request.expiry_from == request.expiry_to else None
            symbol = request.underlying if re.fullmatch(r"[A-Z][A-Z0-9.]{0,5}", request.underlying) else '-'
            LOG.warning("IB option catalog unavailable operation=%s symbol=%s expiry=%s error_type=%s "
                        "queue_ms=%s native_ms=%s", details['operation'], symbol, details['expiry'] or '-',
                        details['error_type'], details.get('queue_ms'), details.get('native_ms'))
            if failure is exc:
                raise
            raise failure from exc

    async def qualify_option_contracts(self, request):
        check(type(request) is QualificationRequest, "Expected an exact option qualification request")

        async def read(ib, bound):
            now = datetime.now(timezone.utc)
            trade_date = option_session_date(now)
            resolved, pending = {}, []
            requested = {contract.canonical_id for contract in request.contracts}
            bulk = len(request.contracts) > 8 and len({
                (c.key.underlying, c.key.expiry) for c in request.contracts}) == 1
            reuse = timedelta(seconds=BULK_QUALIFICATION_REUSE if bulk else 30)
            cached = {}
            for binding, contract, _ in self._option_catalog.values():
                if (contract.canonical_id in requested
                        and timedelta(0) <= now - timestamp(binding.qualified_at) < reuse):
                    cached.setdefault(contract.canonical_id, (binding, contract))

            for expected in request.contracts:
                cid, key = expected.canonical_id, expected.key
                check(cid == option_contract_id(key), "Contract economics differ from canonical identity")
                found = cached.get(cid)
                if key.expiry < trade_date:
                    resolved[cid] = QualificationResult(cid, "NOT_FOUND", None, None, ("CONTRACT_EXPIRED",))
                elif found is not None and found[1].key == key:
                    resolved[cid] = QualificationResult(cid, 'EXACT', *found, ())
                elif standard_key(key):
                    pending.append(expected)
                else:
                    resolved[cid] = QualificationResult(cid, 'UNSUPPORTED', None, None, ('CONTRACT_UNSUPPORTED',))

            async def underlying(symbol):
                async with self._option_catalog_reads, self._option_contract_detail_slots:
                    return await self._underlying(ib, symbol)

            symbols = dict.fromkeys(item.key.underlying for item in pending)
            under_ids = await asyncio.gather(*(underlying(symbol) for symbol in symbols), return_exceptions=True)
            for value in under_ids:
                if isinstance(value, BaseException):
                    raise value
            underlyings = dict(zip(symbols, under_ids, strict=True))
            if bulk:
                # A wildcard expiry can stall the whole IB connection for
                # dense ETFs. Request only the selected strikes, both rights
                # together, within the existing shared contract-detail slots.
                details_by_contract = await self._paired_strike_details(
                    ib, [item.key for item in pending], {})
            else:
                details_by_contract = await asyncio.gather(*(self._catalog_details(ib, item.key, foreground=True)
                                                           for item in pending), return_exceptions=True)
            for expected, details in zip(pending, details_by_contract, strict=True):
                if isinstance(details, BaseException):
                    raise details
                key = expected.key
                contract, binding = None, None
                status = "NOT_FOUND" if not details else "AMBIGUOUS" if len(details) != 1 else "UNSUPPORTED"
                if len(details) == 1:
                    try:
                        actual = contract_from_details(details[0], key.underlying, underlyings[key.underlying])
                        check(actual.key == key, "IB qualification changed requested economics")
                        binding = self._remember_contract(bound, details[0], actual)
                        contract, status = actual, "EXACT"
                    except BrokerContractError:
                        pass
                resolved[expected.canonical_id] = QualificationResult(expected.canonical_id, status, binding, contract,
                    () if status == "EXACT" else ("CONTRACT_" + status,))
            return QualificationBatch(tuple(resolved[item.canonical_id] for item in request.contracts), now_wire())

        return await self._option_read(request, read)

    async def option_certification_context(self, request):
        async def read(ib, bound):
            version = ib.client.serverVersion()
            check(type(version) is int and version > 0, "IB server version is unavailable")
            return version
        return await self._option_read(request, read)

    async def option_capabilities(self, request):
        async def read(ib, bound):
            observed = now_wire()
            implemented = OptionCapability("IMPLEMENTED", (), ())
            unavailable = OptionCapability("UNSUPPORTED", ("NOT_IMPLEMENTED",), ())
            lifecycle = OptionCapability("IMPLEMENTED", ("LIFECYCLE_SOURCE_UNVERIFIED",), ())
            shapes = tuple(OptionShapeCapability(name, "NATIVE", implemented, legs, ratio, "0.01",
                False, legs > 1, False, False) for name, (legs, ratio) in NATIVE_SHAPES.items())
            return OptionCapabilities(bound.scope, self.adapter_id, VERSION, "ib-options-reads-10", observed,
                (timestamp(observed) + timedelta(seconds=30)).isoformat().replace("+00:00", "Z"),
                implemented, implemented, implemented, implemented, implemented, implemented, lifecycle,
                unavailable, unavailable, implemented, implemented, (FEED, "provider_native"), shapes, default_feed=FEED,
                history_feeds=("provider_native",), default_history_feed="provider_native")
        return await self._option_read(request, read)

    async def option_account_permissions(self, request):
        from .options_account import permissions
        return await permissions(self, request)

    async def option_account_display(self, request):
        from .options_account import account_display
        return await account_display(self, request)

    async def option_account_state(self, request, *, retain_lifecycle=None, resolve_contract=None, flex_state=None,
                                   retain_diagnostic=None):
        from .options_account import account_state
        return await account_state(self, request, retain_evidence=retain_lifecycle,
            resolve_contract=resolve_contract, flex_state=flex_state, retain_diagnostic=retain_diagnostic)

    async def option_snapshot(self, request):
        from .options_frozen_quotes import FROZEN_FEED, read_frozen_snapshot
        from .options_quote_references import closed_bindings

        if type(request) is SnapshotRequest and request.feed == FROZEN_FEED:
            check(request.purpose == 'RESEARCH' and len(request.bindings) <= 40,
                  'IB frozen books are restricted to bounded research reads')

            async def frozen(ib, bound, publish=None):
                contracts = self._option_bound_contracts(request, fresh=True)
                closed = closed_bindings(self, request, datetime.now(timezone.utc))
                return await read_frozen_snapshot(ib, bound, request, contracts, closed,
                                                  timeout=min(5.5, self._qualification_timeout), publish=publish)

            async def frozen_read(publish):
                async with self._option_frozen_read:
                    return await self._option_read(request, lambda ib, bound: frozen(ib, bound, publish))

            if request.prefer_closed_reference:
                return await self._display_read(request, frozen_read)
            return await frozen_read(None)

        from .options_quotes import OPEN_INTEREST_FEED, read_snapshot
        check(type(request) is SnapshotRequest and request.feed in (FEED, OPEN_INTEREST_FEED),
              "IB snapshot requires an explicit supported feed")
        open_interest_only = request.feed == OPEN_INTEREST_FEED
        if open_interest_only:
            check(request.purpose == 'RESEARCH' and len(request.bindings) <= 40,
                  'IB open interest snapshots are restricted to bounded research reads')

        async def read(ib, bound, publish=None):
            contracts = self._option_bound_contracts(request, fresh=True)
            if request.purpose == 'ENTRY':
                current_book = self._current_option_book(request, bound)
                if current_book is not None:
                    return current_book
            if request.purpose == 'PROTECTION':
                current_book = self._current_option_book(request, bound)
                if current_book is not None:
                    return current_book
                result = await read_snapshot(ib, request, contracts, timeout=self._qualification_timeout)
                for quote in result.quotes:
                    self._remember_option_book(bound, quote)
                if result.complete and all(quote.quality == "EXECUTABLE" for quote in result.quotes):
                    self._option_live_observed = (bound.scope, result.observed_at)
                return result
            if open_interest_only:
                return await read_snapshot(ib, request, contracts, timeout=3.6 if publish else 1.35,
                                           open_interest_only=True, publish=publish)
            from .options_quote_references import with_references, start_reference_reads, cancel_reference_reads
            closed = closed_bindings(self, request, datetime.now(timezone.utc))
            deadline = asyncio.get_running_loop().time() + self._qualification_timeout
            display_closed = request.prefer_closed_reference and len(closed) == len(contracts)
            # UI hydration has a separate native stream and targeted retries.
            # Bound the first pass without shortening execution or ordinary research reads.
            live_timeout = (min(1.25 if display_closed else 3, self._qualification_timeout)
                            if request.prefer_closed_reference else self._qualification_timeout)
            # Scheduled live screening repairs missing strikes independently.
            # A single absent BBO must not age the entire batch past the
            # three-second book lifetime while waiting for qualification timeout.
            if not closed and getattr(request, 'volume_optional', False):
                live_timeout = min(live_timeout, 1.25)
            # Slow contracts must release their slot during the first display
            # pass so the remaining strikes can use the same bounded cohort.
            pending = start_reference_reads(self, ib, request, contracts, closed, deadline,
                                            max_wait=2 if display_closed else None)
            try:
                result = await read_snapshot(ib, request, contracts, timeout=live_timeout, closed=closed)
                result = await with_references(self, ib, request, contracts, result, closed, deadline, pending=pending)
            finally:
                await cancel_reference_reads(pending)
            for quote in result.quotes:
                self._remember_option_book(bound, quote)
            if result.complete and all(quote.quality == "EXECUTABLE" for quote in result.quotes):
                self._option_live_observed = (bound.scope, result.observed_at)
            return result

        async def research(publish):
            # Allow a foreground batch and a few targeted reads to overlap.
            # Large legacy batches reserve the entire parallel line budget.
            lines = min(len(request.bindings), 40)
            slots = self._option_research_snapshots
            async with slots:
                await slots.wait_for(lambda: self._option_research_reads < 3 and self._option_research_lines + lines <= 40)
                self._option_research_reads += 1
                self._option_research_lines += lines
            try:
                return await self._option_read(request, lambda ib, bound: read(ib, bound, publish))
            finally:
                async with slots:
                    self._option_research_reads -= 1
                    self._option_research_lines -= lines
                    slots.notify_all()

        if open_interest_only and request.prefer_closed_reference:
            return await self._display_read(request, research)
        if request.purpose == "RESEARCH":
            return await research(None)
        return await self._option_read(request, read)

    async def _display_read(self, request, operation):
        # Fence BOTH the partial response and its exact follow-up. The
        # background producer separately holds the native slot until cleanup.
        async def deliver(ib, bound):
            self._option_bound_contracts(request, fresh=True)
            return await self._option_display_reads.run(request, operation)
        return await self._option_read(request, deliver)

    def _remember_option_book(self, bound, quote):
        if bound != self._option_account_binding or quote.feed != FEED:
            return
        books = self._option_live_books
        prior = books.get(quote.canonical_id)
        if prior is not None and timestamp(prior.quote_at) > timestamp(quote.quote_at):
            return
        books[quote.canonical_id] = quote
        books.move_to_end(quote.canonical_id)
        while len(books) > 512:
            books.popitem(last=False)

    def _current_option_book(self, request, bound):
        from algo_trader_broker_sdk.options import OptionMarketSnapshot

        if bound != self._option_account_binding:
            return None
        quotes = tuple(self._option_live_books.get(binding.canonical_id) for binding in request.bindings)
        if not all(quote is not None and quote.quality == 'EXECUTABLE' for quote in quotes):
            return None
        now = datetime.now(timezone.utc)
        clocks = [timestamp(quote.quote_at) for quote in quotes]
        skew = (max(clocks) - min(clocks)) // timedelta(milliseconds=1)
        if (not min(clocks) <= max(clocks) <= now
                or now - min(clocks) >= timedelta(milliseconds=request.max_age_ms)
                or skew > request.max_leg_skew_ms):
            return None
        if request.purpose == 'ENTRY':
            # Leave time for the consumer to sign. Protection quotes alone
            # cannot stand in for the live, sized model-backed entry book.
            budget = timedelta(milliseconds=min(500, request.max_age_ms / 2))
            for q, binding in zip(quotes, request.bindings):
                if (q.feed != FEED or q.entitlement_scope != request.account
                        or q.native_greeks is None or not q.greeks_as_of
                        or None in (q.delta, q.gamma, q.vega_per_vol_point, q.theta_per_day)
                        or not q.bid_size or not q.ask_size or not q.bid or not q.ask
                        or not 0 < Decimal(q.bid) <= Decimal(q.ask)
                        or not timedelta(0) <= now - timestamp(q.greeks_as_of) < budget
                        or now - timestamp(q.quote_at) >= budget
                        or timestamp(q.quote_at) < timestamp(binding.qualified_at)):
                    return None
        return OptionMarketSnapshot(str(uuid4()), quotes, (), True, skew, now_wire())

    async def option_cached_executable_snapshot(self, request):
        check(type(request) is SnapshotRequest and request.feed == FEED and request.purpose == 'PROTECTION',
              'The execution book cache requires a scoped executable quote request')

        async def read(_ib, bound):
            if bound != self._option_account_binding:
                return None
            self._option_bound_contracts(request, fresh=True)
            return self._current_option_book(request, bound)

        return await self._option_read(request, read)

    def _option_bound_contracts(self, request, *, fresh=False):
        contracts = []
        for binding in request.bindings:
            current = self._option_catalog.get(binding.broker_contract_id)
            check(current is not None and replace(current[0], qualified_at=binding.qualified_at) == binding,
                  "IB read requires the current exact native qualification")
            if fresh:
                check(current[1].key.expiry >= option_session_date(datetime.now(timezone.utc)),
                      "IB live quotes cannot use an expired option contract")
            # Re-reading account positions may refresh qualified_at for the
            # same economics. Quote freshness belongs to native ticks, not to
            # the timestamp of an unchanged contract qualification.
            contracts.append(current[2].contract)
        return contracts

    async def stream_option_quotes(self, request):
        from .options_stream import stream_quotes
        source = stream_quotes(self, request)
        try:
            async for quote in source:
                yield quote
        finally:
            await source.aclose()

    async def option_history(self, request):
        from .options_history import read_history
        return await read_history(self, request)

    async def option_calendar(self, request):
        from .options_calendar import read_calendar
        return await read_calendar(self, request)


    async def option_bar_stream_capability(self, scope):
        from .options_bar_stream import capability
        return await capability(self, scope)

    async def stream_option_bars(self, request):
        from .options_bar_stream import stream
        source = stream(self, request)
        try:
            async for update in source:
                yield update
        finally:
            await source.aclose()
