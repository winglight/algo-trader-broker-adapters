"""Native option catalog, quotes and account reads on the existing Paper client.

The catalog accepts exact standard equity deliverables. Successful
reads are evidence, not Paper certification or an execution authorization.
"""

from collections import OrderedDict, deque
import asyncio
import re
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from uuid import uuid4

from algo_trader_broker_sdk import BrokerContractError
from algo_trader_broker_sdk.options import (
    ActivityQuery, BrokerOptionBinding, ContractPage, OptionContract, OptionContractKey, OptionContractQuery,
    OptionMarketSnapshot, OptionQuote, OptionScope, QualificationBatch, QualificationRequest,
    QualificationResult, SnapshotRequest, check, option_contract_id, timestamp,
)
from .account_identity import stock_inventory, stock_position
from algo_trader_broker_sdk.options_account import (
    NativeBuyingPower, NativeOrderReference,
    OptionAccountPermissions, OptionAccountPosition, OptionAccountState, UnresolvedOptionPosition,
)
from algo_trader_broker_sdk.options_capabilities import OptionCapabilities, OptionCapability, OptionShapeCapability

from .options_codec import _decimal, _time, _uuid
from .raw_stream import decode_native
from ._version import VERSION as ADAPTER_VERSION

STRUCTURE_LIMITS = {
    "LONG_CALL": (1, 1), "LONG_PUT": (1, 1),
    "CASH_SECURED_PUT": (1, 1),
    "CALL_DEBIT_VERTICAL": (2, 1), "PUT_DEBIT_VERTICAL": (2, 1),
    "CALL_CREDIT_VERTICAL": (2, 1), "PUT_CREDIT_VERTICAL": (2, 1),
    "CALL_BUTTERFLY": (3, 2), "IRON_CONDOR": (4, 1), "IRON_BUTTERFLY": (4, 1),
    "LONG_STRADDLE": (2, 1), "LONG_STRANGLE": (2, 1),
}
STRUCTURES = tuple(STRUCTURE_LIMITS)


def now_wire():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def signed_decimal(value):
    check(type(value) in (str, int, Decimal), "Native amount must retain exact precision")
    number = Decimal(value)
    absolute = _decimal(number.copy_abs())
    return "-" + absolute if number < 0 else absolute


def whole(value):
    number = Decimal(_decimal(value))
    check(number == number.to_integral_value() and number <= 2**53 - 1, "Native quantity must be whole")
    return int(number)


def contract_from_native(item):
    """Use explicit deliverables and multiplier, never an OCC-symbol guess."""
    check(type(item) is dict, "Missing native contract metadata")
    _uuid(item["id"])
    underlying = item["underlying_symbol"]
    check(bool(re.fullmatch(r"[A-Z][A-Z0-9.]{0,9}", underlying)) and item.get("root_symbol") == underlying, "Unsupported underlying or adjusted root")
    check(item["style"] == "american" and whole(item["multiplier"]) == 100 and whole(item["size"]) == 100,
          "Unsupported option economics")
    deliverables = item.get("deliverables")
    check(type(deliverables) is list and len(deliverables) == 1, "Complete standard deliverable evidence is required")
    delivery = deliverables[0]
    check(delivery["type"] == "equity" and delivery["symbol"] == underlying
        and _uuid(delivery["asset_id"]) == _uuid(item["underlying_asset_id"])
        and _decimal(delivery["amount"]) == "100" and _decimal(delivery["allocation_percentage"]) == "100"
        and delivery["delayed_settlement"] is False, "Contract is not a standard 100-share deliverable")
    check(item["type"] in {"call", "put"}, "Unsupported option right")
    check(type(item["symbol"]) is str and 0 < len(item["symbol"]) <= 64, "Native option symbol is missing")
    key = OptionContractKey(underlying, item["expiration_date"], "C" if item["type"] == "call" else "P",
        _decimal(item["strike_price"]), "USD", 100, "AMERICAN", "PHYSICAL", "STANDARD_100_SHARES")
    status = "ACTIVE" if item.get("status") == "active" and item.get("tradable") is True else "INACTIVE"
    return OptionContract(option_contract_id(key), key, None, None, None, status)


class AlpacaOptionReads:
    async def _unsupported_option_operation(self, request, request_type, code):
        from algo_trader_broker_sdk import BrokerCapabilityError
        check(type(request) is request_type, "Unsupported operation requires its typed scoped request")
        scope = OptionScope(**{name: getattr(request, name) for name in OptionScope.__dataclass_fields__})
        bound = self._option_account_binding
        check(bound is not None and bound.scope == scope, "Option operation differs from verified account scope")
        self._option_still_bound(bound)
        raise BrokerCapabilityError(code, code=code)

    async def preview_option_order(self, request):
        from algo_trader_broker_sdk.options import OptionExecutionRequest
        # Broker what-if is not implemented here. Risk's explicit local policy
        # estimate remains separate; do not represent it as a broker response.
        return await self._unsupported_option_operation(request, OptionExecutionRequest, "OPTION_PREVIEW_UNSUPPORTED")

    async def replace_option_order(self, request):
        from algo_trader_broker_sdk.options import OptionReplaceRequest
        return await self._unsupported_option_operation(request, OptionReplaceRequest, "OPTION_REPLACE_UNSUPPORTED")

    async def instruct_option_exercise(self, request):
        from algo_trader_broker_sdk.options import ExerciseInstruction
        return await self._unsupported_option_operation(request, ExerciseInstruction, "OPTION_EXERCISE_UNSUPPORTED")

    async def _option_bound(self, request, *, read_account=False):
        scope = OptionScope(**{name: getattr(request, name) for name in OptionScope.__dataclass_fields__})
        bound = self._option_account_binding
        if bound is not None and bound.scope != scope:
            bound = next((original for original, current in self._option_recovery_bindings.items()
                          if original.scope == scope and current == bound), None)
        check(bound is not None and bound.scope == scope and bound.native_account_ref == self._account_id
              and self._connected and scope.environment == self._settings.environment, "Option read requires the current verified account and environment")
        # Runner has already verified this exact live connection. Quote,
        # contract and activity reads do not need another funds/account HTTP
        # request. Account projections alone collect current financial facts.
        if not read_account:
            return bound, None, None
        raw = await self._backend.get_option_resource("/v2/account")
        account = decode_native(raw)
        check(type(account) is dict and account.get("id") == bound.native_account_ref, "Native option account changed")
        self._option_still_bound(bound)
        at=datetime.now(timezone.utc)
        self._option_identity_observation = (bound, self._backend, at)
        self._option_permission_observation = (bound, self._backend, at, account, raw)
        self._remember_option_read(raw)
        return bound, account, raw

    async def _option_require_native_identity(self, bound):
        self._option_still_bound(bound)
        observed = getattr(self, '_option_identity_observation', None)
        if observed and observed[0] == bound and observed[1] is self._backend:
            age = (datetime.now(timezone.utc)-observed[2]).total_seconds()
            if 0 <= age <= 5:
                return
        # Only identity may reuse this observation. Financial reads never use
        # it, and the independent Risk send gate still enforces its own clocks.
        await self._option_bound(bound.scope, read_account=True)

    def _option_still_bound(self, bound):
        check((self._option_account_binding == bound or
               bound in self._option_recovery_bindings and self._option_recovery_bindings[bound] == self._option_account_binding)
              and self._connected and self._account_id == bound.native_account_ref,
              "Option account connection changed during native read")

    def _remember_option_read(self, raw):
        if not hasattr(self, "_option_read_evidence"):
            self._option_read_evidence = deque(maxlen=32)
        self._option_read_evidence.append(raw)
        return sha256(raw).hexdigest()

    def _remember_contract(self, scope, item, contract, raw, observed):
        binding = BrokerOptionBinding(self.adapter_id, ADAPTER_VERSION, scope.environment, scope.account,
            contract.canonical_id, item["id"], item["symbol"], None, observed, sha256(raw).hexdigest())
        if not hasattr(self, "_option_catalog"):
            self._option_catalog = OrderedDict()
        self._option_catalog[item["id"]] = (binding, contract, item)
        self._option_catalog.move_to_end(item["id"])
        while len(self._option_catalog) > 20000:
            self._option_catalog.popitem(last=False)
        return binding

    async def _contract_page(self, params):
        raw = await self._backend.get_option_resource("/v2/options/contracts", params={**params, "show_deliverables": "true"})
        page = decode_native(raw)
        check(type(page) is dict and type(page.get("option_contracts")) is list, "Malformed native contract page")
        cursor = page.get("next_page_token")
        check(cursor is None or (type(cursor) is str and 0 < len(cursor) <= 4096), "Invalid native catalog cursor")
        self._remember_option_read(raw)
        return page["option_contracts"], cursor, raw

    async def list_option_contracts(self, request):
        check(type(request) is OptionContractQuery, "Expected an exact contract query")
        bound, _, _ = await self._option_bound(request)
        check(bool(re.fullmatch(r"[A-Z][A-Z0-9.]{0,9}", request.underlying)), "A normalized underlying symbol is required")
        params = dict(underlying_symbols=request.underlying, status="active", expiration_date_gte=request.expiry_from,
            expiration_date_lte=request.expiry_to, limit=request.limit)
        for key, value in (("type", {"C": "call", "P": "put"}.get(request.right)), ("strike_price_gte", request.strike_min),
                           ("strike_price_lte", request.strike_max), ("page_token", request.cursor)):
            if value is not None: params[key] = value
        items, cursor, raw = await self._contract_page(params)
        contracts, bindings, unsupported, observed = [], [], False, now_wire()
        for item in items:
            try:
                contract = contract_from_native(item)
            except (BrokerContractError, KeyError, ValueError, TypeError, InvalidOperation):
                unsupported = True
                continue
            check(contract.key.underlying == request.underlying and request.expiry_from <= contract.key.expiry <= request.expiry_to,
                  "Native catalog changed requested bounds")
            bindings.append(self._remember_contract(bound.scope, item, contract, raw, observed))
            contracts.append(contract)
        self._option_still_bound(bound)
        return ContractPage(tuple(contracts), cursor, cursor is None and not unsupported, now_wire(), bindings=tuple(bindings))

    async def qualify_option_contracts(self, request):
        check(type(request) is QualificationRequest, "Expected an exact qualification request")
        bound, _, _ = await self._option_bound(request)
        results = []
        for expected in request.contracts:
            check(expected.canonical_id == option_contract_id(expected.key), "Requested contract identity does not match its economics")
            key = expected.key
            if (not re.fullmatch(r"[A-Z][A-Z0-9.]{0,9}", key.underlying) or (key.currency, key.multiplier, key.exercise_style, key.settlement, key.deliverable_id) !=
                    ("USD", 100, "AMERICAN", "PHYSICAL", "STANDARD_100_SHARES")):
                results.append(QualificationResult(expected.canonical_id, "UNSUPPORTED", None, None, ("NONSTANDARD_CONTRACT",)))
                continue
            matches, unresolved = [], False
            for status in ("active", "inactive"):
                cursor, seen = None, set()
                while True:
                    params = dict(underlying_symbols=key.underlying, expiration_date=key.expiry,
                        type="call" if key.right == "C" else "put", strike_price_gte=key.strike, strike_price_lte=key.strike,
                        status=status, limit=200)
                    if cursor is not None: params["page_token"] = cursor
                    items, cursor, raw = await self._contract_page(params)
                    for item in items:
                        try:
                            contract = contract_from_native(item)
                        except (BrokerContractError, KeyError, ValueError, TypeError, InvalidOperation):
                            unresolved = True
                            continue
                        if contract.key == key:
                            matches.append((item, contract, raw))
                    if cursor is None: break
                    check(cursor not in seen and len(seen) < 100, "Native qualification pagination did not converge")
                    seen.add(cursor)
                if matches: break
            if len(matches) == 1:
                item, contract, raw = matches[0]
                binding = self._remember_contract(bound.scope, item, contract, raw, now_wire())
                results.append(QualificationResult(expected.canonical_id, "EXACT", binding, contract, ()))
            else:
                result = "AMBIGUOUS" if matches else "UNSUPPORTED" if unresolved else "NOT_FOUND"
                results.append(QualificationResult(expected.canonical_id, result, None, None, ("CONTRACT_" + result,)))
        self._option_still_bound(bound)
        return QualificationBatch(tuple(results), now_wire())

    def _validate_option_bindings(self, bound, bindings):
        catalog = getattr(self, "_option_catalog", {})
        for binding in bindings:
            current = catalog.get(binding.broker_contract_id)
            check(current is not None and (current[0].canonical_id, current[0].local_symbol, current[0].adapter_id,
                  current[0].adapter_version, current[0].account_scope, current[0].environment) ==
                  (binding.canonical_id, binding.local_symbol, binding.adapter_id, binding.adapter_version, bound.scope.account, bound.scope.environment)
                  and 0 <= (datetime.now(timezone.utc) - timestamp(binding.qualified_at)).total_seconds() < 300,
                  "Option data requires the current exact native qualification")

    async def option_history(self, request):
        from .options_history import read_history
        return await read_history(self, request)

    async def option_calendar(self, request):
        from .options_calendar import read_calendar
        return await read_calendar(self, request)

    def stream_option_quotes(self, request):
        from .options_stream import stream_quotes
        return stream_quotes(self, request)

    async def option_snapshot(self, request):
        from .options_greeks import snapshot_greeks, normalized_greeks
        from .options_observations import day_volumes,catalog_oi,last_trade,quote_volume
        check(type(request) is SnapshotRequest, "Expected an exact snapshot request")
        bound, _, _ = await self._option_bound(request)
        check(request.feed in {"OPRA", "INDICATIVE"}, "Options require an explicit OPRA or indicative feed")
        self._validate_option_bindings(bound, request.bindings)
        volumes=await day_volumes(self,request.bindings) if request.purpose=="RESEARCH" else {}
        raw = await self._backend.get_option_resource("/v1beta1/options/snapshots", data=True,
            params=dict(symbols=",".join(binding.local_symbol for binding in request.bindings), feed=request.feed.lower(), limit=1000))
        data = decode_native(raw)
        check(type(data) is dict and type(data.get("snapshots")) is dict, "Malformed native option snapshot")
        self._remember_option_read(raw)
        received, quotes, missing = now_wire(), [], []
        def amount(value):
            try: return _decimal(value)
            except (BrokerContractError, ValueError, TypeError, InvalidOperation): return None
        def size(value):
            try: return whole(value)
            except (BrokerContractError, ValueError, TypeError, InvalidOperation): return None
        for binding in request.bindings:
            item = data["snapshots"].get(binding.local_symbol, {})
            quote = item.get("latestQuote") if type(item) is dict else None
            if type(quote) is not dict or not quote.get("t"):
                missing.append(binding.canonical_id)
                continue
            at = _time(quote["t"])
            bid, ask, bs, az = amount(quote.get("bp")), amount(quote.get("ap")), size(quote.get("bs")), size(quote.get("as"))
            age = (timestamp(received) - timestamp(at)).total_seconds() * 1000
            quality = "EXECUTABLE"
            if None in (bid, ask, bs, az): quality = "MISSING"
            elif Decimal(bid) > Decimal(ask): quality = "CROSSED"
            elif age < 0 or age > request.max_age_ms: quality = "STALE"
            elif request.feed == "INDICATIVE": quality = "RESEARCH_ONLY"
            # Keep provider observations separate from risk-ready unit Greeks.
            native_greeks = snapshot_greeks(item, binding, feed=request.feed, received=received,
                response_hash=sha256(raw).hexdigest())
            quotes.append(OptionQuote(binding.canonical_id, bid, ask, bs, az, at, received, "ALPACA", request.feed,
                quality, bound.scope.account, *normalized_greeks(item, native_greeks), *catalog_oi(self._option_catalog[binding.broker_contract_id][2]),
                native_greeks=native_greeks,
                reference_pricing_allowed=True if request.feed == "INDICATIVE" else None,
                **last_trade(item),**quote_volume(volumes,binding.local_symbol,at)))
        times = [timestamp(quote.quote_at) for quote in quotes]
        skew = int((max(times) - min(times)).total_seconds() * 1000) if times else 0
        self._option_still_bound(bound)
        if request.feed == "OPRA": self._option_opra_observed = (bound.scope, received)
        return OptionMarketSnapshot(str(uuid4()), tuple(quotes), tuple(missing), not missing and not data.get("next_page_token"), skew, received)

    async def option_account_permissions(self, request):
        bound,_,_=await self._option_bound(request)
        previous=getattr(self,'_option_permission_observation',None)
        if previous and previous[0]==bound and previous[1] is self._backend and 0<=(datetime.now(timezone.utc)-previous[2]).total_seconds()<=5:
            account,raw=previous[3:]
            observed=previous[2].isoformat().replace('+00:00','Z')
        else:
            bound,account,raw=await self._option_bound(request,read_account=True)
            observed=self._option_permission_observation[2].isoformat().replace('+00:00','Z')
        levels = (account.get("options_approved_level"), account.get("options_trading_level"))
        known = all(type(level) is int and level >= 0 for level in levels)
        level = min(levels) if known else None
        approval = "UNKNOWN" if level is None else "ALLOWED" if level > 0 else "DENIED"
        flags = [account.get(name) for name in ("trading_blocked", "account_blocked", "trade_suspended_by_user")]
        trading = "DENIED" if account.get("status") != "ACTIVE" or any(flag is True for flag in flags) else "ALLOWED" if all(flag is False for flag in flags) else "UNKNOWN"
        opra = getattr(self, "_option_opra_observed", None)
        entitled = opra is not None and opra[0] == bound.scope and 0 <= (timestamp(observed) - timestamp(opra[1])).total_seconds() < 30
        # Native levels: 1 cash-secured puts; 2 also long calls/puts; 3 spreads.
        structures = STRUCTURES if level is not None and level >= 3 else (
            ('LONG_CALL', 'LONG_PUT', 'CASH_SECURED_PUT') if level == 2 else
            ('CASH_SECURED_PUT',) if level == 1 else ())
        bp = "OPTIONS_BUYING_POWER" if account.get("options_buying_power") is not None else "UNKNOWN"
        lifecycle = getattr(self, "_option_lifecycle_observed", None)
        lifecycle_read = lifecycle is not None and lifecycle[0] == bound.scope and 0 <= (timestamp(observed) - timestamp(lifecycle[1])).total_seconds() < 30
        return OptionAccountPermissions(bound.scope, approval, None if level is None else str(level), structures,
            trading, "ALLOWED" if entitled else "UNKNOWN", "SUPPORTED" if lifecycle_read else "UNKNOWN", bp, observed,
            (timestamp(observed) + timedelta(seconds=30)).isoformat().replace("+00:00", "Z"), sha256(raw).hexdigest(),
            (), approval_authority="ACCOUNT_OBSERVATION", trading_authority="ACCOUNT_OBSERVATION",
            advisory_reason_codes=(() if entitled else ("OPRA_ENTITLEMENT_UNOBSERVED",)))

    async def option_capabilities(self, request):
        bound, _, _ = await self._option_bound(request)
        observed = now_wire()
        implemented = OptionCapability("IMPLEMENTED", (), ())
        unavailable = OptionCapability("UNSUPPORTED", ("NOT_IMPLEMENTED",), ())
        no_history_quotes = OptionCapability("UNSUPPORTED", ("PROVIDER_HISTORY_QUOTES_UNAVAILABLE",), ())
        return OptionCapabilities(bound.scope, self.adapter_id, ADAPTER_VERSION, "alpaca-options-reads-11", observed,
            (timestamp(observed) + timedelta(minutes=5)).isoformat().replace("+00:00", "Z"), implemented, implemented,
            implemented, implemented, no_history_quotes, implemented, implemented, unavailable, unavailable, implemented,
            implemented, ("OPRA", "INDICATIVE"), tuple(OptionShapeCapability(shape, "NATIVE", implemented,
                legs, ratio, "0.01", False, legs > 1, False, False) for shape, (legs, ratio) in STRUCTURE_LIMITS.items()),
            default_feed=self._settings.options_feed or "INDICATIVE",
            history_feeds=("provider_native",), default_history_feed="provider_native")

    async def reconcile_options(self, request, *, resolve_order=None):
        from .options_reconciliation import reconcile
        return await reconcile(self, request, resolve_order=resolve_order)

    async def option_lifecycle_events(self, request, *, retain_evidence=None, lifecycle_state=None):
        from .options_lifecycle import read
        return await read(self, request, retain_evidence=retain_evidence, lifecycle_state=lifecycle_state)

    async def option_account_state(self, request, *, retain_lifecycle=None, lifecycle_state=None):
        activities, lifecycle_events, unresolved, cursor = None, [], [], None
        cash_executions = None
        cash_advisories = set()
        if retain_lifecycle is not None:
            seen = set()
            for _ in range(100):
                activities = await self.option_lifecycle_events(ActivityQuery(**{name: getattr(request, name)
                    for name in OptionScope.__dataclass_fields__}, since=None, cursor=cursor, limit=100),
                    retain_evidence=retain_lifecycle, lifecycle_state=lifecycle_state)
                lifecycle_events.extend(activities.events)
                unresolved.extend(activities.unresolved_refs)
                cursor = activities.next_cursor
                if cursor is None: break
                check(cursor not in seen, "Lifecycle pagination did not advance")
                seen.add(cursor)
            from .options_cash_activities import read as read_cash
            cash_executions = await read_cash(self, request, retain_evidence=retain_lifecycle,
                advisory_reasons=cash_advisories)
        # Read money after booked activities; Risk additionally matches every
        # retained native order/asset/execution before removing duplicate funds.
        state, _, _ = await self._option_account_snapshot(request, retain_evidence=retain_lifecycle)
        if activities is not None:
            reasons = state.quality_reasons
            if cursor is not None: reasons += ("LIFECYCLE_PAGE_INCOMPLETE",)
            if unresolved: reasons += ("LIFECYCLE_RECORDS_UNRESOLVED",)
            state = replace(state, activities=tuple(lifecycle_events),
                quality_reasons=tuple(sorted(set(reasons) | cash_advisories)),
                advisory_quality_reasons=(tuple(sorted(set(state.advisory_quality_reasons or ()) | cash_advisories))
                    if cash_advisories else state.advisory_quality_reasons),
                cash_executions=cash_executions)
        return state

    async def _option_current_account(self, request):
        await self._option_bound(request)
        async def captured(awaitable):
            result = await awaitable
            return result, now_wire()
        reads = await asyncio.gather(
            captured(self._option_bound(request, read_account=True)),
            captured(self._backend.get_option_resource("/v2/positions")),
            captured(self._backend.get_option_resource("/v2/orders", params=dict(status="open", limit=500, nested="true"))),
            return_exceptions=True)
        for result in reads:
            if isinstance(result, BaseException):
                raise result
        return reads

    async def option_account_display(self, request):
        ((bound, account, _), account_at), (position_raw, positions_at), (order_raw, orders_at) = (
            await self._option_current_account(request))
        positions, orders = decode_native(position_raw), decode_native(order_raw)
        option_positions = [dict(provider_contract_id=item['asset_id'], symbol=item['symbol'],
            signed_contracts=signed_decimal(-Decimal(item['qty']).copy_abs() if item['side'] == 'short' else item['qty']),
            average_cost=item.get('avg_entry_price'), currency=account['currency'], broker_as_of=positions_at)
            for item in positions if item.get('asset_class') == 'us_option']
        option_orders = [dict(broker_order_id=item['id'], symbol=item.get('symbol'), status=item.get('status'),
            asset_type=item.get('asset_class') or 'mleg') for item in orders
            if item.get('asset_class') == 'us_option' or item.get('order_class') == 'mleg']
        self._option_still_bound(bound)
        return dict(as_of=min(account_at, positions_at, orders_at), received_at=now_wire(), currency=account['currency'],
            equity_cash=account.get('equity'), cash_available=account.get('cash'),
            option_buying_power=account.get('options_buying_power'), positions=option_positions, open_orders=option_orders,
            positions_complete=True, orders_complete=len(orders) < 500,
            quality_reasons=['OPEN_ORDER_PAGE_INCOMPLETE'] if len(orders) >= 500 else [])

    async def _option_account_snapshot(self, request, *, retain_evidence=None):
        reads = await self._option_current_account(request)
        ((bound, account, account_raw), account_at), (position_raw, positions_at), (order_raw, orders_at) = reads
        check(account.get("currency") == "USD", "Option account currency must be explicit USD")
        positions, orders = decode_native(position_raw), decode_native(order_raw)
        check(type(positions) is list and type(orders) is list, "Native account collections are invalid")
        check(len(positions) <= 10000, "Native positions exceed account evidence bound")
        pos_hash = self._remember_option_read(position_raw)
        if retain_evidence is not None:
            check(await retain_evidence(position_raw) == pos_hash, "Position archive changed native collection")
        self._remember_option_read(order_raw)
        exact, unresolved, observed = [], [], min(account_at, positions_at, orders_at)
        stocks, stock_reasons = [], [] if retain_evidence is not None else ["STOCK_RAW_ARCHIVE_UNAVAILABLE"]
        for position in positions:
            asset_class = position.get("asset_class")
            if asset_class == "us_equity":
                try:
                    check(position.get('currency','USD') == 'USD', 'Native US equity currency differs')
                    quantity = signed_decimal(position['qty'])
                    if position.get('side') == 'short' and Decimal(quantity) > 0:
                        quantity = '-' + quantity
                    check(position.get('side') in {'long','short'} and
                        (Decimal(quantity) == 0 or (Decimal(quantity) < 0) == (position['side'] == 'short')),
                        'Native stock quantity and direction disagree')
                    stocks.append(stock_position('ALPACA:' + _uuid(position['asset_id']), position['symbol'],
                        quantity, 'USD', pos_hash, observed, observed))
                except (BrokerContractError, KeyError, ValueError, TypeError, InvalidOperation):
                    stock_reasons.append('STOCK_POSITION_UNRESOLVED')
                continue
            if asset_class == "crypto": continue
            if asset_class != 'us_option':
                stock_reasons.append('STOCK_ASSET_CLASS_UNRESOLVED')
            native_id, symbol = _uuid(position["asset_id"]), position["symbol"]
            quantity = signed_decimal(position["qty"])
            if position.get("side") == "short" and Decimal(quantity) > 0: quantity = "-" + quantity
            reason = "CONTRACT_METADATA_UNRESOLVED"
            try:
                check(asset_class == "us_option", "Unclassified native asset")
                cached = getattr(self, '_option_catalog', {}).get(native_id)
                if cached is not None:
                    try:
                        self._validate_option_bindings(bound, (cached[0],))
                    except BrokerContractError:
                        cached = None
                if cached is None:
                    raw = await self._backend.get_option_resource("/v2/options/contracts/" + native_id)
                    self._remember_option_read(raw)
                    item = decode_native(raw)
                    contract = contract_from_native(item)
                    binding = self._remember_contract(bound.scope, item, contract, raw, now_wire())
                else:
                    binding, contract, item = cached
                check(item["id"] == native_id and item["symbol"] == symbol, "Position and native contract disagree")
                contracts = whole(Decimal(quantity).copy_abs()) * (-1 if Decimal(quantity) < 0 else 1)
                check(position.get("side") == ("short" if contracts < 0 else "long"), "Position direction is invalid")
                cost = None if position.get("cost_basis") is None else signed_decimal(position["cost_basis"])
                unit = "CASH_TOTAL" if cost is not None and Decimal(cost) * contracts >= 0 else "UNKNOWN"
                exact.append(OptionAccountPosition(contract, binding, native_id, contracts, cost, unit, pos_hash, pos_hash, observed, observed))
            except (BrokerContractError, KeyError, ValueError, TypeError, InvalidOperation):
                unresolved.append(UnresolvedOptionPosition(native_id, native_id, asset_class or "UNKNOWN", quantity,
                    pos_hash, pos_hash, (reason,)))
        raw_bp = tuple(NativeBuyingPower(name, signed_decimal(account[name])) for name in (
            "buying_power", "regt_buying_power", "daytrading_buying_power", "non_marginable_buying_power", "options_buying_power") if account.get(name) is not None)
        bp = None if account.get("options_buying_power") is None else signed_decimal(account["options_buying_power"])
        open_refs = tuple(NativeOrderReference("ALPACA_ORDER_UUID", _uuid(order["id"])) for order in orders)
        received = now_wire()
        self._option_still_bound(bound)
        checkpoint = sha256(account_raw + position_raw + order_raw).hexdigest()
        reasons = ()
        if len(orders) >= 500: reasons += ("OPEN_ORDER_PAGE_INCOMPLETE",)
        if unresolved: reasons += ("UNRESOLVED_OPTION_POSITIONS",)
        state = OptionAccountState(bound.scope, str(uuid4()), observed, received, "USD", signed_decimal(account["equity"]),
            signed_decimal(account["cash"]), bp, raw_bp, "OPTIONS_BUYING_POWER" if bp is not None else "UNKNOWN",
            checkpoint, tuple(exact), tuple(unresolved), open_refs, (), True, len(orders) < 500, False, False, reasons,
            stock_inventory=stock_inventory('ALPACA_POSITIONS',tuple(stocks),not stock_reasons,
                tuple(sorted(set(stock_reasons))),observed,received,pos_hash))
        return state, bound, order_raw
