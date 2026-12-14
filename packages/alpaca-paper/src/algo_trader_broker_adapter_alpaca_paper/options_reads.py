"""Native option catalog, quotes and account reads on the existing Paper client.

The catalog accepts exact standard equity deliverables. Successful
reads are evidence, not Paper certification or an execution authorization.
"""

from collections import OrderedDict, deque
import re
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from uuid import uuid4

from algo_trader_broker_sdk import BrokerContractError
from algo_trader_broker_sdk.options import (
    ActivityQuery, OptionActivityPage, BrokerOptionBinding, ContractPage, OptionContract, OptionContractKey, OptionContractQuery,
    OptionMarketSnapshot, OptionQuote, OptionScope, QualificationBatch, QualificationRequest,
    QualificationResult, SnapshotRequest, check, option_contract_id, timestamp,
)
from algo_trader_broker_sdk.options_account import (
    NativeBuyingPower, NativeOrderReference, NativeStockInventory, NativeStockPosition,
    OptionAccountPermissions, OptionAccountPosition, OptionAccountState, UnresolvedOptionPosition,
)
from algo_trader_broker_sdk.options_capabilities import OptionCapabilities, OptionCapability, OptionShapeCapability

from .options_codec import _decimal, _time, _uuid
from .raw_stream import decode_native
from .option_callbacks import FEES_INCOMPLETE, LIFECYCLE_INCOMPLETE, ORDERS_INCOMPLETE, POSITIONS_INCOMPLETE, SOURCE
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
        return OptionAccountPermissions(bound.scope, approval, None if level is None else str(level), structures,
            trading, "ALLOWED" if entitled else "UNKNOWN", "UNKNOWN", bp, observed,
            (timestamp(observed) + timedelta(seconds=30)).isoformat().replace("+00:00", "Z"), sha256(raw).hexdigest(),
            (), approval_authority="ACCOUNT_OBSERVATION", trading_authority="ACCOUNT_OBSERVATION",
            advisory_reason_codes=(() if entitled else ("OPRA_ENTITLEMENT_UNOBSERVED",)))

    async def option_capabilities(self, request):
        bound, _, _ = await self._option_bound(request)
        observed = now_wire()
        implemented = OptionCapability("IMPLEMENTED", (), ())
        unavailable = OptionCapability("UNSUPPORTED", ("NOT_IMPLEMENTED",), ())
        no_history_quotes = OptionCapability("UNSUPPORTED", ("PROVIDER_HISTORY_QUOTES_UNAVAILABLE",), ())
        no_lifecycle = OptionCapability("UNSUPPORTED", (LIFECYCLE_INCOMPLETE,), ())
        return OptionCapabilities(bound.scope, self.adapter_id, ADAPTER_VERSION, "alpaca-options-callbacks-12", observed,
            (timestamp(observed) + timedelta(minutes=5)).isoformat().replace("+00:00", "Z"), implemented, implemented,
            implemented, implemented, no_history_quotes, implemented, no_lifecycle, unavailable, unavailable, implemented,
            implemented, ("OPRA", "INDICATIVE"), tuple(OptionShapeCapability(shape, "NATIVE", implemented,
                legs, ratio, "0.01", False, legs > 1, False, False) for shape, (legs, ratio) in STRUCTURE_LIMITS.items()),
            default_feed=self._settings.options_feed or "INDICATIVE",
            history_feeds=("provider_native",), default_history_feed="provider_native")

    async def reconcile_options(self, request, *, resolve_order=None):
        from algo_trader_broker_sdk.options import ReconcileOptionsRequest
        return await self._unsupported_option_operation(request, ReconcileOptionsRequest, "OPTION_RECONCILIATION_RETIRED")

    async def option_lifecycle_events(self, request, *, retain_evidence=None, lifecycle_state=None):
        check(type(request) is ActivityQuery, "Lifecycle query must be scoped")
        await self._option_bound(request)
        return OptionActivityPage((), None, False, now_wire(), (LIFECYCLE_INCOMPLETE,))

    def _option_callback_facts(self, bound, observed):
        if self._option_event_binding != bound or self._option_account_binding != bound:
            return (), ()
        cache = self._option_callbacks
        ceiling = timestamp(observed)
        return (tuple(value for value in cache.positions.values() if timestamp(value.as_of) <= ceiling),
                tuple(value for value in cache.open_orders() if timestamp(value.as_of) <= ceiling))

    async def option_account_display(self, request):
        bound, account, _ = await self._option_bound(request, read_account=True)
        observed = now_wire()
        positions, orders = self._option_callback_facts(bound, observed)
        return dict(as_of=observed, received_at=now_wire(), currency=account['currency'],
            equity_cash=account.get('equity'), cash_available=account.get('cash'),
            option_buying_power=account.get('options_buying_power'), positions=[
                dict(provider_contract_id=item.asset_id, symbol=item.symbol, signed_contracts=str(item.contracts),
                    average_cost=None, currency=account['currency'], broker_as_of=item.as_of)
                for item in positions if item.contracts],
            open_orders=[dict(broker_order_id=item.identity, symbol=item.symbol, status=item.status,
                asset_type=item.asset_type) for item in orders], positions_complete=False, orders_complete=False,
            quality_reasons=[POSITIONS_INCOMPLETE, ORDERS_INCOMPLETE])

    async def _retained_stock_positions(self, callbacks, retain):
        if retain is None:
            return None
        facts = tuple(callbacks.position_evidence.items())
        if not facts:
            return None
        positions = []
        for symbol, fact in facts:
            positions.append(NativeStockPosition(
                f"ALPACA:{fact.asset_id}", symbol, signed_decimal(fact.quantity), "USD",
                await retain(fact.raw), fact.observed_at.isoformat().replace("+00:00", "Z"),
                fact.received_at.isoformat().replace("+00:00", "Z"),
            ))
        evidence = json.dumps(dict(source="ALPACA_STOCK_CALLBACK", references=sorted(
            position.raw_ref for position in positions)), sort_keys=True, separators=(",", ":")).encode()
        retained = await retain(evidence)
        latest = max(fact.observed_at for _, fact in facts).isoformat().replace("+00:00", "Z")
        return NativeStockInventory("ALPACA_STOCK_CALLBACK", tuple(positions), False,
            ("ALPACA_STOCK_CALLBACKS_PARTIAL",), latest, now_wire(), retained, provider_id="ALPACA")

    async def option_account_state(self, request, *, retain_lifecycle=None, resolve_contract=None):
        bound, account, raw = await self._option_bound(request, read_account=True)
        stock_callbacks = self._stock_callbacks
        observed = now_wire()
        check(account.get("currency") == "USD", "Option account currency must be explicit USD")
        positions, orders = self._option_callback_facts(bound, observed)
        exact, unresolved = [], []
        reasons = {POSITIONS_INCOMPLETE, ORDERS_INCOMPLETE, LIFECYCLE_INCOMPLETE}
        for item in positions:
            if item.contracts is None:
                reasons.add('ALPACA_POSITION_QUANTITY_UNKNOWN')
                continue
            if item.contracts == 0:
                continue
            cached = getattr(self, '_option_catalog', {}).get(item.asset_id)
            try:
                if cached is None and resolve_contract is not None:
                    qualification = await resolve_contract(item.asset_id, item.symbol)
                    check(qualification.status == 'EXACT', 'Callback position has no exact qualification')
                    binding, contract = qualification.binding, qualification.contract
                elif cached is not None:
                    binding, contract, _ = cached
                else:
                    binding = contract = None
                check(binding is not None and contract is not None and
                      (binding.account_scope, binding.environment, binding.adapter_id, binding.broker_contract_id,
                       binding.local_symbol) == (bound.scope.account, bound.scope.environment, self.adapter_id,
                                                 item.asset_id, item.symbol), 'Callback position has no exact qualification')
                exact.append(OptionAccountPosition(contract, binding, item.asset_id, item.contracts, None,
                    'UNKNOWN', item.raw_hash, item.raw_hash, item.as_of, item.received_at))
            except BrokerContractError:
                unresolved.append(UnresolvedOptionPosition(item.asset_id, item.asset_id, 'us_option', str(item.contracts),
                    item.raw_hash, item.raw_hash, ('CONTRACT_METADATA_UNRESOLVED',)))
        if unresolved:
            reasons.add('UNRESOLVED_OPTION_POSITIONS')
        raw_bp = tuple(NativeBuyingPower(name, signed_decimal(account[name])) for name in (
            'buying_power', 'regt_buying_power', 'daytrading_buying_power', 'non_marginable_buying_power',
            'options_buying_power') if account.get(name) is not None)
        bp = None if account.get('options_buying_power') is None else signed_decimal(account['options_buying_power'])
        open_refs = tuple(NativeOrderReference('ALPACA_ORDER_UUID', item.identity) for item in orders)
        self._option_still_bound(bound)
        if positions or orders:
            check(self._option_event_binding == bound and self._option_account_binding == bound,
                  'Callback scope changed during account projection')
        stock_inventory = await self._retained_stock_positions(stock_callbacks, retain_lifecycle)
        self._option_still_bound(bound)
        check(stock_callbacks is self._stock_callbacks, "Stock callback connection changed during account projection")
        source_hashes = {item.raw_hash for item in (*positions, *orders)}
        if stock_inventory is not None:
            source_hashes.add(stock_inventory.raw_ref)
        checkpoint = sha256(raw + ''.join(sorted(source_hashes)).encode('ascii')).hexdigest()
        return OptionAccountState(bound.scope, str(uuid4()), observed, now_wire(), 'USD', signed_decimal(account['equity']),
            signed_decimal(account['cash']), bp, raw_bp, 'OPTIONS_BUYING_POWER' if bp is not None else 'UNKNOWN',
            checkpoint, tuple(exact), tuple(unresolved), open_refs, (), False, False, False, False, tuple(sorted(reasons)),
            fee_quality_reasons=(FEES_INCOMPLETE,), result_source=SOURCE, stock_inventory=stock_inventory)
