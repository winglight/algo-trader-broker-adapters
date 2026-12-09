"""IB account evidence for the shared Account projection and reconciliation."""

import asyncio
from collections.abc import Mapping
from dataclasses import is_dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, localcontext
from hashlib import sha256
from uuid import uuid4

from algo_trader_broker_sdk import BrokerContractError
from algo_trader_broker_sdk.options import check, decimal_wire, timestamp
from .account_identity import stock_inventory as make_stock_inventory, stock_position
from algo_trader_broker_sdk.options_account import (
    NativeBuyingPower, NativeOrderReference, OptionAccountPermissions, OptionAccountPosition,
    OptionAccountState, UnresolvedOptionPosition,
)

from .options_account_native import (CompletedOrderHistoryUnavailable, account_values, open_orders,
    completed_orders, executions, positions, raw_bytes, raw_value)
from .options_reads import contract_from_details, native_decimal, now_wire


def signed_decimal(value):
    try:
        number = Decimal(str(value))
        absolute = native_decimal(number.copy_abs())
        return "-" + absolute if number < 0 else absolute
    except (ValueError, InvalidOperation) as exc:
        raise BrokerContractError("Invalid IB account amount") from exc


def money_values(snapshot):
    rows = snapshot["values"]
    values = {(row["tag"], row["currency"]): row["value"] for row in rows}
    # Aggregated totals with an explicit USD currency are usable as USD.
    # BASE-only values require an explicit native base-currency observation.
    base_usd = values.get(("Currency", "BASE")) == "USD"
    def read(tag, *, required=True):
        value = values.get((tag, "USD"))
        if value is None and base_usd:
            value = values.get((tag, "BASE"))
        check(value is not None or not required, f"Explicit USD {tag} is unavailable")
        return None if value is None else signed_decimal(value)
    raw = tuple(NativeBuyingPower(tag, value) for tag in (
        "AvailableFunds", "BuyingPower", "ExcessLiquidity", "FullAvailableFunds",
        "InitMarginReq", "MaintMarginReq") if (value := read(tag, required=False)) is not None)
    ready = [row["value"].lower() for row in rows if row["tag"] == "AccountReady" or row["tag"] == "accountReady"]
    return read, raw, bool(ready) and ready[-1] == "false"


def native_order_reference(row, scope):
    order = row["order"]
    perm_id, client_id, order_id = order["permId"], order["clientId"], row["order_id"]
    check(type(perm_id) is int and type(client_id) is int and type(order_id) is int, "Invalid native order identity")
    if perm_id > 0:
        return NativeOrderReference("IBKR_PERM_ID", str(perm_id)), False
    check(client_id >= 0 and order_id >= 0, "Unacknowledged order has no client/order identity")
    return NativeOrderReference(f"IBKR_CLIENT_{client_id}_GEN_{scope.expected_generation}", str(order_id)), True


def position_cost(row, portfolio, account, *, base_usd):
    """Verify the current position's unit against a native account sample.

    The existing updatePortfolio cache supplies market value and unrealized P/L
    from one callback. It is used only to verify carrying-cost units, never as a
    fresh quote or position snapshot. No subscription is created or replaced.
    """
    try:
        cost = signed_decimal(row["average_cost"])
    except BrokerContractError:
        return None, "UNKNOWN", None
    fallback = cost, "UNKNOWN", None
    if not base_usd or portfolio is None:
        return fallback
    try:
        native, contract = row["contract"], portfolio.contract
        check(portfolio.account == account and contract.secType == "OPT" and contract.currency == "USD" and
              all(str(getattr(contract, name)) == str(native[name]) for name in (
                  "conId", "localSymbol", "symbol", "right", "lastTradeDateOrContractMonth")) and
              native_decimal(contract.strike) == native_decimal(native["strike"]) and
              native_decimal(contract.multiplier) == native_decimal(native["multiplier"]),
              "Portfolio cost sample differs from the qualified position")
        quantity = Decimal(signed_decimal(row["quantity"]))
        average = Decimal(cost)
        check(Decimal(signed_decimal(portfolio.position)) == quantity and
              Decimal(signed_decimal(portfolio.averageCost)) == average,
              "Portfolio cost sample differs from current quantity or average cost")
        with localcontext() as context:
            context.prec = 160
            cash = Decimal(signed_decimal(portfolio.marketValue)) - Decimal(signed_decimal(portfolio.unrealizedPNL))
            check((quantity != 0 or cash == 0) and cash * quantity >= 0, "Invalid signed portfolio cost")
            candidates = {"CASH_TOTAL": average}
            if average >= 0:
                candidates.update(CASH_PER_CONTRACT=average * quantity,
                    PREMIUM_PER_UNIT=average * quantity * Decimal(native_decimal(contract.multiplier)))
            matches = [unit for unit, value in candidates.items() if value == cash]
        if not matches:
            return fallback
        # With one contract or zero cost, several units can yield the same
        # cash. Use the independently observed total for this position only;
        # do not certify an ambiguous avgCost unit for other positions.
        unit = matches[0] if len(matches) == 1 else "CASH_TOTAL"
        value = cost if len(matches) == 1 else signed_decimal(cash)
        portfolio_sample = portfolio if is_dataclass(portfolio) else portfolio._asdict()
        proof = dict(source="IB_POSITION_COST_SAMPLE", rule="native-portfolio-cost-v1", account=account,
            position=row, portfolio=raw_value(portfolio_sample), retrieved_at=now_wire(),
            cost_cash=signed_decimal(cash), raw_cost_value=value, raw_cost_unit=unit,
            basis="AVG_COST_UNIT_MATCH" if len(matches) == 1 else "PORTFOLIO_VALUE_MINUS_UNREALIZED_PNL")
        return value, unit, proof
    except (BrokerContractError, InvalidOperation, ValueError, TypeError):
        return fallback


async def permissions(adapter, request):
    async def read(ib, bound):
        async with adapter._option_account_read_lock:
            values = await account_values(ib, bound.native_account_ref, timeout=adapter._qualification_timeout)
        _, raw_bp, not_ready = money_values(values)
        observed = values["completed_at"]
        settings = adapter._settings
        read_only = settings.get("ib_read_only") if isinstance(settings, Mapping) else settings.read_only
        read_only = read_only is True or str(read_only).lower() in {"1", "true", "yes", "on"}
        live = adapter._option_live_observed
        entitled = live is not None and live[0] == bound.scope and 0 <= (timestamp(observed) - timestamp(live[1])).total_seconds() < 30
        reasons = ["IB_OPTION_APPROVAL_UNOBSERVED", "LIFECYCLE_SOURCE_UNVERIFIED"]
        if not entitled:
            reasons.append("LIVE_DATA_ENTITLEMENT_UNOBSERVED")
        if not_ready:
            reasons.append("IB_ACCOUNT_NOT_READY")
        if read_only:
            reasons.append("IB_CONNECTION_READ_ONLY")
        # TWS account fields do not establish a broker option approval level.
        raw = raw_bytes(values)
        adapter._option_account_evidence.append(raw)
        return OptionAccountPermissions(bound.scope, "UNKNOWN", None, (),
            "DENIED" if read_only or not_ready else "UNKNOWN", "ALLOWED" if entitled else "UNKNOWN",
            "UNKNOWN", "AVAILABLE_FUNDS" if any(item.name == "AvailableFunds" for item in raw_bp) else "UNKNOWN",
            observed, (timestamp(observed) + timedelta(seconds=30)).isoformat().replace("+00:00", "Z"),
            sha256(raw).hexdigest(), tuple(reason for reason in reasons if reason in {"IB_ACCOUNT_NOT_READY", "IB_CONNECTION_READ_ONLY"}),
            approval_authority="ORDER_VALIDATION", trading_authority="ORDER_VALIDATION",
            advisory_reason_codes=tuple(reason for reason in reasons if reason not in {"IB_ACCOUNT_NOT_READY", "IB_CONNECTION_READ_ONLY"}))
    return await adapter._option_read(request, read)


def cached_position_contract(adapter, bound, native):
    """Reuse only fresh static metadata; never positions, funds or clocks."""
    cached = adapter._option_catalog.get(str(native['conId']))
    if cached is None:
        return None
    binding, contract, detail = cached
    try:
        current = getattr(adapter, '_option_account_binding', None)
        registered = current == bound or getattr(adapter, '_option_recovery_bindings', {}).get(bound) == current
        check(current is not None and registered
              and binding.adapter_id == adapter.adapter_id
              and binding.account_scope == bound.scope.account
              and binding.environment == bound.scope.environment
              and binding.broker_contract_id == str(native['conId'])
              and timedelta(0) <= datetime.now(timezone.utc)-timestamp(binding.qualified_at) < timedelta(seconds=30),
              'Position metadata is outside the current native binding')
        c = detail.contract
        check(all(str(native[name]) == str(getattr(c, name)) for name in (
            'conId', 'secType', 'symbol', 'localSymbol', 'currency', 'right', 'lastTradeDateOrContractMonth'))
              and native_decimal(native['strike']) == native_decimal(c.strike)
              and native_decimal(native['multiplier']) == native_decimal(c.multiplier),
              'Current position differs from cached contract economics')
        return cached
    except (BrokerContractError, KeyError, ValueError, TypeError):
        return None


async def fresh_account_capture(capture, ib, bound):
    """Give downstream checks an actual current capture after cold metadata work.

    Both captures keep their original archives and clocks. A second stale
    result is returned unchanged for the caller's strict freshness rejection.
    This never retries an order or changes the account connection.
    """
    result = await capture(ib, bound)
    if datetime.now(timezone.utc)-timestamp(result.observed_at) > timedelta(seconds=1):
        result = await capture(ib, bound)
    return result


async def account_display(adapter, request):
    async def read(ib, bound):
        account = bound.native_account_ref
        timeout = adapter._qualification_timeout
        async with adapter._option_account_read_lock:
            sources = await asyncio.gather(account_values(ib, account, timeout=timeout),
                positions(ib, account, timeout=timeout), open_orders(ib, account, timeout=timeout),
                return_exceptions=True)
            for source in sources:
                if isinstance(source, BaseException):
                    raise source
        values, inventory, working = sources
        money, power, not_ready = money_values(values)
        option_types = {'OPT', 'FOP'}
        option_positions = []
        for row in inventory['positions']:
            native = row['contract']
            if native['secType'] in option_types:
                option_positions.append(dict(provider_contract_id=str(native['conId']),
                    symbol=native['symbol'], local_symbol=native['localSymbol'],
                    signed_contracts=signed_decimal(row['quantity']), average_cost=signed_decimal(row['average_cost']),
                    currency=native['currency'], broker_as_of=row['received_at']))
        option_orders = []
        for row in working['orders']:
            native = row['contract']
            if native['secType'] in option_types or native['secType'] == 'BAG':
                order = row['order']
                option_orders.append(dict(broker_order_id=str(order['permId'] or row['order_id']),
                    broker_client_id=str(order['clientId']), symbol=native['symbol'], asset_type=native['secType']))
        return dict(as_of=values['started_at'], received_at=now_wire(), currency='USD',
            equity_cash=money('NetLiquidation', required=False), cash_available=money('TotalCashValue', required=False),
            option_buying_power=money('AvailableFunds', required=False), positions=option_positions,
            open_orders=option_orders, positions_complete=True, orders_complete=True,
            raw_broker_buying_power={item.name:item.value for item in power},
            quality_reasons=['IB_ACCOUNT_NOT_READY'] if not_ready else [])
    return await adapter._option_read(request, read)


async def account_state(adapter, request, *, retain_evidence=None, resolve_contract=None, flex_state=None):
    async def capture(ib, bound):
        # Current trading uses TWS positions/orders/executions and the durable
        # callback ledger. Do not read or download Flex here, even if retained.
        # Historical import remains a separate explicit reporting operation.
        history_reasons = []
        async def retain(value):
            raw = raw_bytes(value)
            digest = sha256(raw).hexdigest()
            if retain_evidence is not None:
                check(await retain_evidence(raw) == digest, "Account evidence archive changed native hash")
            adapter._option_account_evidence.append(raw)
            return digest

        async with adapter._option_account_read_lock:
            # The unnumbered open and completed orders streams have distinct
            # end callbacks. Executions have their own request ID. Keep the
            # connection lock until each download has ended or timed out.
            working, completed, fills = await asyncio.gather(
                open_orders(ib, bound.native_account_ref, timeout=adapter._qualification_timeout),
                completed_orders(ib, bound.native_account_ref, timeout=adapter._qualification_timeout),
                executions(ib, bound.native_account_ref, timeout=adapter._qualification_timeout),
                return_exceptions=True)
            for source in (working, fills):
                if isinstance(source, BaseException):
                    raise source
            if isinstance(completed, (CompletedOrderHistoryUnavailable, asyncio.TimeoutError)):
                # Completed orders only enrich historical cash proofs. Current
                # option positions, working orders and funds have independent
                # native reads below. Missing history is never an empty page.
                completed = None
                history_reasons.append("IB_COMPLETED_ORDER_HISTORY_UNAVAILABLE")
                await retain(dict(source="IB_COMPLETED_ORDER_HISTORY_UNAVAILABLE", observed_at=now_wire()))
            elif isinstance(completed, BaseException):
                raise completed
            from .options_account_orders import option_working_orders
            option_orders, order_reasons, order_asset_refs = await option_working_orders(
                adapter, ib, bound, working, retain=retain)
            from .cash_account import collect
            cash = await collect(bound.native_account_ref, working, completed, fills, retain=retain)
            # Archive historical cash evidence before starting the freshness clock.
            # Funds and positions use independent request IDs and callbacks.
            # Join both even on failure and retain their original source times.
            sources = await asyncio.gather(
                positions(ib, bound.native_account_ref, timeout=adapter._qualification_timeout),
                account_values(ib, bound.native_account_ref, timeout=adapter._qualification_timeout),
                return_exceptions=True)
            for source in sources:
                if isinstance(source, BaseException):
                    raise source
            inventory, values = sources
        read_money, raw_bp, not_ready = money_values(values)
        base_usd = {(row["tag"], row["currency"]): row["value"] for row in values["values"]}.get(("Currency", "BASE")) == "USD"
        portfolio = {item.contract.conId: item for item in ib.portfolio(bound.native_account_ref)}
        cost_refs = []
        exact, unresolved, underlyings = [], [], {}
        stocks, stock_reasons = [], [] if retain_evidence is not None else ['STOCK_RAW_ARCHIVE_UNAVAILABLE']
        reasons = list(order_reasons)
        if not_ready:
            reasons.append("IB_ACCOUNT_NOT_READY")

        for row in inventory["positions"]:
            native = row["contract"]
            asset = native["secType"]
            if asset == 'STK':
                try:
                    check(bool(native.get('currency')), 'Stock position currency is missing')
                    if native['currency'] != 'USD':
                        continue
                    check(type(native['conId']) is int and native['conId'] > 0, 'Stock position conId is missing')
                    raw_ref = await retain(dict(source='IB_POSITION_MULTI',account=bound.native_account_ref,**row))
                    stocks.append(stock_position('IBKR:' + str(native['conId']),native['symbol'],
                        signed_decimal(row['quantity']),'USD',raw_ref,row['received_at'],row['received_at']))
                except (BrokerContractError, KeyError, ValueError, TypeError, InvalidOperation):
                    stock_reasons.append('STOCK_POSITION_UNRESOLVED')
                continue
            if asset in {"FUT", "CASH", "BOND", "CRYPTO", "CFD", "CMDTY", "FUND", "IND"}:
                continue
            if asset != 'OPT':
                stock_reasons.append('STOCK_ASSET_CLASS_UNRESOLVED')
            quantity = signed_decimal(row["quantity"])
            raw_ref = await retain(dict(source="IB_POSITION_MULTI", account=bound.native_account_ref, **row))
            con_id = native["conId"]
            position_ref = f"IBKR_CONID_{con_id}"
            try:
                from ib_async import Contract
                check(asset == "OPT" and type(con_id) is int and con_id > 0, "Unsupported option position")
                symbol = native["symbol"]
                cached = cached_position_contract(adapter, bound, native)
                if cached is not None:
                    binding, contract, detail = cached
                else:
                    if symbol not in underlyings:
                        underlyings[symbol] = await adapter._underlying(ib, symbol)
                    details = await asyncio.wait_for(ib.reqContractDetailsAsync(Contract(conId=con_id, exchange="SMART")),
                                                     adapter._qualification_timeout)
                    check(len(details) == 1 and details[0].contract.conId == con_id, "Position contract did not qualify uniquely")
                    detail = details[0]
                    contract = contract_from_details(detail, symbol, underlyings[symbol])
                    binding = adapter._remember_contract(bound, detail, contract)
                check(native["localSymbol"] == detail.contract.localSymbol
                      and native["currency"] == contract.key.currency
                      and native_decimal(native["multiplier"]) == "100"
                      and native_decimal(native["strike"]) == contract.key.strike
                      and native["right"] == contract.key.right
                      and native["lastTradeDateOrContractMonth"] == contract.key.expiry.replace("-", ""),
                      "Position callback differs from qualified economics")
                number = decimal_wire(quantity)
                check(number == number.to_integral_value(), "Option inventory must be whole contracts")
                cost, unit, proof = position_cost(row, portfolio.get(con_id), bound.native_account_ref, base_usd=base_usd)
                if proof is not None:
                    raw_ref = await retain(proof)
                    cost_refs.append(raw_ref)
                exact.append(OptionAccountPosition(contract, binding, position_ref, int(number), cost, unit,
                    raw_ref, raw_ref, row["received_at"], row["received_at"]))
            except BrokerContractError:
                unresolved.append(UnresolvedOptionPosition(position_ref, str(con_id), asset or "UNKNOWN", quantity,
                    raw_ref, raw_ref, ("CONTRACT_METADATA_UNRESOLVED",)))
        refs = []
        for row in option_orders:
            ref, pending = native_order_reference(row, bound.scope)
            refs.append(ref)
            if pending:
                reasons.append("NATIVE_ORDER_PERM_ID_PENDING")
        if unresolved:
            reasons.append("UNRESOLVED_OPTION_POSITIONS")
        stock_ref = await retain(inventory)
        stock_inventory = make_stock_inventory('IB_POSITION_MULTI',tuple(stocks),not stock_reasons,
            tuple(sorted(set(stock_reasons))),inventory['completed_at'],inventory['completed_at'],stock_ref)
        checkpoint = await retain(dict(source="IB_ACCOUNT_SNAPSHOT", values=values, positions=inventory, orders=working,
                                      native_scope=raw_value(bound.scope),
                                      native_client_id=getattr(getattr(ib, 'client', None), 'clientId', None),
                                      native_connected_at=raw_value(getattr(adapter, '_option_connection', None)),
                                      open_order_asset_evidence_refs=order_asset_refs,
                                      cost_evidence_refs=cost_refs, completed_orders=completed, executions=fills,
                                      lifecycle_refs=[], lifecycle_unresolved=[]))
        return OptionAccountState(bound.scope, str(uuid4()), values["started_at"], now_wire(), "USD",
            read_money("NetLiquidation"), read_money("TotalCashValue"), read_money("AvailableFunds", required=False),
            raw_bp, "AVAILABLE_FUNDS" if any(item.name == "AvailableFunds" for item in raw_bp) else "UNKNOWN",
            # The all-open-order download ended successfully. Executions and
            # lifecycle flags still describe historical coverage, not whether
            # current Orders-owned fills and positions reconcile.
            checkpoint, tuple(exact), tuple(unresolved), tuple(refs), (), True, True, False, False,
            tuple(sorted(set(reasons))), cash_executions=cash, stock_inventory=stock_inventory,
            advisory_quality_reasons=tuple(history_reasons +
                (["IB_POSITION_COST_UNIT_UNVERIFIED"] if any(item.raw_cost_unit == "UNKNOWN" for item in exact) else [])) or None)
    async def read(ib,bound):
        return await fresh_account_capture(capture,ib,bound)
    return await adapter._option_read(request, read)
