"""Read and interpret retained IB option order callbacks."""

from collections import Counter
from decimal import Decimal
import re

from algo_trader_broker_sdk.options import (
    OptionLegOrderState, OptionOrderState, check,
)
from algo_trader_broker_sdk.options_events import OptionNativeOrderQuery, OptionRawEvent

from .options_account_native import completion_status
from .options_events import SOURCE, STATUS, execution_revision
from .options_reads import native_decimal
from .options_orders import matches_open_close


def validate_order(original, row, account):
    order, contract = row["order"], row["contract"]
    combo = len(original.legs) > 1
    check(order["account"] == account and order["orderRef"] == original.client_order_id
          and not order["whatIf"] and order["modelCode"] == ""
          and type(order["permId"]) is int and order["permId"] > 0,
          "IB native order differs from its retained account/reference")
    price = Decimal(original.signed_limit)
    check(order["action"] == ("BUY" if combo else original.legs[0].side)
          and Decimal(str(order["totalQuantity"])) == original.groups
          and Decimal(str(order["lmtPrice"])) == (price if combo else price.copy_abs())
          and order["orderType"] == "LMT" and order["tif"] == "DAY" and order["outsideRth"] is bool(original.outside_rth)
          and matches_open_close(order["openClose"], "O" if original.legs[0].position_effect == "OPEN" else "C"),
          "IB native order changed its retained quantity, limit or policy")
    check(contract["currency"] == "USD", "IB native order changed its currency")
    if combo:
        check(contract["secType"] == "BAG" and sorted((str(leg["conId"]), leg["ratio"], leg["action"], leg["openClose"])
            for leg in contract["comboLegs"]) == sorted((leg.binding.broker_contract_id, leg.ratio, leg.side, 0)
            for leg in original.legs), "IB native order changed its exact combo vector")
    else:
        check(contract["secType"] == "OPT" and str(contract["conId"]) == original.legs[0].binding.broker_contract_id
              and contract["localSymbol"] == original.legs[0].binding.local_symbol,
              "IB native order changed its exact option contract")


def order_state(original, row, fills, account):
    validate_order(original, row, account)
    order = row["order"]
    parent = str(order["permId"])
    status = STATUS.get(completion_status(row["state"]))
    check(status is not None, "IB native order status is unresolved")
    counts, seen, latest = Counter(), {}, {}
    intents = {leg.binding.broker_contract_id: leg for leg in original.legs}
    for record in fills:
        execution, contract = record["execution"], record["contract"]
        if execution["permId"] != order["permId"] or contract["secType"] == "BAG":
            continue
        native_id = str(contract["conId"])
        leg = intents.get(native_id)
        check(leg is not None and contract["secType"] == "OPT" and execution["acctNumber"] == account
              and contract["localSymbol"] == leg.binding.local_symbol and execution["orderRef"] == original.client_order_id
              and execution["side"] == ("BOT" if leg.side == "BUY" else "SLD") and execution["modelCode"] == ""
              and not execution["pendingPriceRevision"], "IB recovered execution needs attribution or revision reconciliation")
        revision = execution_revision(execution["execId"])
        family = revision.original_execution_id
        identity = (family, revision.revision)
        quantity = Decimal(native_decimal(execution["shares"]))
        check(quantity > 0 and quantity == quantity.to_integral_value(), "IB recovered execution has non-contract quantity")
        signature = (native_id, quantity, native_decimal(execution["price"]), execution["time"])
        if identity in seen:
            check(seen[identity] == signature, "IB execution identity has conflicting observations")
            continue
        seen[identity] = signature
        previous = latest.get(family)
        check(previous is None or previous[1] == native_id, "IB execution revision changed its economic leg")
        if previous is None or revision.revision > previous[0]:
            latest[family] = (revision.revision, native_id, int(quantity))
    for _, native_id, quantity in latest.values():
        counts[native_id] += quantity
    legs = []
    for leg in original.legs:
        filled, target = counts[leg.binding.broker_contract_id], original.groups * leg.ratio
        check(filled <= target, "IB recovered quantity exceeds the original order")
        reference = parent if len(original.legs) == 1 else parent + ":" + leg.binding.broker_contract_id
        legs.append(OptionLegOrderState(leg.leg_id, leg.binding.canonical_id, reference, filled, target - filled))
    matched = min(leg.filled_contracts // intent.ratio for leg, intent in zip(legs, original.legs))
    residual = any(leg.filled_contracts != matched * intent.ratio for leg, intent in zip(legs, original.legs))
    check(status != "FILLED" or (matched == original.groups and not residual),
          "IB filled parent lacks its actual recovered leg executions")
    if status == "ACKNOWLEDGED" and any(counts.values()):
        status = "PARTIALLY_FILLED"
    return OptionOrderState(original.command_id, original.client_order_id, parent, status, original.groups, matched,
        original.groups - matched, tuple(legs), residual, row["received_at"])


async def read_order(adapter, request):
    check(type(request) is OptionNativeOrderQuery and re.fullmatch(r"[1-9][0-9]*", request.order_id) is not None,
          "IB order lookup requires an exact permanent ID")
    async def read(ib, bound):
        stream = getattr(adapter, '_option_events', None)
        check(stream is not None and stream.ib is ib and stream.bound == bound and not stream.closed,
              'IB order lookup requires the current durable callback sink')
        await stream.flush()
        raw = stream.orders.get(request.order_id)
        check(raw is not None, 'IB order callback is unavailable; absence never permits resubmission')
        return OptionRawEvent(bound.scope, SOURCE, raw, request.order_id, delivery='PUSH')

    return await adapter._option_read(request, read)
