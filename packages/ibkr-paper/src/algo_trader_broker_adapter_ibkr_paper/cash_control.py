"""Guard stock reductions and cancellations from current native callbacks."""

import asyncio
from decimal import Decimal
import json

from algo_trader_broker_sdk import SubmissionGate
from algo_trader_broker_sdk.cash_control import CashOrderEvidence
from algo_trader_broker_sdk.options import check

from .options_account_native import held_positions, raw_bytes
from .options_orders import transport_ready

async def validate_close(ib, contract, order):
    """A stock CLOSE reduces the current native position without crossing zero."""
    check(bool(order.account) and not order.modelCode and contract.currency == "USD",
          "Cash close requires an explicit native USD account")
    details = await asyncio.wait_for(ib.reqContractDetailsAsync(contract), 15)
    check(len(details) == 1, "Cash close contract did not qualify uniquely")
    exact = details[0].contract
    check(exact.secType == "STK" and exact.symbol == contract.symbol and exact.currency == contract.currency
          and exact.conId > 0 and (not contract.conId or exact.conId == contract.conId),
          "Cash close changed its qualified asset")
    check_close_inventory(ib, exact, order)
    contract.conId = exact.conId
    return exact


def check_close_inventory(ib, exact, order, *, bound_entry=None):
    """Use the current connection's original position updates for a reduction."""
    inventory = held_positions(ib, order.account)
    check(inventory['complete'], 'Cash close requires a complete native portfolio observation')
    matches = [item for item in inventory['positions'] if item['contract']['conId'] == exact.conId]
    quantity = Decimal(str(order.totalQuantity))
    native = Decimal(matches[0]['quantity']) if len(matches) == 1 else Decimal(0)
    check(len(matches) == 1 and matches[0]['contract']['secType'] == 'STK'
          and matches[0]['contract']['symbol'] == exact.symbol and matches[0]['contract']['currency'] == 'USD'
          and quantity.is_finite() and native.is_finite() and order.action in {'BUY', 'SELL'}
          and ((order.action == 'SELL' and native > 0) or (order.action == 'BUY' and native < 0))
          and 0 < quantity <= abs(native), "Cash close exceeds the native position in its reducing direction")
    if bound_entry is not None:
        # The Runner has matched the Orders linkage. Recheck the local callback
        # cache synchronously after the last await, including competing stops.
        check(quantity == abs(native) == Decimal(str(bound_entry["filled"])),
              "Position changed while preparing linked protection")
        seen_entry = False
        for trade in ib.openTrades():
            working, contract, status = trade.order, trade.contract, trade.orderStatus
            if (contract.symbol != exact.symbol or contract.secType != "STK"
                    or working.account not in (order.account, "", None)):
                continue
            if order.orderId and working.orderId == order.orderId:
                continue  # _copy_working_stop verifies the exact amendment.
            check(not seen_entry and contract.conId == exact.conId and contract.currency == exact.currency
                  and working.account == order.account and working.openClose == "O"
                  and working.orderType == "LMT" and working.tif == "DAY" and working.outsideRth
                  and not working.parentId and not working.ocaGroup
                  and working.action == ("BUY" if order.action == "SELL" else "SELL")
                  and working.orderRef == bound_entry["reference"]
                  and str(working.orderId) == bound_entry["orderId"] and str(working.permId) == bound_entry["permanent"]
                  and status.status in {"Submitted", "PreSubmitted", "PendingCancel"}
                  and status.filled == quantity and status.remaining > 0
                  and status.filled + status.remaining == working.totalQuantity == bound_entry["total"],
                  "Unexpected working order while preparing linked protection")
            seen_entry = True


async def cancel_from_callback(adapter, request, gate, evidence):
    check(type(gate) is SubmissionGate and gate.retain_native is not None
          and type(evidence) is CashOrderEvidence and evidence.state.query == request
          and evidence.state.status == "WORKING", "Cash cancellation needs a matching working callback.")
    callback = json.loads(evidence.raw_payload)["message"]["order"]

    async def operation(ib, bound):
        def working():
            return [(trade.order, trade.orderStatus) for trade in ib.openTrades()
                if trade.order.account == bound.native_account_ref == callback["account"]
                and trade.order.orderRef == request.client_order_id
                and trade.order.orderId == callback["orderId"]
                and trade.order.permId == callback["permId"]
                and trade.order.clientId == callback["clientId"] == ib.client.clientId == ib.wrapper.clientId]

        matches = working()
        check(len(matches) == 1 and matches[0][1].status in {"Submitted", "PreSubmitted"},
              "Cash cancellation requires the working order in this native session.")
        order = matches[0][0]
        async with asyncio.timeout(adapter._qualification_timeout):
            while not transport_ready(ib.client):
                await asyncio.sleep(0.01)
        await gate.prepare()
        await gate.record_native(raw_bytes(dict(source="IB_CASH_CANCEL_CALLBACK", account=bound.native_account_ref,
            client_id=order.clientId, order_id=order.orderId, perm_id=order.permId,
            order_ref=order.orderRef, observation_hash=evidence.state.raw_hash)))
        matches = working()
        check(len(matches) == 1 and matches[0][1].status in {"Submitted", "PreSubmitted"}
              and transport_ready(ib.client), "Working callback no longer matches the current native order.")
        gate.consume()
        ib.client.cancelOrder(order.orderId, "")
        return "REQUESTED"

    return await adapter._option_read(request, operation)
