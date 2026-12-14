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


def check_close_inventory(ib, exact, order):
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
