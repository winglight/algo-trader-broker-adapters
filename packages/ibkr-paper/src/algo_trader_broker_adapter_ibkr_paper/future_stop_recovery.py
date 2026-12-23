"""Recover executions for previously acknowledged futures stops on a new IB session."""

import asyncio
from datetime import datetime
import math

from ib_async import ExecutionFilter

from .client import _build_execution_update
from .settings import native_account_is_exact


async def recover(ib, acknowledgements):
    account = getattr(getattr(ib, "ati_positions", None), "account", None)
    if not account or not native_account_is_exact(account) or account not in ib.managedAccounts():
        return []
    stops = {}
    for ack in acknowledgements:
        order = ack.message["order"]
        if order.get("account") == account:
            stops.setdefault(ack.adapter_order_ref, []).append(ack)
    if not stops:
        return []

    # Do not filter on the new socket's client ID. The stop can belong to a
    # previous client. IB limits this read to its available execution history.
    async with asyncio.timeout(10):
        fills = await ib.reqExecutionsAsync(ExecutionFilter(acctCode=account, secType="FUT"))
    updates = []
    for fill in fills:
        execution = fill.execution
        matches = stops.get(str(execution.permId), ())
        if len(matches) != 1:
            continue
        ack = matches[0]
        order = ack.message["order"]
        if (execution.acctNumber != account or fill.contract.secType != "FUT"
                or fill.contract.conId != ack.message["contract"]["conId"]
                or str(execution.orderId) != ack.adapter_order_id
                or (execution.orderRef and execution.orderRef != ack.client_order_id)
                or execution.side != {"BUY": "BOT", "SELL": "SLD"}.get(order["action"])
                or not execution.execId or not isinstance(execution.time, datetime)):
            continue
        report = fill.commissionReport
        if report.execId and report.execId != execution.execId:
            continue
        update = _build_execution_update(
            execution, source="ibkr.future_stop_execution_recovery", contract=fill.contract,
            fill=fill, commission_report=report if report.execId else None,
        )
        if (not all(value is not None and math.isfinite(value) for value in
                    (update.last_fill_quantity, update.last_fill_price, update.filled))
                or not 0 < update.last_fill_quantity <= update.filled <= float(order["totalQuantity"])):
            continue
        update.client_order_id = ack.client_order_id
        update.message["execution"]["orderRef"] = execution.orderRef
        updates.append(update)
    return sorted(updates, key=lambda row: (row.event_time, row.filled))
