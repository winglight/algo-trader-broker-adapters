"""Request-scoped IB account observations, without cached account fallbacks."""

import asyncio
from contextlib import contextmanager
from dataclasses import asdict, is_dataclass
from decimal import Decimal
from datetime import datetime, timezone
import json
from hashlib import sha256

from algo_trader_broker_sdk import BrokerConnectionError
from algo_trader_broker_sdk.options import check
from ib_async import OrderStatus

from .native_requests import complete_legacy_position_request, finish_request, request_future, start_request
from .options_reads import now_wire


class CompletedOrderHistoryUnavailable(BrokerConnectionError):
    """A shared historical download was cancelled, not the calling task."""


def completion_status(state):
    status = state.get("status", "")
    completed = state.get("completedStatus")
    normalize = getattr(OrderStatus, "terminalFromCompleted", None)
    if not completed or normalize is None:
        return status
    return normalize(completed) or normalize(status) or completed


async def wait_completed_orders(future, *, timeout):
    try:
        return await asyncio.wait_for(asyncio.shield(future), timeout)
    except asyncio.CancelledError as exc:
        # connectAsync can time out its startup download and leave a cancelled
        # Future registered until the native end marker. Do not cancel this
        # HTTP request, erase the pending stream, or invent a completed page.
        if asyncio.current_task().cancelling():
            raise
        raise CompletedOrderHistoryUnavailable("IB completed-order history download was cancelled") from exc


def raw_value(value):
    """Keep decoded native doubles as strings; never round a financial field."""
    if is_dataclass(value):
        return raw_value(asdict(value))
    if isinstance(value, dict):
        return {str(key): raw_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [raw_value(item) for item in value]
    if type(value) in (float, Decimal):
        return str(value)
    if isinstance(value, datetime):
        check(value.tzinfo is not None, "Native IB time needs an explicit timezone")
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    return value


def raw_bytes(value):
    return json.dumps(raw_value(value), sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


@contextmanager
def observe_callbacks(wrapper, observers):
    """Tee native callbacks while preserving ib_async's existing consumers.

    Decoder resolves wrapper methods at delivery time in the supported client.
    Account reads are serialized by the adapter; request IDs isolate callbacks.
    """
    originals = {}
    for name, observer in observers.items():
        original = getattr(wrapper, name)
        def callback(*args, original=original, observer=observer):
            observer(*args)
            return original(*args)
        originals[name] = (original, name in wrapper.__dict__)
        setattr(wrapper, name, callback)
    try:
        yield
    finally:
        for name, (original, had_override) in originals.items():
            if had_override:
                setattr(wrapper, name, original)
            else:
                delattr(wrapper, name)


async def account_values(ib, account, *, timeout):
    req_id = ib.client.getReqId()
    rows, errors = [], []
    started = now_wire()
    future = start_request(ib.wrapper, req_id)

    def value(received_id, received_account, model, tag, amount, currency):
        if received_id != req_id:
            return
        if received_account != account or model != "":
            errors.append("IB account callback changed account/model")
            return
        if len(rows) >= 10000:
            errors.append("IB account callback exceeded bound")
            return
        rows.append(dict(tag=tag, value=amount, currency=currency, received_at=now_wire()))

    def error(received_id, code, message, *args):
        if received_id == req_id:
            errors.append(f"IB account request failed: {code}")

    ib.errorEvent += error
    try:
        with observe_callbacks(ib.wrapper, {"accountUpdateMulti": value}):
            # False requests all account values, not only ledger/NLV.
            ib.client.reqAccountUpdatesMulti(req_id, account, "", False)
            await asyncio.wait_for(future, timeout)
            check(not errors, errors[0] if errors else "Invalid account callback")
            return dict(source="IB_ACCOUNT_UPDATE_MULTI", account=account, request_id=req_id,
                        started_at=started, completed_at=now_wire(), values=rows)
    finally:
        ib.errorEvent -= error
        try:
            ib.client.cancelAccountUpdatesMulti(req_id)
        finally:
            finish_request(ib.wrapper, req_id)


async def base_currency_summary(ib, account, *, timeout):
    """Read the portfolio margin's explicit native denomination.

    Account-summary InitMarginReq is the whole-portfolio initial margin, in
    the same account basis as OrderState.initMarginChange. Per-currency USD
    cash rows cannot establish that denomination. Keep the exact request/end
    marker and cancel this bounded subscription.
    """
    req_id = ib.client.getReqId()
    rows, errors = [], []
    started = now_wire()
    future = start_request(ib.wrapper, req_id)

    def value(received_id, received_account, tag, amount, currency):
        if received_id != req_id or received_account != account or tag != 'InitMarginReq':
            return
        if len(rows) >= 1000:
            errors.append('IB base currency summary exceeded bound')
            return
        rows.append(dict(tag=tag, value=amount, currency=currency, received_at=now_wire()))

    def error(received_id, code, message, *args):
        if received_id == req_id:
            errors.append(f'IB base currency summary failed: {code}')

    ib.errorEvent += error
    try:
        with observe_callbacks(ib.wrapper, {'accountSummary': value}):
            ib.client.reqAccountSummary(req_id, 'All', 'InitMarginReq')
            await asyncio.wait_for(future, timeout)
            check(not errors, errors[0] if errors else 'Invalid base currency summary')
            currencies = {row['currency'] for row in rows if row['currency'] not in {'', 'BASE'}}
            return dict(source='IB_ACCOUNT_SUMMARY_MARGIN_CURRENCY', request_id=req_id,
                        started_at=started, completed_at=now_wire(), values=rows,
                        base_currency=next(iter(currencies)) if len(currencies) == 1 else None)
    finally:
        ib.errorEvent -= error
        try:
            ib.client.cancelAccountSummary(req_id)
        finally:
            finish_request(ib.wrapper, req_id)


async def positions(ib, account, *, timeout):
    req_id = ib.client.getReqId()
    rows, errors = {}, []
    started = now_wire()
    future = start_request(ib.wrapper, req_id)

    def position(received_id, received_account, model, contract, quantity, average_cost):
        if received_id != req_id:
            return
        if received_account != account or model != "":
            errors.append("IB position callback changed account/model")
            return
        key = contract.conId if contract.conId > 0 else sha256(raw_bytes(contract)).hexdigest()
        if len(rows) >= 10000 and key not in rows:
            errors.append("IB position callback exceeded bound")
            return
        rows[key] = dict(contract=raw_value(contract), quantity=str(quantity),
                                   average_cost=str(average_cost), received_at=now_wire())

    def end(received_id):
        if received_id == req_id:
            complete_legacy_position_request(ib.wrapper, req_id)

    def error(received_id, code, message, *args):
        if received_id == req_id:
            errors.append(f"IB position request failed: {code}")

    ib.errorEvent += error
    try:
        with observe_callbacks(ib.wrapper, {"positionMulti": position, "positionMultiEnd": end}):
            ib.client.reqPositionsMulti(req_id, account, "")
            await asyncio.wait_for(future, timeout)
            check(not errors, errors[0] if errors else "Invalid position callback")
            return dict(source="IB_POSITION_MULTI", account=account, request_id=req_id,
                        started_at=started, completed_at=now_wire(), positions=list(rows.values()))
    finally:
        ib.errorEvent -= error
        try:
            ib.client.cancelPositionsMulti(req_id)
        finally:
            finish_request(ib.wrapper, req_id)


async def open_orders(ib, account, *, timeout):
    # IB's open-order download has no request ID. Never replace an in-flight
    # legacy reader's shared future or treat its response as our own snapshot.
    check(request_future(ib.wrapper, "openOrders") is None, "IB open-order download already in progress")
    rows, errors = {}, []
    started = now_wire()

    def order(order_id, contract, native_order, order_state):
        if native_order.whatIf:
            return
        if not native_order.account:
            errors.append("IB open order has no account")
            return
        if native_order.account != account:
            return
        key = (native_order.clientId, order_id, native_order.permId)
        if len(rows) >= 10000 and key not in rows:
            errors.append("IB open-order download exceeded bound")
            return
        rows[key] = dict(order_id=order_id, contract=raw_value(contract), order=raw_value(native_order),
                         state=raw_value(order_state), received_at=now_wire())

    with observe_callbacks(ib.wrapper, {"openOrder": order}):
        future = ib.reqAllOpenOrdersAsync()
        try:
            # Protobuf downloads have no request ID. Leave a timed-out answer
            # attached to its own native future until OpenOrdersEnd, so the
            # next observer cannot collect rows from the previous download.
            waiter = asyncio.shield(future) if hasattr(ib.wrapper, "requests") else future
            await asyncio.wait_for(waiter, timeout)
            check(not errors, errors[0] if errors else "Invalid order callback")
            return dict(source="IB_ALL_OPEN_ORDERS", account=account, started_at=started,
                        completed_at=now_wire(), orders=list(rows.values()))
        finally:
            # Do not cancel orders or another consumer's replaced future.
            if request_future(ib.wrapper, "openOrders") is future:
                finish_request(ib.wrapper, "openOrders")


async def completed_orders(ib, account, *, timeout):
    # Drain the ordinary order collector's unnumbered download before our
    # full-window capture. Joining mid-flight would omit earlier callbacks.
    pending=request_future(ib.wrapper, 'completedOrders')
    if pending is not None:
        before=asyncio.get_running_loop().time()
        await wait_completed_orders(pending,timeout=timeout)
        timeout-=asyncio.get_running_loop().time()-before
    check(timeout>0 and request_future(ib.wrapper, "completedOrders") is None,
          'IB completed-order download remains in progress')
    rows, errors = [], []
    started = now_wire()
    def order(contract, native_order, state):
        if native_order.account != account:
            return
        if len(rows) >= 10000:
            errors.append("IB completed-order download exceeded bound")
            return
        rows.append(dict(order_id=native_order.orderId, contract=raw_value(contract), order=raw_value(native_order),
                         state=raw_value(state), received_at=now_wire()))
    with observe_callbacks(ib.wrapper, {"completedOrder": order}):
        # Include manual orders in the broker's available completed-order window.
        future = ib.reqCompletedOrdersAsync(False)
        # This unnumbered request has no cancel operation. Its actual native
        # end callback owns cleanup, including after a waiter times out. An
        # early local _endReq would let the next capture mix two downloads.
        await wait_completed_orders(future, timeout=timeout)
        check(not errors, errors[0] if errors else "Invalid completed orders")
        return dict(source="IB_COMPLETED_ORDERS", account=account, started_at=started,
                    completed_at=now_wire(), orders=rows)


async def executions(ib, account, *, timeout):
    from ib_async import ExecutionFilter
    req_id = ib.client.getReqId()
    rows, errors = [], []
    started = now_wire()
    future = start_request(ib.wrapper, req_id)
    def execution(received_id, contract, native):
        if received_id != req_id:
            return
        if native.acctNumber != account or len(rows) >= 10000:
            errors.append("IB execution query changed account or exceeded bound")
            return
        rows.append(dict(contract=raw_value(contract), execution=raw_value(native), received_at=now_wire()))
    def error(received_id, code, message, *args):
        if received_id == req_id:
            errors.append(f"IB execution request failed: {code}")
    ib.errorEvent += error
    try:
        with observe_callbacks(ib.wrapper, {"execDetails": execution}):
            # Empty time requests the available overlap window. IB Gateway's
            # midnight limit does not establish historical completeness.
            ib.client.reqExecutions(req_id, ExecutionFilter(acctCode=account))
            await asyncio.wait_for(future, timeout)
            check(not errors, errors[0] if errors else "Invalid execution callback")
            return dict(source="IB_EXECUTIONS", account=account, request_id=req_id, started_at=started,
                        completed_at=now_wire(), executions=rows)
    finally:
        ib.errorEvent -= error
        if request_future(ib.wrapper, req_id) is future:
            finish_request(ib.wrapper, req_id)
