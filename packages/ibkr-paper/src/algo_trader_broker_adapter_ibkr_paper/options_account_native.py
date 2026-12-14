"""Original IB callbacks and scoped funds observations."""

import asyncio
from contextlib import contextmanager
from dataclasses import asdict, is_dataclass
from decimal import Decimal, InvalidOperation
from datetime import datetime, timezone
import json
import logging

from algo_trader_broker_sdk.options import check
from ib_async import OrderStatus

from .native_requests import finish_request, start_request
from .options_reads import now_wire


def completion_status(state):
    status = state.get("status", "")
    completed = state.get("completedStatus")
    normalize = getattr(OrderStatus, "terminalFromCompleted", None)
    if not completed or normalize is None:
        return status
    return normalize(completed) or normalize(status) or completed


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


LOGGER = logging.getLogger(__name__)
PORTFOLIO_STREAM_SOURCE = 'IB_ACCOUNT_PORTFOLIO_STREAM'


class PortfolioSubscription:
    """Project the holdings pushed on the connection's account-value subscription."""

    def __init__(self, ib, account, changed, recover=None):
        self.account = account
        self.changed = changed
        self.recover = recover
        self.rows = {}
        self.ready_at = None
        self.healthy = True
        self.awaiting_account_ready = False
        self.callbacks = observe_callbacks(ib.wrapper, {
            'updatePortfolio': self.observe,
            'accountDownloadEnd': self.ready,
            'updateAccountValue': self.account_value,
        })
        self.callbacks.__enter__()
        try:
            # A single subscription per socket supplies funds and holdings.
            ib.client.reqAccountUpdates(True, account)
        except BaseException:
            self.close()
            raise

    def observe(self, contract, position, _price, _value, average_cost, _unrealized, _realized, account):
        if account != self.account or not self.healthy:
            return
        try:
            con_id = contract.conId
            quantity = Decimal(str(position))
            if type(con_id) is not int or con_id <= 0 or not contract.secType or not quantity.is_finite():
                raise ValueError('Invalid native portfolio position')
            if quantity == 0:
                self.rows.pop(con_id, None)
            elif con_id not in self.rows and len(self.rows) >= 10000:
                self._lose_update('portfolio capacity exceeded')
                return
            else:
                self.rows[con_id] = dict(contract=raw_value(contract), quantity=str(quantity),
                                          average_cost=raw_value(average_cost), received_at=now_wire())
        except (AttributeError, InvalidOperation, ValueError, TypeError):
            self._lose_update('invalid native portfolio update')
            return
        if self.ready_at is not None:
            self.changed()

    def _lose_update(self, reason):
        was_ready = self.ready_at is not None
        self.invalidate()
        LOGGER.warning('IB portfolio observation invalidated: %s', reason)
        # Recover a working observation once. Incomplete startup remains
        # unavailable so a persistent bad initial image cannot loop reconnects.
        if was_ready and self.recover is not None:
            self.recover()

    def ready(self, account):
        if account == self.account and self.healthy and self.ready_at is None:
            self.ready_at = now_wire()
            self.changed()

    def account_value(self, tag, value, _currency, account):
        if account != self.account or tag.lower() != 'accountready':
            return
        readiness = str(value).lower()
        if readiness == 'false':
            self.invalidate()
            self.awaiting_account_ready = True
        elif readiness == 'true' and self.awaiting_account_ready:
            self.awaiting_account_ready = False
            if self.recover is not None:
                self.recover()

    def invalidate(self):
        self.healthy = False
        self.ready_at = None
        self.rows.clear()

    def close(self):
        self.invalidate()
        self.callbacks.__exit__(None, None, None)

    def snapshot(self, account):
        available = account == self.account and self.ready_at is not None and self.healthy
        return dict(source=PORTFOLIO_STREAM_SOURCE, account=account,
                    ready_at=self.ready_at if available else None, completed_at=now_wire(),
                    complete=available, positions=list(self.rows.values()) if available else [])


def held_positions(ib, account):
    subscriber = getattr(ib, 'ati_positions', None)
    if subscriber is None:
        return dict(source=PORTFOLIO_STREAM_SOURCE, account=account, complete=False,
                    completed_at=now_wire(), positions=[])
    return subscriber.snapshot(account)


def working_callbacks(ib, account):
    return dict(source="IB_WORKING_ORDER_CALLBACKS", account=account, orders=[
        dict(order_id=trade.order.orderId, contract=raw_value(trade.contract), order=raw_value(trade.order),
             state=raw_value(trade.orderStatus)) for trade in ib.openTrades()
        if trade.order.account == account and not trade.order.whatIf])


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
