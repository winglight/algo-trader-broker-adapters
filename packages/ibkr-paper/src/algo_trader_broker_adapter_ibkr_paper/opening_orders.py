"""Explicit US stock opening orders. Runner checks capability. Risk owns authorization."""

from math import isfinite
import re

from algo_trader_broker_sdk.submission_gate import SubmissionGate
from ib_async.util import UNSET_DOUBLE

from .exceptions import IBOrderError
from .settings import native_account_is_exact


OPENING_TRANSPORT = {"MOO": ("MKT", "OPG"), "LOO": ("LMT", "OPG")}


def _reject(message):
    raise IBOrderError(message, code="ib_opening_order_invalid")


def is_opening(order_type, tif):
    # Do not let a non-canonical alias evade the Runner's OPG authorization path.
    reserved = ("MOO", "LOO", "OPG")
    if str(order_type).strip().upper() in reserved or str(tif).strip().upper() in reserved:
        if (order_type, tif) not in OPENING_TRANSPORT.values():
            _reject("Opening orders require MKT or LMT with explicit OPG")
        return True
    return False


def reject_nonstock_opening(order_type, tif):
    if is_opening(order_type, tif):
        _reject("OPG is supported only for stocks")


def require_gate(gate):
    if type(gate) is not SubmissionGate:
        _reject("OPG requires a guarded native submission")


def validate_stock(request):
    """Validate before defaults, numeric conversions or the IB encoder can drop fields."""
    if not is_opening(request.order_type, request.tif):
        return
    if request.exchange != "SMART" or request.currency != "USD":
        _reject("OPG requires SMART routing and USD")
    if not isinstance(request.symbol, str) or not re.fullmatch(
        r"[A-Z][A-Z0-9]{0,8}(?:[.-][A-Z])?", request.symbol
    ):
        _reject("OPG needs an exact stock symbol")
    if request.order_id is not None or request.stop_price is not None:
        _reject("OPG is limited to new orders without stops")
    if any(
        value is not None and value is not False
        for value in (request.outside_rth, request.include_early, request.conditions_include_early)
    ):
        _reject("OPG cannot enable extended hours")
    if request.side not in ("BUY", "SELL"):
        _reject("Invalid OPG direction")
    q = request.quantity
    if type(q) not in (int, float) or not 0 < q < 2**53 or q != int(q):
        _reject("OPG requires a positive, exact whole-share quantity")
    price = request.limit_price
    if request.order_type == "MKT":
        if price is not None:
            _reject("MOO cannot carry a limit price")
    elif type(price) not in (int, float) or not 0 < price < UNSET_DOUBLE or not isfinite(price):
        _reject("LOO requires a finite positive limit price")
    ref = request.client_order_id
    if not native_account_is_exact(request.account) or not (
        isinstance(ref, str) and ref and ref.isprintable() and ref == ref.strip()
    ):
        _reject("OPG needs an explicit account and client order reference")


def check_submission(ib, contract, order, opening):
    if not opening:
        # A new request can also name a working order directly. Block edits
        # of known opening instructions even if the incoming TIF says DAY.
        if contract.secType == "STK" and order.orderId:
            for trade in ib.openTrades():
                if trade.order.orderId == order.orderId and is_opening(
                    trade.order.orderType, getattr(trade.order, "tif", None)
                ):
                    _reject("Cannot amend a working opening order")
        return

    # ib_async queues throttled messages. Do not let an OPG leave the socket
    # later than the authorization check or on a changed managed account.
    from .options_orders import transport_ready

    if list(ib.managedAccounts()) != [order.account] or not transport_ready(ib.client):
        _reject("Opening session changed or transport is busy")
