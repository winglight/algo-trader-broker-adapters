"""A connection-scoped view of the OKX Spot account and order channels."""

from collections import OrderedDict
from collections.abc import Mapping
from copy import deepcopy
from decimal import Decimal, InvalidOperation

from algo_trader_broker_sdk import BrokerConnectionError

from .mapping import order_status

_WORKING = frozenset({"SUBMITTED", "PARTIALLY_FILLED"})
_MAX_OBSERVATIONS = 4096


class SpotPrivateState:
    def __init__(self, symbols):
        self.symbols = frozenset(symbols)
        self.orders = OrderedDict()
        self.executions = OrderedDict()
        self._balances = {}
        self._snapshot_page = 0
        self._account_uid = None
        self.balance_ready = False

    def accept_balance(self, balance):
        frame = balance.get("info")
        if not isinstance(frame, Mapping) or frame.get("eventType") not in {"snapshot", "event_update"}:
            raise BrokerConnectionError("OKX account callback does not declare its snapshot or update type")
        arg = frame.get("arg")
        if not isinstance(arg, Mapping) or arg.get("channel") != "account" or not arg.get("uid"):
            raise BrokerConnectionError("OKX account callback does not identify its subscription")
        uid = str(arg["uid"])
        if self._account_uid not in {None, uid}:
            raise BrokerConnectionError("OKX account identity changed on an active subscription")
        self._account_uid = uid
        data = frame.get("data")
        if not isinstance(data, list) or not data or any(
            not isinstance(row, Mapping) or not isinstance(row.get("details"), list)
            for row in data
        ):
            raise BrokerConnectionError("OKX account callback account records are incomplete")
        records = [item for row in data for item in row["details"]]
        for item in records:
            if not isinstance(item, Mapping) or not isinstance(item.get("ccy"), str) or not item["ccy"]:
                raise BrokerConnectionError("OKX account callback has no currency identity")
            try:
                liability = Decimal(str(item.get("liab") or "0"))
            except InvalidOperation as exc:
                raise BrokerConnectionError("OKX account callback has an invalid liability") from exc
            if liability != 0:
                raise BrokerConnectionError("OKX Demo Spot account contains a non-zero liability")
        if frame["eventType"] == "snapshot":
            page, last = frame.get("curPage"), frame.get("lastPage")
            if type(page) is not int or page < 1 or type(last) is not bool:
                raise BrokerConnectionError("OKX account snapshot has invalid pagination")
            if page == 1:
                self._snapshot_page = 0
                self._balances.clear()
                self.balance_ready = False
            if self.balance_ready or page != self._snapshot_page + 1:
                raise BrokerConnectionError("OKX account snapshot skipped a page")
            self._snapshot_page = page
            self.balance_ready = last
        elif not self.balance_ready:
            raise BrokerConnectionError("OKX account update arrived before the initial snapshot was complete")
        self._balances.update((item["ccy"].upper(), dict(item)) for item in records)

    def balance(self):
        if not self.balance_ready:
            raise BrokerConnectionError("OKX account snapshot has not arrived on the current connection")
        return {"info": {"data": [{"details": deepcopy(list(self._balances.values()))}]}}

    def accept_order(self, order):
        if order.get("symbol") not in self.symbols:
            return False
        info = order.get("info") if isinstance(order.get("info"), Mapping) else {}
        identity = str(order.get("id") or info.get("ordId") or "").strip()
        if not identity:
            raise BrokerConnectionError("OKX order callback has no native order ID")
        mark = _order_clock(order)
        previous = self.orders.get(identity)
        if previous is not None and (
            (order_status(previous) not in _WORKING and order_status(order) in _WORKING)
            or (_order_clock(previous) > mark > 0)
            or previous == order
        ):
            return False
        self._remember(self.orders, identity, order)
        return True

    def accept_execution(self, trade):
        if trade.get("symbol") not in self.symbols:
            return False
        info = trade.get("info") if isinstance(trade.get("info"), Mapping) else {}
        identity = (trade["symbol"], str(trade.get("id") or info.get("tradeId") or "").strip())
        if not identity[1]:
            raise BrokerConnectionError("OKX execution callback has no native trade ID")
        if self.executions.get(identity) == trade:
            return False
        self._remember(self.executions, identity, trade)
        return True

    def order_rows(self, *, working):
        return [deepcopy(order) for order in self.orders.values()
                if (order_status(order) in _WORKING) == working]

    @staticmethod
    def _remember(rows, identity, payload):
        rows[identity] = deepcopy(payload)
        rows.move_to_end(identity)
        if len(rows) > _MAX_OBSERVATIONS:
            rows.popitem(last=False)


def _order_clock(order):
    info = order.get("info") if isinstance(order.get("info"), Mapping) else {}
    try:
        return int(info.get("uTime") or order.get("lastUpdateTimestamp") or order.get("timestamp") or 0)
    except (ValueError, TypeError):
        return 0
