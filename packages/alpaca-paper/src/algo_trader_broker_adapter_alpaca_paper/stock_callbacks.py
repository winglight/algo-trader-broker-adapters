"""A connection-scoped view of received equity events for compatibility reads."""

from collections import OrderedDict
from copy import deepcopy
from dataclasses import replace
from datetime import datetime

from algo_trader_broker_sdk import TradeUpdate


TERMINAL = frozenset({'filled', 'canceled', 'cancelled', 'replaced', 'rejected', 'expired'})
WORKING = frozenset({'accepted', 'pending_new', 'accepted_for_bidding', 'new', 'held', 'partially_filled'})
MAX_ORDERS = 2048
MAX_EXECUTIONS = 4096


class StockCallbacks:
    def __init__(self) -> None:
        self.orders: OrderedDict[str, tuple[str, TradeUpdate]] = OrderedDict()
        self.fills: OrderedDict[str, TradeUpdate] = OrderedDict()

    def accept(self, status: str, update: TradeUpdate) -> None:
        identity = update.adapter_order_id
        if not identity:
            return
        prior = self.orders.get(identity)
        if prior is None or (
            update.event_time is not None
            and (prior[1].event_time is None or update.event_time >= prior[1].event_time)
            and (prior[0] not in TERMINAL or status in TERMINAL)
            and (update.filled or 0) >= (prior[1].filled or 0)
        ):
            snapshot = deepcopy(update)
            if isinstance(snapshot.message, dict):
                snapshot.message.pop('commissionReport', None)
            self.orders[identity] = (status, replace(snapshot, adapter_execution_id=None,
                last_fill_price=None, last_fill_quantity=None, commission=None))
            self.orders.move_to_end(identity)
            if len(self.orders) > MAX_ORDERS:
                self.orders.popitem(last=False)

        execution_id = update.adapter_execution_id
        if execution_id and execution_id not in self.fills:
            self.fills[execution_id] = deepcopy(update)
            if len(self.fills) > MAX_EXECUTIONS:
                self.fills.popitem(last=False)

    def order_updates(self, *, terminal: bool) -> list[TradeUpdate]:
        return [deepcopy(update) for status, update in self.orders.values() if (status in TERMINAL) == terminal]

    def execution_updates(self, since: datetime) -> list[TradeUpdate]:
        return [deepcopy(update) for update in self.fills.values()
                if update.event_time is not None and update.event_time >= since]
