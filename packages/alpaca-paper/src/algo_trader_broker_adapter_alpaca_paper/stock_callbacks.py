"""A connection-scoped view of received equity events for compatibility reads."""

from collections import OrderedDict
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import datetime
from decimal import Decimal, InvalidOperation
from uuid import UUID

from algo_trader_broker_sdk import TradeUpdate


TERMINAL = frozenset({'filled', 'canceled', 'cancelled', 'replaced', 'rejected', 'expired'})
WORKING = frozenset({'accepted', 'pending_new', 'accepted_for_bidding', 'new', 'held', 'partially_filled'})
MAX_ORDERS = 2048
MAX_EXECUTIONS = 4096
MAX_POSITIONS = 2048
MAX_POSITION_FRAME_BYTES = 65536


@dataclass(frozen=True, slots=True)
class StockPositionCallback:
    asset_id: str
    quantity: Decimal
    observed_at: datetime
    received_at: datetime
    raw: bytes


class StockCallbacks:
    def __init__(self) -> None:
        self.orders: OrderedDict[str, tuple[str, TradeUpdate]] = OrderedDict()
        self.fills: OrderedDict[str, TradeUpdate] = OrderedDict()
        self.positions: OrderedDict[str, tuple[datetime | None, Decimal | None]] = OrderedDict()
        self.position_evidence: dict[str, StockPositionCallback] = {}

    def accept_position(self, symbol: str, observed_at: datetime | None, native_quantity: object, *,
                        asset_id: str | None = None, received_at: datetime | None = None,
                        raw: bytes | None = None) -> None:
        if not symbol:
            return
        quantity = None
        if observed_at is not None and isinstance(native_quantity, (int, float, str, Decimal)) and not isinstance(native_quantity, bool):
            try:
                parsed = Decimal(str(native_quantity))
                if parsed.is_finite() and abs(parsed) <= Decimal("1e15"):
                    quantity = parsed
            except InvalidOperation:
                pass
        prior_at, prior_quantity = self.positions.get(symbol, (None, None))
        if prior_at is not None and observed_at is not None:
            if observed_at < prior_at:
                return
            prior = self.position_evidence.get(symbol)
            if observed_at == prior_at and (quantity != prior_quantity or (
                prior is not None and asset_id is not None and prior.asset_id != asset_id
            )):
                quantity = None
        self.positions[symbol] = (observed_at or prior_at, quantity)
        self.positions.move_to_end(symbol)
        self.position_evidence.pop(symbol, None)
        if (quantity is not None and observed_at is not None and received_at is not None
                and observed_at <= received_at and raw and len(raw) <= MAX_POSITION_FRAME_BYTES):
            try:
                native_id = str(UUID(asset_id or ""))
            except ValueError:
                pass
            else:
                self.position_evidence[symbol] = StockPositionCallback(
                    native_id, quantity, observed_at, received_at, raw
                )
        if len(self.positions) > MAX_POSITIONS:
            removed, _ = self.positions.popitem(last=False)
            self.position_evidence.pop(removed, None)

    def position_quantity(self, symbol: str) -> Decimal | None:
        fact = self.positions.get(symbol)
        return None if fact is None else fact[1]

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
