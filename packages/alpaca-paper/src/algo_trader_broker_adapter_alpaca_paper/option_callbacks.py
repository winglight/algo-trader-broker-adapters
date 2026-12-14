"""Current-session option facts carried by authenticated trading updates."""

from collections import OrderedDict
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from hashlib import sha256

from algo_trader_broker_sdk import BrokerContractError
from algo_trader_broker_sdk.options import timestamp

from .options_codec import _time, _uuid
from .stock_callbacks import TERMINAL

SOURCE = 'ALPACA_TRADE_UPDATES'
POSITIONS_INCOMPLETE = 'ALPACA_POSITION_STREAM_INCOMPLETE'
ORDERS_INCOMPLETE = 'ALPACA_ORDER_STREAM_INCOMPLETE'
LIFECYCLE_INCOMPLETE = 'ALPACA_LIFECYCLE_STREAM_UNAVAILABLE'
FEES_INCOMPLETE = 'ALPACA_FEE_STREAM_UNAVAILABLE'
MAX_FACTS = 2048


@dataclass(frozen=True, slots=True)
class PositionObservation:
    asset_id: str
    symbol: str
    contracts: int | None
    as_of: str
    received_at: str
    raw_hash: str


@dataclass(frozen=True, slots=True)
class OrderObservation:
    identity: str
    symbol: str | None
    asset_type: str
    status: str
    as_of: str
    raw_hash: str


def _set_latest(facts, identity, value, *, terminal=False):
    facts[identity] = value
    facts.move_to_end(identity)
    if len(facts) > MAX_FACTS:
        # A limited display cache cannot attest that any other order is flat.
        if terminal:
            key = next((key for key, item in facts.items() if item.status in TERMINAL), None)
            if key is not None:
                del facts[key]
                return
        facts.popitem(last=False)


class OptionCallbacks:
    def __init__(self):
        self.positions: OrderedDict[str, PositionObservation] = OrderedDict()
        self.orders: OrderedDict[str, OrderObservation] = OrderedDict()

    def observe(self, data, raw, received_at):
        if not isinstance(data, dict) or not isinstance(order := data.get('order'), dict):
            return
        if order.get('asset_class') == 'us_option' and order.get('order_class') != 'mleg':
            asset_type, legs = 'us_option', (order,)
        elif order.get('asset_class') in (None, '') and order.get('order_class') == 'mleg':
            native_legs = order.get('legs')
            legs = tuple(leg for leg in native_legs if isinstance(leg, dict) and leg.get('asset_class') == 'us_option') if isinstance(native_legs, list) else ()
            asset_type = 'mleg'
        else:
            return  # A child notification cannot replace its parent status.
        try:
            identity = _uuid(order.get('id'))
            as_of = _time(order.get('updated_at') or data.get('timestamp') or data.get('at'))
            if timestamp(as_of) > timestamp(received_at):
                return
        except (BrokerContractError, ValueError):
            return
        raw_hash = sha256(raw).hexdigest()
        status = order.get('status')
        previous = self.orders.get(identity)
        if (isinstance(status, str) and status and (previous is None or (
                timestamp(as_of) >= timestamp(previous.as_of)
                and (previous.status not in TERMINAL or status in TERMINAL)))):
            symbol = order.get('symbol')
            _set_latest(self.orders, identity, OrderObservation(identity, symbol if isinstance(symbol, str) else None,
                asset_type, status, as_of, raw_hash), terminal=True)
        if data.get('event') not in ('fill', 'partial_fill', 'trade_bust', 'trade_correct'):
            return
        try:
            effective = _time(data.get('timestamp') or data.get('at'))
            if timestamp(effective) > timestamp(received_at):
                return
        except (BrokerContractError, ValueError):
            return
        quantities = data.get('position_qtys')
        for item in legs:
            symbol = item.get('symbol')
            if not isinstance(symbol, str) or not 0 < len(symbol) <= 64:
                continue
            try:
                asset_id = _uuid(item.get('asset_id'))
            except BrokerContractError:
                continue
            raw_qty = (quantities.get(symbol) if isinstance(quantities, dict) else None) if asset_type == 'mleg' else data.get('position_qty')
            contracts = None
            if type(raw_qty) in {str, int, Decimal}:
                try:
                    amount = Decimal(raw_qty)
                    if amount.is_finite() and abs(amount) < 2**53 and amount == amount.to_integral_value():
                        contracts = int(amount)
                except InvalidOperation:
                    pass
            prior = self.positions.get(asset_id)
            if prior is not None:
                if timestamp(effective) < timestamp(prior.as_of) or raw_hash == prior.raw_hash:
                    continue
                if timestamp(effective) == timestamp(prior.as_of) and prior.contracts != contracts:
                    contracts = None
            _set_latest(self.positions, asset_id,
                PositionObservation(asset_id, symbol, contracts, effective, received_at, raw_hash))

    def open_orders(self):
        return tuple(item for item in self.orders.values() if item.status not in TERMINAL)
