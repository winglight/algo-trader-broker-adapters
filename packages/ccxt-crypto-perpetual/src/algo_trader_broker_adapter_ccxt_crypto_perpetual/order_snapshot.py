"""Read an existing OKX order and its complete native execution set."""

from decimal import Decimal, InvalidOperation
import re

from algo_trader_broker_sdk import BrokerConnectionError


async def read_order_snapshot(read, symbol, native_instrument, client_order_id):
    if not re.fullmatch(r"[A-Za-z0-9]{1,32}", client_order_id):
        raise BrokerConnectionError("Retained OKX client order ID is invalid")
    order = await read("fetch_order", client_order_id, symbol, {"clientOrderId": client_order_id})
    native = order.get("info") or {}
    broker_id = native.get("ordId")
    if (not broker_id or native.get("instId") != native_instrument or native.get("clOrdId") != client_order_id
            or not native.get("uTime") or native.get("side") not in {"buy", "sell"}
            or native.get("state") not in {"live", "partially_filled", "filled", "canceled"}):
        raise BrokerConnectionError("OKX order snapshot lacks the retained order identity")

    trades = []
    try:
        filled = Decimal(native["accFillSz"])
        if not filled.is_finite() or filled < 0:
            raise InvalidOperation
        observed = Decimal(0)
        trade_ids = set()
        cursor = None
        while observed < filled:
            args = ("fetch_order_trades", broker_id, symbol, None, 100)
            page = await read(*args) if cursor is None else await read(*args, {"after": str(cursor)})
            for trade in page:
                row = trade.get("info") or {}
                trade_id = row.get("tradeId")
                amount = Decimal(row["fillSz"])
                price = Decimal(row["fillPx"])
                fee = Decimal(row["fee"])
                if (row.get("ordId") != broker_id or row.get("instId") != native_instrument
                        or not trade_id or trade_id in trade_ids or not row.get("feeCcy")
                        or not (row.get("fillTime") or row.get("ts")) or row.get("side") != native["side"]
                        or not amount.is_finite() or amount <= 0 or not price.is_finite() or price <= 0
                        or not fee.is_finite()):
                    raise InvalidOperation
                trade_ids.add(trade_id)
                observed += amount
            trades.extend(page)
            if observed >= filled:
                break
            if len(page) < 100:
                raise InvalidOperation
            next_cursor = min(int(trade["info"]["billId"]) for trade in page)
            if cursor is not None and next_cursor >= cursor:
                raise InvalidOperation
            cursor = next_cursor
        if observed != filled:
            raise InvalidOperation
    except (KeyError, TypeError, ValueError, InvalidOperation) as exc:
        raise BrokerConnectionError("OKX order snapshot has incomplete native executions") from exc
    return order, trades
