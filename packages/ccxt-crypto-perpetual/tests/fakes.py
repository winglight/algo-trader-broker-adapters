from __future__ import annotations

import asyncio

from datetime import UTC, datetime, timedelta
from typing import Any


def market(symbol: str) -> dict[str, Any]:
    base = symbol.split("/", 1)[0]
    return {
        "id": f"{base}-USDT-SWAP",
        "symbol": symbol,
        "swap": True,
        "future": False,
        "linear": True,
        "inverse": False,
        "settle": "USDT",
        "contractSize": 0.01 if base == "BTC" else 0.1,
        "active": True,
        "info": {
            "instId": f"{base}-USDT-SWAP",
            "ctType": "linear",
            "settleCcy": "USDT",
            "ctVal": "0.01" if base == "BTC" else "0.1",
            "tickSz": "0.1" if base == "BTC" else "0.01",
            "lotSz": "0.01",
            "minSz": "0.01",
        },
    }


class FakeBackend:
    def __init__(self) -> None:
        self.hedged = False
        self.account_level = "2"
        self.margin_mode = "isolated"
        self.leverage = "2"
        self.tick_size = "0.1"
        self.position_contracts = "10"
        self.position_side = "long"
        self.created: list[dict[str, Any]] = []
        self.cancelled: list[tuple[str, str]] = []
        self.closed = False
        self.private_resets = 0
        self.private_frames = {stream: asyncio.Queue() for stream in ("orders", "positions", "balance")}
        self.started_streams: set[str] = set()
        self.order_ack = asyncio.Event()
        self.order_ack.set()

    async def close(self) -> None:
        self.closed = True

    async def load_markets(self) -> dict[str, Any]:
        result = {symbol: market(symbol) for symbol in ("BTC/USDT:USDT", "ETH/USDT:USDT")}
        result["BTC/USDT:USDT"]["info"]["tickSz"] = self.tick_size
        return result

    async def fetch_time(self) -> int:
        return int(datetime.now(UTC).timestamp() * 1000)

    async def fetch_account_config(self) -> dict[str, Any]:
        return {"acctLv": self.account_level, "posMode": "net_mode", "uid": "demo-uid"}

    async def fetch_position_mode(self, symbol: str) -> dict[str, Any]:
        return {"symbol": symbol, "hedged": self.hedged}

    async def fetch_leverage(self, symbol: str) -> dict[str, Any]:
        return {
            "symbol": symbol,
            "marginMode": self.margin_mode,
            "longLeverage": self.leverage,
            "shortLeverage": self.leverage,
        }

    def __getattr__(self, name: str):
        if name in {"fetch_balance", "fetch_positions", "fetch_open_orders", "fetch_closed_orders",
                    "fetch_my_trades", "fetch_funding_history"}:
            raise AssertionError(f"outbound trading-result read attempted: {name}")
        raise AttributeError(name)

    def position_row(self) -> dict[str, Any]:
        return {
            "instId": "BTC-USDT-SWAP", "instType": "SWAP", "posSide": "net",
            "pos": self.position_contracts if self.position_side == "long" else "-" + self.position_contracts,
            "avgPx": "55000", "markPx": "60000", "idxPx": "59990", "liqPx": "30000",
            "lever": "2", "mgnMode": "isolated", "imr": "300", "mmr": "6", "mgnRatio": "0.02",
            "tier": "okx:BTC-USDT-SWAP:tier-1", "upl": "500",
            "uTime": int(datetime.now(UTC).timestamp() * 1000),
        }

    def snapshot(self, stream: str, *, page=1, last=True) -> dict[str, Any]:
        arg = {"channel": stream, "uid": "demo-uid", "instType": "SWAP"}
        if stream == "balance":
            arg = {"channel": "account", "uid": "demo-uid"}
            rows = [{"details": [{"ccy": "USDT", "cashBal": "1000", "eq": "1000", "availEq": "700"}]}]
        else:
            rows = [self.position_row()] if self.position_contracts != "0" else []
        return {"arg": arg, "eventType": "snapshot", "curPage": page, "lastPage": last, "data": rows}

    async def watch_private_frame(self, stream: str):
        if stream not in self.started_streams:
            self.started_streams.add(stream)
            if stream != "orders" and self.private_frames[stream].empty():
                return self.snapshot(stream)
        frame = await self.private_frames[stream].get()
        if isinstance(frame, Exception):
            raise frame
        return frame

    async def wait_order_subscription(self):
        await self.order_ack.wait()

    async def close_private_streams(self):
        self.private_resets += 1
        self.started_streams.clear()
        self.private_frames = {stream: asyncio.Queue() for stream in self.private_frames}

    async def watch_mark_price(self, symbol: str):
        await asyncio.Future()

    async def watch_index_price(self, symbol: str):
        await asyncio.Future()

    async def watch_funding_rate(self, symbol: str):
        await asyncio.Future()

    async def fetch_funding_rate(self, symbol: str) -> dict[str, Any]:
        now = datetime.now(UTC)
        return {
            "symbol": symbol,
            "markPrice": "60000" if symbol.startswith("BTC") else "3000",
            "indexPrice": "59990" if symbol.startswith("BTC") else "2999",
            "fundingRate": "0.0001",
            "fundingTimestamp": int((now + timedelta(hours=8)).timestamp() * 1000),
            "timestamp": int(now.timestamp() * 1000),
        }

    async def fetch_mark_price(self, symbol: str) -> dict[str, Any]:
        now = datetime.now(UTC)
        return {
            "symbol": symbol,
            "markPrice": "60000" if symbol.startswith("BTC") else "3000",
            "timestamp": int(now.timestamp() * 1000),
        }

    async def fetch_index_price(self, symbol: str) -> dict[str, Any]:
        now = datetime.now(UTC)
        return {
            "symbol": symbol,
            "indexPrice": "59990" if symbol.startswith("BTC") else "2999",
            "timestamp": int(now.timestamp() * 1000),
        }

    async def create_order(
        self,
        symbol: str,
        order_type: str,
        side: str,
        amount: str,
        price: str | None,
        params: dict[str, Any],
    ) -> dict[str, Any]:
        self.created.append(
            {
                "symbol": symbol,
                "type": order_type,
                "side": side,
                "amount": amount,
                "price": price,
                "params": params,
            }
        )
        now = int(datetime.now(UTC).timestamp() * 1000)
        return {
            "id": "order-1",
            "clientOrderId": params["clOrdId"],
            "symbol": symbol,
            "amount": amount,
            "filled": "0",
            "status": "open",
            "timestamp": now,
            "info": {"ordId": "order-1", "clOrdId": params["clOrdId"], "uTime": now},
        }

    async def cancel_order(self, order_id: str, symbol: str) -> dict[str, Any]:
        self.cancelled.append((order_id, symbol))
        now = int(datetime.now(UTC).timestamp() * 1000)
        return {
            "id": order_id,
            "symbol": symbol,
            "amount": "1",
            "filled": "0",
            "status": "canceled",
            "timestamp": now,
            "info": {"ordId": order_id, "uTime": now},
        }
