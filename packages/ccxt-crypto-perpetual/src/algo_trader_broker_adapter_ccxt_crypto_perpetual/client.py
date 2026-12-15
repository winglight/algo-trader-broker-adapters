"""CCXT/CCXT Pro transport for OKX linear swaps."""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections import deque
from collections.abc import Mapping
from typing import Any

from algo_trader_broker_sdk import BrokerConnectionError, BrokerError, BrokerOrderError

from .candles import ConfirmedCandles, use_utc_candle_channels
from .connection_mode import configure_okx_connection, verify_okx_connection
from .quantizer import NATIVE_SWAPS
from .settings import CCXTCryptoPerpetualSettings

LOGGER = logging.getLogger(__name__)
_PROVIDER_CODE = re.compile(r'"(?:sCode|code)"\s*:\s*"([^"\\]+)"')
_PROVIDER_MESSAGE = re.compile(r'"(?:sMsg|msg)"\s*:\s*"([^"\\]+)"')


_PRIVATE_CHANNELS = {"orders": "orders", "positions": "positions", "balance": "account"}
_MAX_PRIVATE_FRAMES = 512


class OKXDemoPerpetualClient:
    def __init__(self, settings: CCXTCryptoPerpetualSettings) -> None:
        try:
            import ccxt.async_support as ccxtasync
            import ccxt.pro as ccxtpro
        except ImportError as exc:  # pragma: no cover - packaging boundary
            raise RuntimeError("ccxt==4.5.56 with CCXT Pro is required") from exc
        self._settings = settings
        config = {
            "apiKey": settings.api_key,
            "secret": settings.secret,
            "password": settings.passphrase,
            "enableRateLimit": True,
            "timeout": settings.request_timeout_ms,
            "options": {
                "defaultType": "swap",
                "fetchMarkets": {"types": ["spot", "swap"]},
                "adjustForTimeDifference": True,
            },
        }
        class RestExchange(ConfirmedCandles, ccxtasync.okx):
            pass

        self._exchange = RestExchange(config)

        class PublicExchange(ConfirmedCandles, ccxtpro.okx):
            async def watch_native_index(self, index_id):
                channel = "index-tickers"
                key = f"native-index:{index_id}"
                request = {"op": "subscribe", "args": [{"channel": channel, "instId": index_id}]}
                return await self.watch(self.get_url(channel, "public"), key, request, key)

            def handle_ticker(self, client, message):
                arg = message.get("arg") or {}
                if arg.get("channel") != "index-tickers":
                    return super().handle_ticker(client, message)
                for row in message.get("data") or []:
                    if row.get("instId") == arg.get("instId") and row.get("idxPx"):
                        client.resolve({"indexPrice": row["idxPx"], "timestamp": row.get("ts")},
                                       f"native-index:{row['instId']}")

        self._public_ws_exchange = PublicExchange(config)
        use_utc_candle_channels(self._public_ws_exchange)
        self._private_frames = {stream: deque() for stream in _PRIVATE_CHANNELS}
        self._private_overflow: set[str] = set()
        self._orders_subscribed = asyncio.Event()
        owner = self

        class PrivateExchange(ccxtpro.okx):
            async def watch_private_frame(self, stream):
                channel = _PRIVATE_CHANNELS[stream]
                await self.authenticate({})
                args = {"channel": channel}
                if channel != "account":
                    args["instType"] = "SWAP"
                request = {"op": "subscribe", "args": [args]}
                return await self.watch(self.get_url(channel, "private"), channel, request, channel)

            def handle_subscription_status(self, client, message):
                arg = message.get("arg") or {}
                if (owner._private_ws_exchanges["orders"] is self
                        and arg.get("channel") == "orders" and arg.get("instType") == "SWAP"):
                    owner._orders_subscribed.set()
                return super().handle_subscription_status(client, message)

            def handle_orders(self, client, message):
                self._accept_private_frame(client, "orders", message)

            def handle_positions(self, client, message):
                self._accept_private_frame(client, "positions", message)

            def handle_balance(self, client, message):
                self._accept_private_frame(client, "balance", message)

            def _accept_private_frame(self, client, stream, message):
                if owner._private_ws_exchanges[stream] is not self:
                    return
                queue = owner._private_frames[stream]
                if len(queue) >= _MAX_PRIVATE_FRAMES:
                    owner._private_overflow.add(stream)
                else:
                    queue.append(message)
                client.resolve(True, _PRIVATE_CHANNELS[stream])

        self._private_factory = lambda: PrivateExchange(config)
        self._private_ws_exchanges = {stream: self._private_factory() for stream in _PRIVATE_CHANNELS}
        configure_okx_connection(self._exchange, sandbox=settings.sandbox, websocket=False)
        for websocket in (self._public_ws_exchange, *self._private_ws_exchanges.values()):
            configure_okx_connection(websocket, sandbox=settings.sandbox, websocket=True)
        self._semaphore = asyncio.Semaphore(4)
        boundaries = (
            "public",
            "private_orders",
            "private_positions",
            "private_balance",
        )
        self._websocket_reset_locks = {boundary: asyncio.Lock() for boundary in boundaries}
        self._websocket_generations = {boundary: 0 for boundary in boundaries}
        if self._public_ws_exchange.has.get("watchMarkPrice") is not True:
            raise RuntimeError("ccxt==4.5.56 lacks OKX mark-price WebSocket support")

    async def close(self) -> None:
        await asyncio.gather(
            self._exchange.close(),
            self._public_ws_exchange.close(),
            *(websocket.close() for websocket in self._private_ws_exchanges.values()),
            return_exceptions=True,
        )

    async def load_markets(self) -> dict[str, Any]:
        available = await self._read("fetch_markets")
        requested = self._settings.allowed_symbols
        allowed_ids = {NATIVE_SWAPS[symbol] for symbol in requested}
        index_ids = {symbol.split(":", 1)[0].replace("/", "-") for symbol in requested}
        selected = [market for market in available if str(market.get("id") or "") in allowed_ids | index_ids]
        if "BTC/USD:USDC" in requested:
            config = await self.fetch_account_config()
            if config.get("settleCcy") != "USDC":
                raise BrokerConnectionError("OKX USD-margined contracts are not configured to settle in USDC")
            selected = [
                {**market, "symbol": "BTC/USD:USDC", "settle": "USDC", "settleId": "USDC"}
                if market["id"] == "BTC-USD_UM-SWAP" else market
                for market in selected
            ]
        markets = self._exchange.set_markets(selected)
        websockets = {
            item
            for item in (
                getattr(self, "_public_ws_exchange", None),
                *getattr(self, "_private_ws_exchanges", {}).values(),
                getattr(self, "_ws_exchange", None),
            )
            if item is not None
        }
        for websocket in websockets:
            websocket.set_markets(selected)
        return {
            symbol: markets[symbol]
            for symbol in requested
            if symbol in markets
        }

    async def fetch_time(self) -> int:
        remote_time, _, _ = await self.fetch_time_sample()
        return remote_time

    async def fetch_account_config(self) -> dict[str, Any]:
        payload = await self._read("private_get_account_config")
        rows = payload.get("data") if isinstance(payload, Mapping) else None
        if not isinstance(rows, list) or not rows or not isinstance(rows[0], Mapping):
            raise BrokerConnectionError("OKX account configuration response is invalid")
        return dict(rows[0])

    async def fetch_time_sample(self) -> tuple[int, int, int]:
        """Return server time with the successful request's local RTT bounds."""

        for attempt in range(3):
            started_at_ms = time.time_ns() // 1_000_000
            try:
                remote_time = int(await self._call("fetch_time"))
                completed_at_ms = time.time_ns() // 1_000_000
                return remote_time, started_at_ms, completed_at_ms
            except Exception as exc:
                if not self._is_transient(exc) or attempt == 2:
                    raise
                LOGGER.warning(
                    "OKX Demo perpetual read request will be retried",
                    extra={
                        "event": "broker.crypto.perpetual_read_retry",
                        "broker.adapter_id": "ccxt_crypto",
                        "broker.operation": "fetch_time",
                        "broker.retry_attempt": attempt + 1,
                        "broker.error_type": self._error_type(exc),
                    },
                )
                await asyncio.sleep(float(2**attempt))
        raise AssertionError("unreachable")

    async def fetch_position_mode(self, symbol: str) -> dict[str, Any]:
        return dict(await self._read("fetch_position_mode", symbol))

    async def fetch_leverage(self, symbol: str) -> dict[str, Any]:
        return dict(
            await self._read(
                "fetch_leverage",
                symbol,
                {"marginMode": "isolated"},
            )
        )

    async def fetch_funding_rate(self, symbol: str) -> dict[str, Any]:
        return dict(await self._read("fetch_funding_rate", symbol))

    async def fetch_funding_bills(self, native_symbol: str, subtype: str) -> list[Mapping[str, Any]]:
        # The OKX account-bills endpoint returns the most recent seven days.
        requested = {"instType": "SWAP", "instId": native_symbol, "subType": subtype, "limit": "100"}
        result = []
        for _ in range(10):
            response = await self._read("private_get_account_bills", requested)
            page = response.get("data") if isinstance(response, Mapping) and response.get("code") == "0" else None
            if not isinstance(page, list) or any(not isinstance(row, Mapping) or not row.get("billId") for row in page):
                raise BrokerConnectionError("OKX funding bill response is incomplete")
            result.extend(page)
            if len(page) < 100:
                return result
            cursor = page[-1]["billId"]
            if requested.get("after") == cursor:
                raise BrokerConnectionError("OKX funding bill pagination did not advance")
            requested = {**requested, "after": cursor}
        raise BrokerConnectionError("OKX funding bill coverage exceeds the read budget")

    async def fetch_mark_price(self, symbol: str) -> dict[str, Any]:
        return dict(await self._read("fetch_mark_price", symbol))

    async def fetch_ticker(self, symbol: str) -> dict[str, Any]:
        return dict(await self._read("fetch_ticker", symbol))

    async def fetch_index_price(self, symbol: str) -> dict[str, Any]:
        index_instrument_id = symbol.split(":", 1)[0].replace("/", "-")
        response = await self._read(
            "public_get_market_index_tickers",
            {"instId": index_instrument_id},
        )
        data = response.get("data") if isinstance(response, Mapping) else None
        row = data[0] if isinstance(data, list) and data else None
        if not isinstance(row, Mapping) or not row.get("idxPx"):
            raise BrokerConnectionError("OKX index-price response is incomplete")
        return {
            "symbol": symbol,
            "indexPrice": row["idxPx"],
            "timestamp": row.get("ts"),
        }

    async def fetch_ohlcv(
        self,
        symbol: str,
        timeframe: str,
        *,
        since: int | None = None,
        limit: int | None = None,
    ) -> list[list[Any]]:
        return list(await self._read("fetch_ohlcv", symbol, timeframe, since, limit))

    async def watch_ohlcv(self, symbol: str, timeframe: str) -> list[list[Any]]:
        return list(await self._watch("watch_ohlcv", symbol, timeframe))

    async def watch_ticker(self, symbol: str) -> Mapping[str, Any]:
        return dict(await self._watch("watch_ticker", symbol))

    async def watch_private_frame(self, stream: str) -> Mapping[str, Any]:
        queue = self._private_frames[stream]
        if not queue:
            await self._watch("watch_private_frame", stream, boundary=f"private_{stream}")
        if stream in self._private_overflow or not queue:
            raise BrokerConnectionError(f"OKX perpetual {stream} callback delivery is incomplete")
        return queue.popleft()

    async def wait_order_subscription(self) -> None:
        await self._orders_subscribed.wait()

    async def close_private_streams(self) -> None:
        self._orders_subscribed.clear()
        self._private_overflow.clear()
        retired, self._private_ws_exchanges = self._private_ws_exchanges, {}
        for stream, queue in self._private_frames.items():
            queue.clear()
            websocket = self._private_factory()
            configure_okx_connection(websocket, sandbox=self._settings.sandbox, websocket=True)
            self._private_ws_exchanges[stream] = websocket
            self._websocket_generations[f"private_{stream}"] += 1
        await asyncio.gather(*(websocket.close() for websocket in retired.values()))

    async def watch_funding_rate(self, symbol: str) -> dict[str, Any]:
        return dict(await self._watch("watch_funding_rate", symbol))

    async def watch_mark_price(self, symbol: str) -> dict[str, Any]:
        return dict(await self._watch("watch_mark_price", symbol))

    async def watch_index_price(self, symbol: str) -> dict[str, Any]:
        # OKX index-tickers uses the index instrument id (BTC-USDT), not the
        # swap instrument id (BTC-USDT-SWAP). CCXT derives that id from the
        # Spot-shaped unified symbol while still parsing an index ticker.
        index_symbol = symbol.split(":", 1)[0]
        # The index can exist without any spot order book in this region.
        public = getattr(self, "_public_ws_exchange", None)
        if public is not None:
            return dict(await self._watch("watch_native_index", index_symbol.replace("/", "-")))
        return dict(
            await self._watch(
                "watch_mark_price",
                index_symbol,
                {"channel": "index-tickers"},
            )
        )

    async def create_order(
        self,
        symbol: str,
        order_type: str,
        side: str,
        amount: str,
        price: str | None,
        params: dict[str, Any],
    ) -> dict[str, Any]:
        return dict(
            await self._call(
                "create_order",
                symbol,
                order_type,
                side,
                amount,
                price,
                params,
            )
        )

    async def cancel_order(self, order_id: str, symbol: str) -> dict[str, Any]:
        return dict(await self._call("cancel_order", order_id, symbol))

    async def read_order_snapshot(self, symbol: str, native_instrument: str, client_order_id: str):
        from .order_snapshot import read_order_snapshot

        return await read_order_snapshot(self._read, symbol, native_instrument, client_order_id)

    async def _call(self, method: str, *args: Any) -> Any:
        async with self._semaphore:
            if method in {"create_order", "cancel_order"}:
                verify_okx_connection(self._exchange, sandbox=self._settings.sandbox, websocket=False)
            try:
                return await getattr(self._exchange, method)(*args)
            except BrokerError:
                raise
            except Exception as exc:
                if method in {"create_order", "cancel_order"} and not self._is_transient(exc):
                    provider_details = self._provider_rejection_details(exc)
                    LOGGER.warning(
                        "OKX perpetual mutation was rejected",
                        extra={
                            "event": "broker.crypto.perpetual_mutation_rejected",
                            "broker.adapter_id": "ccxt_crypto",
                            "broker.operation": method,
                            "broker.error_type": type(exc).__name__,
                            **provider_details,
                        },
                    )
                    raise BrokerOrderError(
                        f"OKX perpetual rejected {method}",
                        code="provider_order_error",
                        details={
                            "operation": method,
                            "error_type": type(exc).__name__,
                            "outcome_unknown": False,
                            **provider_details,
                        },
                    ) from exc
                raise BrokerConnectionError(
                    f"OKX Demo perpetual {method} request failed",
                    details={"operation": method, "error_type": type(exc).__name__},
                ) from exc

    @staticmethod
    def _provider_rejection_details(exc: Exception) -> dict[str, str]:
        rendered = str(exc)
        codes = _PROVIDER_CODE.findall(rendered)
        messages = _PROVIDER_MESSAGE.findall(rendered)
        nonzero = next((value for value in reversed(codes) if value != "0"), None)
        details: dict[str, str] = {}
        if nonzero or codes:
            details["broker.provider_code"] = nonzero or codes[0]
        if messages:
            details["broker.provider_message"] = messages[-1][:240]
        return details

    async def _read(self, method: str, *args: Any) -> Any:
        """Bounded retries for idempotent reads; never used by mutations."""

        for attempt in range(3):
            try:
                return await self._call(method, *args)
            except Exception as exc:
                if not self._is_transient(exc) or attempt == 2:
                    raise
                LOGGER.warning(
                    "OKX Demo perpetual read request will be retried",
                    extra={
                        "event": "broker.crypto.perpetual_read_retry",
                        "broker.adapter_id": "ccxt_crypto",
                        "broker.operation": method,
                        "broker.retry_attempt": attempt + 1,
                        "broker.error_type": self._error_type(exc),
                    },
                )
                await asyncio.sleep(float(2**attempt))
        raise AssertionError("unreachable")

    async def _watch(self, method: str, *args: Any, boundary: str = "public") -> Any:
        websocket = self._websocket_exchange(boundary)
        generations = getattr(self, "_websocket_generations", {boundary: 0})
        generation = generations[boundary]
        try:
            return await getattr(websocket, method)(*args)
        except BrokerError:
            raise
        except Exception as exc:
            reset = False
            current_generation = getattr(self, "_websocket_generations", {boundary: generation})[
                boundary
            ]
            generation_advanced = current_generation != generation
            transient = generation_advanced or self._is_transient(exc)
            if transient and not generation_advanced and hasattr(self, "_websocket_reset_locks"):
                reset = await self._reset_websocket(
                    failed_generation=generation,
                    boundary=boundary,
                    operation=method,
                    error=exc,
                )
            raise BrokerConnectionError(
                f"OKX Demo perpetual {method} websocket failed",
                details={
                    "operation": method,
                    "error_type": type(exc).__name__,
                    "websocketBoundary": boundary,
                    "websocketGeneration": generation,
                    "websocketResetHandled": transient,
                    "resetPerformed": reset,
                    "nextWebsocketGeneration": getattr(
                        self, "_websocket_generations", {boundary: generation}
                    )[boundary],
                },
            ) from exc

    def _websocket_exchange(self, boundary: str) -> Any:
        if boundary.startswith("private_"):
            exchanges = getattr(self, "_private_ws_exchanges", None)
            if exchanges is not None:
                return exchanges[boundary.removeprefix("private_")]
        exchange = getattr(self, f"_{boundary}_ws_exchange", None)
        if exchange is not None:
            return exchange
        return getattr(self, "_ws_exchange", self._exchange)

    async def _reset_websocket(
        self,
        *,
        failed_generation: int,
        boundary: str,
        operation: str,
        error: Exception,
    ) -> bool:
        async with self._websocket_reset_locks[boundary]:
            if failed_generation != self._websocket_generations[boundary]:
                return False
            # CCXT Pro owns reconnect after a failed watch. Explicitly closing
            # here rejects its already-failed internal futures again and leaks
            # noisy unhandled Future exceptions into the Runner event loop.
            self._websocket_generations[boundary] += 1
            LOGGER.warning(
                "OKX Demo perpetual websocket subscription will retry after transient failure",
                extra={
                    "event": "broker.crypto.perpetual_websocket_retry",
                    "broker.adapter_id": "ccxt_crypto",
                    "broker.operation": operation,
                    "broker.websocket_boundary": boundary,
                    "broker.error_type": type(error).__name__,
                    "broker.websocket_generation": self._websocket_generations[boundary],
                },
            )
            return True

    @staticmethod
    def _error_type(exc: Exception) -> str:
        details = getattr(exc, "details", None)
        if isinstance(details, Mapping):
            value = str(details.get("error_type") or "").strip()
            if value:
                return value
        return type(exc).__name__

    @classmethod
    def _is_transient(cls, exc: Exception) -> bool:
        current: BaseException | None = exc
        evidence: list[str] = [cls._error_type(exc).lower()]
        visited: set[int] = set()
        while current is not None and id(current) not in visited:
            visited.add(id(current))
            evidence.append(f"{type(current).__name__} {current}".lower())
            current = current.__cause__ or current.__context__
        rendered = " ".join(evidence)
        return any(
            token in rendered
            for token in (
                "timeout",
                "network",
                "unavailable",
                "disconnect",
                "closedbyuser",
                "closed by user",
                "connection is closed",
                "1006",
                "ratelimit",
                "50011",
            )
        )
