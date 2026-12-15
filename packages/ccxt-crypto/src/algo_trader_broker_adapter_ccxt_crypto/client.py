"""CCXT Pro transport for separate OKX Demo and production connections."""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlparse

from algo_trader_broker_sdk import BrokerConnectionError, BrokerContractError, BrokerError

from algo_trader_broker_adapter_ccxt_crypto_perpetual.candles import ConfirmedCandles, use_utc_candle_channels
from algo_trader_broker_adapter_ccxt_crypto_perpetual.connection_mode import (
    configure_okx_connection, verify_okx_connection,
)
from .settings import CCXTCryptoSettings

_REST_HOSTS = {"www.okx.com", "openapi.okx.com"}
_DEMO_WS_HOST = "wspap.okx.com"
_PRODUCTION_WS_HOST = "ws.okx.com"
LOGGER = logging.getLogger(__name__)
_MAX_ACCOUNT_FRAMES = 512


def _exchange_config(settings: CCXTCryptoSettings) -> dict[str, Any]:
    return {
        "enableRateLimit": True,
        "timeout": settings.request_timeout_ms,
        "options": {
            "defaultType": "spot",
            "fetchMarkets": {"types": ["spot"]},
            "adjustForTimeDifference": True,
        },
        **(
            {
                "apiKey": settings.api_key,
                "secret": settings.secret,
                "password": settings.passphrase,
            }
            if settings.api_key
            else {}
        ),
    }


def _hosts(value: Any, *, hostname: str = "") -> set[str]:
    result: set[str] = set()
    if isinstance(value, Mapping):
        for item in value.values():
            result.update(_hosts(item, hostname=hostname))
    elif isinstance(value, (list, tuple, set)):
        for item in value:
            result.update(_hosts(item, hostname=hostname))
    elif isinstance(value, str) and "://" in value:
        resolved = value.replace("{hostname}", hostname) if hostname else value
        host = (urlparse(resolved).hostname or "").lower()
        if host:
            result.add(host)
    return result


class OKXDemoClient:
    """Own isolated REST/WS exchanges and apply sandbox guards before I/O."""

    def __init__(
        self,
        settings: CCXTCryptoSettings,
        *,
        exchange: Any | None = None,
        ws_exchange: Any | None = None,
        bar_ws_exchange: Any | None = None,
        private_ws_exchange: Any | None = None,
    ) -> None:
        self.settings = settings
        self._semaphore = asyncio.Semaphore(settings.rest_max_concurrency)
        self._spot_orders_subscribed = asyncio.Event()
        self._account_frames = deque()
        self._account_frame_overflow = False
        self._captures_private_frames = exchange is None
        self._private_exchange_factory = None
        if exchange is None:
            try:
                import ccxt.async_support as ccxtasync
                import ccxt.pro as ccxtpro
            except ImportError as exc:  # pragma: no cover - installation failure path
                raise BrokerConnectionError("ccxt async/pro is not installed") from exc
            class RestExchange(ConfirmedCandles, ccxtasync.okx):
                pass

            class CandleExchange(ConfirmedCandles, ccxtpro.okx):
                pass

            exchange = RestExchange(_exchange_config(settings))
            ws_exchange = ccxtpro.okx(_exchange_config(settings))
            bar_ws_exchange = CandleExchange(_exchange_config(settings))
            use_utc_candle_channels(bar_ws_exchange)
            owner = self

            class SpotPrivateExchange(ccxtpro.okx):
                def handle_subscription_status(self, client, message):
                    # The order channel has no initial snapshot. The subscription
                    # receipt proves delivery is enabled for the Spot scope.
                    arg = message.get("arg") or {}
                    if (owner.private_ws_exchange is self and arg.get("channel") == "orders"
                            and arg.get("instType") == "SPOT"):
                        owner._spot_orders_subscribed.set()
                    return super().handle_subscription_status(client, message)

                def handle_balance(self, client, message):
                    # Preserve every native page before CCXT merges the last
                    # frame into its accumulated balance projection.
                    if owner.private_ws_exchange is self:
                        if len(owner._account_frames) >= _MAX_ACCOUNT_FRAMES:
                            owner._account_frame_overflow = True
                        else:
                            owner._account_frames.append(message)
                    return super().handle_balance(client, message)

            self._private_exchange_factory = lambda: SpotPrivateExchange({
                **_exchange_config(settings), "newUpdates": True,
            })
            private_ws_exchange = self._private_exchange_factory()
        elif ws_exchange is None:
            # Preserve the narrow fake-injection contract used by unit tests and
            # downstream adapters. Production always constructs isolated clients.
            ws_exchange = exchange
        bar_ws_exchange = bar_ws_exchange or ws_exchange
        private_ws_exchange = private_ws_exchange or ws_exchange
        self.exchange = exchange
        self.ws_exchange = ws_exchange
        self.bar_ws_exchange = bar_ws_exchange
        self.private_ws_exchange = private_ws_exchange
        self._websocket_reset_locks = {
            boundary: asyncio.Lock() for boundary in ("public", "bar", "private")
        }
        self._websocket_generations = {
            boundary: 0 for boundary in ("public", "bar", "private")
        }
        configure_okx_connection(self.exchange, sandbox=settings.sandbox, websocket=False)
        for websocket in self._unique_websocket_exchanges():
            if websocket is not self.exchange:
                configure_okx_connection(websocket, sandbox=settings.sandbox, websocket=True)
            else:
                verify_okx_connection(websocket, sandbox=settings.sandbox, websocket=True)
        LOGGER.info(
            "OKX connection mode and endpoints verified",
            extra={
                "event": "broker.crypto.sandbox_host_verified",
                "broker.adapter_id": "ccxt_crypto",
                "broker.exchange_id": "okx",
                "broker.environment": "LIVE" if settings.live else "PAPER",
            },
        )

    def _websocket_exchanges(self) -> dict[str, Any]:
        return {
            "public": self.ws_exchange,
            "bar": self.bar_ws_exchange,
            "private": self.private_ws_exchange,
        }

    def _unique_websocket_exchanges(self) -> tuple[Any, ...]:
        unique: list[Any] = []
        for exchange in self._websocket_exchanges().values():
            if all(exchange is not item for item in unique):
                unique.append(exchange)
        return tuple(unique)

    async def _call(self, method: str, *args: Any, **kwargs: Any) -> Any:
        async with self._semaphore:
            if method in {"create_order", "cancel_order"}:
                verify_okx_connection(self.exchange, sandbox=self.settings.sandbox, websocket=False)
            try:
                return await getattr(self.exchange, method)(*args, **kwargs)
            except BrokerError:
                raise
            except Exception as exc:
                raise BrokerConnectionError(
                    f"OKX Demo {method} request failed",
                    details={"operation": method, "error_type": type(exc).__name__},
                ) from exc

    async def _read(self, method: str, *args: Any, **kwargs: Any) -> Any:
        """Bounded retry for transient OKX read failures; never used by mutations."""

        for attempt in range(3):
            try:
                return await self._call(method, *args, **kwargs)
            except Exception as exc:
                rate_limited = self._is_rate_limited(exc)
                transient = self._is_transient_read_failure(exc)
                if not rate_limited and not transient:
                    raise
                LOGGER.warning(
                    "OKX Demo read request will be retried",
                    extra={
                        "event": (
                            "broker.crypto.rate_limited"
                            if rate_limited
                            else "broker.crypto.read_retry"
                        ),
                        "broker.adapter_id": "ccxt_crypto",
                        "broker.operation": method,
                        "broker.retry_attempt": attempt + 1,
                        "broker.error_type": self._error_type(exc),
                    },
                )
                if attempt == 2:
                    raise
                await asyncio.sleep((0.25 if rate_limited else 1.0) * (2**attempt))
        raise AssertionError("unreachable")

    @staticmethod
    def _error_type(exc: Exception) -> str:
        details = getattr(exc, "details", None)
        if isinstance(details, Mapping):
            value = str(details.get("error_type") or "").strip()
            if value:
                return value
        return type(exc).__name__

    @classmethod
    def _is_transient_read_failure(cls, exc: Exception) -> bool:
        error_type = cls._error_type(exc).lower()
        current: BaseException | None = exc
        chain: list[str] = []
        visited: set[int] = set()
        while current is not None and id(current) not in visited:
            visited.add(id(current))
            chain.append(f"{type(current).__name__} {current}".lower())
            current = current.__cause__ or current.__context__
        evidence = " ".join((error_type, *chain))
        return any(
            token in evidence
            for token in (
                "timeout",
                "network",
                "unavailable",
                "disconnect",
                "onmaintenance",
                "temporarily unavailable",
                '"code":"50001"',
            )
        )

    @staticmethod
    def _is_rate_limited(exc: Exception) -> bool:
        current: BaseException | None = exc
        visited: set[int] = set()
        while current is not None and id(current) not in visited:
            visited.add(id(current))
            details = getattr(current, "details", None)
            error_type = (
                str(details.get("error_type") or "")
                if isinstance(details, Mapping)
                else ""
            )
            if "50011" in str(current) or "ratelimit" in error_type.lower():
                return True
            current = current.__cause__ or current.__context__
        return False

    async def load_markets(self, symbols: tuple[str, ...]) -> Mapping[str, Any]:
        requested = tuple(dict.fromkeys(symbols))
        markets = await self._read(
            "fetch_markets",
            {"instType": "SPOT"},
        )
        requested_ids = {symbol.replace("/", "-") for symbol in requested}
        if "BTC/USDC" in requested:
            response = await self._read("private_get_account_instruments", {"instType": "SPOT"})
            eligible = {
                item["instId"] for item in response.get("data", [])
                if item.get("instId") in {"BTC-USDC", "BTC-USD"}
                and item.get("state") == "live"
                and ("USDC" in (item.get("tradeQuoteCcyList") or [])
                     or (item["instId"] == "BTC-USDC" and item.get("quoteCcy") == "USDC"
                         and not item.get("tradeQuoteCcyList")))
            }
            # Use the native market verified against the configured connection.
            # Unified USD books require an explicit quote currency on each order.
            chosen = next((native_id for native_id in ("BTC-USDC", "BTC-USD")
                           if native_id in eligible and any(market.get("id") == native_id for market in markets)), None)
            if not chosen:
                raise BrokerConnectionError("OKX account instruments do not provide a BTC spot market payable in USDC")
            markets = [
                {**market, "symbol": "BTC/USDC"} if market.get("id") == chosen else market
                for market in markets if market.get("id") != ("BTC-USD" if chosen == "BTC-USDC" else "BTC-USDC")
            ]
            requested_ids.add(chosen)
        selected = [
            market
            for market in markets
            if str(market.get("symbol") or "") in requested
            or str(market.get("id") or "") in requested_ids
        ]
        result = self.exchange.set_markets(selected)
        for websocket in self._unique_websocket_exchanges():
            if websocket is not self.exchange:
                websocket.set_markets(selected)
        return result

    async def fetch_time(self) -> int:
        remote_time, _, _ = await self.fetch_time_sample()
        return remote_time

    async def fetch_time_sample(self) -> tuple[int, int, int]:
        for attempt in range(3):
            started_at_ms = time.time_ns() // 1_000_000
            try:
                remote_time = int(await self._call("fetch_time"))
                completed_at_ms = time.time_ns() // 1_000_000
                return remote_time, started_at_ms, completed_at_ms
            except Exception as exc:
                rate_limited = self._is_rate_limited(exc)
                transient = self._is_transient_read_failure(exc)
                if (not rate_limited and not transient) or attempt == 2:
                    raise
                LOGGER.warning(
                    "OKX Demo read request will be retried",
                    extra={
                        "event": (
                            "broker.crypto.rate_limited"
                            if rate_limited
                            else "broker.crypto.read_retry"
                        ),
                        "broker.adapter_id": "ccxt_crypto",
                        "broker.operation": "fetch_time",
                        "broker.retry_attempt": attempt + 1,
                        "broker.error_type": self._error_type(exc),
                    },
                )
                await asyncio.sleep((0.25 if rate_limited else 1.0) * (2**attempt))
        raise AssertionError("unreachable")

    async def fetch_ticker(self, symbol: str) -> Mapping[str, Any]:
        return await self._read("fetch_ticker", symbol)

    async def fetch_trading_fee(self, symbol: str) -> Mapping[str, Any]:
        return await self._read("fetch_trading_fee", symbol)

    async def fetch_ohlcv(
        self, symbol: str, timeframe: str, since: int | None = None, limit: int | None = None
    ) -> list[list[Any]]:
        return await self._read("fetch_ohlcv", symbol, timeframe, since, limit)

    async def create_order(
        self,
        symbol: str,
        order_type: str,
        side: str,
        amount: str,
        price: str | None,
        params: Mapping[str, Any],
    ) -> Mapping[str, Any]:
        return await self._call(
            "create_order", symbol, order_type, side, amount, price, dict(params)
        )

    async def cancel_order(self, order_id: str, symbol: str) -> Mapping[str, Any]:
        return await self._call("cancel_order", order_id, symbol, {"tdMode": "cash"})

    async def read_order_snapshot(self, symbol: str, native_instrument: str, client_order_id: str):
        from algo_trader_broker_adapter_ccxt_crypto_perpetual.order_snapshot import read_order_snapshot

        return await read_order_snapshot(self._read, symbol, native_instrument, client_order_id)

    async def watch_ticker(self, symbol: str) -> Mapping[str, Any]:
        return await self._watch("watch_ticker", symbol)

    async def watch_trades(self, symbol: str) -> list[Mapping[str, Any]]:
        return list(await self._watch("watch_trades", symbol))

    async def watch_ohlcv(self, symbol: str, timeframe: str) -> list[list[Any]]:
        return list(await self._watch("watch_ohlcv", symbol, timeframe))

    async def watch_orders(self) -> list[Mapping[str, Any]]:
        return list(await self._watch("watch_orders", None, None, None, {"type": "spot"}))

    async def watch_my_trades(self) -> list[Mapping[str, Any]]:
        return list(await self._watch("watch_my_trades", None, None, None, {"type": "spot"}))

    async def watch_balance(self) -> Mapping[str, Any]:
        if not self._captures_private_frames:
            return await self._watch("watch_balance")
        if not self._account_frames:
            await self._watch("watch_balance")
        if self._account_frame_overflow or not self._account_frames:
            raise BrokerConnectionError("OKX account frame delivery is incomplete")
        return {"info": self._account_frames.popleft()}

    async def wait_spot_order_subscription(self) -> None:
        await self._spot_orders_subscribed.wait()

    async def close_private_stream(self) -> None:
        self._clear_spot_private_frames()
        if self._private_exchange_factory is not None:
            retired = self.private_ws_exchange
            self.private_ws_exchange = self._private_exchange_factory()
            configure_okx_connection(self.private_ws_exchange, sandbox=self.settings.sandbox, websocket=True)
            self._websocket_generations["private"] += 1
            await retired.close()

    def _clear_spot_private_frames(self) -> None:
        self._spot_orders_subscribed.clear()
        self._account_frames.clear()
        self._account_frame_overflow = False

    async def _watch(self, method: str, *args: Any) -> Any:
        boundary = self._websocket_boundary(method)
        websocket = self._websocket_exchanges()[boundary]
        generation = self._websocket_generations[boundary]
        try:
            return await getattr(websocket, method)(*args)
        except BrokerError:
            raise
        except Exception as exc:
            if not self._is_transient_websocket_failure(exc):
                raise BrokerConnectionError(
                    f"OKX Demo {method} websocket request failed",
                    details={
                        "operation": method,
                        "websocketBoundary": boundary,
                        "error_type": type(exc).__name__,
                        "websocketGeneration": generation,
                    },
                ) from exc
            reset = await self._reset_websocket(
                failed_generation=generation,
                boundary=boundary,
                operation=method,
                error=exc,
            )
            raise BrokerConnectionError(
                f"OKX Demo {method} websocket connection was reset after a transient failure",
                details={
                    "operation": method,
                    "websocketBoundary": boundary,
                    "error_type": type(exc).__name__,
                    "websocketGeneration": generation,
                    "resetPerformed": reset,
                    "nextWebsocketGeneration": self._websocket_generations[boundary],
                },
            ) from exc

    @staticmethod
    def _websocket_boundary(method: str) -> str:
        if method == "watch_ohlcv":
            return "bar"
        if method in {"watch_orders", "watch_my_trades", "watch_balance"}:
            return "private"
        return "public"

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
            # CCXT Pro has already retired the failed client future before it
            # raises a transient watch error. Closing the whole exchange here
            # rejects sibling/internal futures a second time and can emit
            # "Future exception was never retrieved". The next watch call is
            # the supported reconnect path.
            self._websocket_generations[boundary] += 1
            if boundary == "private":
                self._clear_spot_private_frames()
            LOGGER.warning(
                "OKX Demo websocket subscription will retry after transient failure",
                extra={
                    "event": "broker.crypto.websocket_retry",
                    "broker.adapter_id": "ccxt_crypto",
                    "broker.operation": operation,
                    "broker.websocket_boundary": boundary,
                    "broker.error_type": type(error).__name__,
                    "broker.websocket_generation": self._websocket_generations[boundary],
                },
            )
            return True

    @staticmethod
    def _is_transient_websocket_failure(exc: Exception) -> bool:
        value = f"{type(exc).__name__} {exc}".lower()
        return any(
            token in value
            for token in (
                "timeout",
                "ping-pong",
                "keepalive",
                "network",
                "connectionclosed",
                "connection closed",
                "disconnect",
                "temporarily unavailable",
            )
        )

    async def close(self) -> None:
        await self.exchange.close()
        for websocket in self._unique_websocket_exchanges():
            if websocket is not self.exchange:
                await websocket.close()

    def sandbox_evidence(self) -> dict[str, Any]:
        urls = getattr(self.exchange, "urls", {}) or {}
        hostname = str(getattr(self.exchange, "hostname", "") or "").strip().lower()
        api_hosts = _hosts(
            urls.get("api") if isinstance(urls, Mapping) else {},
            hostname=hostname,
        )
        ws_urls = getattr(self.ws_exchange, "urls", {}) or {}
        ws_hostname = str(getattr(self.ws_exchange, "hostname", "") or "").strip().lower()
        test_hosts = _hosts(
            ws_urls.get("test") if isinstance(ws_urls, Mapping) else {},
            hostname=ws_hostname,
        )
        return {
            "sandboxMode": self.settings.sandbox,
            "simulatedTradingHeader": self.settings.sandbox,
            "restHostsApproved": bool(api_hosts & _REST_HOSTS),
            "demoWebsocket": self.settings.sandbox and _DEMO_WS_HOST in test_hosts and _PRODUCTION_WS_HOST not in test_hosts,
        }
