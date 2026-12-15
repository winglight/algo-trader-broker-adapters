"""OKX Demo Spot implementation behind the reviewed ``ccxt_crypto`` profile."""

from __future__ import annotations

import asyncio
import inspect
import logging
import random
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from time import monotonic
from typing import Any

from algo_trader_broker_adapter_ccxt_crypto_perpetual import PerpetualContext

from algo_trader_broker_sdk import (
    AccountSummaryItem,
    BrokerAdapterManifest,
    BrokerCapabilities,
    BrokerConnectionError,
    BrokerConnectionState,
    BrokerOrderError,
    DOMSnapshot,
    FutureOrderRequest,
    HistoricalBar,
    HistoricalTickBidAsk,
    HistoricalTickLast,
    OptionOrderRequest,
    OrderResult,
    PositionItem,
    RealTimePrice,
    StockOrderRequest,
    TickByTickLast,
    TradeUpdate,
)

from .client import OKXDemoClient
from .errors import order_error, unknown_outcome, unsupported
from .fee_policy import CryptoSpotFeePolicy, reported_fee_tier
from .mapping import (
    account_summary,
    legacy_fill_update,
    legacy_positions,
    native_spot_balances,
    legacy_trade_update,
    order_status,
    order_update,
    timestamp,
)
from .quantizer import MarketRules, canonical, native_client_order_id
from .private_state import SpotPrivateState
from .settings import CCXTCryptoSettings

_SYMBOL_BY_INSTRUMENT = {
    "crypto-spot:BTC-USDC:OKX": "BTC/USDC",
    "crypto-spot:BTC-USDT:OKX": "BTC/USDT",
    "crypto-spot:ETH-USDT:OKX": "ETH/USDT",
}


def _perpetual_instrument_id(symbol: str) -> str:
    return f"crypto-perpetual:{symbol.replace('/', '-')}:OKX"
LOGGER = logging.getLogger(__name__)
_PUBLIC_TICKER_MAX_AGE_MS = 120_000
_PUBLIC_TRADE_MAX_AGE_MS = 120_000
_PUBLIC_TRADE_DEDUP_WINDOW = 4_096
_HISTORICAL_PAGE_SIZE = 100
_BAR_TIMEFRAMES = {"1 min": "1m", "5 mins": "5m", "1 hour": "1h", "6 hours": "6h", "1 day": "1d"}
_HISTORICAL_INTERVAL_MS = {
    "1m": 60_000,
    "5m": 300_000,
    "1h": 3_600_000,
    "6h": 21_600_000,
    "1d": 86_400_000,
}


def _historical_end(value: datetime | str | None) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    else:
        token = str(value or "").strip()
        if not token:
            return datetime.now(UTC)
        parsed = datetime.fromisoformat(token.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _historical_duration(value: str) -> timedelta:
    parts = str(value or "1 D").strip().split()
    if len(parts) != 2 or not parts[0].isdigit():
        raise unsupported(f"historical duration {value}")
    amount = max(int(parts[0]), 1)
    unit = parts[1]
    if unit == "M":
        return timedelta(days=amount * 30)
    if unit == "Y":
        return timedelta(days=amount * 365)
    seconds = {
        "S": 1,
        "D": 86_400,
        "W": 7 * 86_400,
    }.get(unit.upper())
    if seconds is None:
        raise unsupported(f"historical duration {value}")
    return timedelta(seconds=amount * seconds)


def _field(payload: Mapping[str, Any], camel: str, snake: str | None = None) -> Any:
    if camel in payload:
        return payload[camel]
    return payload.get(snake or camel)


class CCXTCryptoAdapter:
    adapter_id = "ccxt_crypto"

    def __init__(
        self,
        settings: Mapping[str, Any],
        *,
        backend: Any | None = None,
        perpetual_backend: Any | None = None,
    ) -> None:
        self._settings = CCXTCryptoSettings.from_mapping(settings)
        self._client = backend or OKXDemoClient(self._settings)
        self._perpetual: PerpetualContext | None = None
        if self._settings.perpetual_enabled:
            self._perpetual = PerpetualContext(
                {
                    "exchange_id": "okx",
                    "sandbox": self._settings.sandbox,
                    "live": self._settings.live,
                    "api_key": self._settings.api_key,
                    "secret": self._settings.secret,
                    "passphrase": self._settings.passphrase,
                    "allowed_symbols": self._settings.perpetual_allowed_symbols,
                    "execution_target_id": self._settings.perpetual_execution_target_id,
                    "market_data_target_id": self._settings.perpetual_market_data_target_id,
                    "account_id": self._settings.perpetual_account_id,
                    "position_mode": "ONE_WAY",
                    "margin_mode": "ISOLATED",
                    "fixed_leverage": self._settings.perpetual_fixed_leverage,
                    "request_timeout_ms": self._settings.request_timeout_ms,
                    "reconcile_interval_seconds": self._settings.reconcile_interval_seconds,
                    "full_reconcile_interval_seconds": (
                        self._settings.full_reconcile_interval_seconds
                    ),
                    "clock_skew_block_ms": self._settings.clock_skew_block_ms,
                },
                backend=perpetual_backend,
            )
        self._private_state = SpotPrivateState(self._settings.allowed_symbols)
        self._private_ready = asyncio.Event()
        self._private_failure: Exception | None = None
        self._connected = False
        self._state = "installed"
        self._connected_since: datetime | None = None
        self._reconnect_reason: str | None = None
        self._generation = 0
        self._rules: dict[str, MarketRules] = {}
        self._order_symbols: dict[str, str] = {}
        self._prices_in_usdt: dict[str, Decimal] = {"USDT": Decimal(1)}
        self._trade_update_handler: Callable[[TradeUpdate], Awaitable[None]] | None = None
        self._position_update_handler: Callable[[list[PositionItem]], Awaitable[None]] | None = None
        self._account_update_handler: (
            Callable[[list[AccountSummaryItem]], Awaitable[None]] | None
        ) = None
        self._connection_listeners: list[
            Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
        ] = []
        self._resub_tasks: list[Callable[[], Awaitable[None]]] = []
        self._stream_tasks: list[asyncio.Task[None]] = []
        self._recovery_task: asyncio.Task[None] | None = None
        self._closing = False
        self._metadata_approval_required = False
        self._markets_validated_at = 0.0
        self._fee_policy = CryptoSpotFeePolicy()
        self._reported_fee_tiers: dict[str, dict[str, str | None]] = {}
        self._public_streams_ready: set[str] = set()
        self._private_streams_ready: set[str] = set()
        self._lifecycle_lock = asyncio.Lock()

    def manifest(self) -> BrokerAdapterManifest:
        return BrokerAdapterManifest(
            adapter_id=self.adapter_id,
            display_name="OKX Spot + Perpetual (CCXT)",
            adapter_version="0.1.0",
            protocol_version="1.0",
            environment="LIVE" if self._settings.live else "PAPER",
            entrypoint="algo_trader_broker_adapter_ccxt_crypto:create_adapter",
            capabilities=self.capabilities(),
        )

    def capabilities(self) -> BrokerCapabilities:
        return BrokerCapabilities(
            requires_explicit_asset_class=True,
            latest_price_snapshot_assets=(["CRYPTO_SPOT", "CRYPTO_PERPETUAL"]
                if self._perpetual is not None else ["CRYPTO_SPOT"]),
            market_data_sources={asset: "OKX" for asset in
                ({"CRYPTO_SPOT", "CRYPTO_PERPETUAL"} if self._perpetual is not None else {"CRYPTO_SPOT"})},
            default_time_in_force="GTC",
            adapter_name=self.adapter_id,
            environment="LIVE" if self._settings.live else "PAPER",
            asset_classes=(
                {"CRYPTO_SPOT", "CRYPTO_PERPETUAL"}
                if self._perpetual is not None
                else {"CRYPTO_SPOT"}
            ),
            order_types={"MKT", "LMT"},
            time_in_force={"GTC", "IOC"} if self._perpetual is not None else {"GTC"},
            market_data_streams=(
                {"historical_bars", "realtime_price", "tick_by_tick", "mark", "index", "funding"}
                if self._perpetual is not None
                else {"historical_bars", "realtime_price", "tick_by_tick"}
            ),
            account_features=(
                {
                    "summary",
                    "positions",
                    "position_updates",
                    "multi_account",
                    "position_risk_v1",
                }
                if self._perpetual is not None
                else {"summary", "positions", "position_updates"}
            ),
            supports_fractional=True,
            supports_shorting=self._perpetual is not None,
            supports_replace=False,
            supports_partial_fills=True,
            supports_screener=False,
            supports_options=False,
            supports_futures=self._perpetual is not None,
            default_asset_class="CRYPTO_SPOT",
            symbol_examples={
                "CRYPTO_SPOT": list(self._settings.allowed_symbols),
                **(
                    {"CRYPTO_PERPETUAL": list(self._settings.perpetual_allowed_symbols)}
                    if self._perpetual is not None
                    else {}
                ),
            },
            native={
                "exchangeId": "okx",
                "paperOnly": self._settings.sandbox,
                "sandboxRequired": self._settings.sandbox,
                "simulatedTradingHeaderRequired": self._settings.sandbox,
                "executionTargetId": self._settings.execution_target_id,
                "marketDataTargetId": self._settings.market_data_target_id,
                "executionTargets": {
                    "CRYPTO_SPOT": self._settings.execution_target_id,
                    **(
                        {"CRYPTO_PERPETUAL": self._settings.perpetual_execution_target_id}
                        if self._perpetual is not None
                        else {}
                    ),
                },
                "marketDataTargets": {
                    "CRYPTO_SPOT": self._settings.market_data_target_id,
                    **(
                        {"CRYPTO_PERPETUAL": self._settings.perpetual_market_data_target_id}
                        if self._perpetual is not None
                        else {}
                    ),
                },
                "targetCapabilities": {
                    "CRYPTO_SPOT": {
                        "supportsFractional": True,
                        "supportsShorting": False,
                        "timeInForce": ["GTC"],
                    },
                    **(
                        {
                            "CRYPTO_PERPETUAL": {
                                "supportsFractional": False,
                                "supportsShorting": True,
                                "timeInForce": ["GTC", "IOC"],
                            }
                        }
                        if self._perpetual is not None
                        else {}
                    ),
                },
                "perpetualPolicy": {
                    "positionMode": "ONE_WAY",
                    "marginMode": "ISOLATED",
                    "fixedLeverage": str(self._settings.perpetual_fixed_leverage),
                    "fundingLedgerCoverage": self._perpetual.funding_ledger_coverage(),
                }
                if self._perpetual is not None
                else None,
                "allowedSymbols": list(self._settings.allowed_symbols),
            },
        )

    async def start(self) -> None:
        await self.connect()

    async def connect(self) -> None:
        async with self._lifecycle_lock:
            if self._connected:
                return
            self._closing = False
            await self._load_and_validate_markets()
            skew = await self._clock_skew_ms()
            if skew > self._settings.clock_skew_block_ms:
                raise BrokerConnectionError(
                    "OKX clock skew exceeds the configured block threshold",
                    details={"clock_skew_ms": skew},
                )
            fee_payloads = await asyncio.gather(
                *(
                    self._client.fetch_trading_fee(symbol)
                    for symbol in self._settings.allowed_symbols
                )
            )
            self._reported_fee_tiers = {
                symbol: reported_fee_tier(payload)
                for symbol, payload in zip(
                    self._settings.allowed_symbols,
                    fee_payloads,
                    strict=True,
                )
            }
            await self._refresh_valuation_prices()
            self._generation += 1
            await self._start_spot_subscriptions()
            if self._perpetual is not None:
                try:
                    await self._perpetual.start()
                except BrokerConnectionError as exc:
                    details = exc.details if isinstance(exc.details, Mapping) else {}
                    LOGGER.warning(
                        "OKX Demo perpetual context remains blocked while Spot starts",
                        extra={
                            "event": "broker.crypto.perpetual_context_blocked",
                            "broker.adapter_id": self.adapter_id,
                            "broker.error_code": details.get("code"),
                            "broker.error_type": type(exc).__name__,
                        },
                    )
            if self._private_failure is not None or not self._private_state.balance_ready:
                raise BrokerConnectionError("OKX Spot private data became unavailable during startup")
            self._connected = True
            self._connected_since = datetime.now(UTC)
            self._set_state("trading_ready", reason="connect")
            await self._notify_connection(
                "connected",
                {
                    "adapter_id": self.adapter_id,
                    "state": self._state,
                    "generation": self._generation,
                    "sandbox": self._settings.sandbox,
                    **self._spot_target_identity(),
                },
            )

    async def _clock_skew_ms(self) -> int:
        sampler = getattr(self._client, "fetch_time_sample", None)
        if callable(sampler):
            remote_time, started_at_ms, completed_at_ms = await sampler()
            midpoint_ms = (int(started_at_ms) + int(completed_at_ms)) // 2
            return abs(midpoint_ms - int(remote_time))
        remote_time = await self._client.fetch_time()
        return abs(int(datetime.now(UTC).timestamp() * 1000) - int(remote_time))

    async def close(self) -> None:
        async with self._lifecycle_lock:
            self._closing = True
            recovery, self._recovery_task = self._recovery_task, None
            if recovery is not None:
                recovery.cancel()
                with suppress(asyncio.CancelledError):
                    await recovery
            await self._stop_private_streams()
            self._reset_private_state()
            await self._client.close()
            if self._perpetual is not None:
                await self._perpetual.close()
            self._connected = False
            self._set_state("disconnected", reason="closed")
            await self._notify_connection(
                "disconnected",
                {"reason": "closed", **self._spot_target_identity()},
            )

    async def disconnect(self, reason: str | None = None) -> None:
        self._reconnect_reason = reason
        recovery, self._recovery_task = self._recovery_task, None
        if recovery is not None and recovery is not asyncio.current_task():
            recovery.cancel()
            with suppress(asyncio.CancelledError):
                await recovery
        await self._stop_private_streams()
        await self._client.close_private_stream()
        self._reset_private_state()
        if self._perpetual is not None:
            await self._perpetual.disconnect(reason)
        self._connected = False
        self._set_state("disconnected", reason=reason or "disconnect")
        await self._notify_connection(
            "disconnected",
            {
                "reason": reason,
                **self._spot_target_identity(),
            },
        )

    async def reconnect(self, *, reason: str | None = None) -> None:
        await self.disconnect(reason=reason)
        await self.connect()
        for factory in tuple(self._resub_tasks):
            await factory()

    async def ensure_connected(self) -> None:
        if not self._connected:
            raise BrokerConnectionError("OKX Demo adapter is not connected")

    def connection_state_snapshot(self) -> BrokerConnectionState:
        return BrokerConnectionState(
            connected=self._connected,
            adapter=self.adapter_id,
            state=self._state,
            connected_since=self._connected_since,
            reconnect_reason=self._reconnect_reason,
            host=("OKX Production" if self._settings.live else "OKX Demo") if self._connected else None,
        )

    def connection_diagnostics(self) -> dict[str, Any]:
        evidence = (
            self._client.sandbox_evidence() if hasattr(self._client, "sandbox_evidence") else {}
        )
        perpetual = (
            self._perpetual.connection_diagnostics() if self._perpetual is not None else None
        )
        return {
            "adapter_id": self.adapter_id,
            "state": self._state,
            "generation": self._generation,
            "metadataApprovalRequired": self._metadata_approval_required,
            "feePolicy": self._fee_policy.as_dict(),
            "reportedFeeTiers": self._reported_fee_tiers,
            "sandbox": self._settings.sandbox,
            "live": self._settings.live,
            "contexts": {
                "CRYPTO_SPOT": {
                    "executionTargetId": self._settings.execution_target_id,
                    "marketDataTargetId": self._settings.market_data_target_id,
                    "state": self._state,
                    "balanceSnapshotReady": self._private_state.balance_ready,
                    "ordersCoverage": "POST_SUBSCRIPTION_ONLY",
                },
                **(
                    {
                        "CRYPTO_PERPETUAL": {
                            "executionTargetId": self._settings.perpetual_execution_target_id,
                            "marketDataTargetId": self._settings.perpetual_market_data_target_id,
                            "state": perpetual.get("state"),
                            "generation": perpetual.get("generation"),
                            "privateObservationGeneration": perpetual.get("privateObservationGeneration"),
                            "privateObservationsReady": perpetual.get("privateObservationsReady"),
                            "accountObservationAgeSeconds": perpetual.get("accountObservationAgeSeconds"),
                            "positionObservationAgeSeconds": perpetual.get("positionObservationAgeSeconds"),
                            "orderCoverage": perpetual.get("orderCoverage"),
                            "fundingLedgerCoverage": perpetual.get("fundingLedgerCoverage"),
                            "policyReadback": perpetual.get("policyReadback"),
                            "metadataHashes": perpetual.get("metadataHashes"),
                            "lastStreamFailure": perpetual.get("lastStreamFailure"),
                        }
                    }
                    if isinstance(perpetual, Mapping)
                    else {}
                ),
            },
            **evidence,
            **self._settings.redacted(),
        }

    async def _load_and_validate_markets(self) -> None:
        markets = await self._client.load_markets(self._settings.allowed_symbols)
        rules: dict[str, MarketRules] = {}
        for symbol in self._settings.allowed_symbols:
            market = markets.get(symbol)
            if not isinstance(market, Mapping):
                raise BrokerConnectionError(
                    "An allowlisted OKX Demo symbol is unavailable",
                    details={"symbol": symbol},
                )
            rule = MarketRules.from_ccxt(
                symbol, market, minimum_notional=self._settings.minimum_notional
            )
            if not rule.active:
                raise BrokerConnectionError(
                    "An allowlisted OKX Demo symbol is not live",
                    details={"symbol": symbol},
                )
            rules[symbol] = rule
        previous = {symbol: rule.metadata_hash for symbol, rule in self._rules.items()}
        current = {symbol: rule.metadata_hash for symbol, rule in rules.items()}
        if previous and previous != current:
            self._metadata_approval_required = True
            self._set_state("blocked", reason="market_metadata_changed")
            raise BrokerConnectionError("OKX market metadata changed; operator acceptance is required")
        self._rules = rules
        self._markets_validated_at = monotonic()
        LOGGER.warning(
            "OKX Demo market metadata accepted",
            extra={
                "event": "broker.crypto.metadata_accepted",
                "broker.adapter_id": self.adapter_id,
                "broker.execution_target_id": self._settings.execution_target_id,
                "broker.instruments": sorted(rule.instrument_id for rule in rules.values()),
                "broker.metadata_hashes": {
                    symbol: rule.metadata_hash for symbol, rule in sorted(rules.items())
                },
            },
        )

    async def market_metadata_v2(
        self, execution_target_id: str | None = None
    ) -> list[dict[str, Any]]:
        await self.ensure_connected()
        if execution_target_id == self._settings.perpetual_execution_target_id:
            if self._perpetual is None:
                raise BrokerConnectionError("Perpetual execution context is disabled")
            return await self._perpetual.market_metadata_v2()
        if execution_target_id not in {None, self._settings.execution_target_id}:
            raise BrokerConnectionError("Unknown execution target")
        if not self._rules:
            await self._load_and_validate_markets()
        return [
            {
                "instrumentId": rule.instrument_id,
                "symbol": rule.symbol,
                "nativeInstrumentId": rule.native_instrument_id,
                "metadataVersion": 1,
                "metadataHash": rule.metadata_hash,
                "tickSize": canonical(rule.tick_size),
                "lotSize": canonical(rule.lot_size),
                "minSize": canonical(rule.min_size),
                "maxLimitSize": canonical(rule.max_limit_size) if rule.max_limit_size else None,
                "maxMarketSize": canonical(rule.max_market_size) if rule.max_market_size else None,
                "minimumNotional": canonical(rule.minimum_notional),
                "active": rule.active,
            }
            for rule in self._rules.values()
        ]

    async def strategy_market_state_v1(
        self, execution_target_id: str, instrument: str
    ) -> dict[str, Any]:
        if execution_target_id == self._settings.perpetual_execution_target_id and self._perpetual is not None:
            return await self._perpetual.strategy_market_state_v1(instrument)
        await self.ensure_connected()
        if (execution_target_id != self._settings.execution_target_id or self._state != "trading_ready"
                or not self._private_state.balance_ready):
            raise BrokerConnectionError("OKX Spot private state is unavailable")
        symbol = _SYMBOL_BY_INSTRUMENT.get(instrument)
        if symbol not in self._rules:
            raise BrokerConnectionError("OKX Spot instrument is unavailable")
        base, quote = symbol.split("/")
        rows = native_spot_balances(self._private_state.balance(), account_id=self._spot_account_id())
        balances = {item.tag: item.value for item in rows}
        return {
            "accountId": self._spot_account_id(),
            "executionTargetId": execution_target_id,
            "positionDecimal": balances.get(f"CashBalance{base}", "0"),
            "availableBaseDecimal": balances.get(f"AvailableFunds{base}", "0"),
            "availableQuoteDecimal": balances.get(f"AvailableFunds{quote}", "0"),
        }

    async def place_order_v2(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        target = str(_field(payload, "executionTargetId", "execution_target_id") or "")
        if target == self._settings.perpetual_execution_target_id:
            if self._perpetual is None:
                raise order_error(
                    "Perpetual execution context is disabled", code="execution_target_disabled"
                )
            return await self._perpetual.place_order_v2(payload)
        await self.ensure_connected()
        generation = self._generation
        if self._state != "trading_ready" or not self._private_state.balance_ready:
            raise order_error(
                "OKX Demo is not trading ready",
                code="trading_not_ready",
            )
        if target != self._settings.execution_target_id:
            raise order_error("execution target mismatch", code="execution_target_mismatch")
        instrument = str(_field(payload, "instrumentId", "instrument_id") or "")
        symbol = _SYMBOL_BY_INSTRUMENT.get(instrument)
        if not symbol or symbol not in self._settings.allowed_symbols:
            raise order_error("instrument is not allowlisted", code="instrument_not_allowed")
        if bool(_field(payload, "reduceOnly", "reduce_only")):
            raise order_error(
                "reduceOnly is not supported for Spot", code="unsupported_order_semantics"
            )
        if str(_field(payload, "positionEffect", "position_effect") or "") != "AUTO":
            raise order_error(
                "Spot orders require positionEffect=AUTO", code="unsupported_order_semantics"
            )
        order_type = str(_field(payload, "orderType", "order_type") or "").upper()
        if order_type not in {"MARKET", "LIMIT"}:
            raise order_error("only Market and Limit are supported", code="unsupported_order_type")
        if str(_field(payload, "timeInForce", "time_in_force") or "").upper() != "GTC":
            raise order_error("OKX Demo Phase 4 requires GTC", code="unsupported_time_in_force")
        if not self._rules or monotonic() - self._markets_validated_at >= self._settings.full_reconcile_interval_seconds:
            await self._load_and_validate_markets()
        rule = self._rules[symbol]
        quantity = rule.quantize_quantity(
            _field(payload, "quantityDecimal", "quantity_decimal"), market=order_type == "MARKET"
        )
        side = str(payload.get("side") or "").upper()
        if side not in {"BUY", "SELL"}:
            raise order_error("side must be BUY or SELL", code="invalid_order_side")
        price: Decimal | None = None
        if order_type == "LIMIT":
            price = rule.quantize_price(
                _field(payload, "limitPriceDecimal", "limit_price_decimal"), side=side
            )
            rule.validate_notional(quantity, price)
        else:
            ticker = await self._client.fetch_ticker(symbol)
            ticker_time = ticker.get("timestamp")
            if ticker_time in (None, ""):
                raise order_error("fresh bid/ask is required", code="market_price_unavailable")
            ticker_age = datetime.now(UTC).timestamp() - float(ticker_time) / 1000
            if ticker_age < -1 or ticker_age > 10:
                raise order_error(
                    "market bid/ask is stale",
                    code="market_price_stale",
                    details={"age_seconds": round(ticker_age, 3)},
                )
            reference = ticker.get("ask") if side == "BUY" else ticker.get("bid")
            if reference in (None, ""):
                raise order_error("fresh bid/ask is required", code="market_price_unavailable")
            rule.validate_notional(quantity, Decimal(str(reference)))
        full_client_id = str(_field(payload, "clientOrderId", "client_order_id") or "")
        native_client_id = native_client_order_id(full_client_id)
        params: dict[str, Any] = {"tdMode": "cash", "clOrdId": native_client_id}
        if symbol == "BTC/USDC":
            params["tradeQuoteCcy"] = "USDC"
        if order_type == "MARKET":
            params["tgtCcy"] = "base_ccy"
        command_id = str(_field(payload, "commandId", "command_id") or "")
        if generation != self._generation or self._state != "trading_ready" or not self._private_state.balance_ready:
            raise order_error("OKX Spot private data changed before dispatch", code="trading_not_ready")
        try:
            order = await self._client.create_order(
                symbol,
                order_type.lower(),
                side.lower(),
                canonical(quantity),
                canonical(price) if price is not None else None,
                params,
            )
        except Exception as exc:
            if self._mutation_outcome_is_unknown(exc):
                raise self._unknown_order_outcome(
                    operation="place_order", client_order_id=full_client_id
                ) from None
            raise order_error(
                "OKX rejected the order request",
                code="provider_order_error",
                details={"error_type": type(exc).__name__},
            ) from exc
        reported_symbol = order.get("symbol")
        if reported_symbol not in {None, symbol}:
            raise self._unknown_order_outcome(operation="place_order_identity", client_order_id=full_client_id)
        info = order.get("info") or {}
        if symbol == "BTC/USDC" and (
            info.get("instId") not in (None, "", rule.native_instrument_id)
            or info.get("tradeQuoteCcy") not in (None, "", "USDC")
        ):
            raise self._unknown_order_outcome(operation="place_order_currency", client_order_id=full_client_id)
        order = {**order, "symbol": symbol}
        result = order_update(
            order,
            execution_target_id=self._settings.execution_target_id,
            command_id=command_id,
            client_order_id=full_client_id,
        )
        broker_id = result["identity"]["brokerOrderId"]
        if not broker_id:
            raise self._unknown_order_outcome(
                operation="place_order_acknowledgement",
                client_order_id=full_client_id,
            )
        if generation == self._generation:
            self._order_symbols[broker_id] = symbol
            self._private_state.accept_order(order)
        return result

    async def cancel_order_v2(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        target = str(_field(payload, "executionTargetId", "execution_target_id") or "")
        if target == self._settings.perpetual_execution_target_id:
            if self._perpetual is None:
                raise order_error(
                    "Perpetual execution context is disabled", code="execution_target_disabled"
                )
            return await self._perpetual.cancel_order_v2(payload)
        await self.ensure_connected()
        if target != self._settings.execution_target_id:
            raise order_error("execution target mismatch", code="execution_target_mismatch")
        instrument = str(_field(payload, "instrumentId", "instrument_id") or "")
        symbol = _SYMBOL_BY_INSTRUMENT.get(instrument)
        if not symbol or symbol not in self._settings.allowed_symbols:
            raise order_error("instrument is not allowlisted", code="instrument_not_allowed")
        order_id = str(_field(payload, "brokerOrderId", "broker_order_id") or "").strip()
        if not order_id:
            raise order_error("brokerOrderId is required", code="order_id_required")
        command_id = str(_field(payload, "commandId", "command_id") or "").strip()
        if not command_id:
            raise order_error("commandId is required", code="command_id_required")
        generation = self._generation
        try:
            order = await self._client.cancel_order(order_id, symbol)
        except Exception as exc:
            if self._mutation_outcome_is_unknown(exc):
                raise self._unknown_order_outcome(operation="cancel_order", client_order_id=order_id) from None
            raise order_error(
                "OKX rejected the cancel request",
                code="provider_cancel_error",
                details={"error_type": type(exc).__name__},
            ) from exc
        if order_status(order) not in {"CANCELLED", "FILLED", "EXPIRED"}:
            raise self._unknown_order_outcome(operation="cancel_order_acknowledgement", client_order_id=order_id)
        order = {**order, "symbol": order.get("symbol") or symbol}
        update = order_update(order, execution_target_id=target, command_id=command_id)
        if update["identity"]["brokerOrderId"] != order_id or update["instrumentId"] != instrument:
            raise self._unknown_order_outcome(operation="cancel_order_identity", client_order_id=order_id)
        self._order_symbols[order_id] = symbol
        if generation == self._generation:
            self._private_state.accept_order(order)
        return update

    @staticmethod
    def _mutation_outcome_is_unknown(exc: Exception) -> bool:
        """Return true only when the exchange may have accepted the mutation."""

        if isinstance(exc, (asyncio.TimeoutError, TimeoutError, ConnectionError)):
            return True
        error_type = type(exc).__name__.lower()
        message = str(exc).lower()
        return (
            any(token in error_type for token in ("timeout", "network", "unavailable"))
            or "50004" in message
            or any(f"{status}" in message for status in range(500, 600))
        )

    async def market_data_objects_v1(
        self, market_data_target_id: str | None = None
    ) -> list[dict[str, Any]]:
        if self._perpetual is None:
            raise BrokerConnectionError("Perpetual market-data context is disabled")
        if market_data_target_id != self._settings.perpetual_market_data_target_id:
            raise BrokerConnectionError("marketDataTargetId is required for perpetual market data")
        return await self._perpetual.market_data_objects_v1()

    async def position_risk_v1(
        self, execution_target_id: str | None = None
    ) -> list[dict[str, Any]]:
        if self._perpetual is None:
            raise BrokerConnectionError("Perpetual execution context is disabled")
        if execution_target_id != self._settings.perpetual_execution_target_id:
            raise BrokerConnectionError("executionTargetId is required for perpetual position risk")
        return await self._perpetual.position_risk_v1()

    async def funding_ledger_v1(
        self, execution_target_id: str | None = None
    ) -> list[dict[str, Any]]:
        if self._perpetual is None:
            raise BrokerConnectionError("Perpetual execution context is disabled")
        if execution_target_id != self._settings.perpetual_execution_target_id:
            raise BrokerConnectionError(
                "executionTargetId is required for perpetual funding ledger"
            )
        return await self._perpetual.funding_ledger_v1()

    def set_market_data_update_handler(
        self,
        handler: Callable[[list[dict[str, Any]]], Awaitable[None]] | None,
    ) -> None:
        if self._perpetual is not None:
            self._perpetual.set_market_data_update_handler(handler)

    def _set_state(self, state: str, *, reason: str) -> None:
        previous = self._state
        self._state = state
        if previous == state:
            return
        LOGGER.warning(
            "OKX Demo adapter readiness changed",
            extra={
                "event": "broker.crypto.readiness_changed",
                "broker.adapter_id": self.adapter_id,
                "broker.execution_target_id": self._settings.execution_target_id,
                "broker.previous_state": previous,
                "broker.state": state,
                "broker.reason": reason,
                "broker.generation": self._generation,
            },
        )

    def _mark_public_stream_ready(self, stream: str, symbol: str) -> None:
        key = f"{stream}:{symbol}"
        if key in self._public_streams_ready:
            return
        self._public_streams_ready.add(key)
        LOGGER.warning(
            "OKX Demo public stream received its first event",
            extra={
                "event": "broker.crypto.public_stream_ready",
                "broker.adapter_id": self.adapter_id,
                "broker.market_data_target_id": self._settings.market_data_target_id,
                "broker.stream": stream,
                "broker.symbol": symbol,
            },
        )

    def _mark_private_stream_ready(self, stream: str) -> None:
        if stream in self._private_streams_ready:
            return
        self._private_streams_ready.add(stream)
        LOGGER.warning(
            "OKX Demo private stream received its first event",
            extra={
                "event": "broker.crypto.private_stream_ready",
                "broker.adapter_id": self.adapter_id,
                "broker.execution_target_id": self._settings.execution_target_id,
                "broker.stream": stream,
                "broker.ready_streams": sorted(self._private_streams_ready),
            },
        )

    def _unknown_order_outcome(self, *, operation: str, client_order_id: str) -> BrokerOrderError:
        LOGGER.error(
            "OKX order outcome is unknown",
            extra={
                "event": "broker.crypto.order_unknown",
                "broker.adapter_id": self.adapter_id,
                "broker.execution_target_id": self._settings.execution_target_id,
                "broker.operation": operation,
            },
        )
        return unknown_outcome(client_order_id=client_order_id)

    def set_trade_update_handler(
        self, handler: Callable[[TradeUpdate], Awaitable[None]] | None
    ) -> None:
        self._trade_update_handler = handler
        if self._perpetual is not None:
            self._perpetual.set_trade_update_handler(handler)

    def set_position_update_handler(
        self, handler: Callable[[list[PositionItem]], Awaitable[None]] | None
    ) -> None:
        self._position_update_handler = handler
        if self._perpetual is not None:
            self._perpetual.set_position_update_handler(handler)

    def set_account_update_handler(
        self, handler: Callable[[list[AccountSummaryItem]], Awaitable[None]] | None
    ) -> None:
        self._account_update_handler = handler
        if self._perpetual is not None:
            self._perpetual.set_account_update_handler(handler)

    def add_connection_listener(
        self, listener: Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
    ) -> None:
        if listener not in self._connection_listeners:
            self._connection_listeners.append(listener)
        if self._perpetual is not None:
            self._perpetual.add_connection_listener(listener)

    def remove_connection_listener(
        self, listener: Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
    ) -> None:
        with suppress(ValueError):
            self._connection_listeners.remove(listener)
        if self._perpetual is not None:
            self._perpetual.remove_connection_listener(listener)

    def add_resub_task(self, coro_factory: Callable[[], Awaitable[None]]) -> None:
        self._resub_tasks.append(coro_factory)
        if self._perpetual is not None:
            self._perpetual.add_resub_task(coro_factory)

    async def _notify_connection(self, state: str, payload: Mapping[str, Any]) -> None:
        for listener in tuple(self._connection_listeners):
            result = listener(state, payload)
            if inspect.isawaitable(result):
                await result

    def _spot_target_identity(self) -> dict[str, str]:
        return {
            "executionTargetId": self._settings.execution_target_id,
            "marketDataTargetId": self._settings.market_data_target_id,
        }

    def _reset_private_state(self) -> None:
        self._private_state = SpotPrivateState(self._settings.allowed_symbols)
        self._private_ready.clear()
        self._private_failure = None
        self._private_streams_ready.clear()

    async def _start_spot_subscriptions(self) -> None:
        self._reset_private_state()
        generation = self._generation
        self._stream_tasks = [
            asyncio.create_task(self._watch_orders(generation), name="ccxt-crypto.okx-demo.orders"),
            asyncio.create_task(self._watch_my_trades(generation), name="ccxt-crypto.okx-demo.trades"),
            asyncio.create_task(self._watch_balance(generation), name="ccxt-crypto.okx-demo.balance"),
        ]
        try:
            async with asyncio.timeout(self._settings.request_timeout_ms / 1000):
                await self._private_ready.wait()
                if self._private_failure is not None:
                    raise self._private_failure
                await self._client.wait_spot_order_subscription()
                if self._private_failure is not None:
                    raise self._private_failure
        except (asyncio.CancelledError, Exception) as exc:
            await self._stop_private_streams()
            await self._client.close_private_stream()
            self._reset_private_state()
            if isinstance(exc, asyncio.CancelledError):
                raise
            raise BrokerConnectionError("OKX Spot private subscriptions did not become ready") from exc

    async def _stop_private_streams(self) -> None:
        tasks, self._stream_tasks = self._stream_tasks, []
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _watch_orders(self, generation: int) -> None:
        try:
            while generation == self._generation:
                orders = await self._client.watch_orders()
                if generation != self._generation:
                    return
                self._mark_private_stream_ready("orders")
                for order in orders:
                    if generation != self._generation:
                        return
                    if self._spot_callback_matches_market(order) and self._private_state.accept_order(order) and self._trade_update_handler is not None:
                        await self._trade_update_handler(legacy_trade_update(
                            order, execution_target_id=self._settings.execution_target_id))
        except Exception as exc:
            await self._stream_failed("orders", exc, generation)

    async def _watch_balance(self, generation: int) -> None:
        try:
            while generation == self._generation:
                balance = await self._client.watch_balance()
                if generation != self._generation:
                    return
                self._private_state.accept_balance(balance)
                if not self._private_state.balance_ready:
                    continue
                self._mark_private_stream_ready("balance")
                self._private_ready.set()
                if self._account_update_handler is not None:
                    await self._account_update_handler(await self._account_summary_items(account_id=self._spot_account_id()))
                if generation != self._generation:
                    return
                if self._position_update_handler is not None:
                    await self._position_update_handler(self._spot_positions())
        except Exception as exc:
            await self._stream_failed("balance", exc, generation)

    async def _watch_my_trades(self, generation: int) -> None:
        try:
            while generation == self._generation:
                trades = await self._client.watch_my_trades()
                if generation != self._generation:
                    return
                self._mark_private_stream_ready("trades")
                for trade in trades:
                    if generation != self._generation:
                        return
                    if self._spot_callback_matches_market(trade) and self._private_state.accept_execution(trade) and self._trade_update_handler is not None:
                        await self._trade_update_handler(legacy_fill_update(
                            trade, execution_target_id=self._settings.execution_target_id))
        except Exception as exc:
            await self._stream_failed("trades", exc, generation)

    def _spot_callback_matches_market(self, event: Mapping[str, Any]) -> bool:
        if event.get("symbol") != "BTC/USDC":
            return True
        info = event.get("info") or {}
        rule = self._rules.get("BTC/USDC")
        if rule is None or info.get("instId") != rule.native_instrument_id:
            return False
        if rule.native_instrument_id == "BTC-USD":
            return info.get("tradeQuoteCcy") == "USDC"
        return info.get("tradeQuoteCcy") in (None, "", "USDC")

    async def _stream_failed(self, stream: str, exc: Exception, generation: int) -> None:
        if generation != self._generation:
            return
        self._generation += 1
        self._reset_private_state()
        self._private_failure = exc
        self._private_ready.set()
        self._set_state("blocked", reason=f"private_{stream}_stream_failed")
        if not self._connected:
            return
        await self._notify_connection("disconnected", {
            "reason": f"private_{stream}_stream_failed",
            "error_type": type(exc).__name__,
            "callback_required": True,
            **self._spot_target_identity(),
        })
        if not self._closing and not self._metadata_approval_required and (
            self._recovery_task is None or self._recovery_task.done()
        ):
            self._recovery_task = asyncio.create_task(
                self._recover_private_streams(), name="ccxt-crypto.okx-demo.recovery"
            )

    async def _recover_private_streams(self) -> None:
        delay = 1.0
        while self._connected and not self._closing and not self._metadata_approval_required:
            await asyncio.sleep(delay + random.uniform(0.0, delay * 0.25))
            try:
                await self._stop_private_streams()
                await self._client.close_private_stream()
                await self._load_and_validate_markets()
                await self._start_spot_subscriptions()
                self._set_state("trading_ready", reason="private_stream_recovered")
                await self._notify_connection("connected", {
                    "adapter_id": self.adapter_id,
                    "state": self._state,
                    "generation": self._generation,
                    **self._spot_target_identity(),
                })
                return
            except Exception as exc:
                self._reconnect_reason = f"private_subscription_failed:{type(exc).__name__}"
                delay = min(30.0, delay * 2)

    async def _account_summary_items(self, *, account_id: str) -> list[AccountSummaryItem]:
        if self._settings.live or "BTC/USDC" in self._settings.allowed_symbols:
            return native_spot_balances(self._private_state.balance(), account_id=account_id)
        if any(
            symbol.split("/", 1)[0] not in self._prices_in_usdt
            for symbol in self._settings.allowed_symbols
        ):
            await self._refresh_valuation_prices()
        return account_summary(
            self._private_state.balance(),
            account_id=account_id,
            prices_in_usdt=self._prices_in_usdt,
        )

    async def _refresh_valuation_prices(self) -> None:
        symbols = self._settings.allowed_symbols
        tickers = await asyncio.gather(*(self._client.fetch_ticker(symbol) for symbol in symbols))
        for symbol, ticker in zip(symbols, tickers, strict=True):
            self._update_valuation_price(symbol, ticker)

    def _update_valuation_price(self, symbol: str, ticker: Mapping[str, Any]) -> None:
        raw_price = ticker.get("last") or ticker.get("close")
        price = Decimal(str(raw_price or "0"))
        if price <= 0:
            raise BrokerConnectionError(
                f"OKX Demo returned no valuation price for {symbol}",
                details={"symbol": symbol},
            )
        self._prices_in_usdt[symbol.split("/", 1)[0]] = price

    async def get_account_summary(self, account: str | None = None) -> list[AccountSummaryItem]:
        await self.ensure_connected()
        if self._perpetual is not None and account == self._settings.perpetual_account_id:
            return await self._perpetual.get_account_summary(account)
        spot = await self._account_summary_items(account_id=account or self._spot_account_id())
        if self._perpetual is None or account is not None:
            return spot
        return [*spot, *await self._perpetual.get_account_summary()]

    async def get_account_pnl(
        self,
        account: str | None = None,
        *,
        model_code: str | None = None,
        timeout: float = 5.0,
    ) -> dict[str, float | None] | None:
        return {"daily": None, "realized": None, "unrealized": None}

    async def get_positions(self) -> list[PositionItem]:
        await self.ensure_connected()
        spot = self._spot_positions()
        if self._perpetual is None:
            return spot
        return [*spot, *await self._perpetual.get_positions()]

    def _spot_account_id(self) -> str:
        return self._settings.execution_target_id if self._settings.live else "okx-demo"

    def _spot_positions(self) -> list[PositionItem]:
        return legacy_positions(
            self._private_state.balance(), account_id=self._spot_account_id(),
            symbols=self._settings.allowed_symbols,
        )

    async def place_stock_order(self, request: StockOrderRequest) -> OrderResult:
        raise unsupported("stock orders; use the broker V2 crypto order endpoint")

    async def place_future_order(self, request: FutureOrderRequest) -> OrderResult:
        raise unsupported("futures orders")

    async def place_option_order(self, request: OptionOrderRequest) -> OrderResult:
        raise unsupported("option orders")

    async def cancel_order(self, order_id: int | str) -> None:
        await self.ensure_connected()
        order_key = str(order_id)
        symbol = self._order_symbols.get(order_key)
        if not symbol:
            raise BrokerOrderError(
                "Legacy cancel lacks the OKX symbol; use cancel_order_v2",
                code="symbol_required_for_cancel",
            )
        await self._client.cancel_order(order_key, symbol)

    async def request_open_orders(self) -> list[TradeUpdate]:
        await self.ensure_connected()
        spot = [legacy_trade_update(item, execution_target_id=self._settings.execution_target_id)
                for item in self._private_state.order_rows(working=True)]
        if self._perpetual is None:
            return spot
        return [*spot, *await self._perpetual.request_open_orders()]

    async def read_strategy_order(self, target: str, instrument: str, client_order_id: str) -> list[TradeUpdate]:
        if self._perpetual is not None and target == self._settings.perpetual_execution_target_id:
            return await self._perpetual.read_strategy_order(instrument, client_order_id)
        await self.ensure_connected()
        symbol = _SYMBOL_BY_INSTRUMENT.get(instrument)
        rule = self._rules.get(symbol)
        if target != self._settings.execution_target_id or rule is None:
            raise BrokerConnectionError("The retained OKX spot instrument is unavailable")
        order, trades = await self._client.read_order_snapshot(symbol, rule.native_instrument_id, client_order_id)
        order = {**order, "symbol": symbol, "clientOrderId": client_order_id}
        trades = [{**trade, "symbol": symbol} for trade in trades]
        if not self._spot_callback_matches_market(order) or any(not self._spot_callback_matches_market(trade) for trade in trades):
            raise BrokerConnectionError("The retained OKX spot settlement currency was not observed")
        return [legacy_trade_update(order, execution_target_id=target), *(
            legacy_fill_update(trade, execution_target_id=target) for trade in trades
        )]

    async def request_executions(self, since: datetime | str | None = None) -> list[TradeUpdate]:
        await self.ensure_connected()
        updates = [legacy_fill_update(item, execution_target_id=self._settings.execution_target_id)
                   for item in self._private_state.executions.values()]
        if self._perpetual is not None:
            updates.extend(await self._perpetual.request_executions())
        if since is None:
            return updates
        since_at = since if isinstance(since, datetime) else datetime.fromisoformat(since)
        if since_at.tzinfo is None:
            since_at = since_at.replace(tzinfo=UTC)
        return [
            update
            for update in updates
            if update.event_time is not None and update.event_time >= since_at
        ]

    async def request_completed_orders(self) -> list[TradeUpdate]:
        await self.ensure_connected()
        spot = [legacy_trade_update(item, execution_target_id=self._settings.execution_target_id)
                for item in self._private_state.order_rows(working=False)]
        if self._perpetual is None:
            return spot
        return [*spot, *await self._perpetual.request_completed_orders()]

    async def qualify_contract(self, contract: Mapping[str, Any]) -> dict[str, Any]:
        await self.ensure_connected()
        symbol = str(contract.get("symbol") or "").upper()
        if (
            self._perpetual is not None
            and symbol in self._settings.perpetual_allowed_symbols
        ):
            await self._perpetual.ensure_connected()
            metadata = next(
                (
                    item
                    for item in await self._perpetual.market_metadata_v2()
                    if str(item.get("symbol") or "").upper() == symbol
                ),
                None,
            )
            if metadata is None:
                raise unsupported("non-allowlisted instruments")
            return {
                "symbol": symbol,
                "secType": "CRYPTO_PERPETUAL",
                "exchange": "OKX",
                "currency": metadata.get("settlementCurrency"),
                "localSymbol": metadata.get("nativeInstrumentId"),
                "instrumentId": metadata.get("instrumentId"),
                "minTick": metadata.get("tickSize"),
            }
        if symbol not in self._settings.allowed_symbols:
            raise unsupported("non-allowlisted instruments")
        if not self._rules:
            await self._load_and_validate_markets()
        rule = self._rules[symbol]
        return {
            "symbol": symbol,
            "secType": "CRYPTO_SPOT",
            "exchange": "OKX",
            "currency": symbol.split("/", 1)[1],
            "localSymbol": rule.native_instrument_id,
            "instrumentId": rule.instrument_id,
            "minTick": canonical(rule.tick_size),
        }

    async def request_contract_details(self, contract: Mapping[str, Any]) -> list[dict[str, Any]]:
        return [await self.qualify_contract(contract)]

    async def request_market_snapshot(
        self,
        contract: Mapping[str, Any],
        *,
        generic_tick_list: str = "",
        snapshot_timeout: float | None = None,
    ) -> dict[str, Any]:
        await self.ensure_connected()
        symbol = str(contract.get("symbol") or "").upper()
        if (
            self._perpetual is not None
            and symbol in self._settings.perpetual_allowed_symbols
        ):
            ticker = await self._perpetual.fetch_ticker(symbol)
            return {
                "symbol": symbol,
                "bid": ticker.get("bid"),
                "ask": ticker.get("ask"),
                "last": ticker.get("last"),
                "timestamp": timestamp(ticker.get("timestamp")) if ticker.get("timestamp") is not None else None,
                "quoteTimestamp": timestamp(ticker.get("timestamp")) if ticker.get("timestamp") is not None else None,
            }
        if symbol not in self._settings.allowed_symbols:
            raise unsupported("non-allowlisted instruments")
        ticker = await self._client.fetch_ticker(symbol)
        self._update_valuation_price(symbol, ticker)
        return {
            "symbol": symbol,
            "bid": ticker.get("bid"),
            "ask": ticker.get("ask"),
            "last": ticker.get("last"),
            "timestamp": timestamp(ticker.get("timestamp")),
            "quoteTimestamp": timestamp(ticker.get("timestamp")) if ticker.get("timestamp") is not None else None,
        }

    async def get_historical_data(
        self,
        contract: Mapping[str, Any],
        *,
        end_datetime: datetime | str | None = None,
        duration: str = "1 D",
        bar_size: str = "1 min",
        what_to_show: str = "TRADES",
        use_rth: bool = True,
    ) -> list[HistoricalBar]:
        await self.ensure_connected()
        symbol = str(contract.get("symbol") or "").upper()
        is_perpetual = (
            self._perpetual is not None
            and symbol in self._settings.perpetual_allowed_symbols
        )
        if symbol not in self._settings.allowed_symbols and not is_perpetual:
            raise unsupported("non-allowlisted instruments")
        historical_client = self._perpetual if is_perpetual else self._client
        timeframe = _BAR_TIMEFRAMES.get(bar_size)
        if timeframe is None:
            raise unsupported(f"bar size {bar_size}")
        end_at = _historical_end(end_datetime)
        start_at = end_at - _historical_duration(duration)
        start_ms = int(start_at.timestamp() * 1000)
        end_ms = int(end_at.timestamp() * 1000)
        interval_ms = _HISTORICAL_INTERVAL_MS[timeframe]
        requested_bars = max(1, ((end_ms - start_ms) // interval_ms) + 1)
        max_pages = min(200, max(2, (requested_bars // _HISTORICAL_PAGE_SIZE) + 2))
        cursor_ms = start_ms
        rows_by_timestamp: dict[int, list[Any]] = {}
        for _ in range(max_pages):
            page = await historical_client.fetch_ohlcv(
                symbol,
                timeframe,
                since=cursor_ms,
                limit=_HISTORICAL_PAGE_SIZE,
            )
            if not page:
                break
            page_timestamps: list[int] = []
            for row in page:
                if not row:
                    continue
                try:
                    timestamp_ms = int(row[0])
                except (TypeError, ValueError):
                    continue
                page_timestamps.append(timestamp_ms)
                if start_ms <= timestamp_ms <= end_ms and not (len(row) > 6 and row[6] is False):
                    previous = rows_by_timestamp.get(timestamp_ms)
                    if previous is not None and previous != row:
                        raise BrokerConnectionError("OKX returned conflicting confirmed candles")
                    rows_by_timestamp[timestamp_ms] = list(row)
            if not page_timestamps:
                break
            next_cursor_ms = max(page_timestamps) + interval_ms
            if next_cursor_ms <= cursor_ms or next_cursor_ms > end_ms:
                break
            cursor_ms = next_cursor_ms
        return [
            self._bar(rows_by_timestamp[timestamp_ms])
            for timestamp_ms in sorted(rows_by_timestamp)
        ]

    async def stream_historical_bars(
        self,
        contract: Mapping[str, Any],
        *,
        end_datetime: datetime | str | None = None,
        duration: str = "1 D",
        bar_size: str = "1 min",
        what_to_show: str = "TRADES",
        use_rth: bool = True,
        keep_up_to_date: bool = True,
        emit_history: bool = False,
    ) -> AsyncIterator[HistoricalBar]:
        await self.ensure_connected()
        symbol = str(contract.get("symbol") or "").upper()
        timeframe = _BAR_TIMEFRAMES.get(bar_size)
        source = (self._perpetual if symbol in self._settings.perpetual_allowed_symbols else None)
        if timeframe is None or (symbol not in self._settings.allowed_symbols and source is None):
            raise unsupported("requested historical bar stream")
        source = source or self._client

        async def iterator() -> AsyncIterator[HistoricalBar]:
            last_confirmed = None
            while True:
                rows = await source.watch_ohlcv(symbol, timeframe)
                for row in rows:
                    bar = self._bar(row)
                    if last_confirmed is not None and bar.time <= last_confirmed:
                        continue
                    if bar.is_closed is True:
                        last_confirmed = bar.time
                    self._mark_public_stream_ready("bar", symbol)
                    yield bar

        return iterator()

    async def stream_real_time_price(
        self, contract: Mapping[str, Any], *, snapshot: bool = False
    ) -> AsyncIterator[RealTimePrice]:
        await self.ensure_connected()
        symbol = str(contract.get("symbol") or "").upper()
        perpetual = self._perpetual if symbol in self._settings.perpetual_allowed_symbols else None
        if symbol not in self._settings.allowed_symbols and perpetual is None:
            raise unsupported("non-allowlisted instruments")

        async def iterator() -> AsyncIterator[RealTimePrice]:
            last_key: tuple[Any, ...] | None = None
            while True:
                ticker = await (perpetual or self._client).watch_ticker(symbol)
                raw_timestamp = ticker.get("timestamp")
                if raw_timestamp in (None, ""):
                    continue
                try:
                    ticker_timestamp_ms = int(str(raw_timestamp))
                except (TypeError, ValueError):
                    continue
                now_ms = int(datetime.now(UTC).timestamp() * 1000)
                if now_ms - ticker_timestamp_ms > _PUBLIC_TICKER_MAX_AGE_MS:
                    continue
                key = (
                    ticker_timestamp_ms,
                    ticker.get("bid"),
                    ticker.get("ask"),
                    ticker.get("last"),
                    ticker.get("close"),
                )
                if key == last_key:
                    continue
                last_key = key
                if perpetual is None:
                    self._update_valuation_price(symbol, ticker)
                self._mark_public_stream_ready("ticker", symbol)
                yield RealTimePrice(
                    symbol=symbol,
                    bid=float(ticker["bid"]) if ticker.get("bid") is not None else None,
                    ask=float(ticker["ask"]) if ticker.get("ask") is not None else None,
                    last=float(ticker["last"]) if ticker.get("last") is not None else None,
                    last_size=None,
                    close=float(ticker["close"]) if ticker.get("close") is not None else None,
                    timestamp=datetime.fromisoformat(timestamp(ticker_timestamp_ms)),
                )
                if snapshot:
                    return

        return iterator()

    async def stream_tick_by_tick_data(
        self,
        contract: Mapping[str, Any],
        *,
        tick_type: str = "Last",
        number_of_ticks: int = 0,
        ignore_size: bool = False,
    ) -> AsyncIterator[TickByTickLast]:
        await self.ensure_connected()
        if tick_type.lower() not in {"last", "alllast"}:
            raise unsupported("non-trade tick streams")
        symbol = str(contract.get("symbol") or "").upper()
        if symbol not in self._settings.allowed_symbols:
            raise unsupported("non-allowlisted instruments")

        async def iterator() -> AsyncIterator[TickByTickLast]:
            emitted = 0
            seen: set[tuple[Any, ...]] = set()
            seen_order: deque[tuple[Any, ...]] = deque()
            while number_of_ticks <= 0 or emitted < number_of_ticks:
                trades = await self._client.watch_trades(symbol)
                for trade in sorted(
                    trades,
                    key=lambda item: int(item.get("timestamp") or 0),
                ):
                    raw_timestamp = trade.get("timestamp")
                    if raw_timestamp in (None, ""):
                        continue
                    trade_id = trade.get("id") or _field(trade.get("info") or {}, "tradeId")
                    key = (
                        ("id", str(trade_id))
                        if trade_id not in (None, "")
                        else (
                            "payload",
                            str(raw_timestamp),
                            str(trade.get("price")),
                            str(trade.get("amount")),
                            str(trade.get("side")),
                        )
                    )
                    if key in seen:
                        continue
                    seen.add(key)
                    seen_order.append(key)
                    if len(seen_order) > _PUBLIC_TRADE_DEDUP_WINDOW:
                        seen.discard(seen_order.popleft())

                    trade_timestamp_ms = int(str(raw_timestamp))
                    now_ms = int(datetime.now(UTC).timestamp() * 1000)
                    if now_ms - trade_timestamp_ms > _PUBLIC_TRADE_MAX_AGE_MS:
                        continue
                    self._mark_public_stream_ready("trade", symbol)
                    yield TickByTickLast(
                        time=datetime.fromisoformat(timestamp(trade_timestamp_ms)),
                        price=float(trade.get("price") or 0),
                        size=float(trade.get("amount") or 0),
                        exchange="OKX",
                    )
                    emitted += 1
                    if number_of_ticks > 0 and emitted >= number_of_ticks:
                        return

        return iterator()

    async def get_historical_ticks(
        self, *args: Any, **kwargs: Any
    ) -> list[HistoricalTickBidAsk | HistoricalTickLast]:
        raise unsupported("historical ticks")

    async def stream_market_depth(self, *args: Any, **kwargs: Any) -> AsyncIterator[DOMSnapshot]:
        raise unsupported("market depth")
        if False:  # pragma: no cover
            yield DOMSnapshot((), (), datetime.now(UTC))

    async def request_option_parameters(self, **kwargs: Any) -> list[dict[str, Any]]:
        raise unsupported("option parameters")

    async def request_scanner_parameters(self) -> str:
        raise unsupported("scanner parameters")

    async def request_scanner_data(
        self,
        payload: Mapping[str, Any],
        *,
        tag_filters: Iterable[Mapping[str, Any]] | None = None,
        stream_seconds: float | None = None,
    ) -> list[dict[str, Any]]:
        raise unsupported("scanner data")

    async def request_option_snapshot(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        raise unsupported("option snapshots")

    async def request_option_greeks(self, *args: Any, **kwargs: Any) -> dict[str, Any]:
        raise unsupported("option greeks")

    @staticmethod
    def _bar(row: list[Any]) -> HistoricalBar:
        return HistoricalBar(
            time=datetime.fromtimestamp(int(row[0]) / 1000, tz=UTC),
            open=float(row[1]),
            high=float(row[2]),
            low=float(row[3]),
            close=float(row[4]),
            volume=float(row[5]),
            wap=None,
            count=None,
            is_closed=row[6] if len(row) > 6 and isinstance(row[6], bool) else None,
        )
