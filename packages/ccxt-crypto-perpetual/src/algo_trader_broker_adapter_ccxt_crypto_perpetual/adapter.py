"""Internal perpetual execution context for the unified OKX adapter."""

from __future__ import annotations

import asyncio
import copy
import inspect
import logging
import random
import time
from contextlib import suppress
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from algo_trader_broker_sdk import (
    AccountSummaryItem,
    BrokerCapabilityError,
    BrokerConnectionError,
    BrokerConnectionState,
    BrokerOrderError,
    FutureOrderRequest,
    OptionOrderRequest,
    OrderResult,
    PositionItem,
    StockOrderRequest,
    TradeUpdate,
)

from .client import OKXDemoPerpetualClient
from .mapping import (
    balance_payloads,
    fill,
    funding_entry,
    market_data_object,
    order_update,
    position_payload,
)
from .quantizer import PerpetualMarketRules, canonical, instrument_id, native_identifier
from .settings import CCXTCryptoPerpetualSettings

LOGGER = logging.getLogger(__name__)

_SYMBOL_BY_INSTRUMENT = {
    "crypto-perpetual:BTC-USDT:USDT:OKX": "BTC/USDT:USDT",
    "crypto-perpetual:ETH-USDT:USDT:OKX": "ETH/USDT:USDT",
}

# The risk domain expires funding inputs after 60 seconds. Refreshing on the
# reconciliation interval (also 60 seconds by default) guarantees a stale-data
# window while the next REST request is in flight. Keep enough headroom for a
# bounded retry without weakening the fail-closed freshness rule.
_FUNDING_REFRESH_INTERVAL_SECONDS = 20.0
# OKX mark/index streams publish on change and can be silent even while the
# connection remains healthy. Refresh only cache entries nearing the strict
# five-second risk boundary; the websocket remains the primary data path.
_MARK_INDEX_HEARTBEAT_AGE_SECONDS = 2.0
_MARK_INDEX_HEARTBEAT_POLL_SECONDS = 0.5


def _field(payload: Mapping[str, Any], camel: str, snake: str | None = None) -> Any:
    return payload[camel] if camel in payload else payload.get(snake or camel)


class PerpetualContext:
    """Target-isolated engine; never exposed as an adapter or Runner profile."""

    adapter_id = "ccxt_crypto"

    def __init__(self, settings: Mapping[str, Any], *, backend: Any | None = None) -> None:
        self._settings = CCXTCryptoPerpetualSettings.from_mapping(settings)
        self._client = backend or OKXDemoPerpetualClient(self._settings)
        self._connected = False
        self._state = "installed"
        self._connected_since: datetime | None = None
        self._reconnect_reason: str | None = None
        self._generation = 0
        self._rules: dict[str, PerpetualMarketRules] = {}
        self._snapshot: dict[str, Any] | None = None
        self._position_risk: list[dict[str, Any]] = []
        self._funding_ledger: list[dict[str, Any]] = []
        self._sequence = 0
        self._reconciliation_generation = 0
        self._last_reconciliation_monotonic: float | None = None
        self._reconciliation_lock = asyncio.Lock()
        self._private_backfill_generation: int | None = None
        self._stream_tasks: list[asyncio.Task[None]] = []
        self._recovery_task: asyncio.Task[None] | None = None
        self._closing = False
        self._market_data_cache: dict[str, list[dict[str, Any]]] = {}
        self._market_metadata_hashes: dict[str, str] = {}
        self._policy_readback: dict[str, Any] = {}
        self._last_stream_failure: dict[str, Any] = {}
        self._last_runtime_validation_monotonic: float | None = None
        self._market_data_update_handler: (
            Callable[[list[dict[str, Any]]], Awaitable[None]] | None
        ) = None
        self._trade_update_handler: Callable[[TradeUpdate], Awaitable[None]] | None = None
        self._position_update_handler: Callable[[list[PositionItem]], Awaitable[None]] | None = None
        self._account_update_handler: (
            Callable[[list[AccountSummaryItem]], Awaitable[None]] | None
        ) = None
        self._reconciliation_handler: (
            Callable[[Mapping[str, Any], int], Awaitable[None] | None] | None
        ) = None
        self._connection_listeners: list[
            Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
        ] = []
        self._resub_tasks: list[Callable[[], Awaitable[None]]] = []

    async def start(self) -> None:
        await self.connect()
        self._start_streams()

    async def connect(self) -> None:
        if self._connected:
            return
        self._closing = False
        try:
            await self.reconcile_v2()
            await self._refresh_market_data_cache()
        except Exception as exc:
            self._state = "blocked"
            self._reconnect_reason = f"startup_validation_failed:{type(exc).__name__}"
            if not self._closing and (
                self._recovery_task is None or self._recovery_task.done()
            ):
                self._recovery_task = asyncio.create_task(
                    self._recover_startup(), name="ccxt-perpetual.startup-recovery"
                )
            raise
        self._connected = True
        self._generation += 1
        self._connected_since = datetime.now(UTC)
        self._state = "trading_ready"
        await self._notify_connection(
            "connected",
            {
                **self.connection_diagnostics(),
                "executionTargetId": self._settings.execution_target_id,
                "marketDataTargetId": self._settings.market_data_target_id,
            },
        )

    async def close(self) -> None:
        self._closing = True
        await self._cancel_recovery()
        await self._stop_streams()
        await self._client.close()
        self._connected = False
        self._state = "disconnected"

    async def _stop_streams(self) -> None:
        tasks, self._stream_tasks = self._stream_tasks, []
        for task in tasks:
            task.cancel()
        for task in tasks:
            with suppress(asyncio.CancelledError):
                await task

    async def disconnect(self, reason: str | None = None) -> None:
        await self._cancel_recovery()
        await self._stop_streams()
        self._reconnect_reason = reason
        self._connected = False
        self._state = "disconnected"
        await self._notify_connection(
            "disconnected",
            {
                "reason": reason,
                "executionTargetId": self._settings.execution_target_id,
                "marketDataTargetId": self._settings.market_data_target_id,
            },
        )

    async def reconnect(self, *, reason: str | None = None) -> None:
        await self.disconnect(reason)
        self._closing = False
        await self.connect()
        self._start_streams()
        for factory in tuple(self._resub_tasks):
            await factory()

    async def ensure_connected(self) -> None:
        if not self._connected:
            raise BrokerConnectionError("OKX Demo perpetual adapter is not connected")

    def connection_state_snapshot(self) -> BrokerConnectionState:
        return BrokerConnectionState(
            connected=self._connected,
            adapter=self.adapter_id,
            state=self._state,
            connected_since=self._connected_since,
            reconnect_reason=self._reconnect_reason,
            host="OKX Demo" if self._connected else None,
        )

    def connection_diagnostics(self) -> dict[str, Any]:
        reconciliation_age = (
            None
            if self._last_reconciliation_monotonic is None
            else max(0.0, time.monotonic() - self._last_reconciliation_monotonic)
        )
        return {
            "adapter_id": self.adapter_id,
            "state": self._state,
            "generation": self._generation,
            "reconciliationGeneration": self._reconciliation_generation,
            "reconciliationReady": self._snapshot is not None,
            "reconciliationAgeSeconds": reconciliation_age,
            "metadataHashes": dict(self._market_metadata_hashes),
            "policyReadback": dict(self._policy_readback),
            "lastStreamFailure": dict(self._last_stream_failure),
            **self._settings.redacted(),
        }

    async def _cancel_recovery(self) -> None:
        recovery, self._recovery_task = self._recovery_task, None
        if recovery is not None and recovery is not asyncio.current_task():
            recovery.cancel()
            with suppress(asyncio.CancelledError):
                await recovery

    async def _recover_startup(self) -> None:
        attempt = 0
        while not self._connected and not self._closing:
            attempt += 1
            delay = min(30.0, float(2 ** (attempt - 1)))
            await asyncio.sleep(delay + random.uniform(0.0, delay * 0.25))
            try:
                await self.start()
                self._reconnect_reason = "startup_recovered"
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - bounded provider recovery loop
                self._reconnect_reason = f"startup_validation_failed:{type(exc).__name__}"

    async def _validate_runtime_contract(self, *, force: bool) -> None:
        if (
            not force
            and self._last_runtime_validation_monotonic is not None
            and time.monotonic() - self._last_runtime_validation_monotonic
            < self._settings.full_reconcile_interval_seconds
        ):
            return
        markets = await self._client.load_markets()
        rules: dict[str, PerpetualMarketRules] = {}
        hashes: dict[str, str] = {}
        for symbol in self._settings.allowed_symbols:
            market = markets.get(symbol)
            if not isinstance(market, Mapping):
                raise BrokerConnectionError("Allowlisted perpetual market is unavailable")
            rule = PerpetualMarketRules.from_ccxt(symbol, market)
            if not rule.active:
                raise BrokerConnectionError("Allowlisted perpetual market is inactive")
            rules[symbol] = rule
            hashes[symbol] = rule.metadata_hash
        if self._market_metadata_hashes and hashes != self._market_metadata_hashes:
            raise BrokerConnectionError(
                "Perpetual market metadata changed and requires approval",
                details={"metadata_approval_required": True},
            )
        self._rules = rules
        self._market_metadata_hashes = hashes

        policy_reads = await asyncio.gather(
            self._client.fetch_account_config(),
            self._clock_skew_ms(),
            *(
                coroutine
                for symbol in self._settings.allowed_symbols
                for coroutine in (
                    self._client.fetch_position_mode(symbol),
                    self._client.fetch_leverage(symbol),
                )
            ),
        )
        account_config = policy_reads[0]
        account_level = str(account_config.get("acctLv") or "")
        account_mode_matches = account_level in {"2", "3"}
        skew = int(policy_reads[1])
        if skew > self._settings.clock_skew_block_ms:
            raise BrokerConnectionError(
                "OKX clock skew exceeds Phase 5 threshold",
                details={"clock_skew_ms": skew},
            )

        checked_at = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        symbols: dict[str, dict[str, Any]] = {}
        matches = account_mode_matches
        for offset, symbol in enumerate(self._settings.allowed_symbols):
            mode, leverage = policy_reads[2 + offset * 2 : 4 + offset * 2]
            margin_mode = str(leverage.get("marginMode") or "").lower()
            values = sorted(
                {
                    str(leverage.get("longLeverage") or leverage.get("leverage") or ""),
                    str(leverage.get("shortLeverage") or leverage.get("leverage") or ""),
                }
            )
            symbol_matches = (
                not bool(mode.get("hedged")) and margin_mode == "isolated" and values == ["2"]
            )
            matches = matches and symbol_matches
            symbols[symbol] = {
                "positionMode": "HEDGE" if bool(mode.get("hedged")) else "ONE_WAY",
                "marginMode": margin_mode.upper() or "UNKNOWN",
                "leverage": values,
                "matches": symbol_matches,
            }
        self._policy_readback = {
            "checkedAt": checked_at,
            "matches": matches,
            "accountMode": {
                "accountLevel": account_level or "UNKNOWN",
                "positionMode": str(account_config.get("posMode") or "UNKNOWN"),
                "matches": account_mode_matches,
            },
            "symbols": symbols,
        }
        if not matches:
            if not account_mode_matches:
                raise BrokerConnectionError(
                    "OKX account mode does not support Phase 5 isolated perpetual trading",
                    details={
                        "code": "perpetual_account_mode_unsupported",
                        "account_level": account_level or "UNKNOWN",
                    },
                )
            raise BrokerConnectionError("OKX mode or leverage drifted from Phase 5 policy")
        self._last_runtime_validation_monotonic = time.monotonic()

    async def _clock_skew_ms(self) -> int:
        """Measure skew when the time response arrives, before sibling reads finish."""

        sampler = getattr(self._client, "fetch_time_sample", None)
        if callable(sampler):
            remote_time, started_at_ms, completed_at_ms = await sampler()
        else:
            started_at_ms = int(datetime.now(UTC).timestamp() * 1000)
            remote_time = int(await self._client.fetch_time())
            completed_at_ms = int(datetime.now(UTC).timestamp() * 1000)
        midpoint_ms = (int(started_at_ms) + int(completed_at_ms)) // 2
        return abs(midpoint_ms - int(remote_time))

    async def market_metadata_v2(self) -> list[dict[str, Any]]:
        await self.ensure_connected()
        return [
            {
                "schemaVersion": "instrument.v1",
                "instrumentId": instrument_id(rule.symbol),
                "assetClass": "CRYPTO_PERPETUAL",
                "displaySymbol": rule.symbol,
                "rootSymbol": rule.symbol.split("/", 1)[0],
                "contractSymbol": None,
                "rollPolicyId": None,
                "venue": "OKX",
                "baseCurrency": rule.symbol.split("/", 1)[0],
                "quoteCurrency": "USDT",
                "settlementCurrency": "USDT",
                "underlyingInstrumentId": None,
                "expiry": None,
                "strike": None,
                "optionRight": None,
                "optionStyle": None,
                "symbol": rule.symbol,
                "nativeInstrumentId": rule.native_instrument_id,
                "metadataVersion": 1,
                "metadataHash": rule.metadata_hash,
                "perpetualContractKind": "LINEAR",
                "contractMultiplier": canonical(rule.contract_multiplier),
                "tickSize": canonical(rule.tick_size),
                "quantityStep": canonical(rule.quantity_step),
                "minimumQuantity": canonical(rule.minimum_quantity),
                "minimumNotional": None,
                "tradingCalendarId": "CRYPTO_24X7",
                "valuationPolicyId": "crypto.perpetual.linear.usdt.v1",
                "active": rule.active,
            }
            for rule in self._rules.values()
        ]

    async def market_data_objects_v1(self) -> list[dict[str, Any]]:
        # Market-data cache freshness is validated by every consumer. Do not
        # couple a target-scoped read to private trading-stream readiness: the
        # cached data can remain current while private recovery is in progress.
        if not self._connected:
            raise BrokerConnectionError("Perpetual context is disconnected")
        result: list[dict[str, Any]] = []
        for symbol in self._settings.allowed_symbols:
            cached = self._market_data_cache.get(symbol)
            if cached is None or {str(item.get("objectType")) for item in cached} != {
                "mark",
                "index",
                "funding",
            }:
                raise BrokerConnectionError("Perpetual market-data cache is incomplete")
            result.extend(cached)
        return result

    async def fetch_ticker(self, symbol: str) -> dict[str, Any]:
        await self.ensure_connected()
        if symbol not in self._settings.allowed_symbols:
            raise BrokerConnectionError("Perpetual instrument is not allowlisted")
        return await self._client.fetch_ticker(symbol)

    async def fetch_ohlcv(
        self,
        symbol: str,
        timeframe: str,
        *,
        since: int | None = None,
        limit: int | None = None,
    ) -> list[list[Any]]:
        await self.ensure_connected()
        if symbol not in self._settings.allowed_symbols:
            raise BrokerConnectionError("Perpetual instrument is not allowlisted")
        return await self._client.fetch_ohlcv(
            symbol,
            timeframe,
            since=since,
            limit=limit,
        )

    async def _refresh_market_data_cache(self) -> None:
        rows = await asyncio.gather(
            *(
                coroutine
                for symbol in self._settings.allowed_symbols
                for coroutine in (
                    self._client.fetch_mark_price(symbol),
                    self._client.fetch_index_price(symbol),
                    self._client.fetch_funding_rate(symbol),
                )
            )
        )
        for offset, symbol in enumerate(self._settings.allowed_symbols):
            for object_type, row in zip(
                ("mark", "index", "funding"),
                rows[offset * 3 : offset * 3 + 3],
                strict=True,
            ):
                self._sequence += 1
                self._cache_market_object(
                    symbol,
                    market_data_object(
                        row,
                        object_type=object_type,
                        symbol=symbol,
                        market_data_target_id=self._settings.market_data_target_id,
                        metadata_hash=self._rules[symbol].metadata_hash,
                        sequence=self._sequence,
                    ),
                )

    async def place_order_v2(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        await self.ensure_connected()
        if self._state != "trading_ready":
            raise BrokerOrderError("Perpetual adapter is not trading ready")
        target = str(_field(payload, "executionTargetId", "execution_target_id") or "")
        if target != self._settings.execution_target_id:
            raise BrokerOrderError("Execution target mismatch", code="execution_target_mismatch")
        await self.native_snapshot()
        instrument = str(_field(payload, "instrumentId", "instrument_id") or "")
        symbol = _SYMBOL_BY_INSTRUMENT.get(instrument)
        if symbol is None or symbol not in self._rules:
            raise BrokerOrderError("Instrument is not allowlisted", code="instrument_not_allowed")
        side = str(payload.get("side") or "").upper()
        if side not in {"BUY", "SELL"}:
            raise BrokerOrderError("Order side must be BUY or SELL")
        order_type = str(_field(payload, "orderType", "order_type") or "").upper()
        if order_type not in {"MARKET", "LIMIT"}:
            raise BrokerOrderError("Only MARKET and LIMIT are supported")
        tif = str(_field(payload, "timeInForce", "time_in_force") or "").upper()
        if tif not in {"GTC", "IOC"}:
            raise BrokerOrderError("Only GTC and IOC are supported")
        reduce_only = bool(_field(payload, "reduceOnly", "reduce_only"))
        effect = str(_field(payload, "positionEffect", "position_effect") or "").upper()
        if reduce_only != (effect == "CLOSE"):
            raise BrokerOrderError(
                "reduceOnly and positionEffect=CLOSE must be declared together",
                code="unsupported_order_semantics",
            )
        rules = self._rules[symbol]
        contracts = rules.quantize_contracts(_field(payload, "quantityDecimal", "quantity_decimal"))
        if reduce_only:
            current = next(
                (
                    item
                    for item in (self._snapshot or {}).get("positions", [])
                    if item.get("instrumentId") == instrument
                ),
                None,
            )
            signed = canonical(current.get("quantityDecimal")) if current else "0"
            current_contracts = Decimal(signed)
            closes_current_side = (current_contracts > 0 and side == "SELL") or (
                current_contracts < 0 and side == "BUY"
            )
            if not closes_current_side or contracts > abs(current_contracts):
                raise BrokerOrderError(
                    "reduce-only order would cross zero or increase exposure",
                    code="reduce_only_projection_failed",
                )
        price: str | None = None
        if order_type == "LIMIT":
            price = canonical(
                rules.quantize_price(
                    _field(payload, "limitPriceDecimal", "limit_price_decimal"),
                    side=side,
                )
            )
        full_client_order_id = str(_field(payload, "clientOrderId", "client_order_id") or "")
        command_id = str(_field(payload, "commandId", "command_id") or "")
        native_client_order_id = native_identifier(full_client_order_id, maximum_length=32)
        params = {
            "tdMode": "isolated",
            "posSide": "net",
            "reduceOnly": reduce_only,
            "timeInForce": tif,
            "clOrdId": native_client_order_id,
        }
        try:
            order = await self._client.create_order(
                symbol,
                order_type.lower(),
                side.lower(),
                canonical(contracts),
                price,
                params,
            )
        except BrokerConnectionError:
            try:
                order = await asyncio.wait_for(
                    self._client.fetch_order_by_client_id(native_client_order_id, symbol),
                    timeout=10.0,
                )
            except Exception:
                order = None
            if order is None:
                raise BrokerOrderError(
                    "OKX Demo perpetual order outcome is unknown; reconciliation is required",
                    code="order_outcome_unknown",
                    details={
                        "client_order_id": full_client_order_id,
                        "reconciliation_required": True,
                        "retry_allowed": False,
                    },
                ) from None
        return order_update(
            order,
            execution_target_id=self._settings.execution_target_id,
            command_id=command_id,
            client_order_id=full_client_order_id,
        )

    async def cancel_order_v2(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        await self.ensure_connected()
        target = str(_field(payload, "executionTargetId", "execution_target_id") or "")
        if target != self._settings.execution_target_id:
            raise BrokerOrderError("Execution target mismatch", code="execution_target_mismatch")
        instrument = str(_field(payload, "instrumentId", "instrument_id") or "")
        symbol = _SYMBOL_BY_INSTRUMENT.get(instrument)
        if symbol is None:
            raise BrokerOrderError("Instrument is not allowlisted")
        broker_order_id = str(_field(payload, "brokerOrderId", "broker_order_id") or "")
        try:
            order = await self._client.cancel_order(broker_order_id, symbol)
        except BrokerConnectionError:
            try:
                order = await asyncio.wait_for(
                    self._client.fetch_order(broker_order_id, symbol),
                    timeout=10.0,
                )
            except Exception:
                order = None
            if order is None or str(order.get("status") or "").lower() in {
                "open",
                "new",
                "live",
            }:
                raise BrokerOrderError(
                    "OKX Demo perpetual cancel outcome is unknown; reconciliation is required",
                    code="cancel_outcome_unknown",
                    details={
                        "broker_order_id": broker_order_id,
                        "reconciliation_required": True,
                        "retry_allowed": False,
                    },
                ) from None
        return order_update(
            order,
            execution_target_id=self._settings.execution_target_id,
            command_id=str(_field(payload, "commandId", "command_id") or ""),
        )

    async def reconcile_v2(self, *, force_runtime_validation: bool = True) -> dict[str, Any]:
        async with self._reconciliation_lock:
            return await self._reconcile_v2_unlocked(
                force_runtime_validation=force_runtime_validation
            )

    async def _reconcile_if_due(self) -> bool:
        """Coalesce websocket bursts into at most one provider fan-out per interval."""

        async with self._reconciliation_lock:
            if (
                self._last_reconciliation_monotonic is not None
                and time.monotonic() - self._last_reconciliation_monotonic
                < self._settings.reconcile_interval_seconds
            ):
                return False
            await self._reconcile_v2_unlocked(force_runtime_validation=False)
            return True

    async def _reconcile_v2_unlocked(self, *, force_runtime_validation: bool) -> dict[str, Any]:
        try:
            await self._validate_runtime_contract(force=force_runtime_validation)
        except Exception:
            self._state = "blocked"
            raise
        balance, positions = await asyncio.gather(
            self._client.fetch_balance(),
            self._client.fetch_positions(list(self._settings.allowed_symbols)),
        )
        mapped_positions: list[dict[str, Any]] = []
        position_risk: list[dict[str, Any]] = []
        for row in positions:
            symbol = str(row.get("symbol") or "")
            if symbol not in self._rules:
                if row.get("contracts") not in (None, 0, "0"):
                    raise BrokerConnectionError("Unexpected non-flat perpetual position")
                continue
            mapped, risk = position_payload(
                row,
                rules=self._rules[symbol],
                account_id=self._settings.account_id,
                execution_target_id=self._settings.execution_target_id,
            )
            # OKX may alternate between omitting a closed position and returning
            # the same position with zero contracts. Both representations are
            # the same flat account state and must reconcile identically.
            if risk is None:
                continue
            mapped_positions.append(mapped)
            position_risk.append(risk)
        orders: dict[str, Mapping[str, Any]] = {}
        trades: dict[str, Mapping[str, Any]] = {}
        funding_rows: dict[str, Mapping[str, Any]] = {}
        reads = await asyncio.gather(
            *(
                coroutine
                for symbol in self._settings.allowed_symbols
                for coroutine in (
                    self._client.fetch_open_orders(symbol),
                    self._client.fetch_closed_orders(symbol),
                    self._client.fetch_my_trades(symbol),
                    self._client.fetch_funding_history(symbol),
                )
            )
        )
        for offset, symbol in enumerate(self._settings.allowed_symbols):
            open_rows, closed_rows, trade_rows, funding_history = reads[offset * 4 : offset * 4 + 4]
            for row in [*open_rows, *closed_rows]:
                order_id = str(row.get("id") or "")
                if order_id:
                    orders[order_id] = row
            for row in trade_rows:
                trade_id = str(row.get("id") or "")
                if trade_id:
                    trades[trade_id] = row
            for row in funding_history:
                row_id = str(row.get("id") or "")
                if row_id:
                    funding_rows[row_id] = row
        self._position_risk = position_risk
        self._funding_ledger = [
            funding_entry(
                row,
                account_id=self._settings.account_id,
                execution_target_id=self._settings.execution_target_id,
            )
            for _, row in sorted(funding_rows.items())
        ]
        snapshot = {
            "schemaVersion": "broker-reconciliation.v1",
            "executionTargetId": self._settings.execution_target_id,
            "orderUpdates": [
                order_update(row, execution_target_id=self._settings.execution_target_id)
                for _, row in sorted(orders.items())
            ],
            "fills": [
                fill(row, execution_target_id=self._settings.execution_target_id)
                for _, row in sorted(trades.items())
            ],
            "positions": mapped_positions,
            "balances": balance_payloads(
                balance,
                account_id=self._settings.account_id,
                execution_target_id=self._settings.execution_target_id,
            ),
        }
        self._snapshot = snapshot
        self._last_reconciliation_monotonic = time.monotonic()
        self._reconciliation_generation += 1
        if self._reconciliation_handler is not None:
            maybe = self._reconciliation_handler(snapshot, self._reconciliation_generation)
            if inspect.isawaitable(maybe):
                await maybe
        return snapshot

    async def native_snapshot(self) -> dict[str, Any]:
        """Refresh a stale native receipt on demand, sharing the provider read."""
        try:
            return self.cached_reconciliation_v2()
        except BrokerConnectionError:
            await self.ensure_connected()
            await self._reconcile_if_due()
            return self.cached_reconciliation_v2()

    def cached_reconciliation_v2(self) -> dict[str, Any]:
        """Return the authoritative snapshot without starting provider I/O."""

        if not self._connected:
            raise BrokerConnectionError("Perpetual context is disconnected")
        if self._snapshot is None or self._last_reconciliation_monotonic is None:
            raise BrokerConnectionError("Perpetual reconciliation snapshot is unavailable")
        age = time.monotonic() - self._last_reconciliation_monotonic
        maximum_age = float(self._settings.reconcile_interval_seconds * 2)
        if age > maximum_age:
            raise BrokerConnectionError(
                "Perpetual reconciliation snapshot is stale",
                details={"age_seconds": round(age, 3), "maximum_age_seconds": maximum_age},
            )
        return copy.deepcopy(self._snapshot)

    async def position_risk_v1(self) -> list[dict[str, Any]]:
        await self.ensure_connected()
        return list(self._position_risk)

    async def funding_ledger_v1(self) -> list[dict[str, Any]]:
        await self.ensure_connected()
        return list(self._funding_ledger)

    def _start_streams(self) -> None:
        if self._stream_tasks or self._closing:
            return
        self._stream_tasks = [
            asyncio.create_task(self._watch_orders(), name="ccxt-perpetual.orders"),
            asyncio.create_task(self._watch_positions(), name="ccxt-perpetual.positions"),
            asyncio.create_task(self._watch_balance(), name="ccxt-perpetual.balance"),
            asyncio.create_task(
                self._market_data_heartbeat(), name="ccxt-perpetual.market-data-heartbeat"
            ),
        ]
        for symbol in self._settings.allowed_symbols:
            task_symbol = symbol.replace("/", "-").replace(":", "-").lower()
            for object_type in ("mark", "index", "funding"):
                self._stream_tasks.append(
                    asyncio.create_task(
                        self._watch_market_data(symbol, object_type),
                        name=f"ccxt-perpetual.{task_symbol}.{object_type}",
                    )
                )

    async def _market_data_heartbeat(self) -> None:
        while True:
            try:
                await asyncio.sleep(_MARK_INDEX_HEARTBEAT_POLL_SECONDS)
                await self._refresh_stale_mark_index()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - websocket remains primary
                LOGGER.warning(
                    "OKX Demo perpetual market-data heartbeat will retry",
                    extra={
                        "event": "broker.crypto.perpetual_market_data_heartbeat_retry",
                        "broker.adapter_id": self.adapter_id,
                        "broker.error_type": type(exc).__name__,
                    },
                )

    async def _refresh_stale_mark_index(
        self, *, observed_at: datetime | None = None
    ) -> int:
        now = observed_at or datetime.now(UTC)
        due: list[tuple[str, str]] = []
        for symbol in self._settings.allowed_symbols:
            by_type = {
                str(row.get("objectType")): row
                for row in self._market_data_cache.get(symbol, [])
            }
            for object_type in ("mark", "index"):
                available_at = str(by_type.get(object_type, {}).get("availableAt") or "")
                try:
                    available = datetime.fromisoformat(available_at.replace("Z", "+00:00"))
                    age = max(0.0, (now - available).total_seconds())
                except ValueError:
                    age = _MARK_INDEX_HEARTBEAT_AGE_SECONDS
                if age >= _MARK_INDEX_HEARTBEAT_AGE_SECONDS:
                    due.append((symbol, object_type))

        if not due:
            return 0

        rows = await asyncio.gather(
            *(
                self._client.fetch_mark_price(symbol)
                if object_type == "mark"
                else self._client.fetch_index_price(symbol)
                for symbol, object_type in due
            ),
            return_exceptions=True,
        )
        refreshed = 0
        failures: list[BaseException] = []
        for (symbol, object_type), row in zip(due, rows, strict=True):
            if isinstance(row, BaseException):
                failures.append(row)
                continue
            self._sequence += 1
            item = market_data_object(
                row,
                object_type=object_type,
                symbol=symbol,
                market_data_target_id=self._settings.market_data_target_id,
                metadata_hash=self._rules[symbol].metadata_hash,
                sequence=self._sequence,
            )
            self._cache_market_object(symbol, item)
            if self._market_data_update_handler is not None:
                await self._market_data_update_handler([item])
            refreshed += 1
        if failures and refreshed == 0:
            raise failures[0]
        return refreshed

    async def _watch_orders(self) -> None:
        retry_delay = 1.0
        while True:
            try:
                rows = await self._client.watch_orders()
                retry_delay = 1.0
                for row in rows:
                    if self._trade_update_handler is not None:
                        await self._trade_update_handler(
                            self._legacy_update(
                                order_update(
                                    row,
                                    execution_target_id=self._settings.execution_target_id,
                                )
                            )
                        )
                    trade = self._client.trade_from_order(row)
                    if trade is not None:
                        await self._publish_trade(trade)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - fail closed on stream loss
                if self._websocket_was_reset(exc) and await self._backfill_private_reset(exc):
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2, 30.0)
                    continue
                await self._stream_failed("orders", exc)
                return

    async def _publish_trade(self, row: Mapping[str, Any]) -> None:
        if self._trade_update_handler is None:
            return
        mapped = fill(row, execution_target_id=self._settings.execution_target_id)
        await self._trade_update_handler(
            TradeUpdate(
                adapter_id=self.adapter_id,
                adapter_order_id=mapped["orderIdentity"]["brokerOrderId"],
                adapter_execution_id=mapped["brokerExecutionId"],
                adapter_metadata=self._trade_metadata(instrument_id=str(mapped["instrumentId"])),
                status="FILLED",
                last_fill_price=float(mapped["priceDecimal"]),
                last_fill_quantity=float(mapped["quantityDecimal"]),
                commission=float(mapped["feeDecimal"]),
                event_time=datetime.fromisoformat(mapped["eventTime"].replace("Z", "+00:00")),
            )
        )

    async def _watch_positions(self) -> None:
        retry_delay = 1.0
        while True:
            try:
                await self._client.watch_positions(list(self._settings.allowed_symbols))
                retry_delay = 1.0
                await self._reconcile_if_due()
                if self._position_update_handler is not None:
                    await self._position_update_handler(await self.get_positions())
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - fail closed on stream loss
                if self._websocket_was_reset(exc) and await self._backfill_private_reset(exc):
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2, 30.0)
                    continue
                await self._stream_failed("positions", exc)
                return

    async def _watch_balance(self) -> None:
        retry_delay = 1.0
        while True:
            try:
                await self._client.watch_balance()
                retry_delay = 1.0
                await self._reconcile_if_due()
                if self._account_update_handler is not None:
                    await self._account_update_handler(await self.get_account_summary())
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - fail closed on stream loss
                if self._websocket_was_reset(exc) and await self._backfill_private_reset(exc):
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2, 30.0)
                    continue
                await self._stream_failed("balance", exc)
                return

    async def _backfill_private_reset(self, exc: Exception) -> bool:
        generation = getattr(exc, "details", {}).get("nextWebsocketGeneration")
        if not self._connected:
            return True
        async with self._reconciliation_lock:
            if generation is not None and generation == self._private_backfill_generation:
                return True
            try:
                await self._reconcile_v2_unlocked(force_runtime_validation=False)
            except Exception:
                return False
            self._private_backfill_generation = generation
        return True

    def _cache_market_object(self, symbol: str, item: dict[str, Any]) -> None:
        by_type = {str(row["objectType"]): row for row in self._market_data_cache.get(symbol, [])}
        by_type[str(item["objectType"])] = item
        self._market_data_cache[symbol] = [
            by_type[object_type]
            for object_type in ("mark", "index", "funding")
            if object_type in by_type
        ]

    async def _watch_market_data(self, symbol: str, object_type: str) -> None:
        retry_delay = 1.0
        while True:
            try:
                if object_type == "mark":
                    row = await self._client.watch_mark_price(symbol)
                elif object_type == "index":
                    row = await self._client.watch_index_price(symbol)
                elif object_type == "funding":
                    # Funding changes on a multi-hour cadence. OKX Demo's funding
                    # websocket can remain silent long enough for CCXT Pro's ping
                    # watchdog to close the shared public connection. A bounded
                    # REST refresh preserves freshness without disrupting the live
                    # mark and index streams.
                    row = await self._client.fetch_funding_rate(symbol)
                else:
                    raise ValueError("Unsupported perpetual market-data stream")
                retry_delay = 1.0
                self._sequence += 1
                item = market_data_object(
                    row,
                    object_type=object_type,
                    symbol=symbol,
                    market_data_target_id=self._settings.market_data_target_id,
                    metadata_hash=self._rules[symbol].metadata_hash,
                    sequence=self._sequence,
                )
                self._cache_market_object(symbol, item)
                if self._market_data_update_handler is not None:
                    await self._market_data_update_handler([item])
                if object_type == "funding":
                    await asyncio.sleep(
                        min(
                            float(self._settings.reconcile_interval_seconds),
                            _FUNDING_REFRESH_INTERVAL_SECONDS,
                        )
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - fail closed on stream loss
                if self._websocket_was_reset(exc):
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2, 30.0)
                    continue
                await self._stream_failed(f"{object_type}_market_data", exc)
                return

    @staticmethod
    def _websocket_was_reset(exc: Exception) -> bool:
        details = getattr(exc, "details", None)
        return bool(isinstance(details, Mapping) and details.get("websocketResetHandled") is True)

    async def _stream_failed(self, stream: str, exc: Exception) -> None:
        self._state = "blocked"
        self._reconnect_reason = f"{stream}_stream_failed"
        details = getattr(exc, "details", None)
        self._last_stream_failure = {
            "stream": stream,
            "errorType": type(exc).__name__,
            **(
                {
                    "operation": str(details.get("operation") or ""),
                    "providerErrorType": str(details.get("error_type") or ""),
                    "websocketBoundary": str(details.get("websocketBoundary") or ""),
                }
                if isinstance(details, Mapping)
                else {}
            ),
            "occurredAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        }
        await self._notify_connection(
            "disconnected",
            {
                "adapter_id": self.adapter_id,
                "reason": self._reconnect_reason,
                "error_type": type(exc).__name__,
                "reconciliation_required": True,
                "executionTargetId": self._settings.execution_target_id,
                "marketDataTargetId": self._settings.market_data_target_id,
            },
        )
        if not self._closing and (self._recovery_task is None or self._recovery_task.done()):
            self._recovery_task = asyncio.create_task(
                self._recover_streams(), name="ccxt-perpetual.recovery"
            )

    async def _recover_streams(self) -> None:
        attempt = 0
        while self._connected and not self._closing:
            attempt += 1
            delay = min(30.0, float(2 ** (attempt - 1)))
            await asyncio.sleep(delay + random.uniform(0.0, delay * 0.25))
            try:
                await self.reconcile_v2()
                current = asyncio.current_task()
                stale, self._stream_tasks = self._stream_tasks, []
                for task in stale:
                    if task is not current and not task.done():
                        task.cancel()
                for task in stale:
                    if task is not current:
                        with suppress(asyncio.CancelledError):
                            await task
                self._generation += 1
                self._start_streams()
                self._state = "trading_ready"
                self._reconnect_reason = "stream_recovered"
                await self._notify_connection(
                    "connected",
                    {
                        **self.connection_diagnostics(),
                        "reconciled": True,
                        "executionTargetId": self._settings.execution_target_id,
                        "marketDataTargetId": self._settings.market_data_target_id,
                    },
                )
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._reconnect_reason = f"reconciliation_failed:{type(exc).__name__}"

    def set_trade_update_handler(
        self, handler: Callable[[TradeUpdate], Awaitable[None]] | None
    ) -> None:
        self._trade_update_handler = handler

    def set_position_update_handler(
        self, handler: Callable[[list[PositionItem]], Awaitable[None]] | None
    ) -> None:
        self._position_update_handler = handler

    def set_account_update_handler(
        self, handler: Callable[[list[AccountSummaryItem]], Awaitable[None]] | None
    ) -> None:
        self._account_update_handler = handler

    def set_reconciliation_handler(
        self, handler: Callable[[Mapping[str, Any], int], Awaitable[None] | None] | None
    ) -> None:
        self._reconciliation_handler = handler

    def set_market_data_update_handler(
        self,
        handler: Callable[[list[dict[str, Any]]], Awaitable[None]] | None,
    ) -> None:
        self._market_data_update_handler = handler

    def add_connection_listener(
        self, listener: Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
    ) -> None:
        self._connection_listeners.append(listener)

    def remove_connection_listener(
        self, listener: Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
    ) -> None:
        if listener in self._connection_listeners:
            self._connection_listeners.remove(listener)

    def add_resub_task(self, factory: Callable[[], Awaitable[None]]) -> None:
        self._resub_tasks.append(factory)

    async def _notify_connection(self, state: str, payload: Mapping[str, Any]) -> None:
        for listener in tuple(self._connection_listeners):
            maybe = listener(state, payload)
            if inspect.isawaitable(maybe):
                await maybe

    async def get_account_summary(self, account: str | None = None) -> list[AccountSummaryItem]:
        await self.ensure_connected()
        balances = {row["balanceType"]: row for row in (self._snapshot or {}).get("balances", [])}
        summary = [
            AccountSummaryItem(
                account=account or self._settings.account_id,
                tag=tag,
                value=str(balances.get(balance_type, {}).get("amountDecimal", "0")),
                currency="USDT",
            )
            for tag, balance_type in (
                ("NetLiquidation", "EQUITY"),
                ("AvailableFunds", "AVAILABLE"),
                ("InitialMargin", "MARGIN_USED"),
            )
        ]
        summary.append(
            AccountSummaryItem(
                account=account or self._settings.account_id,
                tag="AssetClass",
                value="CRYPTO_PERPETUAL",
                currency="",
            )
        )
        return summary

    async def get_account_pnl(
        self,
        account: str | None = None,
        *,
        model_code: str | None = None,
        timeout: float = 5.0,
    ) -> dict[str, float | None]:
        del account, model_code, timeout
        return {
            "daily_pnl": None,
            "unrealized_pnl": sum(
                float(item["unrealizedPnlDecimal"]) for item in self._position_risk
            ),
            "realized_pnl": None,
        }

    async def get_positions(self) -> list[PositionItem]:
        await self.ensure_connected()
        return [
            PositionItem(
                account=self._settings.account_id,
                contract_id=None,
                symbol=item["instrumentId"],
                sec_type="CRYPTO_PERPETUAL",
                exchange="OKX",
                currency="USDT",
                position=float(item["quantityDecimal"]),
                avg_cost=float(item["averagePriceDecimal"] or 0),
            )
            for item in (self._snapshot or {}).get("positions", [])
            if item["quantityDecimal"] != "0"
        ]

    async def request_open_orders(self) -> list[TradeUpdate]:
        await self.ensure_connected()
        return [
            self._legacy_update(item)
            for item in (self._snapshot or {}).get("orderUpdates", [])
            if item["status"] in {"PENDING_SUBMIT", "SUBMITTED", "PARTIALLY_FILLED"}
        ]

    async def request_completed_orders(self) -> list[TradeUpdate]:
        await self.ensure_connected()
        return [
            self._legacy_update(item)
            for item in (self._snapshot or {}).get("orderUpdates", [])
            if item["status"] not in {"PENDING_SUBMIT", "SUBMITTED", "PARTIALLY_FILLED"}
        ]

    async def request_executions(self, since: Any = None) -> list[TradeUpdate]:
        del since
        await self.ensure_connected()
        return [
            TradeUpdate(
                adapter_id=self.adapter_id,
                adapter_order_id=item["orderIdentity"]["brokerOrderId"],
                adapter_execution_id=item["brokerExecutionId"],
                adapter_metadata=self._trade_metadata(instrument_id=str(item["instrumentId"])),
                status="FILLED",
                last_fill_price=float(item["priceDecimal"]),
                last_fill_quantity=float(item["quantityDecimal"]),
                commission=float(item["feeDecimal"]),
                event_time=datetime.fromisoformat(item["eventTime"].replace("Z", "+00:00")),
            )
            for item in (self._snapshot or {}).get("fills", [])
        ]

    def _legacy_update(self, item: Mapping[str, Any]) -> TradeUpdate:
        return TradeUpdate(
            adapter_id=self.adapter_id,
            adapter_order_id=str(item["identity"]["brokerOrderId"]),
            adapter_metadata=self._trade_metadata(instrument_id=str(item["instrumentId"])),
            status=str(item["status"]),
            filled=float(item["cumulativeFilledDecimal"]),
            remaining=float(item["remainingDecimal"]),
            avg_fill_price=(
                float(item["averageFillPriceDecimal"])
                if item.get("averageFillPriceDecimal") is not None
                else None
            ),
            client_order_id=str(item["clientOrderId"]),
            event_time=datetime.fromisoformat(str(item["eventTime"]).replace("Z", "+00:00")),
        )

    def _trade_metadata(self, *, instrument_id: str) -> dict[str, Any]:
        return {
            "schemaVersion": 1,
            "native": {"venue": "OKX"},
            "diagnostics": {},
            "extensions": {
                "executionTargetId": self._settings.execution_target_id,
                "assetClass": "CRYPTO_PERPETUAL",
                "instrumentId": instrument_id,
            },
        }

    async def place_stock_order(self, request: StockOrderRequest) -> OrderResult:
        del request
        raise BrokerCapabilityError("Perpetual adapter requires Broker V2 orders")

    async def place_future_order(self, request: FutureOrderRequest) -> OrderResult:
        del request
        raise BrokerCapabilityError("Perpetual adapter requires Broker V2 orders")

    async def place_option_order(self, request: OptionOrderRequest) -> OrderResult:
        del request
        raise BrokerCapabilityError("Perpetual adapter does not support options")

    async def cancel_order(self, order_id: int | str) -> None:
        del order_id
        raise BrokerCapabilityError("Perpetual adapter requires target-scoped V2 cancel")
