"""Internal perpetual execution context for the unified OKX adapter."""

from __future__ import annotations

import asyncio
import inspect
import logging
import random
import time
from collections import OrderedDict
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
    fill,
    decimal,
    IncompletePositionRisk,
    market_data_object,
    order_status,
    order_update,
    position_contracts,
    position_payload,
    timestamp,
)
from .private_state import Snapshot, push_rows, remember
from .quantizer import NATIVE_SWAPS, PerpetualMarketRules, canonical, instrument_id, native_identifier
from .settings import CCXTCryptoPerpetualSettings

LOGGER = logging.getLogger(__name__)

_SYMBOL_BY_INSTRUMENT = {instrument_id(symbol): symbol for symbol in NATIVE_SWAPS}

# The risk domain expires funding inputs after 60 seconds. Refreshing on the
# account snapshot freshness window (60 seconds by default) guarantees a stale-data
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
        self._account_uid = ""
        self._account = Snapshot("account")
        self._positions = Snapshot("positions")
        self._private_ready = asyncio.Event()
        self._private_failure: Exception | None = None
        self._order_subscription_ready = False
        self._orders: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._fills: OrderedDict[tuple[str, str], dict[str, Any]] = OrderedDict()
        self._sequence = 0
        self._connect_lock = asyncio.Lock()
        self._policy_lock = asyncio.Lock()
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
        self._connection_listeners: list[
            Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
        ] = []
        self._resub_tasks: list[Callable[[], Awaitable[None]]] = []

    async def start(self) -> None:
        await self.connect()

    async def connect(self) -> None:
        async with self._connect_lock:
            if self._connected:
                return
            self._closing = False
            try:
                await self._activate_streams()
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
            self._connected_since = datetime.now(UTC)
            await self._notify_connected()

    async def _activate_streams(self) -> None:
        async with self._policy_lock:
            await self._validate_runtime_contract(force=True)
        await self._refresh_market_data_cache()
        self._generation += 1
        self._reset_private_observations()
        generation = self._generation
        self._start_private_streams(generation)
        try:
            async with asyncio.timeout(self._settings.request_timeout_ms / 1000):
                await self._private_ready.wait()
                if self._private_failure is not None:
                    raise self._private_failure
                await self._client.wait_order_subscription()
                if generation != self._generation:
                    raise BrokerConnectionError("OKX private connection changed during startup")
                self._order_subscription_ready = True
                self._validate_private_observations()
        except (asyncio.CancelledError, Exception):
            self._generation += 1
            self._reset_private_observations()
            await self._stop_streams()
            await self._client.close_private_streams()
            raise

    async def _notify_connected(self) -> None:
        self._start_market_streams()
        self._state = "trading_ready"
        await self._notify_connection("connected", {
            **self.connection_diagnostics(),
            "executionTargetId": self._settings.execution_target_id,
            "marketDataTargetId": self._settings.market_data_target_id,
        })

    def _reset_private_observations(self) -> None:
        self._account = Snapshot("account")
        self._positions = Snapshot("positions")
        self._private_ready.clear()
        self._private_failure = None
        self._order_subscription_ready = False
        for order_id in tuple(self._orders):
            if self._orders[order_id]["status"] in {"SUBMITTED", "PARTIALLY_FILLED"}:
                del self._orders[order_id]

    async def close(self) -> None:
        self._closing = True
        self._connected = False
        self._generation += 1
        self._reset_private_observations()
        await self._cancel_recovery()
        await self._stop_streams()
        await self._client.close()
        self._state = "disconnected"

    async def _stop_streams(self) -> None:
        tasks, self._stream_tasks = self._stream_tasks, []
        for task in tasks:
            task.cancel()
        for task in tasks:
            with suppress(asyncio.CancelledError):
                await task

    async def disconnect(self, reason: str | None = None) -> None:
        self._connected = False
        self._generation += 1
        self._reset_private_observations()
        await self._cancel_recovery()
        await self._stop_streams()
        await self._client.close_private_streams()
        self._reconnect_reason = reason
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
        for factory in tuple(self._resub_tasks):
            await factory()

    async def ensure_connected(self) -> None:
        if not self._connected:
            raise BrokerConnectionError("OKX perpetual adapter is not connected")

    def connection_state_snapshot(self) -> BrokerConnectionState:
        return BrokerConnectionState(
            connected=self._connected,
            adapter=self.adapter_id,
            state=self._state,
            connected_since=self._connected_since,
            reconnect_reason=self._reconnect_reason,
            host=("OKX Demo" if self._settings.sandbox else "OKX Production") if self._connected else None,
        )

    def funding_ledger_coverage(self) -> str:
        if not self._settings.sandbox and callable(getattr(self._client, "fetch_funding_bills", None)):
            return "broker_bill_read"
        return "unavailable"

    def connection_diagnostics(self) -> dict[str, Any]:
        account_age, position_age = self._private_ages()
        ready = self._private_observations_ready()
        return {
            "adapter_id": self.adapter_id,
            "state": self._state,
            "generation": self._generation,
            "privateObservationGeneration": self._generation,
            "privateObservationsReady": ready,
            "accountObservationAgeSeconds": account_age,
            "positionObservationAgeSeconds": position_age,
            "orderCoverage": "callbacks_only",
            "fundingLedgerCoverage": self.funding_ledger_coverage(),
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
        account_mode_matches = account_level in {"2", "3"} and account_config.get("posMode") == "net_mode"
        if "BTC/USD:USDC" in rules and account_config.get("settleCcy") != "USDC":
            raise BrokerConnectionError("OKX USD-margined settlement currency differs from the configured product")
        uid = str(account_config.get("uid") or "")
        if not uid or (self._account_uid and self._account_uid != uid):
            raise BrokerConnectionError("OKX perpetual configured account identity is missing or changed")
        self._account_uid = uid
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
                not bool(mode.get("hedged")) and margin_mode == "isolated" and values == [str(self._settings.fixed_leverage)]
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
                "quoteCurrency": rule.symbol.split("/", 1)[1].split(":", 1)[0],
                "settlementCurrency": rule.symbol.split(":", 1)[1],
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
                "valuationPolicyId": f"crypto.perpetual.linear.{rule.symbol.split(':', 1)[1].lower()}.v1",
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

    async def watch_ticker(self, symbol: str) -> Mapping[str, Any]:
        await self.ensure_connected()
        return await self._client.watch_ticker(symbol)

    async def watch_ohlcv(self, symbol: str, timeframe: str) -> list[list[Any]]:
        await self.ensure_connected()
        return await self._client.watch_ohlcv(symbol, timeframe)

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
        generation = self._generation
        try:
            async with self._policy_lock:
                await self._validate_runtime_contract(force=False)
        except Exception as exc:
            await self._stream_failed("execution_policy", exc)
            raise
        if generation != self._generation:
            raise BrokerOrderError("OKX private connection changed during order validation")
        self._validate_private_observations()
        positions, position_risk = self._position_observations()
        if position_risk is None:
            raise BrokerOrderError("OKX position risk fields are incomplete", code="position_risk_unknown")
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
                    for item in positions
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
            raise BrokerOrderError(
                "OKX perpetual order outcome is unknown; await the original provider callback",
                code="order_outcome_unknown",
                details={"client_order_id": full_client_order_id, "callback_required": True, "retry_allowed": False},
            ) from None
        update = order_update(
            {**order, "symbol": order.get("symbol") or symbol},
            execution_target_id=self._settings.execution_target_id,
            command_id=command_id,
            client_order_id=full_client_order_id,
        )
        if not update["identity"]["brokerOrderId"]:
            raise BrokerOrderError(
                "OKX perpetual order acknowledgement has no order ID",
                code="order_outcome_unknown",
                details={"client_order_id": full_client_order_id, "callback_required": True, "retry_allowed": False},
            )
        return update

    async def cancel_order_v2(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        await self.ensure_connected()
        target = str(_field(payload, "executionTargetId", "execution_target_id") or "")
        if target != self._settings.execution_target_id:
            raise BrokerOrderError("Execution target mismatch", code="execution_target_mismatch")
        instrument = str(_field(payload, "instrumentId", "instrument_id") or "")
        symbol = _SYMBOL_BY_INSTRUMENT.get(instrument)
        if symbol is None:
            raise BrokerOrderError("Instrument is not allowlisted")
        broker_order_id = str(_field(payload, "brokerOrderId", "broker_order_id") or "").strip()
        command_id = str(_field(payload, "commandId", "command_id") or "").strip()
        if not broker_order_id or not command_id:
            raise BrokerOrderError("Broker order ID and command ID are required")
        pending = BrokerOrderError(
            "OKX perpetual cancel outcome is unknown; await the original provider callback",
            code="cancel_outcome_unknown",
            details={"broker_order_id": broker_order_id, "callback_required": True, "retry_allowed": False},
        )
        try:
            order = await self._client.cancel_order(broker_order_id, symbol)
        except BrokerConnectionError:
            raise pending from None
        if order_status(order) not in {"CANCELLED", "FILLED", "EXPIRED"}:
            raise pending
        update = order_update({**order, "symbol": order.get("symbol") or symbol},
            execution_target_id=target, command_id=command_id)
        if update["identity"]["brokerOrderId"] != broker_order_id or update["instrumentId"] != instrument:
            raise pending
        return update

    def _private_ages(self) -> tuple[float | None, float | None]:
        now = time.monotonic()
        return (
            None if self._account.observed_at is None else max(0.0, now - self._account.observed_at),
            None if self._positions.observed_at is None else max(0.0, now - self._positions.observed_at),
        )

    def _private_observations_ready(self) -> bool:
        maximum_age = self._settings.reconcile_interval_seconds * 2
        return (
            self._order_subscription_ready
            and self._account.ready
            and self._positions.ready
            and all(age is not None and age <= maximum_age for age in self._private_ages())
        )

    def _validate_private_observations(self) -> None:
        if not self._private_observations_ready():
            raise BrokerConnectionError("OKX private account observations are incomplete or stale")

    def _position_observations(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]] | None]:
        positions, risks = [], []
        complete_risk = True
        rules_by_id = {rule.native_instrument_id: rule for rule in self._rules.values()}
        for row in self._positions.rows.values():
            if not position_contracts(row):
                continue
            rules = rules_by_id[row["instId"]]
            observation = {"info": row}
            try:
                position, risk = position_payload(observation, rules=rules,
                    account_id=self._settings.account_id, execution_target_id=self._settings.execution_target_id)
            except IncompletePositionRisk as exc:
                position, risk = exc.position, None
                complete_risk = False
            positions.append(position)
            if risk is not None:
                risks.append(risk)
        return positions, risks if complete_risk else None

    async def position_risk_v1(self) -> list[dict[str, Any]]:
        await self.ensure_connected()
        self._validate_private_observations()
        _, risk = self._position_observations()
        if risk is None:
            raise BrokerConnectionError("OKX position risk fields are incomplete")
        return risk

    async def funding_ledger_v1(self) -> list[dict[str, Any]]:
        await self.ensure_connected()
        read_bills = getattr(self._client, "fetch_funding_bills", None)
        if self._settings.sandbox or not callable(read_bills):
            raise BrokerCapabilityError(
                "OKX itemized funding receipts are unavailable in this connection",
                code="funding_ledger_unavailable",
            )
        generation = self._generation
        bills: dict[str, dict[str, Any]] = {}
        for rule in self._rules.values():
            currency = rule.symbol.rsplit(":", 1)[1]
            for subtype in ("173", "174"):
                for row in await read_bills(rule.native_instrument_id, subtype):
                    if (row.get("instId") != rule.native_instrument_id or row.get("subType") != subtype
                            or row.get("instType") != "SWAP" or row.get("ccy") != currency
                            or row.get("pnl") in (None, "") or row.get("ts") in (None, "")):
                        raise BrokerConnectionError("OKX returned an unattributable funding bill")
                    bill_id = str(row["billId"])
                    event = timestamp(row["ts"])
                    observed = timestamp()
                    amount = decimal(row["pnl"])
                    if (subtype == "173" and amount > 0) or (subtype == "174" and amount < 0):
                        raise BrokerConnectionError("OKX funding side conflicts with the signed bill amount")
                    entry = {
                        "schemaVersion": "funding-ledger-entry.v1",
                        "fundingEntryId": f"{self._settings.execution_target_id}:{bill_id}",
                        "brokerLedgerId": bill_id,
                        "accountId": self._settings.account_id,
                        "executionTargetId": self._settings.execution_target_id,
                        "instrumentId": instrument_id(rule.symbol),
                        "amountDecimal": canonical(amount),
                        "currency": currency,
                        "source": "BROKER_ACTUAL",
                        "eventTime": event,
                        "availableAt": observed,
                        "reconciledAt": observed,
                    }
                    if bill_id in bills and any(bills[bill_id][key] != entry[key]
                                                for key in ("instrumentId", "amountDecimal", "eventTime", "currency")):
                        raise BrokerConnectionError("OKX returned conflicting funding bills")
                    bills.setdefault(bill_id, entry)
        if generation != self._generation:
            raise BrokerConnectionError("OKX connection changed while reading funding bills")
        return sorted(bills.values(), key=lambda entry: (entry["eventTime"], entry["brokerLedgerId"]))

    async def strategy_market_state_v1(self, instrument: str) -> dict[str, Any]:
        risks = await self.position_risk_v1()
        if instrument not in {instrument_id(rule.symbol) for rule in self._rules.values()}:
            raise BrokerConnectionError("OKX perpetual instrument is unavailable")
        position = next((item for item in risks if item["instrumentId"] == instrument), None)
        return {
            "accountId": self._settings.account_id,
            "executionTargetId": self._settings.execution_target_id,
            "positionDecimal": position["signedContractsDecimal"] if position is not None else "0",
        }

    def _start_private_streams(self, generation: int) -> None:
        self._stream_tasks = [
            asyncio.create_task(self._watch_private(stream, generation), name=f"ccxt-perpetual.{stream}")
            for stream in ("orders", "positions", "balance")
        ]
    def _start_market_streams(self) -> None:
        self._stream_tasks.append(asyncio.create_task(
            self._market_data_heartbeat(), name="ccxt-perpetual.market-data-heartbeat"
        ))
        for symbol in self._settings.allowed_symbols:
            task_symbol = symbol.replace("/", "-").replace(":", "-").lower()
            for object_type in ("mark", "index", "funding"):
                self._stream_tasks.append(
                    asyncio.create_task(
                        self._watch_market_data(symbol, object_type, already_seeded=True),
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

    async def _watch_private(self, stream: str, generation: int) -> None:
        try:
            while generation == self._generation:
                frame = await self._client.watch_private_frame(stream)
                if generation != self._generation:
                    return
                if stream == "orders":
                    for row in push_rows(frame, "orders", self._account_uid):
                        if generation != self._generation:
                            return
                        await self._accept_order(row)
                    continue
                self._accept_account_observation(stream, frame)
                if not (self._positions.ready and self._account.ready):
                    continue
                self._private_ready.set()
                if self._state != "trading_ready":
                    continue
                if stream == "positions" and self._position_update_handler is not None:
                    await self._position_update_handler(await self.get_positions())
                if stream == "balance" and self._account_update_handler is not None:
                    await self._account_update_handler(await self.get_account_summary())
        except Exception as exc:
            if generation == self._generation:
                await self._stream_failed(stream, exc)

    def _accept_account_observation(self, stream: str, frame: Mapping[str, Any]) -> None:
        now = time.monotonic()
        if stream == "balance":
            accounts = push_rows(frame, "account", self._account_uid)
            balances = []
            if not accounts:
                raise BrokerConnectionError("OKX account callback lacks its account record")
            for account in accounts:
                details = account.get("details")
                if not isinstance(details, list):
                    raise BrokerConnectionError("OKX account callback lacks currency details")
                balances.extend(details)
            self._account.accept(frame, balances, identity="ccy", observed_at=now)
            for currency in {symbol.split(":", 1)[1] for symbol in self._settings.allowed_symbols}:
                balance = self._account.rows.get(currency)
                if balance is not None and any(balance.get(field) in (None, "") for field in ("eq", "cashBal", "availEq")):
                    raise BrokerConnectionError(f"OKX {currency} funds fields are incomplete")
            return
        rows = push_rows(frame, "positions", self._account_uid)
        allowed = {rule.native_instrument_id for rule in self._rules.values()}
        for row in rows:
            if not row.get("instId") or row.get("pos") in (None, ""):
                raise BrokerConnectionError("OKX position callback lacks instrument or quantity")
            if position_contracts(row) and (
                row["instId"] not in allowed or row.get("instType") != "SWAP"
                or row.get("posSide") != "net" or row.get("mgnMode") != "isolated"
                or str(row.get("lever") or "") != str(self._settings.fixed_leverage)
            ):
                raise BrokerConnectionError("Unexpected non-flat OKX perpetual position")
        self._positions.accept(frame, rows, identity="instId", observed_at=now)

    async def _accept_order(self, row: Mapping[str, Any]) -> None:
        allowed = {rule.native_instrument_id for rule in self._rules.values()}
        if row.get("instId") not in allowed:
            return
        if not row.get("ordId") or not row.get("uTime") or not row.get("state"):
            raise BrokerConnectionError("OKX order callback lacks order identity, state, or time")
        generation = self._generation
        update = order_update({"info": row}, execution_target_id=self._settings.execution_target_id)
        order_id = update["identity"]["brokerOrderId"]
        previous = self._orders.get(order_id)
        working = {"SUBMITTED", "PARTIALLY_FILLED"}
        if previous is None or (
            previous["eventTime"] <= update["eventTime"]
            and (previous["status"] in working or update["status"] not in working)
            and any(previous[key] != update[key] for key in (
                "status", "cumulativeFilledDecimal", "remainingDecimal", "averageFillPriceDecimal",
            ))
        ):
            if self._trade_update_handler is not None:
                await self._trade_update_handler(self._legacy_update(update))
            if generation == self._generation:
                remember(self._orders, order_id, update)
        if generation != self._generation:
            return
        trade_id = str(row.get("tradeId") or "")
        if trade_id in {"", "-1"} or not decimal(row.get("fillSz")):
            return
        if row.get("fillPx") in (None, "", "0") or not row.get("fillTime") or row.get("side") not in {"buy", "sell"}:
            raise BrokerConnectionError("OKX execution callback lacks price, side, or time")
        mapped = fill({"info": row}, execution_target_id=self._settings.execution_target_id)
        key = (mapped["instrumentId"], trade_id)
        previous_fill = self._fills.get(key)
        if previous_fill is not None and (
            previous_fill["feeDecimal"] is not None or mapped["feeDecimal"] is None
        ):
            return
        if self._trade_update_handler is not None:
            await self._trade_update_handler(self._legacy_fill(mapped))
        remember(self._fills, key, mapped)

    def _legacy_fill(self, mapped: Mapping[str, Any]) -> TradeUpdate:
        metadata = self._trade_metadata(instrument_id=str(mapped["instrumentId"]))
        metadata["native"].update({
            "fillPriceDecimal": mapped["priceDecimal"],
            "fillQuantityDecimal": mapped["quantityDecimal"],
        })
        if mapped["feeDecimal"] is not None:
            metadata["native"]["fee"] = {"amount": mapped["feeDecimal"], "currency": mapped["feeCurrency"]}
        return TradeUpdate(
            adapter_id=self.adapter_id,
            adapter_order_id=mapped["orderIdentity"]["brokerOrderId"],
            adapter_execution_id=mapped["brokerExecutionId"],
            adapter_metadata=metadata,
            status=None,
            last_fill_price=float(mapped["priceDecimal"]),
            last_fill_quantity=float(mapped["quantityDecimal"]),
            commission=float(mapped["feeDecimal"]) if mapped["feeDecimal"] is not None else None,
            event_time=datetime.fromisoformat(mapped["eventTime"].replace("Z", "+00:00")),
        )

    def _cache_market_object(self, symbol: str, item: dict[str, Any]) -> None:
        by_type = {str(row["objectType"]): row for row in self._market_data_cache.get(symbol, [])}
        by_type[str(item["objectType"])] = item
        self._market_data_cache[symbol] = [
            by_type[object_type]
            for object_type in ("mark", "index", "funding")
            if object_type in by_type
        ]

    async def _watch_market_data(
        self, symbol: str, object_type: str, *, already_seeded: bool = False
    ) -> None:
        retry_delay = 1.0
        funding_interval = min(float(self._settings.reconcile_interval_seconds),
                               _FUNDING_REFRESH_INTERVAL_SECONDS)
        if already_seeded and object_type == "funding":
            await asyncio.sleep(funding_interval)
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
                    await asyncio.sleep(funding_interval)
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
        self._generation += 1
        self._reset_private_observations()
        self._private_failure = exc
        self._private_ready.set()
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
        if not self._connected:
            return
        await self._notify_connection(
            "disconnected",
            {
                "adapter_id": self.adapter_id,
                "reason": self._reconnect_reason,
                "error_type": type(exc).__name__,
                "callback_required": True,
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
                await self._stop_streams()
                await self._client.close_private_streams()
                await self._activate_streams()
                self._reconnect_reason = "stream_recovered"
                await self._notify_connected()
                for factory in tuple(self._resub_tasks):
                    await factory()
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._reconnect_reason = f"private_subscription_failed:{type(exc).__name__}"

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
        self._validate_private_observations()
        _, risks = self._position_observations()
        summary = []
        for currency in sorted({symbol.split(":", 1)[1] for symbol in self._settings.allowed_symbols}):
            balance = self._account.rows.get(currency, {})
            values = [
                ("NetLiquidation", canonical(decimal(balance.get("eq")))),
                ("AvailableFunds", canonical(decimal(balance.get("availEq")))),
            ]
            if risks is not None:
                margin = sum(decimal(row["initialMarginDecimal"]) for row in risks if row["settlementCurrency"] == currency)
                values.append(("InitialMargin", canonical(margin)))
            summary.extend(AccountSummaryItem(account=account or self._settings.account_id, tag=tag,
                            value=value, currency=currency) for tag, value in values)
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
        await self.ensure_connected()
        self._validate_private_observations()
        values = [row.get("upl") for row in self._positions.rows.values() if position_contracts(row)]
        return {
            "daily_pnl": None,
            "unrealized_pnl": None if any(value in (None, "") for value in values)
                else float(sum(decimal(value) for value in values)),
            "realized_pnl": None,
        }

    async def get_positions(self) -> list[PositionItem]:
        await self.ensure_connected()
        self._validate_private_observations()
        positions, _ = self._position_observations()
        return [
            PositionItem(
                account=self._settings.account_id,
                contract_id=None,
                symbol=item["instrumentId"],
                sec_type="CRYPTO_PERPETUAL",
                exchange="OKX",
                currency=item["settlementCurrency"],
                position=float(item["quantityDecimal"]),
                avg_cost=float(item["averagePriceDecimal"] or 0),
            )
            for item in positions
            if item["quantityDecimal"] != "0"
        ]

    async def request_open_orders(self) -> list[TradeUpdate]:
        await self.ensure_connected()
        return [
            self._legacy_update(item)
            for item in self._orders.values()
            if item["status"] in {"PENDING_SUBMIT", "SUBMITTED", "PARTIALLY_FILLED"}
        ]

    async def read_strategy_order(self, instrument: str, client_order_id: str) -> list[TradeUpdate]:
        await self.ensure_connected()
        symbol = _SYMBOL_BY_INSTRUMENT.get(instrument)
        rule = self._rules.get(symbol)
        if rule is None:
            raise BrokerConnectionError("The retained OKX perpetual instrument is unavailable")
        order, trades = await self._client.read_order_snapshot(symbol, rule.native_instrument_id, client_order_id)
        target = self._settings.execution_target_id
        observed = order_update({"info": order["info"], "symbol": symbol}, execution_target_id=target)
        return [self._legacy_update(observed), *(
            self._legacy_fill(fill({"info": trade["info"], "symbol": symbol}, execution_target_id=target)) for trade in trades
        )]

    async def request_completed_orders(self) -> list[TradeUpdate]:
        await self.ensure_connected()
        return [
            self._legacy_update(item)
            for item in self._orders.values()
            if item["status"] not in {"PENDING_SUBMIT", "SUBMITTED", "PARTIALLY_FILLED"}
        ]

    async def request_executions(self, since: Any = None) -> list[TradeUpdate]:
        del since
        await self.ensure_connected()
        return [self._legacy_fill(item) for item in self._fills.values()]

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
