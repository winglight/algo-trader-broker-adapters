"""Alpaca Paper Broker SDK adapter."""

from __future__ import annotations

import asyncio
import inspect
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, AsyncIterator, Awaitable, Callable, Iterable, Mapping

from algo_trader_broker_sdk import (
    AccountSummaryItem,
    BrokerAdapterManifest,
    BrokerCapabilities,
    BrokerConnectionError,
    BrokerConnectionState,
    BrokerContractError,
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
    SubmissionGate,
    TickByTickBidAsk,
    TickByTickLast,
    TickByTickMidPoint,
    TradeUpdate,
)
from algo_trader_broker_sdk.options import OptionVerifiedAccount
from algo_trader_broker_sdk.options_events import OptionEventHandler, OptionRawEvent

from .clients import AlpacaClients, duration_window
from .errors import outcome_unknown, unsupported
from .mapping import (
    asset_is_active,
    map_account,
    map_bar,
    map_order_result,
    map_trade_update,
    number,
    text,
    utc_datetime,
    value,
)
from .settings import AlpacaPaperSettings
from ._version import VERSION
from .raw_stream import CapturedTradeFrame, decode_native
from .options_reads import AlpacaOptionReads, now_wire
from .option_callbacks import OptionCallbacks
from .stock_callbacks import StockCallbacks, WORKING


_ORDER_TYPES = {"MKT", "LMT", "STP", "STP LMT"}
_TIFS = {"DAY", "GTC"}


def _option_order(order):
    return (text(value(order, "asset_class")).lower() == "us_option"
            or text(value(order, "order_class")).lower() == "mleg"
            or text(value(order, "client_order_id")).startswith("atiopt_")
            or any(_option_order(leg) for leg in (value(order, "legs") or ())))


def _equity_order(order):
    return text(value(order, "asset_class")) == "us_equity" and not _option_order(order)


class AlpacaPaperAdapter(AlpacaOptionReads):
    adapter_id = "alpaca_paper"

    def __init__(self, settings: Mapping[str, Any], *, backend: Any | None = None) -> None:
        self._settings = AlpacaPaperSettings.from_mapping(settings)
        self._backend = backend or AlpacaClients(self._settings)
        self._connected = False
        self._connected_since: datetime | None = None
        self._reconnect_reason: str | None = None
        self._account_id: str | None = None
        self._stock_callbacks = StockCallbacks()
        self._option_callbacks = OptionCallbacks()
        self._trade_update_handler: Callable[[TradeUpdate], Awaitable[None]] | None = None
        self._account_update_handler: Callable[[list[AccountSummaryItem]], Awaitable[None]] | None = None
        self._connection_listeners: list[
            Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
        ] = []
        self._resub_tasks: list[Callable[[], Awaitable[None]]] = []
        self._lifecycle_lock = asyncio.Lock()
        self._stream_reconnect_task: asyncio.Task[None] | None = None
        self._option_event_binding: OptionVerifiedAccount | None = None
        self._option_account_binding: OptionVerifiedAccount | None = None
        self._option_recovery_bindings = {}
        self._option_evidence_handler = None

    def bind_option_account(self, verified):
        if (type(verified) is not OptionVerifiedAccount or verified.broker != "ALPACA" or verified.scope.environment != self._settings.environment
                or not self._connected or verified.native_account_ref != self._account_id):
            raise BrokerContractError("Option request differs from the connected verified Alpaca account")
        if verified in self._option_recovery_bindings and self._option_recovery_bindings[verified] == self._option_account_binding:
            return
        if self._option_account_binding != verified:
            self._option_recovery_bindings.clear()
            getattr(self, "_option_catalog", {}).clear()
            self._option_opra_observed = None
            self._option_identity_observation = None
            self._option_permission_observation = None
        self._option_account_binding = verified

    def register_option_recovery(self, original, current):
        if (type(original) is not OptionVerifiedAccount or type(current) is not OptionVerifiedAccount
                or not original.broker == current.broker == 'ALPACA'
                or original.scope.environment != current.scope.environment or current.scope.environment != 'paper'
                or original.native_account_ref != current.native_account_ref
                or (original.scope.account, original.scope.profile_id, original.scope.execution_target) !=
                   (current.scope.account, current.scope.profile_id, current.scope.execution_target)
                or original.scope.expected_generation >= current.scope.expected_generation):
            raise BrokerContractError('Recovery requires the same native PAPER account and a newer connection')
        self.bind_option_account(current)
        self._option_recovery_bindings[original] = current

    def set_option_event_handler(self, context: OptionVerifiedAccount, handler: OptionEventHandler | None) -> None:
        if type(context) is not OptionVerifiedAccount:
            raise BrokerContractError("Raw option events require a verified account binding")
        if handler is None:
            if self._option_event_binding == context:
                self._backend.set_raw_trade_handler(None)
                self._option_event_binding = None
                self._option_evidence_handler = None
                self._option_callbacks = OptionCallbacks()
            return
        if (context.broker != "ALPACA" or context.scope.environment != self._settings.environment
                or context.native_account_ref != self._account_id or not self._connected):
            raise BrokerContractError("Raw option event account does not match the connected Alpaca account")
        if not callable(getattr(self._backend, "set_raw_trade_handler", None)):
            raise unsupported("raw_option_events")
        if self._option_event_binding != context:
            self._option_callbacks = OptionCallbacks()
        callbacks = self._option_callbacks

        async def retain(raw):
            received = now_wire()
            data = None
            native_id = None
            try:
                message = decode_native(raw)
                data = message.get("data", {})
                candidate = data.get("event_id") or data.get("execution_id")
                if type(candidate) is str and 0 < len(candidate) <= 128 and candidate.strip() == candidate:
                    native_id = candidate
            except (ValueError, AttributeError, UnicodeError, RecursionError):
                pass  # The original malformed bytes still need a receipt.
            await handler(OptionRawEvent(context.scope, "ALPACA_TRADE_UPDATES", raw, native_id, delivery='PUSH'))
            if callbacks is self._option_callbacks and self._option_event_binding == context:
                callbacks.observe(data, raw, received)

        self._option_event_binding = context
        self._option_evidence_handler = handler
        self._backend.set_raw_trade_handler(retain)

    def _clear_option_event_handler(self):
        self._option_account_binding = None
        self._option_recovery_bindings.clear()
        self._option_identity_observation = None
        self._option_permission_observation = None
        getattr(self, "_option_catalog", {}).clear()
        self._option_opra_observed = None
        if self._option_event_binding is not None:
            self.set_option_event_handler(self._option_event_binding, None)

    async def decode_option_event(self, event, resolve_contract, resolve_order=None):
        if event.source == "ALPACA_ORDER_DETAIL":
            from .options_orders import decode_order_evidence
            return await decode_order_evidence(event, resolve_contract)
        from .options_codec import decode_trade_update, decode_fill_activity
        if event.source == "ALPACA_ACTIVITY_FILL":
            return await decode_fill_activity(event, resolve_contract, resolve_order)
        return await decode_trade_update(event, resolve_contract)

    def normalize_option_execution_identity(self, origin, execution_id, order_namespace):
        from .options_identity import execution_identity
        return execution_identity(origin, execution_id, order_namespace)

    async def read_option_order_evidence(self, request):
        from algo_trader_broker_sdk.options_events import OptionNativeOrderQuery
        return await self._unsupported_option_operation(request, OptionNativeOrderQuery, "OPTION_ORDER_DOWNLOAD_RETIRED")

    async def read_option_activity_page(self, request):
        from algo_trader_broker_sdk.options_backfill import OptionActivityScanPage
        return await self._unsupported_option_operation(request, OptionActivityScanPage, "OPTION_ACTIVITY_DOWNLOAD_RETIRED")

    def option_recovery_policy(self):
        from algo_trader_broker_sdk.options_backfill import OptionRecoveryPolicy
        return OptionRecoveryPolicy("NONE")

    def index_option_activity_page(self, page):
        from .options_backfill import index_activity_page
        return index_activity_page(page)

    def manifest(self) -> BrokerAdapterManifest:
        return BrokerAdapterManifest(
            adapter_id=self.adapter_id,
            provider_id="ALPACA",
            display_name="Alpaca Paper Adapter" if self._settings.paper else "Alpaca Live Adapter",
            adapter_version=VERSION,
            protocol_version="1.0",
            environment=self._settings.environment.upper(),
            entrypoint="algo_trader_broker_adapter_alpaca_paper:create_adapter",
            capabilities=self.capabilities(),
        )

    def capabilities(self) -> BrokerCapabilities:
        return BrokerCapabilities(
            default_time_in_force="DAY",
            adapter_name=self.adapter_id,
            environment=self._settings.environment.upper(),
            asset_classes={"STK", "ETF"},
            requires_explicit_asset_class=True,
            order_types=set(_ORDER_TYPES),
            time_in_force=set(_TIFS),
            market_data_streams={"historical_bars", "realtime_price", "tick_by_tick"},
            latest_price_snapshot_assets=["STK", "ETF"],
            account_features={"summary", "pnl"},
            supports_fractional=False,
            supports_shorting=True,
            supports_replace=False,
            supports_partial_fills=True,
            supports_screener=False,
            supports_options=False,
            options_protocol_version="options/1.0",
            supports_futures=False,
            default_asset_class="STK",
            symbol_examples={
                "STK": ["AAPL", "TSLA", "NVDA"],
                "ETF": ["SPY", "QQQ"],
            },
            native={
                "dataFeed": self._settings.data_feed,
                "paperOnly": self._settings.paper,
                "liveBarSizes": ["1 min"],
                "latestPriceStream": "realtime_price",
                "ordersSource": "trade_updates",
                "orderSnapshotsComplete": False,
            },
        )

    async def start(self) -> None:
        await self.connect()

    async def close(self) -> None:
        self._clear_option_event_handler()
        async with self._lifecycle_lock:
            self._stock_callbacks = StockCallbacks()
            reconnect_task = self._stream_reconnect_task
            self._stream_reconnect_task = None
            if reconnect_task is not None and reconnect_task is not asyncio.current_task():
                reconnect_task.cancel()
            if hasattr(self._backend, "close"):
                await self._backend.close()
            self._connected = False
            await self._notify_connection("disconnected", {"reason": "closed"})

    async def connect(self) -> None:
        async with self._lifecycle_lock:
            if self._connected:
                return
            self._stock_callbacks = StockCallbacks()
            account = await self._backend.get_account()
            self._account_id = text(value(account, "id") or value(account, "account_number"))
            await self._start_trade_updates()
            self._connected = True
            self._connected_since = datetime.now(UTC)
            await self._notify_connection("connected", {"adapter_id": self.adapter_id})
            await self._publish_account(account)

    async def disconnect(self, reason: str | None = None) -> None:
        self._clear_option_event_handler()
        async with self._lifecycle_lock:
            self._stock_callbacks = StockCallbacks()
            self._reconnect_reason = reason
            if hasattr(self._backend, "stop_trade_updates"):
                await self._backend.stop_trade_updates()
            reconnect_task = self._stream_reconnect_task
            self._stream_reconnect_task = None
            if reconnect_task is not None and reconnect_task is not asyncio.current_task():
                reconnect_task.cancel()
            self._connected = False
            await self._notify_connection("disconnected", {"reason": reason})

    async def reconnect(self, *, reason: str | None = None) -> None:
        await self.disconnect(reason=reason)
        await self.connect()
        for factory in tuple(self._resub_tasks):
            await factory()

    async def ensure_connected(self) -> None:
        if not self._connected:
            raise BrokerConnectionError(
                "Alpaca Paper adapter is not connected",
                details={"adapter_id": self.adapter_id},
            )

    def connection_state_snapshot(self) -> BrokerConnectionState:
        return BrokerConnectionState(
            connected=self._connected,
            adapter=self.adapter_id,
            state="connected" if self._connected else "disconnected",
            connected_since=self._connected_since,
            reconnect_reason=self._reconnect_reason,
        )

    def option_stream_identities(self):
        from .stream_identity import option_stream_identities
        return option_stream_identities(self._settings)

    def set_trade_update_handler(
        self, handler: Callable[[TradeUpdate], Awaitable[None]] | None
    ) -> None:
        self._trade_update_handler = handler

    def set_position_update_handler(
        self, handler: Callable[[list[PositionItem]], Awaitable[None]] | None
    ) -> None:
        # Trade updates report per-symbol quantity but never a full portfolio.
        del handler

    def set_account_update_handler(
        self, handler: Callable[[list[AccountSummaryItem]], Awaitable[None]] | None
    ) -> None:
        self._account_update_handler = handler

    def add_connection_listener(
        self, listener: Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
    ) -> None:
        if listener not in self._connection_listeners:
            self._connection_listeners.append(listener)

    def remove_connection_listener(
        self, listener: Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
    ) -> None:
        if listener in self._connection_listeners:
            self._connection_listeners.remove(listener)

    def add_resub_task(self, coro_factory: Callable[[], Awaitable[None]]) -> None:
        self._resub_tasks.append(coro_factory)

    async def _notify_connection(self, state: str, payload: Mapping[str, Any]) -> None:
        for listener in tuple(self._connection_listeners):
            result = listener(state, payload)
            if inspect.isawaitable(result):
                await result

    async def _publish_account(self, account: Any) -> list[AccountSummaryItem]:
        items = map_account(account)
        if self._account_update_handler is not None:
            await self._account_update_handler(items)
        return items

    async def _handle_native_trade_update(self, payload: Any, callbacks: StockCallbacks, account: str | None) -> None:
        received_at = datetime.now(UTC)
        stock_frame = None
        if isinstance(payload, CapturedTradeFrame):
            frame = payload
            try:
                message = decode_native(frame.raw)
                payload = message.get("data") if isinstance(message, dict) else None
                order = payload.get("order") if isinstance(payload, dict) else None
                legacy = isinstance(order, dict) and _equity_order(order)
            except (ValueError, UnicodeError, RecursionError):
                payload, legacy = None, False
            if not legacy:
                if frame.sink is None:
                    raise BrokerConnectionError("Option or unclassified trade update has no verified durable event sink")
                await frame.sink(frame.raw)
                if not isinstance(payload, dict) or not isinstance(payload.get("order"), dict):
                    raise BrokerConnectionError("Alpaca trade update is malformed; raw evidence retained")
                return
            stock_frame = frame.raw
        event = text(value(payload, "event")).strip().lower()
        order = value(payload, "order") or payload
        if _option_order(order):
            # Never serialize an already-cast SDK model to pretend it is the
            # exact original option payload, or forward it to the stock writer.
            raise BrokerConnectionError("Option trade update requires an original native frame")
        if not _equity_order(order):
            raise BrokerContractError("Alpaca trade update does not identify a US equity order")
        if value(order, 'account_id') not in {None, account}:
            raise BrokerContractError('Alpaca trade update account differs from the connected account')
        native_timestamp = value(payload, "timestamp") or value(payload, "at")
        update = map_trade_update(
            order,
            event=event or None,
            execution_id=(
                text(value(payload, "execution_id")).strip()
                or None
            )
            if event in {"fill", "partial_fill"}
            else None,
            event_time=native_timestamp,
            last_fill_price=value(payload, "price"),
            last_fill_quantity=value(payload, "qty"),
        )
        if event and isinstance(update.message, dict):
            update.message['account'] = account
            update.message['cash_order'] = {field: text(value(order, field)) for field in (
                'asset_id', 'asset_class', 'symbol', 'side', 'type', 'time_in_force', 'qty', 'limit_price',
                'filled_qty', 'id', 'client_order_id', 'status', 'order_class')}
            update.message['order'] = {'account': account}
            update.message['contract'] = {'secType': 'STK', 'symbol': update.message['symbol']}
        if self._trade_update_handler is not None:
            await self._trade_update_handler(update)
        if callbacks is self._stock_callbacks:
            callbacks.accept(text(value(order, 'status')).lower(), update)
            if event in {"fill", "partial_fill"}:
                callbacks.accept_position(text(value(order, "symbol")).strip().upper(),
                    update.event_time if native_timestamp else None, value(payload, "position_qty"),
                    asset_id=text(value(order, "asset_id")), received_at=received_at, raw=stock_frame)
                await self._publish_account(await self._backend.get_account())

    async def _start_trade_updates(self) -> None:
        callbacks, account = self._stock_callbacks, self._account_id

        async def handle(payload):
            await self._handle_native_trade_update(payload, callbacks, account)

        await self._backend.start_trade_updates(
            handle,
            self._handle_trade_stream_failure,
        )

    async def _handle_trade_stream_failure(self, exc: BaseException) -> None:
        self._clear_option_event_handler()
        self._stock_callbacks = StockCallbacks()
        self._connected = False
        await self._notify_connection(
            "disconnected",
            {
                "reason": "trade_stream_failed",
                "error_type": type(exc).__name__,
                "trade_stream_interrupted": True,
            },
        )
        if self._stream_reconnect_task is None or self._stream_reconnect_task.done():
            self._stream_reconnect_task = asyncio.create_task(
                self._recover_trade_stream(),
                name="alpaca-paper.trade-stream-recovery",
            )

    async def _recover_trade_stream(self) -> None:
        for attempt in range(5):
            await asyncio.sleep(min(8.0, 0.5 * (2**attempt)))
            try:
                await self._backend.stop_trade_updates()
                await self._start_trade_updates()
            except asyncio.CancelledError:
                raise
            except Exception:
                continue
            self._connected = True
            self._connected_since = datetime.now(UTC)
            await self._notify_connection(
                "connected",
                {"reason": "trade_stream_recovered"},
            )
            return

    async def get_account_summary(
        self, account: str | None = None
    ) -> list[AccountSummaryItem]:
        await self.ensure_connected()
        native = await self._backend.get_account()
        items = map_account(native)
        if account and any(item.account != account for item in items):
            raise BrokerContractError("Requested Alpaca account does not match active account")
        return items

    async def get_account_pnl(
        self,
        account: str | None = None,
        *,
        model_code: str | None = None,
        timeout: float = 5.0,
    ) -> dict[str, float | None] | None:
        del model_code, timeout
        await self.ensure_connected()
        native = await self._backend.get_account()
        active_id = text(value(native, "id") or value(native, "account_number"))
        if account and account != active_id:
            raise BrokerContractError("Requested Alpaca account does not match active account")
        equity = value(native, "equity")
        last_equity = value(native, "last_equity")
        return {
            "daily": (
                number(equity) - number(last_equity)
                if equity not in (None, "") and last_equity not in (None, "")
                else None
            ),
            "realized": None,
            "unrealized": None,
        }

    async def get_positions(self) -> list[PositionItem]:
        await self.ensure_connected()
        reader = getattr(self._backend, "paper_inventory", None)
        if not self._settings.paper or not callable(reader):
            raise unsupported("complete_stock_positions")
        # Both reads belong to the same connected client. Do not spend the
        # runner's bounded snapshot deadline on two serial network trips.
        # Either failure invalidates the entire snapshot, including a flat one.
        native, rows = await asyncio.gather(self._backend.get_account(), reader())
        account = text(value(native, "id")).strip()
        if not account or not isinstance(rows, list):
            raise BrokerContractError("Paper inventory is incomplete")
        result = []
        for item in rows:
            asset = text(value(item, "asset_class")).lower()
            if asset in {"us_option", "crypto", "crypto_perp"}:
                continue
            symbol = text(value(item, "symbol")).strip().upper()
            qty = Decimal(str(value(item, "qty")))
            cost = Decimal(str(value(item, "avg_entry_price")))
            if (asset != "us_equity" or not symbol or not qty.is_finite() or
                    not cost.is_finite() or (qty and cost <= 0)):
                raise BrokerContractError("Invalid paper stock position")
            result.append(PositionItem(account=account, contract_id=None, symbol=symbol, sec_type="STK",
                exchange=text(value(item, "exchange")), currency="USD", position=float(qty),
                avg_cost=float(cost), local_symbol=symbol))
        return result

    async def observed_stock_quantity(self, symbol: str) -> Decimal | None:
        await self.ensure_connected()
        if self._settings.paper and callable(getattr(self._backend, "paper_inventory", None)):
            positions = await self.get_positions()
            return sum((Decimal(str(p.position)) for p in positions
                        if p.symbol == symbol.strip().upper()), Decimal(0))
        return self._stock_callbacks.position_quantity(symbol.strip().upper())

    async def _validate_stock_order(self, request: StockOrderRequest) -> Any:
        if request.currency.strip().upper() != "USD":
            raise BrokerOrderError("Alpaca Paper supports USD equities only")
        if request.quantity <= 0 or not float(request.quantity).is_integer():
            raise BrokerOrderError(
                "Alpaca Paper Phase 4 requires a positive whole-share quantity",
                code="alpaca_fractional_not_supported",
            )
        order_type = request.order_type.strip().upper()
        tif = request.tif.strip().upper()
        if order_type not in _ORDER_TYPES:
            raise unsupported("order_type")
        if tif not in _TIFS:
            raise unsupported("time_in_force")
        if request.outside_rth:
            raise unsupported("extended_hours")
        if request.adapter_parameters:
            raise BrokerOrderError(
                "Alpaca Paper does not accept adapter_parameters in Phase 4",
                code="invalid_adapter_parameters",
                details={"keys": sorted(request.adapter_parameters)},
            )
        client_order_id = str(request.client_order_id or "").strip()
        if not client_order_id:
            raise BrokerOrderError(
                "client_order_id is required before Alpaca submission",
                code="client_order_id_required",
            )
        if len(client_order_id) > 48:
            raise BrokerOrderError(
                "client_order_id exceeds Alpaca's 48 character limit",
                code="client_order_id_invalid",
            )
        if order_type in {"LMT", "STP LMT"} and request.limit_price is None:
            raise BrokerOrderError("limit_price is required for this order type")
        if order_type in {"STP", "STP LMT"} and request.stop_price is None:
            raise BrokerOrderError("stop_price is required for this order type")
        symbol = request.symbol.strip().upper()
        if not symbol:
            raise BrokerOrderError("symbol is required")
        asset = await self._backend.get_asset(symbol)
        if text(value(asset, "class") or value(asset, "asset_class")).lower() != "us_equity":
            raise BrokerOrderError("Alpaca asset is not a US equity or ETF")
        if not asset_is_active(asset) or not bool(value(asset, "tradable", False)):
            raise BrokerOrderError("Alpaca asset is not active and tradable")
        if request.side == "SELL" or request.position_effect == 'CLOSE':
            current_qty = await self.observed_stock_quantity(symbol)
            shortable = bool(value(asset, "shortable", False))
            if current_qty is None and (request.position_effect == "CLOSE" or not shortable):
                raise BrokerOrderError("Alpaca has no current position quantity callback for this symbol",
                    code="alpaca_stock_position_unobserved")
            if request.position_effect == "CLOSE" and (
                request.side not in {'BUY','SELL'} or request.quantity > abs(current_qty)
                or (request.side == 'BUY' and current_qty >= 0) or (request.side == 'SELL' and current_qty <= 0)
            ):
                raise BrokerOrderError("Owned cash close exceeds the native position in its reducing direction", code="cash_close_exceeds_position")
            if request.side == 'SELL' and not shortable and request.quantity > max(0, current_qty):
                raise BrokerOrderError("Alpaca asset is not shortable")
        return asset

    async def place_stock_order(self, request: StockOrderRequest) -> OrderResult:
        return await self._place_stock_order(request)

    submission_gate_version = 1

    async def place_stock_order_guarded(self, request: StockOrderRequest, gate) -> OrderResult:
        return await self._place_stock_order(request, gate=gate)

    async def _place_stock_order(self, request: StockOrderRequest, *, gate=None) -> OrderResult:
        await self.ensure_connected()
        if gate is not None:
            account = await self._backend.get_account()
            native = text(value(account, "id") or value(account, "account_number"))
            if not request.account or native != request.account:
                raise BrokerContractError("Guarded Alpaca order requires the verified native account")
        await self._validate_stock_order(request)
        native_request = self._backend.make_order_request(request)
        client_order_id = str(request.client_order_id)
        try:
            if gate is None:
                order = await self._backend.submit_order(native_request)
            else:
                # The backend checks after its concurrency queue, and consumes
                # the gate in the native worker immediately before the SDK POST.
                order = await self._backend.submit_order(native_request, submission_gate=gate)
        except asyncio.TimeoutError as exc:
            raise outcome_unknown(client_order_id=client_order_id) from exc
        return map_order_result(order)

    async def place_future_order(self, request: FutureOrderRequest) -> OrderResult:
        del request
        raise unsupported("futures_trading")

    async def place_option_order(self, request: OptionOrderRequest) -> OrderResult:
        del request
        raise unsupported("options_trading")

    async def submit_option_order(self, request):
        raise unsupported("unguarded_option_submission")

    async def submit_option_order_guarded(self, request, gate):
        from algo_trader_broker_sdk.options import OptionExecutionRequest, OptionScope
        from .options_orders import order_payload, order_state, rejected_state
        if type(request) is not OptionExecutionRequest:
            raise BrokerContractError("Option submission requires a typed exact command")
        scope = OptionScope(**{name: getattr(request, name) for name in OptionScope.__dataclass_fields__})
        bound, _, _ = await self._option_bound(scope)
        sink, event_binding = self._option_evidence_handler, self._option_event_binding
        callbacks = self._option_callbacks
        if bound != self._option_account_binding and not all(leg.position_effect == 'CLOSE' for leg in request.legs):
            raise BrokerContractError('A recovered option scope can only reduce exposure')
        await self.ensure_connected()
        await self._option_require_native_identity(bound)
        try:
            raw = await self._backend.submit_option_order_raw(order_payload(request), submission_gate=gate)
        except BrokerOrderError as exc:
            if exc.code == "broker_order_error":
                return rejected_state(request, str(exc))
            raise
        if sink is not None:
            await sink(OptionRawEvent(event_binding.scope, "ALPACA_ORDER_DETAIL", raw))
        state = order_state(request, raw)
        if sink is not None and callbacks is self._option_callbacks and event_binding == self._option_event_binding:
            callbacks.observe({'order': decode_native(raw)}, raw, now_wire())
        return state

    async def cancel_option_order_guarded(self, request, gate, *, original):
        from datetime import datetime, timezone
        from algo_trader_broker_sdk.options import OptionCancelRequest, OptionCancelAcknowledgement, OptionExecutionRequest, OptionScope
        from .options_codec import _uuid
        if type(request) is not OptionCancelRequest or type(original) is not OptionExecutionRequest or type(gate) is not SubmissionGate:
            raise BrokerContractError("Cancellation requires the typed request, retained original option command and send gate")
        scope = OptionScope(**{name: getattr(request, name) for name in OptionScope.__dataclass_fields__})
        bound, _, _ = await self._option_bound(scope)
        if (any(getattr(original, field) != getattr(scope, field) for field in OptionScope.__dataclass_fields__)
                or any(leg.binding.adapter_id != self.adapter_id for leg in original.legs)):
            raise BrokerContractError("Original option order belongs to another connection")
        parent = _uuid(request.parent_order_ref)
        await self.ensure_connected()
        await self._option_require_native_identity(bound)
        # The send gate authorizes this parent against the immutable Orders
        # command and retained native evidence. The DELETE is only a request.
        status = await self._backend.cancel_option_order_raw(parent, submission_gate=gate)
        return OptionCancelAcknowledgement(request.command_id, parent, status, datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"))

    async def cancel_order(self, order_id: int | str) -> None:
        await self.ensure_connected()
        identifier = str(order_id or "").strip()
        if not identifier:
            raise BrokerOrderError("Alpaca order ID is required")
        observed = self._stock_callbacks.orders.get(identifier)
        if observed is None or observed[0] not in WORKING:
            raise BrokerOrderError('Await a working order callback before cancellation', code='broker_order_outcome_unknown')
        await self._backend.cancel_order(identifier)

    cash_order_control_version = 1

    async def cancel_cash_order_from_callback(self, request, gate, evidence):
        from .cash_control import cancel_from_callback
        return await cancel_from_callback(self, request, gate, evidence)

    async def request_open_orders(self) -> list[TradeUpdate]:
        await self.ensure_connected()
        reader = getattr(self._backend, "paper_working", None)
        if not self._settings.paper or not callable(reader):
            return self._stock_callbacks.order_updates(terminal=False)
        rows = await reader()
        if not isinstance(rows, list) or len(rows) >= 500:
            raise BrokerContractError("Paper working order snapshot is incomplete")
        result = []
        for row in rows:
            asset = text(value(row, "asset_class")).lower()
            if asset in {"us_option", "crypto", "crypto_perp"} or text(value(row,"order_class")).lower() == "mleg":
                continue
            symbol = text(value(row, "symbol")).strip().upper()
            if asset != "us_equity" or not symbol or not value(row, "id"):
                raise BrokerContractError("Unknown paper order identity")
            event = map_trade_update(row)
            event.message = {**event.message, "source":"paper_order_snapshot",
                "contract":{"symbol":symbol, "secType":"STK"},
                "order":{"action":text(value(row, "side")).upper(), "totalQuantity":event.remaining + event.filled}}
            result.append(event)
        return result

    async def request_completed_orders(self) -> list[TradeUpdate]:
        await self.ensure_connected()
        return self._stock_callbacks.order_updates(terminal=True)

    async def request_executions(
        self, since: datetime | str | None = None
    ) -> list[TradeUpdate]:
        await self.ensure_connected()
        if since is None:
            since_at = datetime.now(UTC) - timedelta(
                hours=self._settings.reconcile_lookback_hours
            )
        else:
            since_at = utc_datetime(since)
        return self._stock_callbacks.execution_updates(since_at)

    async def qualify_contract(self, contract: Mapping[str, Any]) -> dict[str, Any]:
        sec_type = text(contract.get("secType") or contract.get("sec_type") or "STK").upper()
        if sec_type not in {"STK", "ETF"}:
            raise unsupported("asset_class")
        symbol = text(contract.get("symbol")).strip().upper()
        if not symbol:
            raise BrokerContractError("symbol is required")
        asset = await self._backend.get_asset(symbol)
        if text(value(asset, "class") or value(asset, "asset_class")).lower() != "us_equity":
            raise BrokerContractError("Alpaca asset is not a US equity or ETF")
        if not asset_is_active(asset) or not bool(value(asset, "tradable", False)):
            raise BrokerContractError("Alpaca asset is not active and tradable")
        return {
            "symbol": symbol,
            "localSymbol": symbol,
            "tradingClass": symbol,
            "secType": sec_type,
            "exchange": text(value(asset, "exchange")) or "SMART",
            "currency": "USD",
            "tradable": True,
            "shortable": bool(value(asset, "shortable", False)),
            "fractionable": bool(value(asset, "fractionable", False)),
            "assetId": text(value(asset, "id")) or None,
        }

    async def qualify_cash_stock(self, contract: Mapping[str, Any], *, limit_price: str):
        from .cash_qualification import qualify
        return qualify(await self.request_contract_details(contract), contract, limit_price)

    async def request_contract_details(
        self, contract: Mapping[str, Any]
    ) -> list[dict[str, Any]]:
        qualified = await self.qualify_contract(contract)
        # Broker limit-price precision, including the $1 boundary:
        # https://docs.alpaca.markets/us/docs/orders-at-alpaca#sub-penny-increments-for-limit-orders
        return [{**qualified, "priceIncrements": [
            {"lowEdge": "0", "increment": "0.0001"},
            {"lowEdge": "1", "increment": "0.01"},
        ]}]

    async def request_session_calendar(self, contract, **kwargs):
        from .session_calendar import request_calendar
        return await request_calendar(self,contract,**kwargs)

    async def request_option_parameters(
        self, *, symbol: str, con_id: int, sec_type: str = "STK", exchange: str = ""
    ) -> list[dict[str, Any]]:
        del symbol, con_id, sec_type, exchange
        raise unsupported("options")

    async def request_scanner_parameters(self) -> str:
        raise unsupported("scanner")

    async def request_scanner_data(
        self,
        payload: Mapping[str, Any],
        *,
        tag_filters: Iterable[Mapping[str, Any]] | None = None,
        stream_seconds: float | None = None,
    ) -> list[dict[str, Any]]:
        del payload, tag_filters, stream_seconds
        raise unsupported("scanner")

    async def request_market_snapshot(
        self,
        contract: Mapping[str, Any],
        *,
        generic_tick_list: str = "",
        snapshot_timeout: float | None = None,
    ) -> dict[str, Any]:
        del generic_tick_list, snapshot_timeout
        qualified = await self.qualify_contract(contract)
        symbol = qualified["symbol"]
        snapshot = await self._backend.get_snapshot(symbol)
        if snapshot is None:
            raise BrokerConnectionError(
                "Alpaca stock snapshot is unavailable", details={"symbol": symbol}
            )
        trade = value(snapshot, "latest_trade")
        quote = value(snapshot, "latest_quote")
        daily = value(snapshot, "daily_bar")
        return {
            "symbol": symbol,
            "bid": number(value(quote, "bid_price")) if quote is not None else None,
            "ask": number(value(quote, "ask_price")) if quote is not None else None,
            "bidSize": number(value(quote, "bid_size")) if quote is not None else None,
            "askSize": number(value(quote, "ask_size")) if quote is not None else None,
            "last": number(value(trade, "price")) if trade is not None else None,
            "lastSize": number(value(trade, "size")) if trade is not None else None,
            "close": number(value(daily, "close")) if daily is not None else None,
            "timestamp": utc_datetime(
                value(trade, "timestamp") or value(quote, "timestamp")
            ).isoformat(),
            "dataFeed": self._settings.data_feed,
            "dataQuality": "CURRENT",
            "quoteTimestamp": utc_datetime(value(quote, "timestamp")).isoformat() if quote is not None and value(quote, "timestamp") else None,
        }

    async def request_option_snapshot(
        self, contract: Mapping[str, Any], *, snapshot_timeout: float | None = None
    ) -> dict[str, Any]:
        del contract, snapshot_timeout
        raise unsupported("options")

    async def request_option_greeks(
        self, contract: Mapping[str, Any], *, snapshot_timeout: float | None = None
    ) -> dict[str, Any]:
        del contract, snapshot_timeout
        raise unsupported("options")

    def _timeframe(self, bar_size: str) -> Any:
        timeframe = self._backend.make_timeframe(bar_size)
        if timeframe is None:
            raise unsupported("bar_size")
        return timeframe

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
        if what_to_show.strip().upper() != "TRADES":
            raise unsupported("historical_what_to_show")
        qualified = await self.qualify_contract(contract)
        start, end = duration_window(duration, end_datetime)
        bars = await self._backend.get_bars(
            qualified["symbol"],
            timeframe=self._timeframe(bar_size),
            start=start,
            end=end,
        )
        mapped = [map_bar(item) for item in bars]
        # Native daily timestamps label a session (midnight Eastern). Only
        # intraday bar starts can be filtered against the 09:30–16:00 clock.
        if not use_rth or " ".join(bar_size.lower().split()) == "1 day":
            return mapped
        from datetime import time
        from zoneinfo import ZoneInfo

        market_timezone = ZoneInfo("America/New_York")
        regular_open = time(9, 30)
        regular_close = time(16, 0)
        return [
            bar
            for bar in mapped
            if (
                (local_time := bar.time.astimezone(market_timezone)).weekday() < 5
                and regular_open <= local_time.time() < regular_close
            )
        ]

    async def get_historical_ticks(
        self,
        contract: Mapping[str, Any],
        *,
        start_datetime: datetime | str | None = None,
        end_datetime: datetime | str | None = None,
        number_of_ticks: int = 1000,
        what_to_show: str = "MIDPOINT",
        use_rth: bool = False,
        ignore_size: bool = False,
    ) -> list[HistoricalTickBidAsk | HistoricalTickLast]:
        del contract, start_datetime, end_datetime, number_of_ticks, what_to_show, use_rth, ignore_size
        raise unsupported("historical_ticks")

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
        qualified = await self.qualify_contract(contract)
        if " ".join(str(bar_size).strip().lower().split()) not in {"1 min", "1 mins"}:
            raise unsupported("live_bar_size")
        if not keep_up_to_date:
            raise BrokerContractError("stream_historical_bars requires keep_up_to_date=true")

        async def iterator() -> AsyncIterator[HistoricalBar]:
            if emit_history:
                for item in await self.get_historical_data(
                    qualified,
                    end_datetime=end_datetime,
                    duration=duration,
                    bar_size=bar_size,
                    what_to_show=what_to_show,
                    use_rth=use_rth,
                ):
                    yield item
            stream = await self._backend.stream_stock(qualified["symbol"], "bars")
            async for item in stream:
                yield map_bar(item)

        return iterator()

    async def stream_real_time_price(
        self, contract: Mapping[str, Any], *, snapshot: bool = False
    ) -> AsyncIterator[RealTimePrice]:
        qualified = await self.qualify_contract(contract)
        symbol = qualified["symbol"]

        async def iterator() -> AsyncIterator[RealTimePrice]:
            state: dict[str, float | None] = {
                "bid": None,
                "ask": None,
                "bid_size": None,
                "ask_size": None,
                "last": None,
                "last_size": None,
            }
            if snapshot:
                initial = await self.request_market_snapshot(qualified)
                state.update(
                    bid=initial.get("bid"),
                    ask=initial.get("ask"),
                    bid_size=initial.get("bidSize"),
                    ask_size=initial.get("askSize"),
                    last=initial.get("last"),
                    last_size=initial.get("lastSize"),
                )
                yield RealTimePrice(symbol=symbol, close=initial.get("close"), timestamp=utc_datetime(initial.get("timestamp")), **state)
            quote_stream = await self._backend.stream_stock(symbol, "quotes")
            queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue(maxsize=self._settings.stream_queue_size)

            async def pump(kind: str, source: AsyncIterator[Any]) -> None:
                try:
                    async for item in source:
                        await queue.put((kind, item))
                except Exception as exc:
                    await queue.put(("error", exc))
                else:
                    await queue.put(("closed", kind))

            trade_stream = None
            tasks = []
            try:
                trade_stream = await self._backend.stream_stock(symbol, "trades")
                tasks = [
                    asyncio.create_task(pump("quote", quote_stream)),
                    asyncio.create_task(pump("trade", trade_stream)),
                ]
                closed_streams = 0
                while closed_streams < 2:
                    kind, item = await queue.get()
                    if kind == "error":
                        raise item
                    if kind == "closed":
                        closed_streams += 1
                        continue
                    if kind == "quote":
                        state.update(
                            bid=number(value(item, "bid_price")),
                            ask=number(value(item, "ask_price")),
                            bid_size=number(value(item, "bid_size")),
                            ask_size=number(value(item, "ask_size")),
                        )
                    else:
                        state.update(
                            last=number(value(item, "price")),
                            last_size=number(value(item, "size")),
                        )
                    yield RealTimePrice(
                        symbol=symbol,
                        close=None,
                        timestamp=utc_datetime(value(item, "timestamp")),
                        **state,
                    )
            finally:
                for task in tasks:
                    task.cancel()
                # A cancelled producer must not block trying to enqueue a
                # terminal marker into an abandoned, full merge queue.
                await asyncio.gather(*tasks, return_exceptions=True)
                for source in (quote_stream, trade_stream):
                    close = getattr(source, "close", None)
                    if callable(close):
                        result = close()
                        if inspect.isawaitable(result):
                            await result

        return iterator()

    async def stream_tick_by_tick_data(
        self,
        contract: Mapping[str, Any],
        *,
        tick_type: str = "BidAsk",
        number_of_ticks: int = 0,
        ignore_size: bool = False,
    ) -> AsyncIterator[TickByTickBidAsk | TickByTickLast | TickByTickMidPoint]:
        del number_of_ticks, ignore_size
        qualified = await self.qualify_contract(contract)
        symbol = qualified["symbol"]
        normalized = tick_type.strip().lower()
        if normalized not in {"bidask", "last", "alllast", "midpoint"}:
            raise unsupported("tick_type")

        async def iterator() -> AsyncIterator[TickByTickBidAsk | TickByTickLast | TickByTickMidPoint]:
            kind = "trades" if normalized in {"last", "alllast"} else "quotes"
            stream = await self._backend.stream_stock(symbol, kind)
            async for item in stream:
                if kind == "trades":
                    yield TickByTickLast(
                        time=utc_datetime(value(item, "timestamp")),
                        price=number(value(item, "price")),
                        size=number(value(item, "size")),
                        exchange=text(value(item, "exchange")) or None,
                    )
                    continue
                bid = number(value(item, "bid_price"))
                ask = number(value(item, "ask_price"))
                if normalized == "midpoint":
                    yield TickByTickMidPoint(
                        time=utc_datetime(value(item, "timestamp")),
                        mid_price=(bid + ask) / 2.0,
                    )
                else:
                    yield TickByTickBidAsk(
                        time=utc_datetime(value(item, "timestamp")),
                        bid_price=bid,
                        ask_price=ask,
                        bid_size=number(value(item, "bid_size")),
                        ask_size=number(value(item, "ask_size")),
                    )

        return iterator()

    async def stream_market_depth(
        self, contract: Mapping[str, Any], *, depth: int | None = None
    ) -> AsyncIterator[DOMSnapshot]:
        del contract, depth
        raise unsupported("dom")


def create_adapter(settings: Mapping[str, Any]) -> AlpacaPaperAdapter:
    return AlpacaPaperAdapter(settings)
