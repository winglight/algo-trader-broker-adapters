"""Client abstraction built on top of :mod:`ib_async`."""

import atexit
import asyncio
import copy
import inspect
import logging
import math
import socket
import sys
import threading
import time
import random
import weakref
from collections import defaultdict, deque
from contextlib import suppress
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from typing import Any, AsyncIterator, Awaitable, Callable, Iterable, Mapping, TypeVar, Generic

from concurrent.futures import ThreadPoolExecutor
from ib_async import IB, StartupFetch
from .order_sequence import track_order_ids, wait_for_order_turn
from .early_orders import (
    explicit_early_fields,
    install_explicit_order_encoding,
    native_early_fields,
    require_early_protocol,
    set_early_fields,
    track_early_reply_presence,
)
from .logging_policy import install_native_logging, mark_expected_scanner_cancellation

from .settings import IBGatewaySettings, native_account_is_exact
from .exceptions import IBConnectionError, IBMarketDataError, IBOrderError, IBScreenerError
from .historical_news import HistoricalNewsReads, PROVIDER_TIMEOUT
from .market_data import (
    DOMLevel,
    DOMSnapshot,
    HistoricalBar,
    HistoricalTickBidAsk,
    HistoricalTickLast,
    RealTimePrice,
    TickByTickBidAsk,
    TickByTickLast,
    TickByTickMidPoint,
)
from .orders import FutureOrderRequest, OptionOrderRequest, OrderResult, StockOrderRequest
from algo_trader_broker_sdk import (
    BrokerFundamentalReport,
    BrokerHistoricalNewsItem,
    BrokerHistoricalNewsRequest,
    BrokerNewsArticle,
    BrokerNewsArticleRequest,
    BrokerNewsProvider,
    ScreenerDiscoveryRequest,
    ScreenerSnapshot,
    ScreenerSymbolRow,
    TradeUpdate,
)

try:  # pragma: no cover - optional IB scanner types
    from ib_async import ScannerSubscription
    from ib_async.objects import TagValue
except Exception:  # pragma: no cover - optional dependency missing
    ScannerSubscription = None  # type: ignore[assignment]
    TagValue = None  # type: ignore[assignment]

T = TypeVar("T")
CallRunner = Callable[[Callable[[IB], T], IB], Awaitable[T]]


@dataclass(slots=True)
class _AsyncIteratorWithReqId(Generic[T]):
    """Lightweight wrapper for async generators carrying IB request metadata.

    Provides `__aiter__`, `__anext__`, and `aclose`, and exposes a `req_id` attribute
    that downstream consumers can read. This avoids setting attributes directly on
    async generator objects, which is not supported in Python.
    """

    _iter: AsyncIterator[T]
    req_id: int | None = None
    _on_close: Callable[[], None] | None = None

    def __aiter__(self) -> "_AsyncIteratorWithReqId[T]":
        return self

    async def __anext__(self) -> T:
        return await self._iter.__anext__()

    async def aclose(self) -> None:
        close = getattr(self._iter, "aclose", None)
        try:
            if callable(close):
                await close()
        except RuntimeError as exc:
            # aclose() can race with an in-flight __anext__ during shutdown/cancel.
            if "asynchronous generator is already running" not in str(exc):
                raise
        finally:
            if self._on_close is not None:
                self._on_close()


_EXECUTOR_THREAD_STATE = threading.local()
def _coerce_ib_datetime(value: datetime | str | None) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        token = value.strip()
        parsed: datetime | None = None
        for candidate, fmt in (
            (token, None),
            (token.replace("Z", "+00:00"), None),
            (token, "%Y%m%d-%H:%M:%S"),
            (token, "%Y%m%d %H:%M:%S"),
        ):
            try:
                parsed = (
                    datetime.fromisoformat(candidate)
                    if fmt is None
                    else datetime.strptime(candidate, fmt)
                )
                break
            except ValueError:
                continue
        if parsed is None:
            return value
        value = parsed
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    else:
        value = value.astimezone(timezone.utc)
    # IB documents both named-timezone and dashed UTC historical timestamps.
    # Use dashed UTC consistently so broker-facing callers do not drift across
    # local timezone conversions.
    return value.strftime("%Y%m%d-%H:%M:%S")


def _parse_ib_datetime_input(value: str) -> datetime | None:
    token = value.strip()
    for candidate, fmt in (
        (token, None),
        (token.replace("Z", "+00:00"), None),
        (token, "%Y%m%d-%H:%M:%S"),
        (token, "%Y%m%d %H:%M:%S"),
    ):
        try:
            return (
                datetime.fromisoformat(candidate)
                if fmt is None
                else datetime.strptime(candidate, fmt)
            )
        except ValueError:
            continue
    return None


_SETTLEMENT_TAGS = frozenset({"SettledCash", "UnsettledCash", "AvailableFunds"})


@dataclass(slots=True)
class AccountSummaryItem:
    """Account summary entry returned by IB."""

    account: str
    tag: str
    value: str
    currency: str | None
    observed_at: str | None = field(default=None, metadata={"omit_if_none": True})
    source: str | None = field(default=None, metadata={"omit_if_none": True})


@dataclass(slots=True)
class PositionItem:
    """Open position representation."""

    account: str
    contract_id: int | None
    symbol: str | None
    sec_type: str | None
    exchange: str | None
    currency: str | None
    position: float
    avg_cost: float
    local_symbol: str | None = None
    primary_exchange: str | None = None
    trading_class: str | None = None


LOGGER = logging.getLogger(__name__)


@dataclass(slots=True)
class _BarCloseTrace:
    """Local diagnostic envelope. Only its unchanged bar leaves the adapter."""

    bar: HistoricalBar
    callback_at: datetime
    callback_ns: int
    previous_callback_at: datetime | None
    packet_at: datetime | None
    has_new_bar: bool | None
    offered_ns: int = 0

    def enqueue(self, queue: asyncio.Queue) -> None:
        self.offered_ns = time.monotonic_ns()
        _queue_offer(queue, self)

    def report(self, symbol: str, interval: timedelta, dequeued_at: datetime, dequeued_ns: int) -> None:
        end = _normalise_utc_datetime(self.bar.time) + interval
        lag = (self.callback_at - end).total_seconds() * 1000
        dispatch_ms = (self.offered_ns - self.callback_ns) / 1_000_000
        queue_ms = (dequeued_ns - self.offered_ns) / 1_000_000
        # ib_async marks the start of a batch in tcpDataArrived. This is a
        # local user-space observation, never the exchange or socket send time.
        packet = self.packet_at
        previous = self.previous_callback_at
        LOGGER.log(
            logging.WARNING if max(lag, 0) + dispatch_ms + queue_ms >= 500 else logging.DEBUG,
            "ib_bar_close symbol=%s interval_s=%d end=%s has_new_bar=%s packet_at=%s "
            "callback_at=%s previous_callback_at=%s dequeued_at=%s close_to_packet_ms=%s "
            "packet_to_callback_ms=%s close_to_callback_ms=%.3f dispatch_ms=%.3f queue_ms=%.3f",
            symbol, interval.total_seconds(), end.isoformat(), self.has_new_bar,
            packet.isoformat(timespec="microseconds") if packet else "-",
            self.callback_at.isoformat(timespec="microseconds"),
            previous.isoformat(timespec="microseconds") if previous else "-",
            dequeued_at.isoformat(timespec="microseconds"),
            round((packet - end).total_seconds() * 1000, 3) if packet else "-",
            round((self.callback_at - packet).total_seconds() * 1000, 3) if packet else "-",
            lag, dispatch_ms, queue_ms,
        )


def _bar_packet_time(ib: IB | None, callback_at: datetime) -> datetime | None:
    # Snapshot synchronously, before any other packet can replace lastTime.
    with suppress(Exception):
        stamp = getattr(getattr(ib, "wrapper", None), "lastTime", None)
        if isinstance(stamp, datetime) and stamp.utcoffset() is not None and stamp <= callback_at:
            return stamp.astimezone(timezone.utc)
    return None


CLIENT_ID_CONFLICT_CODES = {326}
_AUTO_CLIENT_ID_RETRY_LIMIT = 12
_AUTO_CLIENT_ID_RANDOM_RETRY_LIMIT = 8
_COMPETING_LIVE_SESSION_ERROR_CODE = 10197
_DISCONNECTED_LIVE_UPDATES_ERROR_CODE = 10182
_HISTORICAL_PACING_ERROR_CODE = 162
_INVALID_HISTORICAL_DATETIME_ERROR_CODE = 10314
_SCREENER_SECONDARY_ERROR_CODE = 365
_SCREENER_SUBSCRIPTION_LIMIT_ERROR_CODE = 322
_SCREENER_PERMISSION_ERROR_CODE = 10360


def _is_historical_pacing_error(code: int | None, message: Any) -> bool:
    if code != _HISTORICAL_PACING_ERROR_CODE:
        return False
    lowered = str(message or "").lower()
    return "historical data request pacing violation" in lowered


def _is_invalid_historical_datetime_error(code: int | None, message: Any) -> bool:
    if code != _INVALID_HISTORICAL_DATETIME_ERROR_CODE:
        return False
    lowered = str(message or "").lower()
    return "date, time, or time-zone" in lowered or "end date/time" in lowered

_MARKET_DEPTH_PERMISSION_ERROR_CODES = {10089, 10092, 309}
_ORDER_REJECTION_ERROR_CODES = {201}
_RT_VOLUME_TICK_TYPE = 48
IBKR_ADAPTER_ID = "ibkr_paper"


def _ib_with_stop_session_readback() -> IB:
    ib = IB()
    install_explicit_order_encoding(ib.client)
    retain_early_presence = track_early_reply_presence(ib.client)
    wrapper = ib.wrapper
    open_order = wrapper.openOrder
    completed_order = wrapper.completedOrder
    price_size_tick = wrapper.priceSizeTick
    size_tick = wrapper.tickSize

    # IBKR defines RT Volume as a tickString payload. Some Gateway feeds
    # also send its type through numeric callbacks, where it has no mapping.
    def receive_price_size_tick(reqId, tickType, price, size, *attributes, **metadata):
        if tickType != _RT_VOLUME_TICK_TYPE:
            price_size_tick(reqId, tickType, price, size, *attributes, **metadata)

    def receive_size_tick(req_id, tick_type, size):
        if tick_type != _RT_VOLUME_TICK_TYPE:
            size_tick(req_id, tick_type, size)

    wrapper.priceSizeTick = receive_price_size_tick
    wrapper.tickSize = receive_size_tick

    def receive_open_order(order_id, contract, order, state):
        # ib_async only refreshes selected fields on an existing trade.
        # Use the incoming native flag, including when IB rejects an amendment.
        if contract.secType in {"STK", "FUT"} and order.orderType == "STP" and not order.whatIf:
            key = wrapper.orderKey(order.clientId, order.orderId, order.permId)
            trade = wrapper.trades.get(key)
            if trade is not None:
                trade.order.outsideRth = order.outsideRth
        if contract.secType == "STK" and not order.whatIf:
            open_close_present = retain_early_presence(order)
            key = wrapper.orderKey(order.clientId, order.orderId, order.permId)
            trade = wrapper.trades.get(key)
            if trade is not None:
                _remember_native_early(trade, order)
            result = open_order(order_id, contract, order, state)
            trade = wrapper.trades.get(key)
            if trade is not None and order.orderType == "STP":
                trade._ati_stop_open_close = (open_close_present, order.openClose)
            return result
        return open_order(order_id, contract, order, state)

    def receive_completed_order(contract, order, state):
        if contract.secType == "STK" and not order.whatIf:
            retain_early_presence(order)
        result = completed_order(contract, order, state)
        if contract.secType == "STK" and not order.whatIf:
            trade = wrapper.permId2Trade.get(order.permId)
            if trade is not None:
                _remember_native_early(trade, order)
        return result

    wrapper.openOrder = receive_open_order
    wrapper.completedOrder = receive_completed_order
    track_order_ids(ib)
    return ib


def _remember_native_early(trade, order):
    values = native_early_fields(order)
    confirmed = {**_confirmed_early_fields(trade), **values}
    if confirmed:
        trade._ati_native_early = confirmed
    for name, value in values.items():
        setattr(trade.order, name, value)


def _confirmed_early_fields(trade):
    retained = getattr(trade, "_ati_native_early", None)
    if retained is not None:
        return retained
    return native_early_fields(getattr(trade, "serverOrder", None))


class IBAsyncClient:
    """High level convenience wrapper around :class:`ib_async.IB`."""

    def __init__(
        self,
        settings: IBGatewaySettings,
        *,
        ib_factory: Callable[[], IB] | None = None,
        call_runner: CallRunner | None = None,
        ping_interval: float = 30.0,
        max_backoff: float = 10.0,
        reconnect_cooldown: float = 3.0,
    ) -> None:
        install_native_logging()
        self._settings = settings
        self._ib_factory = ib_factory or _ib_with_stop_session_readback
        self._call_runner = call_runner
        self._ib: IB | None = None
        self._historical_news: HistoricalNewsReads | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._sync_executor: ThreadPoolExecutor | None = ThreadPoolExecutor(
            max_workers=1,
            thread_name_prefix="ib-async-client",
        )
        self._executor_loop: asyncio.AbstractEventLoop | None = None
        self._connect_lock = asyncio.Lock()
        self._dial_after = 0.0
        self._dial_failures = 0
        self._cancel_session: IB | None = None
        self._cancel_sent: set[int] = set()
        self._connected = asyncio.Event()
        self._upstream_lost = False
        self._client_id = settings.client_id
        self._trade_update_handler: Callable[[TradeUpdate], Awaitable[None]] | None = None
        self._position_update_handler: Callable[[list[PositionItem]], Awaitable[None]] | None = None
        self._account_update_handler: Callable[[list[AccountSummaryItem]], Awaitable[None]] | None = None
        self._order_status_listener: Callable[..., None] | None = None
        self._order_error_listener: Callable[..., None] | None = None
        self._exec_details_listener: Callable[..., None] | None = None
        self._commission_report_listener: Callable[..., None] | None = None
        self._position_listener: Callable[..., None] | None = None
        self._account_value_listener: Callable[..., None] | None = None
        self._cash_summary_listener: Callable[..., None] | None = None
        self._cash_observations: dict[tuple[str, str, str | None], AccountSummaryItem] = {}
        self._account_summary_load: tuple[IB, asyncio.Task] | None = None
        self._pnl_listener: Callable[[Any], None] | None = None
        self._pnl_subscription_lock = asyncio.Lock()
        self._pnl_subscriptions: dict[tuple[str, str], tuple[str, str | None]] = {}
        self._pnl_live_objects: dict[tuple[str, str], Any] = {}
        self._pnl_snapshots: dict[tuple[str, str], dict[str, float | None]] = {}
        self._pnl_waiters: defaultdict[
            tuple[str, str],
            list[asyncio.Future[dict[str, float | None] | None]],
        ] = defaultdict(list)

        # --- Reconnect, resubscribe, and keepalive management ---
        self._error_listener: Callable[..., None] | None = None
        self._reconnecting_lock = asyncio.Lock()
        self._reconnect_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._ping_task: asyncio.Task | None = None
        self._ping_interval = float(ping_interval)
        self._max_backoff = float(max_backoff)
        self._resub_tasks: list[Callable[[], Awaitable[None]]] = []
        self._reconnect_cooldown = float(reconnect_cooldown)
        self._next_reconnect_allowed = 0.0
        self._connected_since: datetime | None = None
        self._connection_state_listeners: list[
            Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
        ] = []
        self._pending_reconnect_reason: str | None = None
        self._connected_host: str | None = None
        self._atexit_cleanup = self._build_atexit_cleanup()
        atexit.register(self._atexit_cleanup)

    @staticmethod
    def _call_async_with_timeout(
        func: Callable[..., Awaitable[T]],
        *args: Any,
        timeout: float | None = None,
        **kwargs: Any,
    ) -> Awaitable[T]:
        if timeout is None:
            return func(*args, **kwargs)
        try:
            return func(*args, **kwargs, timeout=timeout)
        except TypeError as exc:
            message = str(exc)
            if "timeout" in message and (
                "unexpected keyword" in message or "got an unexpected keyword" in message
            ):
                return func(*args, **kwargs)
            raise

    @property
    def is_connected(self) -> bool:
        return self._connected.is_set() and not self._upstream_lost

    @property
    def client_id(self) -> int:
        return self._client_id

    def set_trade_update_handler(
        self, handler: Callable[[TradeUpdate], Awaitable[None]] | None
    ) -> None:
        """Register a coroutine callback to receive trade updates."""

        self._trade_update_handler = handler
        ib = self._ib
        if ib is not None and handler is not None:
            self._install_order_listeners(ib)
        elif ib is not None and handler is None:
            self._remove_order_listeners(ib)

    def set_position_update_handler(
        self, handler: Callable[[list[PositionItem]], Awaitable[None]] | None
    ) -> None:
        """Register a coroutine callback to receive full live position snapshots."""

        self._position_update_handler = handler
        ib = self._ib
        if ib is not None and handler is not None:
            self._install_position_listeners(ib)
        elif ib is not None and handler is None:
            self._remove_position_listeners(ib)

    def set_account_update_handler(
        self, handler: Callable[[list[AccountSummaryItem]], Awaitable[None]] | None
    ) -> None:
        """Register a coroutine callback to receive live account value updates."""

        self._account_update_handler = handler
        ib = self._ib
        if ib is not None and handler is not None:
            self._install_account_listeners(ib)
        elif ib is not None and handler is None:
            self._remove_account_listeners(ib)

    def add_connection_listener(
        self, listener: Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
    ) -> None:
        """Register a callback that receives connection state transitions."""

        self._connection_state_listeners.append(listener)

    def remove_connection_listener(
        self, listener: Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
    ) -> None:
        """Remove a previously registered connection listener."""

        with suppress(ValueError):
            self._connection_state_listeners.remove(listener)

    def connection_state_snapshot(self) -> Mapping[str, Any]:
        """Return the latest known connection telemetry."""

        connected = False
        with suppress(Exception):
            connected = bool(self.is_connected and self._ib is not None and self._ib.isConnected())
        return {
            "connected": connected,
            "connected_since": self._connected_since,
            "reconnect_reason": self._pending_reconnect_reason,
            "host": self._connected_host or self._settings.host,
            "port": self._settings.port,
            "client_id": self._client_id,
        }

    def _notify_connection_state(self, state: str, **payload: Any) -> None:
        event: dict[str, Any] = {
            "state": state,
            "host": self._connected_host or self._settings.host,
            "port": self._settings.port,
            "client_id": self._client_id,
            "connected_since": self._connected_since,
        }
        reconnect_reason = payload.get("reconnect_reason")
        if reconnect_reason is None:
            reconnect_reason = self._pending_reconnect_reason
        event["reconnect_reason"] = reconnect_reason
        event.update(payload)

        log_payload = {
            "event": "ib.connection.state",
            "state": state,
            "host": self._connected_host or self._settings.host,
            "port": self._settings.port,
            "client_id": self._client_id,
            "reconnect_reason": reconnect_reason,
            "connected_since": (
                event["connected_since"].isoformat()
                if isinstance(event.get("connected_since"), datetime)
                else None
            ),
        }
        LOGGER.info("ib.connection.state.%s", state, extra=log_payload)

        if not self._connection_state_listeners:
            return

        snapshot = dict(event)
        for listener in list(self._connection_state_listeners):
            try:
                result = listener(state, snapshot)
                if inspect.isawaitable(result):
                    asyncio.create_task(result)  # pragma: no cover - diagnostic hook
            except Exception:  # pragma: no cover - defensive logging
                LOGGER.exception("IB connection state listener failed")

    def _build_atexit_cleanup(self) -> Callable[[], None]:
        client_ref = weakref.ref(self)

        def _cleanup() -> None:
            client = client_ref()
            if client is None:
                return
            client._disconnect_sync_best_effort("process_exit")

        return _cleanup

    def _disconnect_sync_best_effort(self, reason: str | None = None) -> None:
        ib = self._ib
        if ib is None:
            return
        self._ib = None
        self._connected.clear()
        self._upstream_lost = False
        self._connected_since = None
        self._connected_host = None
        with suppress(Exception):
            self._notify_connection_state("disconnected", reconnect_reason=reason)
        with suppress(Exception):
            self._remove_order_listeners(ib)
        with suppress(Exception):
            self._remove_position_listeners(ib)
        with suppress(Exception):
            self._remove_account_listeners(ib)
        with suppress(Exception):
            self._close_portfolio_stream(ib)
        with suppress(Exception):
            self._remove_core_listeners(ib)
        with suppress(Exception):
            ib.disconnect()
        self._loop = None

    async def _release_conflicting_client_id(self, client_id: int) -> bool:
        released = False
        if self._reconnect_task is not None and not self._reconnect_task.done():
            self._reconnect_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._reconnect_task
        if self._ib is not None:
            released = True
            await self.disconnect(reason=f"client_id_conflict:{client_id}")
            await asyncio.sleep(0.2)
        return released

    async def connect(self) -> None:
        """Connect to the configured IB gateway."""

        async with self._connect_lock:
            if self._connected.is_set():
                return

            # Wait inside the shared lock. Account, quotes and history can
            # all queue while a Gateway restarts, each with its own retry loop.
            remaining = self._dial_after - time.monotonic()
            if remaining > 0:
                await asyncio.sleep(remaining)
            if self._stop_event.is_set():
                raise IBConnectionError("IB connection stopped")
            self._settings.validate()
            base_client_id = (
                self._client_id
                if self._client_id is not None
                else self._settings.client_id
            )
            candidate_queue: deque[int] = deque()
            seen_ids: set[int] = set()
            conflict_release_attempted: set[int] = set()

            def enqueue(candidate: int) -> bool:
                if candidate < 0 or candidate in seen_ids:
                    return False
                seen_ids.add(candidate)
                candidate_queue.append(candidate)
                return True

            def enqueue_front(candidate: int) -> bool:
                if candidate < 0 or candidate in seen_ids:
                    return False
                seen_ids.add(candidate)
                candidate_queue.appendleft(candidate)
                return True

            enqueue(base_client_id)
            for fallback_client_id in self._settings.client_id_fallbacks:
                enqueue(fallback_client_id)
            host_candidates: list[str] = [self._settings.host]
            for fallback_host in self._settings.host_fallbacks:
                normalized_host = str(fallback_host).strip()
                if normalized_host and normalized_host not in host_candidates:
                    host_candidates.append(normalized_host)

            attempts: list[tuple[str, int]] = []
            last_exc: Exception | None = None
            while candidate_queue:
                client_id = candidate_queue.popleft()
                client_id_conflicted = False
                for host in host_candidates:
                    attempts.append((host, client_id))
                    LOGGER.debug(
                        "Attempting IB gateway connection: host=%s port=%s client_id=%s timeout=%s read_only=%s account=%s",
                        host,
                        self._settings.port,
                        client_id,
                        self._settings.connect_timeout,
                        self._settings.read_only,
                        self._settings.account,
                    )

                    ib = self._ib_factory()
                    error_records: list[tuple[int | None, str]] = []
                    error_handler: Callable[..., None] | None = None
                    error_event = getattr(ib, "errorEvent", None)

                    if error_event is not None:
                        def _capture_error(req_id: Any, code: Any, message: Any, misc: Any) -> None:
                            try:
                                code_int = int(code) if code is not None else None
                            except Exception:
                                code_int = None
                            error_records.append((code_int, str(message)))

                        try:
                            error_event += _capture_error  # type: ignore[operator]
                            error_handler = _capture_error
                        except Exception:  # pragma: no cover - defensive; errorEvent may be immutable
                            error_handler = None

                    try:
                        if isinstance(ib, IB):
                            from .native_requests import connect_native_socket

                            await connect_native_socket(ib, host, self._settings.port,
                                                        client_id=client_id, timeout=self._settings.connect_timeout)
                            self._start_portfolio_stream(ib)
                            ib.connectedEvent.emit()
                        else:
                            startup = {}
                            if 'fetchFields' in inspect.signature(ib.connectAsync).parameters:
                                startup['fetchFields'] = StartupFetch(0)
                            await ib.connectAsync(
                                host,
                                self._settings.port,
                                clientId=client_id,
                                timeout=self._settings.connect_timeout,
                                readonly=self._settings.read_only,
                                **startup,
                            )
                    except Exception as exc:  # pragma: no cover - network failure
                        last_exc = exc
                        self._close_portfolio_stream(ib)
                        if error_handler is not None and error_event is not None:
                            with suppress(Exception):
                                error_event -= error_handler  # type: ignore[operator]
                        with suppress(Exception):
                            await self._run_in_sync_executor(lambda client: client.disconnect(), ib)

                        if self._should_retry_with_client_id_fallback(error_records, exc):
                            client_id_conflicted = True
                            released = False
                            if client_id not in conflict_release_attempted:
                                conflict_release_attempted.add(client_id)
                                released = await self._release_conflicting_client_id(client_id)
                                if released:
                                    enqueue_front(client_id)
                            fallback_client_id = client_id + 1
                            fallback_enqueued = enqueue(fallback_client_id)
                            if released:
                                LOGGER.warning(
                                    "IB client id %s conflict detected; released previous local connection and retrying same id",
                                    client_id,
                                )
                            elif fallback_enqueued:
                                LOGGER.warning(
                                    "IB client id %s appears to be in use; retrying fallback client id %s",
                                    client_id,
                                    fallback_client_id,
                                )
                            elif candidate_queue:
                                LOGGER.warning(
                                    "IB client id %s appears to be in use; retrying with alternative client id %s",
                                    client_id,
                                    candidate_queue[0],
                                )
                            else:
                                LOGGER.warning(
                                    "IB client id %s appears to be in use but no alternative client ids are available",
                                    client_id,
                                )
                            break

                        if isinstance(exc, socket.gaierror):
                            LOGGER.warning(
                                "IB host resolution failed for %s:%s (client_id=%s); trying next host candidate",
                                host,
                                self._settings.port,
                                client_id,
                            )
                            continue
                        continue

                    if error_handler is not None and error_event is not None:
                        with suppress(Exception):
                            error_event -= error_handler  # type: ignore[operator]

                    self._ib = ib
                    self._loop = asyncio.get_running_loop()
                    self._upstream_lost = False
                    self._dial_after = 0.0
                    self._dial_failures = 0
                    self._connected.set()
                    self._connected_since = datetime.now(timezone.utc)
                    self._client_id = client_id
                    self._connected_host = host
                    reconnect_reason = self._pending_reconnect_reason
                    if reconnect_reason:
                        self._notify_connection_state(
                            "restored",
                            reconnect_reason=reconnect_reason,
                        )
                    else:
                        self._notify_connection_state("connected")
                    self._pending_reconnect_reason = None
                    if self._trade_update_handler is not None:
                        self._install_order_listeners(ib)
                    if self._position_update_handler is not None:
                        self._install_position_listeners(ib)
                    if self._account_update_handler is not None:
                        self._install_account_listeners(ib)

                    # Attach core listeners once connected
                    self._install_core_listeners_once(ib)
                    LOGGER.debug(
                        "Connected to IB gateway: host=%s port=%s client_id=%s",
                        host,
                        self._settings.port,
                        client_id,
                    )
                    return

                if client_id_conflicted:
                    continue

            self._dial_failures = min(self._dial_failures + 1, 5)
            self._dial_after = time.monotonic() + min(0.5 * 2 ** (self._dial_failures - 1), 5.0)
            if last_exc is not None:
                failure_ids = ", ".join(
                    f"{host}:{client_id}" for host, client_id in attempts
                ) or "none"
                LOGGER.exception(
                    "IB gateway connection failed after exhausting host/client candidates: host=%s host_fallbacks=%s port=%s attempted=[%s]",
                    self._settings.host,
                    ",".join(self._settings.host_fallbacks) or "-",
                    self._settings.port,
                    failure_ids,
                )
                raise IBConnectionError("Unable to connect to IB gateway") from last_exc

            raise IBConnectionError("Unable to connect to IB gateway")

    async def disconnect(self, reason: str | None = None) -> None:
        """Disconnect from the gateway."""

        ib: IB | None = None
        async with self._connect_lock:
            ib = self._ib
            self._ib = None
            if asyncio.current_task() is not self._reconnect_task:
                self._upstream_lost = False
            if self._connected.is_set() or ib is not None:
                self._connected.clear()
                self._connected_since = None
                self._connected_host = None
                self._notify_connection_state("disconnected", reconnect_reason=reason)

        if ib is not None:
            await self._reset_pnl_state(ib)
            self._remove_order_listeners(ib)
            self._remove_position_listeners(ib)
            self._remove_account_listeners(ib)
            self._close_portfolio_stream(ib)
            self._remove_core_listeners(ib)
            await self._run_in_sync_executor(lambda client: client.disconnect(), ib)
            LOGGER.debug(
                "Disconnected from IB gateway: host=%s port=%s client_id=%s",
                self._settings.host,
                self._settings.port,
                self._client_id,
            )
            self._loop = None
        await self._shutdown_sync_executor()

    async def reconnect(self, *, reason: str | None = None) -> None:
        await self._schedule_reconnect(reason=reason or "manual_reconnect")

    async def ensure_connected(self) -> IB:
        """Ensure there is an active connection, with exponential backoff if needed.

        This method retries connection establishment using exponential backoff
        to handle transient connectivity issues and gateway restarts.
        """
        if self._upstream_lost and asyncio.current_task() is not self._reconnect_task:
            raise IBConnectionError("IB Gateway lost upstream connectivity; session recovery is pending")
        if self._connected.is_set():
            assert self._ib is not None
            if self._ib.isConnected():
                return self._ib

            LOGGER.warning("IB client event is set but isConnected() returned False; triggering reconnect.")
            self._connected.clear()
            reconnect_reason = "stale_connection"
            self._pending_reconnect_reason = reconnect_reason
            self._notify_connection_state("reconnecting", reconnect_reason=reconnect_reason)

        LOGGER.debug(
            "IB gateway client is not connected; establishing connection: host=%s port=%s client_id=%s",
            self._settings.host,
            self._settings.port,
            self._client_id,
        )

        # Gate rapid re-entry attempts across call sites
        now = time.monotonic()
        gate_delay = max(0.0, self._next_reconnect_allowed - now)
        if gate_delay > 0.0:
            await asyncio.sleep(gate_delay)

        backoff = 0.5
        attempt = 0
        while not self._stop_event.is_set():
            attempt += 1
            try:
                await self.connect()
            except IBConnectionError as exc:  # pragma: no cover - network failure
                LOGGER.warning("IB connect attempt %d failed: %r", attempt, exc)
            except Exception as exc:  # pragma: no cover - unexpected failure
                LOGGER.warning("IB connect attempt %d raised: %r", attempt, exc)
            else:
                if self._connected.is_set() and self._ib is not None:
                    return self._ib

            # Exponential backoff with jitter
            jitter = random.uniform(0.0, 0.3)
            delay = min(max(self._reconnect_cooldown, backoff + jitter), self._max_backoff)
            self._next_reconnect_allowed = time.monotonic() + delay
            LOGGER.info("Retrying IB connection in %.1f seconds", delay)
            await asyncio.sleep(delay)
            backoff = min(backoff * 2.0, self._max_backoff)

        raise IBConnectionError("IB connection retry loop stopped")

    async def start(self) -> None:
        """Start connection management: connect, install listeners, and keepalive ping."""
        ib = await self.ensure_connected()
        self._install_core_listeners_once(ib)
        self._start_ping_loop()

    async def close(self) -> None:
        """Stop keepalive and disconnect gracefully."""
        self._stop_event.set()
        task = self._ping_task
        if task is not None:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        self._ping_task = None
        await self.disconnect(reason="shutdown")

    @staticmethod
    def _should_retry_with_client_id_fallback(
        error_records: Iterable[tuple[int | None, str]],
        exc: Exception,
    ) -> bool:
        for code, message in error_records:
            if code in CLIENT_ID_CONFLICT_CODES:
                return True
            lowered = message.lower()
            if "client id" in lowered and "in use" in lowered:
                return True
        text = str(exc)
        if text:
            lowered_exc = text.lower()
            if "client id" in lowered_exc and "in use" in lowered_exc:
                return True

        return False

    @staticmethod
    def _is_competing_live_session_error(code: int | None, message: Any) -> bool:
        if code == _COMPETING_LIVE_SESSION_ERROR_CODE:
            return True
        lowered = str(message or "").lower()
        if "competing live session" in lowered and "market data" in lowered:
            return True
        return "different ip address" in lowered and "trading tws session" in lowered

    async def get_account_summary(self, account: str | None = None) -> list[AccountSummaryItem]:
        """Fetch account summary information."""

        async def fetch(ib: IB) -> list[AccountSummaryItem]:
            accounts = ib.managedAccounts()
            target = account or (accounts[0] if accounts else None)
            if not target:
                return []
            # The first read waits for the native subscription's complete
            # image. Later reads use its live cache without starting another
            # request. Cancellation of a caller leaves the shared load intact.
            if self._ib is ib:
                self._install_account_listeners(ib)
            pending = self._account_summary_load
            if pending is None or pending[0] is not ib:
                task = asyncio.create_task(ib.accountSummaryAsync())
                task.add_done_callback(lambda done: None if done.cancelled() else done.exception())
                self._account_summary_load = (ib, task)
            else:
                task = pending[1]
            await asyncio.shield(task)
            # Keep per-field clocks from the original subscription across cache reads.
            # A cache row without a matching callback has no usable observation time.
            observed = {
                key: row for key, row in self._cash_observations.items()
                if self._ib is ib and not self._upstream_lost and key[0] == target
            }
            items: list[AccountSummaryItem] = []
            for entry in ib.wrapper.acctSummary.values():
                if entry.account != target:
                    continue
                cash = observed.pop((entry.account, entry.tag, entry.currency), None)
                if cash is not None and (
                    cash.source == "accountValueEvent" or cash.value == str(entry.value)
                ):
                    items.append(replace(cash))
                    continue
                items.append(
                    AccountSummaryItem(
                        account=entry.account,
                        tag=entry.tag,
                        value=str(entry.value),
                        currency=entry.currency,
                    )
                )
            # A ledger-only tag need not exist in the summary cache.
            items.extend(replace(row) for row in observed.values() if row.source == "accountValueEvent")
            return items

        return await self._run_with_ib_async(fetch)

    async def request_scanner_parameters(self) -> str:
        """Fetch IB scanner metadata XML."""

        async def fetch(ib: IB) -> str:
            method = getattr(ib, "reqScannerParametersAsync", None)
            if method is not None:
                return await method()  # type: ignore[misc]
            sync_method = getattr(ib, "reqScannerParameters", None)
            if sync_method is None:
                raise IBMarketDataError("IB client does not support scanner parameters")
            result = sync_method()  # type: ignore[misc]
            return result if isinstance(result, str) else str(result)

        return await self._run_with_ib_async(fetch)

    async def request_scanner_data(
        self,
        payload: Mapping[str, Any],
        *,
        tag_filters: Iterable[Mapping[str, Any]] | None = None,
        stream_seconds: float | None = None,
    ) -> list[dict[str, Any]]:
        """Return the first complete snapshot using the streaming lifecycle."""

        request = _scanner_request_from_legacy(payload, tag_filters)
        iterator = self.stream_scanner_data(request)
        timeout = max(0.1, float(stream_seconds) if stream_seconds is not None else 5.0)
        try:
            snapshot = await asyncio.wait_for(anext(iterator), timeout=timeout)
            return [_screener_row_to_legacy_payload(row) for row in snapshot.rows]
        except asyncio.TimeoutError:
            return []
        finally:
            await iterator.aclose()

    async def stream_scanner_data(
        self,
        request: ScreenerDiscoveryRequest,
    ) -> AsyncIterator[ScreenerSnapshot]:
        """Yield latest-only complete snapshots from one native subscription."""

        subscription, tags = _build_scanner_subscription(
            {
                "scanCode": request.source_key,
                "instrument": request.instrument,
                "locationCode": request.location_code,
                "numberOfRows": request.max_rows,
                "filters": [
                    {"tag": key, "value": value}
                    for key, value in request.parameters.items()
                ],
            }
        )
        ib = await self.ensure_connected()
        req_stream = getattr(ib, "reqScannerSubscription", None)
        if not callable(req_stream):
            raise IBScreenerError(
                "IB client does not support scanner subscriptions",
                code="screener_not_supported",
            )
        kwargs: dict[str, Any] = {}
        try:
            parameters = inspect.signature(req_stream).parameters
        except (TypeError, ValueError):
            parameters = {}
        if "scannerSubscriptionFilterOptions" in parameters:
            kwargs["scannerSubscriptionFilterOptions"] = tags
        elif "filterOptions" in parameters:
            kwargs["filterOptions"] = tags
        scan_data = req_stream(subscription, **kwargs)
        req_id = _optional_int(getattr(scan_data, "reqId", None))
        queue: asyncio.Queue[ScreenerSnapshot] = asyncio.Queue(maxsize=1)
        error_future: asyncio.Future[IBScreenerError] = asyncio.get_running_loop().create_future()
        loop = asyncio.get_running_loop()
        closing = False
        cancelled = False

        def publish_snapshot(*_args: Any) -> None:
            snapshot = _scanner_snapshot(request.source_key, scan_data, req_id=req_id)

            def enqueue() -> None:
                if closing:
                    return
                if queue.full():
                    with suppress(asyncio.QueueEmpty):
                        queue.get_nowait()
                queue.put_nowait(snapshot)

            loop.call_soon_threadsafe(enqueue)

        def on_error(*args: Any) -> None:
            if len(args) < 3:
                return
            native_req_id = _optional_int(args[0])
            code = _optional_int(args[1])
            message = str(args[2] or "")
            if req_id is not None and native_req_id not in {None, -1, req_id}:
                return
            if code == 165 and "no items retrieved" in message.lower():
                publish_snapshot()
                return
            mapped = _map_scanner_error(code, message, closing=closing)
            if mapped is None or error_future.done():
                return

            def resolve_error() -> None:
                if not error_future.done():
                    error_future.set_result(mapped)

            loop.call_soon_threadsafe(resolve_error)

        update_event = getattr(scan_data, "updateEvent", None)
        error_event = getattr(ib, "errorEvent", None)
        _event_add(update_event, publish_snapshot)
        _event_add(error_event, on_error)
        if list(scan_data):
            publish_snapshot()
        snapshot_task: asyncio.Task[ScreenerSnapshot] | None = None
        try:
            while True:
                snapshot_task = asyncio.create_task(queue.get())
                done, pending = await asyncio.wait(
                    {snapshot_task, error_future},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for task in pending:
                    if task is not error_future:
                        task.cancel()
                if error_future in done:
                    snapshot_task.cancel()
                    raise error_future.result()
                yield snapshot_task.result()
        finally:
            if snapshot_task is not None and not snapshot_task.done():
                snapshot_task.cancel()
                with suppress(asyncio.CancelledError):
                    await snapshot_task
            if not error_future.done():
                error_future.cancel()
            closing = True
            _event_remove(update_event, publish_snapshot)
            _event_remove(error_event, on_error)
            if not cancelled:
                cancelled = True
                cancel = getattr(ib, "cancelScannerSubscription", None)
                if callable(cancel):
                    mark_expected_scanner_cancellation(req_id)
                    with suppress(Exception):
                        cancel(scan_data)

    async def request_news_providers(self) -> list[BrokerNewsProvider]:
        ib = await self.ensure_connected()
        try:
            async with asyncio.timeout(PROVIDER_TIMEOUT):
                providers = await ib.reqNewsProvidersAsync()
        except TimeoutError as exc:
            raise IBScreenerError("IB news providers timed out", code="screener_news_timeout") from exc
        except Exception as exc:
            raise _project_ib_content_error(exc, operation="news_providers") from exc
        return [
            BrokerNewsProvider(
                code=str(getattr(item, "code", "") or "").strip().upper(),
                name=str(getattr(item, "name", "") or "").strip(),
            )
            for item in providers or ()
            if str(getattr(item, "code", "") or "").strip()
        ]

    async def request_news_article(self, request: BrokerNewsArticleRequest) -> BrokerNewsArticle:
        from .news_article import read_article

        return await read_article(await self.ensure_connected(), request)

    async def request_historical_news(
        self,
        request: BrokerHistoricalNewsRequest,
    ) -> list[BrokerHistoricalNewsItem]:
        ib = await self.ensure_connected()
        connection = getattr(self, "_ib", None)
        session = (id(ib), getattr(self, "_connected_since", None))
        reads = getattr(self, "_historical_news", None)
        if reads is None or reads.session != session:
            reads = self._historical_news = HistoricalNewsReads(session)
        # Historical news uses a single cursor, not a bar range. IB ignores
        # endDateTime when startDateTime is set. Read newest first from the
        # exclusive upper bound and leave the raw tail for window checks.
        end = _parse_ib_content_datetime(request.end_at)
        current = 0 <= (datetime.now(timezone.utc) - end).total_seconds() < 5
        # Try IB's undated first page on alternating half-open probes.
        # Never send a second request, move a historical window or reuse a
        # preference across sockets. Require the entire page to fit the cursor.
        switch = reads.recovery_probe and reads.timeouts % 2 == 0
        latest = current and (reads.prefer_latest != switch)
        items = await reads.fetch(
            ib, request.contract_id, "+".join(request.provider_codes),
            "" if latest else _format_ib_content_datetime(end), "", min(request.limit, 300),
        )
        if (self._historical_news is not reads or getattr(self, "_ib", None) is not connection
                or getattr(self, "_connected_since", None) != session[1] or getattr(self, "_upstream_lost", False)):
            raise IBScreenerError("IB news connection changed", code="screener_news_connection_changed")
        if any(not str(getattr(item, key, "") or "").strip()
               for item in items for key in ("articleId", "providerCode")):
            raise IBScreenerError("Incomplete IB news identity", code="screener_news_payload_invalid")
        page = [
            BrokerHistoricalNewsItem(
                article_id=str(getattr(item, "articleId", "") or "").strip(),
                provider_code=str(getattr(item, "providerCode", "") or "").strip().upper(),
                published_at=_parse_ib_content_datetime(getattr(item, "time", None)),
                headline=str(getattr(item, "headline", "") or "").strip() or None,
            )
            for item in items
        ]
        if latest and any(item.published_at >= end for item in page):
            reads.prefer_latest = False
            raise IBScreenerError("IB news crossed request cutoff", code="screener_news_payload_invalid")
        if current:
            reads.prefer_latest = latest
        return page

    async def request_fundamental_report(
        self,
        contract: Any,
        *,
        report_type: str,
    ) -> BrokerFundamentalReport:
        ib = await self.ensure_connected()
        normalized_type = str(report_type or "").strip()
        if normalized_type not in {"ReportSnapshot", "ReportsFinSummary", "ReportsOwnership"}:
            raise IBScreenerError(
                f"Unsupported IB fundamental report type `{normalized_type}`",
                code="screener_fundamental_report_type_invalid",
            )
        try:
            content = await ib.reqFundamentalDataAsync(contract, normalized_type)
        except Exception as exc:
            raise _project_ib_content_error(exc, operation="fundamental_report") from exc
        if not str(content or "").strip():
            raise IBScreenerError(
                "IB returned no fundamental report content",
                code="screener_fundamental_unavailable",
                details={"reportType": normalized_type},
            )
        return BrokerFundamentalReport(
            report_type=normalized_type,
            content=str(content),
            received_at=datetime.now(timezone.utc),
        )

    async def request_contract_details(self, contract: Any) -> list[dict[str, Any]]:
        """Fetch contract details and normalize them for downstream services."""

        contract = _require_contract(contract)

        async def fetch(ib: IB) -> list[dict[str, Any]]:
            method = getattr(ib, "reqContractDetailsAsync", None)
            if method is not None:
                details = await method(contract)  # type: ignore[misc]
            else:
                sync_method = getattr(ib, "reqContractDetails", None)
                if sync_method is None:
                    raise IBMarketDataError("IB client does not support contract detail requests")
                details = sync_method(contract)  # type: ignore[misc]
            return [_contract_details_to_dict(item) for item in list(details or [])]

        return await self._run_with_ib_async(fetch)

    async def request_option_parameters(
        self,
        *,
        symbol: str,
        con_id: int,
        sec_type: str = "STK",
        exchange: str = "",
    ) -> list[dict[str, Any]]:
        """Fetch IB option parameter sets for an underlying contract."""

        normalized_symbol = str(symbol or "").strip().upper()
        if not normalized_symbol:
            raise IBMarketDataError("symbol must not be empty for option parameter requests")
        if not con_id:
            raise IBMarketDataError("con_id must not be empty for option parameter requests")

        async def fetch(ib: IB) -> list[dict[str, Any]]:
            method = getattr(ib, "reqSecDefOptParamsAsync", None)
            if method is not None:
                payload = await method(normalized_symbol, exchange or "", sec_type or "STK", int(con_id))  # type: ignore[misc]
            else:
                sync_method = getattr(ib, "reqSecDefOptParams", None)
                if sync_method is None:
                    raise IBMarketDataError("IB client does not support option parameter requests")
                payload = sync_method(normalized_symbol, exchange or "", sec_type or "STK", int(con_id))  # type: ignore[misc]
            return [_option_parameter_to_dict(item) for item in list(payload or [])]

        return await self._run_with_ib_async(fetch)

    async def request_market_snapshot(
        self,
        contract: Any,
        *,
        generic_tick_list: str = "",
        snapshot_timeout: float | None = None,
    ) -> dict[str, Any]:
        """Request a one-shot market snapshot for a contract."""

        contract = _require_contract(contract)
        try:
            if not getattr(contract, "conId", None):
                contract = await self.qualify_contract(contract)
        except Exception as exc:
            raise IBMarketDataError("Failed to qualify contract for market snapshot") from exc

        async def fetch_snapshot(ib: IB) -> dict[str, Any]:
            timeout = float(snapshot_timeout or getattr(self._settings, "historical_timeout", 15.0) or 15.0)
            if contract.secType == 'STK' and not generic_tick_list:
                from .underlying_quotes import read_stock_snapshot
                return await read_stock_snapshot(ib, contract, timeout=timeout, serialize=_ticker_to_snapshot,
                                                 competing_error=self._is_competing_live_session_error)
            ticker: Any | None = None
            req_tickers = getattr(ib, "reqTickersAsync", None)
            if callable(req_tickers) and not generic_tick_list:
                try:
                    tickers = await asyncio.wait_for(req_tickers(contract), timeout=timeout)  # type: ignore[misc]
                    if tickers:
                        ticker = tickers[0]
                except Exception:
                    ticker = None

            if ticker is None:
                req_mkt_data = getattr(ib, "reqMktData", None)
                if not callable(req_mkt_data):
                    raise IBMarketDataError("IB client does not support market snapshot requests")
                # IB snapshot requests only support default ticks. Enrich generic
                # fields through a bounded streaming request, cancelled below.
                ticker = req_mkt_data(contract, generic_tick_list or "", not bool(generic_tick_list), False)  # type: ignore[misc]
                error_event = getattr(ib, "errorEvent", None)
                error_handler: Callable[..., None] | None = None
                failure_future: asyncio.Future[tuple[int | None, str]] | None = None
                target_req_id = getattr(ticker, "reqId", None)
                loop = getattr(self, "_loop", None) or asyncio.get_running_loop()
                if error_event is not None:
                    future: asyncio.Future[tuple[int | None, str]] = loop.create_future()

                    def _handle_error(req_id: Any, code: Any, message: Any, misc: Any) -> None:
                        if future.done():
                            return
                        try:
                            code_int = int(code) if code is not None else None
                        except Exception:
                            code_int = None
                        if not self._is_competing_live_session_error(code_int, message):
                            return
                        req_match = target_req_id is None
                        if target_req_id is not None:
                            try:
                                req_match = int(req_id) == target_req_id
                            except Exception:
                                req_match = False
                        if not req_match:
                            return
                        future.set_result((code_int, str(message)))

                    try:
                        error_event += _handle_error  # type: ignore[attr-defined]
                    except Exception:
                        error_handler = None
                    else:
                        error_handler = _handle_error
                        failure_future = future
                deadline = time.monotonic() + max(timeout, 1.0)
                try:
                    while time.monotonic() < deadline:
                        if failure_future is not None and failure_future.done():
                            code, message = failure_future.result()
                            raise IBMarketDataError(
                                f"Market snapshot request rejected by IB (code {code}): {message}"
                            )
                        snapshot = _ticker_to_snapshot(ticker, contract=contract)
                        if _snapshot_has_market_data(snapshot):
                            break
                        await asyncio.sleep(0.25)
                finally:
                    if error_handler is not None and error_event is not None:
                        with suppress(Exception):
                            error_event -= error_handler  # type: ignore[attr-defined]
                    with suppress(Exception):
                        _cancel_market_data(ib, ticker, contract)

            return _ticker_to_snapshot(ticker, contract=contract)

        async def fetch(ib: IB) -> dict[str, Any]:
            # The finite stock reader owns its reqId and handles native errors itself.
            if contract.secType == 'STK' and not generic_tick_list:
                return await fetch_snapshot(ib)
            error_event = getattr(ib, "errorEvent", None)
            loop = asyncio.get_running_loop()
            competing_error: asyncio.Future[tuple[int | None, str]] = loop.create_future()

            def on_error(_req_id: Any, code: Any, message: Any, _misc: Any) -> None:
                code_int = _optional_int(code)
                if self._is_competing_live_session_error(code_int, message) and not competing_error.done():
                    competing_error.set_result((code_int, str(message)))

            _event_add(error_event, on_error)
            request_task = asyncio.create_task(fetch_snapshot(ib))
            try:
                done, _pending = await asyncio.wait(
                    {request_task, competing_error},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if competing_error in done:
                    request_task.cancel()
                    with suppress(asyncio.CancelledError):
                        await request_task
                    code, message = competing_error.result()
                    raise IBScreenerError(
                        message,
                        code="screener_market_data_competing_session",
                        details={"nativeCode": code, "operation": "market_snapshot"},
                    )
                return request_task.result()
            finally:
                _event_remove(error_event, on_error)
                # wait() does not propagate cancellation to its children.
                # A timed-out Runner read must release its native request too.
                if not request_task.done():
                    request_task.cancel()
                    await asyncio.gather(request_task, return_exceptions=True)
                competing_error.cancel()

        return await self._run_with_ib_async(fetch)

    async def request_option_snapshot(
        self,
        contract: Any,
        *,
        snapshot_timeout: float | None = None,
    ) -> dict[str, Any]:
        """Request a one-shot option quote and greeks snapshot."""

        return await self.request_market_snapshot(
            contract,
            generic_tick_list="100,101,104,106",
            snapshot_timeout=snapshot_timeout,
        )

    async def request_option_greeks(
        self,
        contract: Any,
        *,
        snapshot_timeout: float | None = None,
    ) -> dict[str, Any]:
        """Alias for option quote snapshots when callers only need greeks."""

        return await self.request_option_snapshot(contract, snapshot_timeout=snapshot_timeout)

    @staticmethod
    def _normalize_pnl_key(account: str, model_code: str | None) -> tuple[str, str]:
        return (account.strip(), (model_code or "").strip())

    def _publish_pnl_snapshot(
        self,
        key: tuple[str, str],
        snapshot: dict[str, float | None],
    ) -> None:
        self._pnl_snapshots[key] = snapshot
        waiters = self._pnl_waiters.pop(key, None)
        if waiters:
            for future in waiters:
                if not future.done():
                    future.set_result(snapshot)

    @staticmethod
    def _snapshot_from_pnl_object(pnl_obj: Any) -> dict[str, float | None] | None:
        snapshot = {
            "DailyPnL": _optional_float(getattr(pnl_obj, "dailyPnL", None)),
            "RealizedPnL": _optional_float(getattr(pnl_obj, "realizedPnL", None)),
            "UnrealizedPnL": _optional_float(getattr(pnl_obj, "unrealizedPnL", None)),
        }
        # TWS uses the maximum double for an unavailable PnL field.
        snapshot = {key: None if value == sys.float_info.max else value for key, value in snapshot.items()}
        if all(value is None for value in snapshot.values()):
            return None
        return snapshot

    def _install_pnl_listener(self, ib: IB) -> bool:
        if self._pnl_listener is not None:
            return True

        pnl_event = getattr(ib, "pnlEvent", None)
        if pnl_event is None:
            LOGGER.debug("IB client does not provide pnlEvent; cannot stream account PnL")
            return False

        def _on_pnl_event(pnl_obj: Any) -> None:
            account_value = (getattr(pnl_obj, "account", "") or "").strip()
            model_value = (getattr(pnl_obj, "modelCode", "") or "").strip()
            key = (account_value, model_value)
            self._pnl_live_objects[key] = pnl_obj
            snapshot = self._snapshot_from_pnl_object(pnl_obj)
            if snapshot is None:
                return
            if account_value and not model_value:
                # Only native account PnL events establish a fresh realized sample.
                summary = [
                    AccountSummaryItem(account=account_value, tag=tag, value=str(value), currency=None)
                    for tag, value in (
                        ("DailyPnL", snapshot["DailyPnL"]),
                        ("RealizedPnLToday", snapshot["RealizedPnL"]),
                    )
                    if value is not None and math.isfinite(value)
                ]
                if summary:
                    self._dispatch_account_summary(summary)
            loop = self._loop
            if loop is not None and loop.is_running():
                loop.call_soon_threadsafe(self._publish_pnl_snapshot, key, snapshot)
            else:
                self._publish_pnl_snapshot(key, snapshot)

        try:
            pnl_event += _on_pnl_event  # type: ignore[operator]
        except Exception:
            LOGGER.exception("Failed to register pnlEvent handler")
            return False

        self._pnl_listener = _on_pnl_event
        return True

    async def _ensure_pnl_subscription(
        self,
        ib: IB,
        account: str,
        model_code: str | None,
    ) -> bool:
        normalized_account, normalized_model = self._normalize_pnl_key(account, model_code)
        key = (normalized_account, normalized_model)

        async with self._pnl_subscription_lock:
            if key in self._pnl_subscriptions:
                return True

            if not self._install_pnl_listener(ib):
                return False

            method = getattr(ib, "reqPnL", None)
            if not callable(method):
                LOGGER.debug("IB client does not provide reqPnL; skipping live PnL")
                return False

            try:
                if model_code is not None:
                    pnl_obj = method(normalized_account, model_code.strip())
                else:
                    pnl_obj = method(normalized_account)
            except Exception:  # pragma: no cover - capability/runtime issues
                LOGGER.exception("Failed to subscribe to PnL updates via reqPnL")
                return False

            stored_model = model_code.strip() if isinstance(model_code, str) else None
            self._pnl_subscriptions[key] = (normalized_account, stored_model)
            self._pnl_live_objects[key] = pnl_obj
            return True

    async def _reset_pnl_state(self, ib: IB) -> None:
        async with self._pnl_subscription_lock:
            if self._pnl_listener is not None:
                pnl_event = getattr(ib, "pnlEvent", None)
                if pnl_event is not None:
                    with suppress(Exception):
                        pnl_event -= self._pnl_listener  # type: ignore[operator]
                self._pnl_listener = None

            cancel = getattr(ib, "cancelPnL", None)
            if callable(cancel):
                for (account_key, model_key), (account_value, model_value) in list(self._pnl_subscriptions.items()):
                    variants: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
                    if model_value is not None:
                        variants.append(((account_value, model_value), {}))
                    variants.append(((account_value,), {}))
                    with suppress(Exception):
                        _call_with_variants(cancel, variants)

            for futures in self._pnl_waiters.values():
                for future in futures:
                    if not future.done():
                        future.set_result(None)

            self._pnl_subscriptions.clear()
            self._pnl_live_objects.clear()
            self._pnl_snapshots.clear()
            self._pnl_waiters = defaultdict(list)

    async def get_account_pnl(
        self,
        account: str | None = None,
        *,
        model_code: str | None = None,
        timeout: float = 5.0,
    ) -> dict[str, float | None] | None:
        """Retrieve the latest account-level PnL snapshot using ``reqPnL``.

        A persistent subscription is maintained per account/model combination so
        repeat calls return immediately with the most recent snapshot once the
        gateway has delivered at least one update. When the capability is not
        available or no update is received within ``timeout`` seconds, ``None``
        is returned to allow callers to rely on cached values.
        """

        async def fetch(ib: IB) -> dict[str, float | None] | None:
            target = account
            if not target:
                accounts = ib.managedAccounts()
                if accounts:
                    target = accounts[0]
            if not target:
                LOGGER.debug("Unable to determine account for reqPnL snapshot")
                return None

            subscribed = await self._ensure_pnl_subscription(ib, target, model_code)
            if not subscribed:
                return None

            key = self._normalize_pnl_key(target, model_code)
            live_snapshot = self._snapshot_from_pnl_object(
                self._pnl_live_objects.get(key)
            )
            if live_snapshot is not None:
                self._publish_pnl_snapshot(key, live_snapshot)
                return live_snapshot

            snapshot = self._pnl_snapshots.get(key)
            if snapshot is not None:
                return snapshot

            loop = asyncio.get_running_loop()
            deadline = loop.time() + max(0.0, timeout)
            while True:
                live_snapshot = self._snapshot_from_pnl_object(
                    self._pnl_live_objects.get(key)
                )
                if live_snapshot is not None:
                    self._publish_pnl_snapshot(key, live_snapshot)
                    return live_snapshot

                snapshot = self._pnl_snapshots.get(key)
                if snapshot is not None:
                    return snapshot

                remaining = deadline - loop.time()
                if remaining <= 0:
                    LOGGER.warning("Timed out waiting for PnL snapshot from reqPnL")
                    return None

                future: asyncio.Future[dict[str, float | None] | None] = (
                    loop.create_future()
                )
                self._pnl_waiters[key].append(future)
                try:
                    result = await asyncio.wait_for(
                        future, timeout=min(0.25, remaining)
                    )
                    if result is not None:
                        return result
                except asyncio.TimeoutError:
                    continue
                finally:
                    waiters = self._pnl_waiters.get(key)
                    if waiters and future in waiters:
                        waiters.remove(future)
                        if not waiters:
                            self._pnl_waiters.pop(key, None)

        return await self._run_with_ib_async(fetch)

    async def get_positions(self) -> list[PositionItem]:
        """Project the position subscription cache for this IB session."""

        async def fetch(ib: IB) -> list[PositionItem]:
            if self._ib is not ib or not ib.isConnected():
                raise ConnectionError("IB session changed before reading positions")
            return self._snapshot_positions(ib)

        return await self._read_connected_session(fetch)

    async def place_stock_order(self, request: StockOrderRequest, *, submission_gate=None, bound_entry=None) -> OrderResult:
        """Submit an order for a stock contract."""

        try:
            contract, order = request.build()
        except ValueError as exc:
            raise IBOrderError(str(exc)) from exc
        return await self._submit_order(contract, order, submission_gate=submission_gate, bound_entry=bound_entry)

    async def place_future_order(self, request: FutureOrderRequest, *, submission_gate=None) -> OrderResult:
        """Submit an order for a futures contract."""

        try:
            contract, order = request.build()
        except ValueError as exc:
            raise IBOrderError(str(exc)) from exc
        try:
            contract = await self.qualify_contract(contract)
        except Exception as exc:
            raise IBOrderError(
                f"Failed to qualify futures contract before submit: {_contract_to_dict(contract)}"
            ) from exc
        return await self._submit_order(contract, order, submission_gate=submission_gate)

    async def place_option_order(self, request: OptionOrderRequest) -> OrderResult:
        """Submit an order for an option contract."""

        try:
            contract, order = request.build()
        except ValueError as exc:
            raise IBOrderError(str(exc)) from exc
        try:
            contract = await self.qualify_contract(contract)
        except Exception as exc:
            raise IBOrderError(
                f"Failed to qualify option contract before submit: {_contract_to_dict(contract)}"
            ) from exc
        return await self._submit_order(contract, order)

    async def cancel_order(self, order_id: int | str) -> None:
        """Send once on the working IB session and wait for its pushed outcome."""
        try:
            identifier = int(str(order_id))
        except (TypeError, ValueError) as exc:
            raise IBOrderError("Invalid order identifier for cancellation") from exc
        if identifier <= 0:
            raise IBOrderError("Invalid order identifier for cancellation")

        async def cancel(ib: IB) -> None:
            if self._cancel_session is not ib:
                self._cancel_session = ib
                self._cancel_sent.clear()
            matches = [trade for trade in ib.trades()
                if trade.order.orderId == identifier]
            if len(matches) != 1 or (matches[0].order.permId or 0) <= 0:
                raise IBOrderError("Cancellation awaits the exact native order in this IB session")
            trade = matches[0]
            state = trade.orderStatus.status
            if state in {"Cancelled", "ApiCancelled"}:
                return
            if state not in {"Submitted", "PreSubmitted", "PendingCancel"}:
                raise IBOrderError("Cancellation requires a native working order")
            outcome = asyncio.get_running_loop().create_future()

            def completed(candidate):
                if not outcome.done() and candidate is trade and candidate.orderStatus.status in {
                        "Cancelled", "ApiCancelled", "Filled"}:
                    outcome.set_result(candidate.orderStatus.status)

            event = ib.orderStatusEvent
            event += completed
            try:
                # Send through the wire port so ib_async cannot synthesize a
                # local cancellation event before IB reports the terminal state.
                if state != "PendingCancel" and trade.order.permId not in self._cancel_sent:
                    self._cancel_sent.add(trade.order.permId)
                    ib.client.cancelOrder(identifier, "")
                async with asyncio.timeout(8):
                    terminal = await outcome
                if terminal == "Filled":
                    raise IBOrderError("IB order filled while cancellation was pending")
            except TimeoutError as exc:
                raise IBOrderError("IB cancellation awaits its broker callback",
                                   code="broker_order_outcome_unknown") from exc
            finally:
                event -= completed

        await self._run_with_ib_async(cancel)

    async def _observed_open_orders(self) -> list[Any]:
        """Read current-session observations without asking IB to replay orders."""

        async def read(ib: IB) -> list[Any]:
            return [trade for trade in ib.openTrades() if not trade.order.whatIf]

        return await self._read_connected_session(read)

    async def count_open_orders_for_deployment(self) -> int:
        return len(await self._observed_open_orders())

    async def request_open_orders_for_quantity_limit(self) -> list[TradeUpdate]:
        trades = await self._observed_open_orders()
        return [_trade_to_update(trade, "callback_cache.open_orders") for trade in trades]

    async def request_open_orders(self) -> list[TradeUpdate]:
        return await self.request_open_orders_for_quantity_limit()

    async def request_executions(
        self, since: datetime | str | None = None
    ) -> list[TradeUpdate]:
        """Project executions already delivered on the current connection."""
        lower_bound = _parse_ib_datetime_input(since) if isinstance(since, str) else since
        if since is not None and lower_bound is None:
            raise ValueError("Invalid execution history timestamp")
        if lower_bound is not None and lower_bound.tzinfo is None:
            lower_bound = lower_bound.replace(tzinfo=timezone.utc)
        account = self._settings.account

        async def fetch(ib: IB) -> list[TradeUpdate]:
            executions = ib.fills()
            updates: list[TradeUpdate] = []
            for entry in executions or []:
                contract = getattr(entry, "contract", None)
                execution = getattr(entry, "execution", entry)
                commission_report = getattr(entry, "commissionReport", None) or _safe_get(
                    execution, "commissionReport"
                )
                order_id = _optional_int(_safe_get(execution, "orderId"))
                if not order_id:
                    fallback_perm = _optional_int(_safe_get(execution, "permId"))
                    order_id = fallback_perm
                if order_id is None:
                    continue
                last_price = _optional_float(_safe_get(execution, "price"))
                last_quantity = _optional_float(_safe_get(execution, "shares"))
                avg_price = _optional_float(_safe_get(execution, "avgPrice"))
                cum_quantity = _optional_float(_safe_get(execution, "cumQty"))
                commission = _optional_float(_safe_get(execution, "commission"))
                realized_pnl = _optional_float(_get_pnl_value(execution, "realized"))
                unrealized_pnl = _optional_float(_get_pnl_value(execution, "unrealized"))
                if _commission_report_has_effective_values(commission_report):
                    commission = _add_optional_numbers(
                        commission, _optional_float(_safe_get(commission_report, "commission"))
                    )
                    realized_pnl = _add_optional_numbers(
                        realized_pnl, _effective_report_pnl_value(commission_report, "realized")
                    )
                    unrealized_pnl = _add_optional_numbers(
                        unrealized_pnl,
                        _effective_report_pnl_value(commission_report, "unrealized"),
                    )
                exec_time = _safe_get(execution, "time")
                event_time = None
                if exec_time:
                    with suppress(Exception):
                        event_time = _parse_ib_datetime(exec_time)

                if account and _safe_get(execution, "acctNumber") != account:
                    continue
                if lower_bound is not None and (event_time is None or event_time < lower_bound):
                    continue

                updates.append(
                    TradeUpdate(
                        adapter_id=IBKR_ADAPTER_ID,
                        adapter_order_id=order_id,
                        adapter_order_ref=(str(_safe_get(execution, "permId")) if _safe_get(execution, "permId") not in (None, "") else None),
                        adapter_execution_id=(str(_safe_get(execution, "execId")) if _safe_get(execution, "execId") not in (None, "") else None),
                        adapter_metadata={"schemaVersion": 1, "native": {}},
                        filled=cum_quantity,
                        avg_fill_price=avg_price,
                        last_fill_price=last_price,
                        last_fill_quantity=last_quantity,
                        commission=commission,
                        realized_pnl=realized_pnl,
                        unrealized_pnl=unrealized_pnl,
                        event_time=event_time or datetime.now(timezone.utc),
                        message={
                            "source": "callback_cache.executions",
                            "contract": _contract_to_dict(contract),
                            "execution": _execution_to_dict(execution),
                            "commissionReport": _commission_report_to_dict(commission_report),
                        },
                    )
                )
            return updates

        return await self._read_connected_session(fetch)

    async def request_completed_orders(self) -> list[TradeUpdate]:
        """Project terminal order callbacks in this session."""

        async def fetch(ib: IB) -> list[TradeUpdate]:
            return [_trade_to_update(trade, "callback_cache.completed_orders") for trade in ib.trades()
                    if trade.isDone() and not trade.order.whatIf]

        return await self._read_connected_session(fetch)

    async def get_historical_data(
        self,
        contract: Any,
        *,
        end_datetime: datetime | str | None = None,
        duration: str = "1 D",
        bar_size: str = "1 min",
        what_to_show: str = "TRADES",
        use_rth: bool = True,
    ) -> list[HistoricalBar]:
        """Request historical bar data."""

        contract = _require_contract(contract)

        end_value = _coerce_ib_datetime(end_datetime)

        async def fetch(ib: IB) -> list[HistoricalBar]:
            timeout = getattr(self._settings, "historical_timeout", 15.0)
            error_event = getattr(ib, "errorEvent", None)
            captured_pacing: list[tuple[int | None, str]] = []
            captured_invalid_datetime: list[tuple[int | None, str]] = []
            error_handler: Callable[..., None] | None = None

            if error_event is not None:
                def _capture_error(*args: Any) -> None:
                    if len(args) >= 4:
                        _, code, message, _ = args[:4]
                    elif len(args) >= 2:
                        code, message = args[:2]
                    else:
                        return
                    try:
                        code_int = int(code) if code is not None else None
                    except Exception:
                        code_int = None
                    if _is_historical_pacing_error(code_int, message):
                        captured_pacing.append((code_int, str(message)))
                    if _is_invalid_historical_datetime_error(code_int, message):
                        captured_invalid_datetime.append((code_int, str(message)))

                try:
                    error_event += _capture_error  # type: ignore[operator]
                    error_handler = _capture_error
                except Exception:  # pragma: no cover - defensive; errorEvent may be immutable
                    error_handler = None

            try:
                LOGGER.debug(
                    "IB historical bars request timestamp prepared",
                    extra={
                        "event": "ib.request.historical_bars.timestamp",
                        "end_datetime": end_value,
                        "duration": duration,
                        "bar_size": bar_size,
                        "what_to_show": what_to_show,
                        "use_rth": use_rth,
                        "keep_up_to_date": False,
                    },
                )
                request = self._call_async_with_timeout(
                    ib.reqHistoricalDataAsync,
                    contract,
                    endDateTime=end_value,
                    durationStr=duration,
                    barSizeSetting=bar_size,
                    whatToShow=what_to_show,
                    useRTH=use_rth,
                    timeout=timeout,
                )
                bars = await asyncio.wait_for(request, timeout=timeout)
            except Exception as exc:
                if captured_pacing:
                    _, message = captured_pacing[-1]
                    raise IBMarketDataError(
                        f"Historical data request pacing violation: {message}"
                    ) from exc
                if captured_invalid_datetime:
                    _, message = captured_invalid_datetime[-1]
                    raise IBMarketDataError(
                        "Historical data request rejected invalid end_datetime "
                        f"{end_value!r}: {message}"
                    ) from exc
                raise
            finally:
                if error_handler is not None and error_event is not None:
                    with suppress(Exception):
                        error_event -= error_handler  # type: ignore[operator]

            if captured_pacing:
                _, message = captured_pacing[-1]
                raise IBMarketDataError(
                    f"Historical data request pacing violation: {message}"
                )
            if captured_invalid_datetime:
                _, message = captured_invalid_datetime[-1]
                raise IBMarketDataError(
                    "Historical data request rejected invalid end_datetime "
                    f"{end_value!r}: {message}"
                )

            result: list[HistoricalBar] = []
            for bar in bars:
                result.append(_build_historical_bar(bar))
            return result
        timeout_exc: asyncio.TimeoutError | None = None
        for attempt in range(2):
            try:
                return await self._run_with_ib_async(fetch)
            except asyncio.TimeoutError as exc:
                timeout_exc = exc
                if attempt == 1:
                    break
                await asyncio.sleep(0.2 * (attempt + 1))
                continue
        raise IBMarketDataError("Failed to fetch historical bars") from timeout_exc

    async def get_historical_ticks(
        self,
        contract: Any,
        *,
        start_datetime: datetime | str | None = None,
        end_datetime: datetime | str | None = None,
        number_of_ticks: int = 1000,
        what_to_show: str = "MIDPOINT",
        use_rth: bool = False,
        ignore_size: bool = False,
    ) -> list[HistoricalTickBidAsk | HistoricalTickLast]:
        """Request historical tick data for ``contract``."""

        contract = _require_contract(contract)

        start_value = _coerce_ib_datetime(start_datetime)
        end_value = _coerce_ib_datetime(end_datetime)

        async def fetch(ib: IB) -> list[HistoricalTickBidAsk | HistoricalTickLast]:
            timeout = getattr(self._settings, "historical_timeout", 15.0)
            LOGGER.debug(
                "IB historical ticks request timestamp prepared",
                extra={
                    "event": "ib.request.historical_ticks.timestamp",
                    "start_datetime": start_value,
                    "end_datetime": end_value,
                    "number_of_ticks": number_of_ticks,
                    "what_to_show": what_to_show,
                    "use_rth": use_rth,
                },
            )
            request = self._call_async_with_timeout(
                ib.reqHistoricalTicksAsync,  # type: ignore[attr-defined]
                contract,
                start_value,
                end_value,
                number_of_ticks,
                what_to_show,
                useRth=use_rth,
                ignoreSize=ignore_size,
                timeout=timeout,
            )
            try:
                ticks = await asyncio.wait_for(request, timeout=timeout)
            finally:
                # ib_async leaves a canceled historical Future in its wrapper.
                # End only this finite read; late callbacks are then ignored.
                wrapper = getattr(ib, 'wrapper', None)
                if isinstance(request, asyncio.Future) and hasattr(wrapper, "_futures"):
                    for request_id, future in list(wrapper._futures.items()):
                        if future is request:
                            wrapper._endReq(request_id)
            result: list[HistoricalTickBidAsk | HistoricalTickLast] = []
            for tick in ticks:
                payload = _build_historical_tick(tick)
                if payload is not None:
                    result.append(payload)
            return result

        try:
            return await self._run_with_ib_async(fetch)
        except Exception as exc:  # pragma: no cover - network failure
            raise IBMarketDataError("Failed to fetch historical ticks") from exc

    async def stream_historical_bars(
        self,
        contract: Any,
        *,
        end_datetime: datetime | str | None = None,
        duration: str = "1 D",
        bar_size: str = "1 min",
        what_to_show: str = "TRADES",
        use_rth: bool = True,
        keep_up_to_date: bool = True,
        emit_history: bool = False,
        include_open: bool = False,
    ) -> AsyncIterator[HistoricalBar]:
        """Yield historical bars followed by incremental updates."""

        contract = _require_contract(contract)

        queue: asyncio.Queue[HistoricalBar | _BarCloseTrace | BaseException] = asyncio.Queue(
            self._settings.market_data_queue_size
        )
        await self.ensure_connected()
        loop = self._loop or asyncio.get_running_loop()

        end_value = "" if keep_up_to_date else _coerce_ib_datetime(end_datetime)
        interval = _bar_size_delta(bar_size)
        tagged_intraday = bool(keep_up_to_date and include_open and interval and interval < timedelta(days=1))

        async def subscribe(ib: IB) -> Any:
            timeout = max(
                5.0,
                float(getattr(self._settings, "historical_timeout", 60.0) or 60.0),
            )
            LOGGER.debug(
                "IB historical stream request timestamp prepared",
                extra={
                    "event": "ib.request.historical_stream.timestamp",
                    "end_datetime": end_value,
                    "duration": duration,
                    "bar_size": bar_size,
                    "what_to_show": what_to_show,
                    "use_rth": use_rth,
                    "keep_up_to_date": keep_up_to_date,
                },
            )
            request = self._call_async_with_timeout(
                ib.reqHistoricalDataAsync,
                contract,
                endDateTime=end_value,
                durationStr=duration,
                barSizeSetting=bar_size,
                whatToShow=what_to_show,
                useRTH=use_rth,
                keepUpToDate=keep_up_to_date,
                timeout=timeout,
            )
            # Allow ib_async's own timeout to cancel the native request before
            # the outer deadline can cancel that cleanup.
            return ib, await asyncio.wait_for(request, timeout=timeout + 1.0)

        bars: Any | None = None
        native_ib: IB | None = None
        last_exc: Exception | None = None
        for attempt in range(3):
            try:
                native_ib, bars = await self._run_with_ib_async(subscribe)
                break
            except asyncio.TimeoutError as exc:
                last_exc = exc
                if attempt == 2:
                    raise IBMarketDataError("Failed to subscribe to historical bars") from exc
                try:
                    await self.reconnect(reason="historical_bars_timeout")
                except Exception:
                    LOGGER.debug(
                        "Reconnect attempt after historical bar timeout failed",
                        exc_info=True,
                    )
                await asyncio.sleep(0.2 * (attempt + 1))
                continue
            except Exception as exc:  # pragma: no cover - network failure
                last_exc = exc
                if attempt == 2:
                    raise IBMarketDataError("Failed to subscribe to historical bars") from exc
                await asyncio.sleep(0.2 * (attempt + 1))
                continue

        if bars is None:
            raise IBMarketDataError("Failed to subscribe to historical bars") from last_exc

        if tagged_intraday and not bars:
            # ib_async can return an empty list after cancelling a timed-out
            # request. Do not hand Runner an iterator which cannot produce data.
            if native_ib is not None:
                _cancel_historical_data(native_ib, bars)
            raise IBConnectionError("IB intraday live bar subscription returned no initial data")

        initial_bars = list(bars)
        last_stream_bar: HistoricalBar | None = None
        last_emitted_bar_time: datetime | None = None
        last_emitted_bar: HistoricalBar | None = None
        if emit_history:
            for bar in initial_bars:
                built_bar = _build_historical_bar(bar)
                last_stream_bar = built_bar
                last_emitted_bar_time = _normalise_utc_datetime(built_bar.time)
                last_emitted_bar = built_bar
                loop.call_soon_threadsafe(_queue_offer, queue, built_bar)
        elif keep_up_to_date and include_open:
            # Use the native rollover to distinguish the previous interval
            # from the mutable tail. Daily sessions retain their own calendar.
            for bar in initial_bars[-2:]:
                built = _build_historical_bar(bar)
                if tagged_intraday:
                    built = replace(built, is_closed=_historical_bar_is_closed(built, bar_size))
                loop.call_soon_threadsafe(_queue_offer, queue, built)
        elif keep_up_to_date and initial_bars:
            # IB returns the latest in-progress/completed bar together with the
            # keepUpToDate subscription. Prefer the newest closed bar so downstream
            # strategy/risk consumers do not treat an open bar as a trigger.
            initial_bar = _latest_closed_historical_bar(initial_bars, bar_size)
            if initial_bar is None and _historical_stream_allows_open_updates(bar_size):
                initial_bar = initial_bars[-1]
            if initial_bar is not None:
                loop.call_soon_threadsafe(
                    _queue_offer,
                    queue,
                    _build_historical_bar(initial_bar),
                )
                last_emitted_bar = _build_historical_bar(initial_bar)
                last_emitted_bar_time = _normalise_utc_datetime(last_emitted_bar.time)
            last_stream_bar = _build_historical_bar(initial_bars[-1])

        last_callback_at: datetime | None = None
        trace_closes = keep_up_to_date and interval is not None and interval < timedelta(days=1)
        trace_symbol = "-"
        with suppress(Exception):
            symbol = _safe_get(contract, "symbol")
            if isinstance(symbol, str) and symbol:
                trace_symbol = "_".join(symbol.split())[:48]

        def handle(updated_bars: Any, has_new_bar: bool | None = None) -> None:
            nonlocal last_stream_bar, last_emitted_bar_time, last_emitted_bar, last_callback_at
            if not updated_bars:
                return
            callback_at = datetime.now(timezone.utc)
            callback_ns = time.monotonic_ns()
            previous_callback_at, last_callback_at = last_callback_at, callback_at

            def emit_closed(bar: HistoricalBar) -> None:
                if trace_closes:
                    trace = _BarCloseTrace(
                        bar, callback_at, callback_ns, previous_callback_at,
                        _bar_packet_time(native_ib, callback_at), has_new_bar,
                    )
                    loop.call_soon_threadsafe(trace.enqueue, queue)
                else:
                    loop.call_soon_threadsafe(_queue_offer, queue, bar)

            if keep_up_to_date and include_open:
                if has_new_bar and len(updated_bars) >= 2:
                    previous = _build_historical_bar(updated_bars[-2])
                    emit_closed(replace(previous, is_closed=True) if tagged_intraday else previous)
                current = _build_historical_bar(updated_bars[-1])
                loop.call_soon_threadsafe(_queue_offer, queue,
                                          replace(current, is_closed=False) if tagged_intraday else current)
                return
            try:
                if has_new_bar is True:
                    latest = _latest_closed_historical_bar(updated_bars, bar_size)
                    if latest is None:
                        latest = updated_bars[-2] if len(updated_bars) >= 2 else updated_bars[-1]
                else:
                    latest = updated_bars[-1]
            except Exception:  # pragma: no cover - defensive
                latest = getattr(bars, "last", None) or getattr(updated_bars, "last", None)
            if latest is None:
                return
            payload = _build_historical_bar(latest)
            if keep_up_to_date and not _historical_stream_allows_open_updates(bar_size):
                payload_time = _normalise_utc_datetime(payload.time)
                previous = last_stream_bar
                previous_time = (
                    _normalise_utc_datetime(previous.time) if previous is not None else None
                )
                if not _historical_bar_is_closed(payload, bar_size):
                    last_stream_bar = payload
                    if (
                        previous is not None
                        and previous_time is not None
                        and payload_time > previous_time
                        and last_emitted_bar_time != previous_time
                    ):
                        last_emitted_bar_time = previous_time
                        last_emitted_bar = previous
                        emit_closed(previous)
                    return
                last_stream_bar = payload
                # IB may revise the final trades after the first closed update.
                # Deduplicate identical values, while forwarding corrections.
                if last_emitted_bar == payload or (
                    last_emitted_bar_time is not None
                    and payload_time < last_emitted_bar_time
                ):
                    return
                last_emitted_bar_time = payload_time
                last_emitted_bar = payload
                emit_closed(payload)
                return
            loop.call_soon_threadsafe(
                _queue_offer,
                queue,
                payload,
            )

        bars.updateEvent += handle  # type: ignore[attr-defined]
        req_id = _optional_int(getattr(bars, "reqId", None))
        error_event = getattr(native_ib, "errorEvent", None)
        disconnected_event = getattr(native_ib, "disconnectedEvent", None)
        error_handler: Callable[..., None] | None = None

        def connection_lost(*_args: Any) -> None:
            loop.call_soon_threadsafe(_queue_offer, queue, IBConnectionError("IB historical bar socket disconnected"))

        if keep_up_to_date and disconnected_event is not None:
            disconnected_event += connection_lost  # type: ignore[operator]

        if error_event is not None and req_id is not None:

            def _handle_stream_error(*args: Any) -> None:
                if len(args) >= 4:
                    raw_req_id, code, message, _misc = args[:4]
                elif len(args) >= 3:
                    raw_req_id, code, message = args[:3]
                else:
                    return
                try:
                    event_req_id = int(raw_req_id)
                    event_code = int(code)
                except (TypeError, ValueError):
                    return
                if event_code not in {1100, 1101} and (
                    event_req_id != req_id or event_code not in {366, _DISCONNECTED_LIVE_UPDATES_ERROR_CODE}
                ):
                    return
                loop.call_soon_threadsafe(
                    _queue_offer,
                    queue,
                    IBMarketDataError(
                        f"IB historical bar live updates disconnected (code {event_code}, reqId {req_id}): {message}",
                    ),
                )

            try:
                error_event += _handle_stream_error  # type: ignore[operator]
                error_handler = _handle_stream_error
            except Exception:  # pragma: no cover - defensive; errorEvent may be immutable
                LOGGER.exception("Failed to attach historical bar stream error handler")

        released = False

        def release_request() -> None:
            nonlocal released
            if released:
                return
            released = True
            bars.updateEvent -= handle  # type: ignore[attr-defined]
            bound_error_event = error_event
            bound_disconnected_event = disconnected_event
            if bound_error_event is not None and error_handler is not None:
                with suppress(Exception):
                    bound_error_event -= error_handler  # type: ignore[operator]
            if keep_up_to_date and bound_disconnected_event is not None:
                bound_disconnected_event -= connection_lost  # type: ignore[operator]
            # A request ID belongs to the original socket. Closing a stream
            # must never reconnect or send a cancel to its successor.
            if native_ib is not None:
                _cancel_historical_data(native_ib, bars)

        async def iterator() -> AsyncIterator[HistoricalBar]:
            try:
                while True:
                    item = await queue.get()
                    if isinstance(item, BaseException):
                        raise item
                    if isinstance(item, _BarCloseTrace):
                        # Capture dequeue here but format off the delivery path.
                        dequeued_ns = time.monotonic_ns()
                        dequeued_at = datetime.now(timezone.utc)
                        if interval is not None:
                            loop.call_soon(item.report, trace_symbol, interval, dequeued_at, dequeued_ns)
                        item = item.bar
                    yield item
            finally:
                release_request()

        # The Runner may drop an owner before activation. An unstarted async
        # generator's finally never runs, so the wrapper owns cleanup as well.
        return _AsyncIteratorWithReqId(iterator(), req_id, release_request)

    async def stream_market_depth(
        self,
        contract: Any,
        *,
        depth: int | None = None,
    ) -> AsyncIterator[DOMSnapshot]:
        """Yield depth-of-market snapshots as they arrive."""

        contract = _require_contract(contract)
        try:
            con_id = getattr(contract, "conId", None)
            if not con_id:
                contract = await self.qualify_contract(contract)
        except Exception as exc:
            raise IBMarketDataError("Failed to qualify contract for market depth") from exc
        request_contract = contract

        exchange_value = getattr(contract, "exchange", None)
        primary_exchange_value = getattr(contract, "primaryExchange", None) or getattr(
            contract, "primary_exchange", None
        )
        normalized_exchange = (
            str(exchange_value).strip() if exchange_value not in (None, "") else None
        )
        normalized_primary = (
            str(primary_exchange_value).strip()
            if primary_exchange_value not in (None, "")
            else None
        )

        is_smart_depth = False
        if (normalized_exchange or "").upper() == "SMART":
            if normalized_primary and normalized_primary.upper() != "SMART":
                request_contract = copy.copy(contract)
                setattr(request_contract, "exchange", normalized_primary)
                normalized_exchange = normalized_primary
            else:
                is_smart_depth = True

        final_exchange = getattr(request_contract, "exchange", None)
        if final_exchange in (None, ""):
            final_exchange = normalized_primary or normalized_exchange

        queue: asyncio.Queue[DOMSnapshot] = asyncio.Queue(self._settings.market_data_queue_size)
        ib = await self.ensure_connected()
        loop = self._loop or asyncio.get_running_loop()
        depth_rows = depth or self._settings.market_data_depth_rows
        contract_info = _contract_to_dict(request_contract)

        LOGGER.debug(
            "Requesting market depth stream from IB",
            extra={
                "contract": contract_info,
                "depth_rows": depth_rows,
                "exchange": final_exchange,
                "isSmartDepth": is_smart_depth,
            },
        )

        exchanges: tuple[dict[str, Any], ...] = ()
        try:
            raw_exchanges = await self._run_with_ib(lambda client: client.reqMktDepthExchanges())
        except Exception:  # pragma: no cover - best effort metadata fetch
            LOGGER.debug("Failed to fetch market depth exchanges metadata", exc_info=True)
        else:
            exchanges = _build_depth_exchanges(raw_exchanges, contract)

        ticker: Any | None = None
        try:
            ticker = await self._run_with_ib(
                lambda client: client.reqMktDepth(
                    request_contract, numRows=depth_rows, isSmartDepth=is_smart_depth
                )
            )
        except Exception as exc:  # pragma: no cover - network failure
            raise IBMarketDataError("Failed to subscribe to market depth") from exc

        def handle(_ticker: Any) -> None:
            snapshot = _build_dom_snapshot(ticker, exchanges)
            loop.call_soon_threadsafe(_queue_offer, queue, snapshot)

        ticker.updateEvent += handle  # type: ignore[attr-defined]

        error_event = getattr(ib, "errorEvent", None)
        error_handler: Callable[..., None] | None = None
        failure_future: asyncio.Future[tuple[int | None, str]] | None = None
        target_req_id = getattr(ticker, "reqId", None)

        if error_event is not None:
            future: asyncio.Future[tuple[int | None, str]] = loop.create_future()

            def _handle_error(req_id: Any, code: Any, message: Any, misc: Any) -> None:
                if future.done():
                    return

                try:
                    code_int = int(code) if code is not None else None
                except Exception:
                    code_int = None

                if (
                    code_int not in _MARKET_DEPTH_PERMISSION_ERROR_CODES
                    and not self._is_competing_live_session_error(code_int, message)
                ):
                    return

                req_match = target_req_id is None
                if target_req_id is not None:
                    try:
                        req_match = int(req_id) == target_req_id
                    except Exception:
                        req_match = False

                if not req_match:
                    return

                future.set_result((code_int, str(message)))

            try:
                error_event += _handle_error  # type: ignore[operator]
            except Exception:  # pragma: no cover - defensive; errorEvent may be immutable
                error_handler = None
            else:
                error_handler = _handle_error
                failure_future = future

        async def iterator() -> AsyncIterator[DOMSnapshot]:
            try:
                while True:
                    if failure_future is None:
                        yield await queue.get()
                        continue

                    queue_task = asyncio.create_task(queue.get())
                    try:
                        done, _ = await asyncio.wait(
                            {queue_task, failure_future},
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                    except asyncio.CancelledError:
                        queue_task.cancel()
                        with suppress(asyncio.CancelledError):
                            await queue_task
                        raise

                    if failure_future in done:
                        queue_task.cancel()
                        with suppress(asyncio.CancelledError):
                            await queue_task

                        if (
                            failure_future.cancelled()
                        ):  # pragma: no cover - defensive cleanup path
                            raise asyncio.CancelledError()

                        code, error_message = failure_future.result()
                        log_method = LOGGER.error
                        if code in _MARKET_DEPTH_PERMISSION_ERROR_CODES:
                            log_method = LOGGER.warning

                        log_method(
                            "Market depth subscription failed",
                            extra={
                                "contract": contract_info,
                                "req_id": target_req_id,
                                "error_code": code,
                                "error_message": error_message,
                            },
                        )
                        error_code_display = code if code is not None else "unknown"
                        raise IBMarketDataError(
                            f"Market depth subscription failed: Error {error_code_display}: {error_message}"
                        )

                    yield queue_task.result()
            finally:
                ticker.updateEvent -= handle  # type: ignore[attr-defined]
                # Avoid augmented assignment on a free variable which causes UnboundLocalError
                if error_handler is not None and error_event is not None:
                    event = error_event
                    with suppress(Exception):
                        event -= error_handler  # type: ignore[operator]

                if failure_future is not None and not failure_future.done():
                    failure_future.cancel()

                def _cancel_depth(
                    client: Any,
                    *,
                    _cancel_fn: Callable[[Any, Any, Any], None] = _cancel_market_depth,
                    _ticker: Any = ticker,
                    _contract: Any = request_contract,
                ) -> None:
                    _cancel_fn(client, _ticker, _contract)

                await self._run_with_ib(_cancel_depth)

        return _AsyncIteratorWithReqId(iterator(), getattr(ticker, "reqId", None))

    async def stream_real_time_price(
        self,
        contract: Any,
        *,
        snapshot: bool = False,
    ) -> AsyncIterator[RealTimePrice]:
        """Yield real-time price ticks."""

        contract = _require_contract(contract)
        try:
            con_id = getattr(contract, "conId", None)
            if not con_id:
                contract = await self.qualify_contract(contract)
        except Exception as exc:
            LOGGER.exception(
                "Failed to request real-time price stream from IB",
                extra={
                    "contract": _contract_to_dict(contract),
                    "snapshot": snapshot,
                },
            )
            raise IBMarketDataError("Failed to qualify contract for real-time prices") from exc
        contract_info = _contract_to_dict(contract)

        from .price_stream import PriceStream

        async def subscribe(ib: IB) -> AsyncIterator[RealTimePrice]:
            return PriceStream(
                ib, contract, snapshot=snapshot,
                queue_size=self._settings.market_data_queue_size,
                serialize=_build_realtime_price,
                competing_error=self._is_competing_live_session_error,
            )

        try:
            return await self._run_with_ib_async(subscribe)
        except IBMarketDataError:
            raise
        except Exception as exc:
            LOGGER.exception("Failed to subscribe to real-time prices",
                             extra={"contract": contract_info, "snapshot": snapshot})
            raise IBMarketDataError("Failed to subscribe to real-time prices") from exc

    async def stream_tick_by_tick_data(
        self,
        contract: Any,
        *,
        tick_type: str = "BidAsk",
        number_of_ticks: int = 0,
        ignore_size: bool = False,
    ) -> AsyncIterator[TickByTickBidAsk | TickByTickLast | TickByTickMidPoint]:
        """Yield tick-by-tick updates for ``contract``."""

        contract = _require_contract(contract)

        queue: asyncio.Queue[
            TickByTickBidAsk | TickByTickLast | TickByTickMidPoint | Exception
        ] = asyncio.Queue(self._settings.market_data_queue_size)
        ib = await self.ensure_connected()
        loop = self._loop or asyncio.get_running_loop()

        ticker: Any | None = None
        try:
            ticker = await self._run_with_ib(
                lambda client: client.reqTickByTickData(
                    contract,
                    tick_type,
                    number_of_ticks,
                    ignore_size,
                )
            )
        except Exception as exc:  # pragma: no cover - network failure
            raise IBMarketDataError("Failed to subscribe to tick-by-tick data") from exc

        reference_ticker = _resolve_reference_ticker(ib, contract, ticker)
        pending_event = getattr(ib, "pendingTickersEvent", None)

        terminal = False
        disconnected = getattr(ib, "disconnectedEvent", None)

        def offer(value) -> None:
            nonlocal terminal
            if terminal:
                return
            if queue.full() or isinstance(value, Exception):
                terminal = True
                while not queue.empty():
                    queue.get_nowait()
                queue.put_nowait(value if isinstance(value, Exception)
                                 else IBMarketDataError("Tick stream overflow; continuity lost"))
                return
            queue.put_nowait(value)

        def connection_lost(*_args) -> None:
            loop.call_soon_threadsafe(offer, IBConnectionError("Tick stream disconnected"))

        if disconnected is not None:
            disconnected += connection_lost

        previous_native_batch = ()

        def emit_from(source: Any) -> None:
            nonlocal previous_native_batch
            current = tuple(getattr(source, "tickByTicks", []) or ())
            seen = {id(tick) for tick in previous_native_batch}
            previous_native_batch = current
            for tick in current:
                if id(tick) in seen:
                    continue
                payload = _build_tick_by_tick(tick)
                if payload is not None:
                    loop.call_soon_threadsafe(offer, payload)

        def handle_update(_ticker: Any) -> None:
            emit_from(_ticker)

        handle_pending = None
        if pending_event is not None:

            def _handle_pending(pending: Any) -> None:
                for candidate in _iter_tickers(pending):
                    if _tickers_match(candidate, reference_ticker):
                        emit_from(candidate)
                        break

            handle_pending = _handle_pending
            pending_event += handle_pending  # type: ignore[attr-defined]

        ticker.updateEvent += handle_update  # type: ignore[attr-defined]

        try:
            while True:
                value = await queue.get()
                if isinstance(value, Exception):
                    raise value
                yield value
        finally:
            if disconnected is not None:
                disconnected -= connection_lost
            ticker.updateEvent -= handle_update  # type: ignore[attr-defined]
            if handle_pending is not None and pending_event is not None:
                pending_event -= handle_pending  # type: ignore[attr-defined]
            await self._run_with_ib(
                lambda client: _cancel_tick_by_tick(client, ticker, contract, tick_type)
            )

    async def qualify_contract(self, contract: Any) -> Any:
        """Populate missing identifiers by qualifying a contract with IB."""

        contract = _require_contract(contract)

        async def qualify(ib: IB) -> Any:
            qualified = await ib.qualifyContractsAsync(contract)
            # ib_async 2.1 preserves input positions: unknown or ambiguous
            # contracts return [None], not an empty list. Never pass that
            # sentinel to reqMktData (or another native contract consumer).
            if not qualified or qualified[0] is None:
                raise IBMarketDataError("Contract qualification returned no results",
                                        details={"qualificationResult": "NO_UNIQUE_CONTRACT"})
            return qualified[0]

        try:
            return await self._run_with_ib_async(qualify)
        except IBMarketDataError:
            raise
        except IBConnectionError as exc:
            # Keep the transport classification across Runner's serialized
            # stream error boundary. Ambiguous contracts still wait for input.
            raise IBMarketDataError(
                "Failed to qualify contract: IB connection lost",
                details={"recovery": "RECONNECT_STREAM"},
            ) from exc
        except Exception as exc:  # pragma: no cover - network failure
            raise IBMarketDataError("Failed to qualify contract") from exc

    async def _submit_order(self, contract: Any, order: Any, *, submission_gate=None, bound_entry=None) -> OrderResult:
        from .opening_orders import check_submission, is_opening, require_gate

        opening = is_opening(order.orderType, getattr(order, "tif", None))
        if opening:
            require_gate(submission_gate)
            if contract.secType != "STK" or order.orderId:
                raise IBOrderError("Only new stock orders can use OPG", code="ib_opening_order_invalid")
        # Connection establishment may retry reads. Once native submission is
        # attempted, a reconnect must never repeat the order side effect.
        ib = await self.ensure_connected()
        # A replayed IB stock order can carry the default O. Copy its native
        # fields for modification, but keep the caller's reduction obligation.
        requested_close = contract.secType == "STK" and order.openClose == "C"
        if bound_entry is not None and not (submission_gate is not None and requested_close
                and order.orderType == "STP" and order.tif == "GTC"):
            raise IBOrderError("Linked stock protection requires a guarded closing stop")
        resize_from = (bound_entry or {}).get("resizeFrom")
        stock_stop = None
        if order.orderId and order.orderType in {"STP", "STP LMT"}:
            if requested_close:
                stock_stop = order
            order = await self._copy_working_stop(ib, contract, order, guarded=submission_gate is not None,
                                                  resize_from=resize_from)
        if order.orderId and order.orderType == "LMT" and order.openClose == "O":
            contract, order = await self._copy_working_entry_limit(ib, contract, order)
        # An amendment must not inherit a working OPG's TIF or turn an
        # opening order into a regular one using an existing order ID.
        if opening != is_opening(order.orderType, getattr(order, "tif", None)):
            raise IBOrderError("Cannot amend an opening order", code="ib_opening_order_invalid")
        early_fields = explicit_early_fields(order)
        if early_fields:
            require_early_protocol(ib.client, early_fields)
        if self._trade_update_handler is not None:
            self._install_order_listeners(ib)
        if self._account_update_handler is not None:
            self._install_account_listeners(ib)
        reducing_stock = requested_close or (contract.secType == "STK" and order.openClose == "C")
        if reducing_stock:
            from .cash_control import check_close_inventory, validate_close
            exact = await validate_close(ib, contract, order)
        if submission_gate is not None:
            await submission_gate.prepare()
        if not order.orderId:
            await wait_for_order_turn(ib)
        if submission_gate is not None:
            if not ib.isConnected():
                submission_gate.cancel()
                raise IBConnectionError("IB disconnected before guarded submission")
            if reducing_stock:
                try:
                    check_close_inventory(ib, exact, order, bound_entry=bound_entry)
                    if stock_stop is not None:
                        # No network read here. Recheck the current callback cache
                        # after the asynchronous guard and before consuming it.
                        current = await self._copy_working_stop(ib, contract, stock_stop, guarded=True,
                                                                resize_from=resize_from)
                        if (not order.permId or current.permId != order.permId
                                or current.clientId != order.clientId or order.clientId != ib.client.clientId
                                or current.openClose != order.openClose):
                            raise IBOrderError("Working stock stop changed during authorization")
                except BaseException:
                    submission_gate.cancel()
                    raise
        try:
            check_submission(ib, contract, order, opening)
        except BaseException:
            if submission_gate is not None:
                submission_gate.cancel()
            raise
        if submission_gate is not None:
            submission_gate.consume()
        try:
            return await self._place_order_async(ib, contract, order)
        except Exception as exc:  # pragma: no cover - runtime failure
            raise IBOrderError("IB order outcome is unknown; await the original order callback",
                               code="broker_order_outcome_unknown") from exc

    async def _copy_working_entry_limit(self, ib: IB, contract: Any, requested: Any) -> tuple[Any, Any]:
        matches = [trade for trade in ib.openTrades() if trade.order.orderId == requested.orderId]
        if len(matches) == 1:
            trade = matches[0]
            existing = trade.order
            native = trade.contract
            if (native.secType != contract.secType or native.symbol != contract.symbol
                    or native.currency != contract.currency or (contract.conId and native.conId != contract.conId)
                    or existing.orderType != "LMT" or existing.openClose != "O"
                    or existing.action != requested.action or existing.account != requested.account
                    or not requested.orderRef or existing.orderRef != requested.orderRef
                    or existing.totalQuantity != requested.totalQuantity
                    or trade.orderStatus.status not in {"Submitted", "PreSubmitted"}):
                raise IBOrderError("Working entry limit is absent from the current IB session cache")
            modified = copy.copy(existing)
            modified.lmtPrice = requested.lmtPrice
            set_early_fields(modified, explicit_early_fields(requested))
            return native, modified
        raise IBOrderError("Working entry limit is absent from the current IB session cache")

    async def _copy_working_stop(self, ib: IB, contract: Any, requested: Any, *, guarded=False, resize_from=None) -> Any:
        # The broker's current order carries its original TIF, OCA/parent,
        # trigger method, session and native client identity. Only price and size change.
        matches = [trade for trade in ib.openTrades() if trade.order.orderId == requested.orderId]
        if len(matches) == 1:
            trade = matches[0]
            existing = trade.order
            if (trade.contract.conId != contract.conId or existing.orderType != requested.orderType
                    or existing.orderRef != requested.orderRef
                    or existing.action != requested.action
                    or (requested.account and existing.account != requested.account)
                    or trade.orderStatus.status not in {"Submitted", "PreSubmitted"}):
                raise IBOrderError("Working stop is absent from the current IB session cache")
            closing_stock = contract.secType == "STK" and requested.openClose == "C"
            present, reported = getattr(trade, "_ati_stop_open_close", (None, None))
            if closing_stock and present is True and reported != "C":
                raise IBOrderError("Working stock stop explicitly conflicts with closing intent")
            if resize_from is not None and not (
                guarded and closing_stock and existing.orderType == "STP" and existing.tif == "GTC"
                and existing.orderRef.startswith("stp-") and not existing.parentId and not existing.ocaGroup
                and trade.orderStatus.filled == 0 and trade.orderStatus.remaining == existing.totalQuantity
                and existing.totalQuantity == resize_from and 0 < resize_from < requested.totalQuantity
                and math.isfinite(existing.auxPrice) and math.isfinite(requested.auxPrice)
                and ((existing.action == "BUY" and 0 < requested.auxPrice <= existing.auxPrice)
                     or (existing.action == "SELL" and 0 < existing.auxPrice <= requested.auxPrice))
            ):
                raise IBOrderError("Working stock stop no longer matches the protected quantity")
            if closing_stock and existing.openClose != "C":
                # A default O can only tighten, or expand in place for the
                # independently verified increase in the same opening lot.
                if not guarded or present is not False:
                    raise IBOrderError("Default stock openClose requires guarded proof of field absence")
                if existing.openClose != "O" or (resize_from is None and not (existing.orderType == "STP"
                        and existing.totalQuantity == requested.totalQuantity
                        and trade.orderStatus.filled == 0 and trade.orderStatus.remaining == requested.totalQuantity
                        and math.isfinite(existing.auxPrice) and math.isfinite(requested.auxPrice)
                        and ((existing.action == "BUY" and 0 < requested.auxPrice < existing.auxPrice)
                             or (existing.action == "SELL" and 0 < existing.auxPrice < requested.auxPrice)))):
                    raise IBOrderError("Working stock stop no longer permits tightening")
            modified = copy.copy(existing)
            if closing_stock:
                # Never send a decoder-generated OPEN or mutate the cached order.
                modified.openClose = requested.openClose
            modified.auxPrice = requested.auxPrice
            modified.totalQuantity = requested.totalQuantity
            if requested.orderType == "STP LMT":
                modified.lmtPrice = requested.lmtPrice
            set_early_fields(modified, explicit_early_fields(requested))
            return modified
        raise IBOrderError("Working stop is absent from the current IB session cache")

    async def _place_order_async(self, ib: IB, contract: Any, order: Any) -> OrderResult:
        place_order_async = getattr(ib, "placeOrderAsync", None)
        if callable(place_order_async):
            trade = await place_order_async(contract, order)
        else:
            trade = ib.placeOrder(contract, order)

        order_status_event = None
        trade_listener: Callable[..., None] | None = None
        if self._trade_update_handler is not None and trade is not None:
            order_status_event = getattr(trade, "orderStatusEvent", None)

            if order_status_event is not None:

                def _handle_trade_status(*args: Any) -> None:
                    candidate = args[0] if args else trade
                    self._emit_trade_snapshot(candidate, "trade.orderStatusEvent")

                try:
                    order_status_event += _handle_trade_status  # type: ignore[operator]
                except Exception:  # pragma: no cover - defensive; event may be immutable
                    LOGGER.exception("Failed to attach trade orderStatusEvent handler")
                else:
                    trade_listener = _handle_trade_status

        timeout_seconds = 2.0
        deadline = time.monotonic() + timeout_seconds
        try:
            while trade is not None and not _has_trade_submission_ack(trade, order):
                if time.monotonic() >= deadline:
                    break
                wait_async = getattr(ib, "waitOnUpdateAsync", None)
                try:
                    if callable(wait_async):
                        await asyncio.wait_for(wait_async(), timeout=max(0.001, deadline-time.monotonic()))
                    else:
                        await self._await_ib_update(ib, deadline)
                except asyncio.CancelledError:
                    raise
                except Exception:  # pragma: no cover - defensive wait guard
                    LOGGER.warning("IB trade wait loop interrupted", exc_info=True)
                    break

                if time.monotonic() >= deadline:
                    break
        finally:
            if trade_listener is not None and order_status_event is not None:
                with suppress(Exception):  # pragma: no cover - defensive detach
                    order_status_event -= trade_listener  # type: ignore[operator]

        status = getattr(trade, "orderStatus", None)
        order_obj = getattr(trade, "order", order)
        if self._trade_update_handler is not None:
            self._emit_trade_snapshot(trade, "trade.placeOrder")
        perm_id_raw = getattr(order_obj, "permId", None) or getattr(status, 'permId', None)
        perm_id = str(perm_id_raw) if perm_id_raw not in (None, "") else None
        return OrderResult(
            order_id=int(getattr(order_obj, "orderId", 0) or 0),
            status=getattr(status, "status", ""),
            filled=float(getattr(status, "filled", 0.0) or 0.0) if status else 0.0,
            remaining=float(getattr(status, "remaining", 0.0) or 0.0) if status else 0.0,
            avg_fill_price=_optional_float(getattr(status, "avgFillPrice", None)) if status else None,
            contract=_contract_to_dict(getattr(trade, "contract", contract)),
            perm_id=perm_id,
            native_early=_confirmed_early_fields(trade) if contract.secType == "STK" else None,
        )

    async def _await_ib_update(self, ib: IB, deadline: float) -> None:
        remaining = max(0.0, deadline - time.monotonic())
        if remaining <= 0.0:
            await asyncio.sleep(0)
            return

        update_event = getattr(ib, "updateEvent", None)
        if update_event is None or not hasattr(update_event, "__await__"):
            await asyncio.sleep(min(remaining, 0.1))
            return

        timeout = remaining if math.isfinite(remaining) else None
        try:
            if timeout and timeout > 0.0:
                await asyncio.wait_for(update_event, timeout=timeout)
            else:
                await update_event
        except asyncio.TimeoutError:
            # Swallow timeout to let the caller enforce the deadline.
            pass

    def _install_order_listeners(self, ib: IB) -> None:
        if self._trade_update_handler is None:
            return

        if self._order_status_listener is None:
            order_status_event = getattr(ib, "orderStatusEvent", None)
            if order_status_event is not None:

                def _handle_order_status(*args: Any) -> None:
                    self._on_order_status_event(*args)

                try:
                    order_status_event += _handle_order_status  # type: ignore[operator]
                except Exception:  # pragma: no cover - event binding failures
                    LOGGER.exception("Failed to attach orderStatusEvent handler")
                else:
                    self._order_status_listener = _handle_order_status
        if self._order_error_listener is None:
            error_event = getattr(ib, "errorEvent", None)
            if error_event is not None:

                def _handle_order_error(req_id: Any, code: Any, message: Any, misc: Any) -> None:
                    try:
                        code_int = int(code) if code is not None else None
                    except Exception:
                        code_int = None
                    if code_int not in _ORDER_REJECTION_ERROR_CODES:
                        return
                    try:
                        order_id = int(req_id) if req_id is not None else None
                    except Exception:
                        order_id = None
                    if order_id in (None, 0, -1):
                        return

                    reason = str(message).strip()
                    if misc not in (None, "", {}):
                        reason = f"{reason} ({misc})" if reason else str(misc).strip()
                    update = TradeUpdate(
                        adapter_id=IBKR_ADAPTER_ID,
                        adapter_order_id=order_id,
                        adapter_metadata={"schemaVersion": 1, "native": {}},
                        status="Rejected",
                        rejection_reason=reason or None,
                        event_time=datetime.now(timezone.utc),
                        message={
                            "source": "errorEvent",
                            "error": {
                                "code": code_int,
                                "message": str(message),
                                "misc": misc,
                            },
                        },
                    )
                    self._dispatch_trade_update(update)

                try:
                    error_event += _handle_order_error  # type: ignore[operator]
                except Exception:  # pragma: no cover - event binding failures
                    LOGGER.exception("Failed to attach errorEvent handler for order errors")
                else:
                    self._order_error_listener = _handle_order_error

        if self._exec_details_listener is None:
            exec_details_event = getattr(ib, "execDetailsEvent", None)
            if exec_details_event is not None:

                def _handle_exec_details(*args: Any) -> None:
                    self._on_exec_details_event(*args)

                try:
                    exec_details_event += _handle_exec_details  # type: ignore[operator]
                except Exception:  # pragma: no cover - event binding failures
                    LOGGER.exception("Failed to attach execDetailsEvent handler")
                else:
                    self._exec_details_listener = _handle_exec_details

        if self._commission_report_listener is None:
            commission_event = getattr(ib, "commissionReportEvent", None)
            if commission_event is not None:

                def _handle_commission_report(*args: Any) -> None:
                    self._on_commission_report_event(*args)

                try:
                    commission_event += _handle_commission_report  # type: ignore[operator]
                except Exception:  # pragma: no cover - event binding failures
                    LOGGER.exception("Failed to attach commissionReportEvent handler")
                else:
                    self._commission_report_listener = _handle_commission_report

    def _remove_order_listeners(self, ib: IB) -> None:
        if self._order_status_listener is not None:
            order_status_event = getattr(ib, "orderStatusEvent", None)
            if order_status_event is not None:
                with suppress(Exception):
                    order_status_event -= self._order_status_listener  # type: ignore[operator]
            self._order_status_listener = None
        if self._order_error_listener is not None:
            error_event = getattr(ib, "errorEvent", None)
            if error_event is not None:
                with suppress(Exception):
                    error_event -= self._order_error_listener  # type: ignore[operator]
            self._order_error_listener = None

        if self._exec_details_listener is not None:
            exec_details_event = getattr(ib, "execDetailsEvent", None)
            if exec_details_event is not None:
                with suppress(Exception):
                    exec_details_event -= self._exec_details_listener  # type: ignore[operator]
            self._exec_details_listener = None

        if self._commission_report_listener is not None:
            commission_event = getattr(ib, "commissionReportEvent", None)
            if commission_event is not None:
                with suppress(Exception):
                    commission_event -= self._commission_report_listener  # type: ignore[operator]
            self._commission_report_listener = None

    def _install_position_listeners(self, ib: IB) -> None:
        if self._position_update_handler is None:
            return
        if isinstance(ib, IB):
            self._emit_position_snapshot(ib, 'account_portfolio_stream')
            return

        if self._position_listener is None:
            position_event = getattr(ib, "positionEvent", None)
            if position_event is not None:

                def _handle_position_event(*_args: Any) -> None:
                    self._emit_position_snapshot(ib, "positionEvent")

                try:
                    position_event += _handle_position_event  # type: ignore[operator]
                except Exception:  # pragma: no cover - event binding failures
                    LOGGER.exception("Failed to attach positionEvent handler")
                else:
                    self._position_listener = _handle_position_event

        self._emit_position_snapshot(ib, 'position_listener_install')

    def _remove_position_listeners(self, ib: IB) -> None:
        if self._position_listener is not None:
            position_event = getattr(ib, "positionEvent", None)
            if position_event is not None:
                with suppress(Exception):
                    position_event -= self._position_listener  # type: ignore[operator]
            self._position_listener = None

    def _install_account_listeners(self, ib: IB) -> None:
        # ib_async updates acctSummary and emits accountSummaryEvent independently
        # of the portfolio stream. Reuse the shared subscription, never open a second one.
        event = getattr(ib, "accountSummaryEvent", None)
        if event is not None and self._cash_summary_listener is None:
            def _handle_summary(value: Any) -> None:
                if self._ib is not ib or self._upstream_lost or _safe_get(value, "tag") not in _SETTLEMENT_TAGS:
                    return
                item = self._account_summary_item_from_event(value)
                if item is not None and item.account:
                    self._remember_cash(item, "accountSummaryEvent")
                    self._dispatch_account_summary([item])

            event += _handle_summary
            self._cash_summary_listener = _handle_summary
        if self._account_update_handler is None:
            return
        if self._account_value_listener is None:
            account_value_event = getattr(ib, "accountValueEvent", None)
            if account_value_event is not None:

                def _handle_account_value_event(*args: Any) -> None:
                    if self._ib is not ib or self._upstream_lost:
                        return
                    item = self._account_summary_item_from_event(*args)
                    if item is not None:
                        if item.tag in _SETTLEMENT_TAGS:
                            if not item.account or _safe_get(args[0], "modelCode"):
                                return
                            self._remember_cash(item, "accountValueEvent")
                        elif item.tag.lower() == "accountready" and item.value.lower() == "false":
                            self._cash_observations.clear()
                        self._dispatch_account_summary([item])

                try:
                    account_value_event += _handle_account_value_event  # type: ignore[operator]
                except Exception:  # pragma: no cover - event binding failures
                    LOGGER.exception("Failed to attach accountValueEvent handler")
                else:
                    self._account_value_listener = _handle_account_value_event

    def _remember_cash(self, item: AccountSummaryItem, source: str) -> None:
        item.observed_at = datetime.now(timezone.utc).isoformat()
        item.source = source
        self._cash_observations[(item.account, item.tag, item.currency)] = replace(item)

    def _remove_account_listeners(self, ib: IB) -> None:
        self._cash_observations.clear()
        if self._cash_summary_listener is not None:
            event = getattr(ib, "accountSummaryEvent", None)
            if event is not None:
                with suppress(Exception):
                    event -= self._cash_summary_listener
            self._cash_summary_listener = None
        if self._account_value_listener is not None:
            account_value_event = getattr(ib, "accountValueEvent", None)
            if account_value_event is not None:
                with suppress(Exception):
                    account_value_event -= self._account_value_listener  # type: ignore[operator]
            self._account_value_listener = None

    def _start_portfolio_stream(self, ib: IB) -> None:
        from .options_account_native import PortfolioSubscription

        accounts = {account for account in ib.managedAccounts() if native_account_is_exact(account)}
        account = self._settings.account
        if account is None and len(accounts) == 1:
            account = next(iter(accounts))
        if account not in accounts:
            LOGGER.warning('IB account portfolio stream awaits a unique bound managed account')
            return

        def recover():
            if self._ib is ib and self._connected.is_set():
                asyncio.create_task(self._schedule_reconnect(reason='ib_portfolio_observation_lost', expected_ib=ib))

        ib.ati_positions = PortfolioSubscription(ib, account,
            lambda: self._emit_position_snapshot(ib, 'account_portfolio_stream'), recover)

    @staticmethod
    def _close_portfolio_stream(ib: IB) -> None:
        stream = getattr(ib, 'ati_positions', None)
        if stream is not None:
            ib.ati_positions = None
            stream.close()

    def _account_summary_item_from_event(self, *args: Any) -> AccountSummaryItem | None:
        source = args[0] if args else None
        account = _safe_get(source, "account")
        tag = _safe_get(source, "tag")
        value = _safe_get(source, "value")
        currency = _safe_get(source, "currency")
        if tag is None and len(args) >= 2:
            tag = args[0]
            value = args[1]
            currency = args[2] if len(args) >= 3 else None
            account = args[3] if len(args) >= 4 else account
        if not tag:
            return None
        return AccountSummaryItem(
            account=str(account or ""),
            tag=str(tag),
            value=str(value if value is not None else ""),
            currency=str(currency) if currency not in (None, "") else None,
        )

    def _dispatch_account_summary(self, summary: list[AccountSummaryItem]) -> None:
        handler = self._account_update_handler
        if handler is None or not summary:
            return
        loop = self._loop
        if loop is None or loop.is_closed():
            with suppress(RuntimeError):
                loop = asyncio.get_running_loop()
        if loop is None or loop.is_closed():
            LOGGER.debug("Dropping live account summary update; event loop unavailable")
            return

        async def _invoke() -> None:
            try:
                await handler(list(summary))
            except Exception:  # pragma: no cover - consumer failures
                LOGGER.exception("Account summary update handler raised an exception")

        asyncio.run_coroutine_threadsafe(_invoke(), loop)

    def _snapshot_positions(self, ib: IB) -> list[PositionItem]:
        if isinstance(ib, IB):
            stream = getattr(ib, 'ati_positions', None)
            snapshot = stream.snapshot(stream.account) if stream else None
            if snapshot is None or not snapshot['complete']:
                raise IBConnectionError('IB portfolio stream has no complete observation for this connection')
            return [PositionItem(
                account=snapshot['account'], contract_id=row['contract']['conId'], symbol=row['contract']['symbol'],
                sec_type=row['contract']['secType'], exchange=row['contract']['exchange'], currency=row['contract']['currency'],
                position=float(row['quantity']), avg_cost=_optional_float(row['average_cost']) or 0.0,
                local_symbol=row['contract']['localSymbol'], primary_exchange=row['contract']['primaryExchange'],
                trading_class=row['contract']['tradingClass'],
            ) for row in snapshot['positions']]
        positions_accessor = getattr(ib, "positions", None)
        if callable(positions_accessor):
            positions = positions_accessor()
        else:
            positions = positions_accessor or []
        result: list[PositionItem] = []
        for pos in positions or []:
            contract = getattr(pos, "contract", None)
            result.append(
                PositionItem(
                    account=getattr(pos, "account", ""),
                    contract_id=_safe_get(contract, "conId"),
                    symbol=_safe_get(contract, "symbol"),
                    sec_type=_safe_get(contract, "secType"),
                    exchange=_safe_get(contract, "exchange"),
                    currency=_safe_get(contract, "currency"),
                    position=float(getattr(pos, "position", 0.0) or 0.0),
                    avg_cost=float(getattr(pos, "avgCost", 0.0) or 0.0),
                    local_symbol=_safe_get(contract, "localSymbol"),
                    primary_exchange=_safe_get(contract, "primaryExchange"),
                    trading_class=_safe_get(contract, "tradingClass"),
                )
            )
        return result

    def _dispatch_position_snapshot(self, ib: IB, positions: list[PositionItem]) -> None:
        handler = self._position_update_handler
        if handler is None:
            return

        loop = self._loop
        if loop is None or loop.is_closed():
            with suppress(RuntimeError):
                loop = asyncio.get_running_loop()
        if loop is None or loop.is_closed():
            LOGGER.debug("Dropping live position snapshot; event loop unavailable")
            return

        async def _invoke() -> None:
            stream = getattr(ib, 'ati_positions', None)
            if (self._ib is not ib or not self.is_connected or self._position_update_handler is not handler
                    or isinstance(ib, IB) and (stream is None or stream.ready_at is None)):
                return
            try:
                await handler(list(positions))
            except Exception:  # pragma: no cover - consumer failures
                LOGGER.exception("Position update handler raised an exception")

        asyncio.run_coroutine_threadsafe(_invoke(), loop)

    def _emit_position_snapshot(self, ib: IB, source: str) -> None:
        if self._position_update_handler is None or self._ib is not ib or not self.is_connected:
            return
        try:
            positions = self._snapshot_positions(ib)
        except IBConnectionError:
            return
        except Exception:
            LOGGER.exception("Failed to snapshot live positions from %s", source)
            return
        self._dispatch_position_snapshot(ib, positions)

    def _dispatch_trade_update(self, update: TradeUpdate) -> None:
        handler = self._trade_update_handler
        if handler is None:
            return

        loop = self._loop
        if loop is None or loop.is_closed():
            with suppress(RuntimeError):
                loop = asyncio.get_running_loop()
        if loop is None or loop.is_closed():
            LOGGER.debug("Dropping trade update; event loop unavailable")
            return

        async def _invoke() -> None:
            try:
                await handler(update)
            except Exception:  # pragma: no cover - consumer failures
                LOGGER.exception("Trade update handler raised an exception")

        asyncio.run_coroutine_threadsafe(_invoke(), loop)

    def _emit_trade_snapshot(self, trade: Any, source: str) -> None:
        if self._trade_update_handler is None or trade is None:
            return
        if hasattr(trade, "orderStatus"):
            update = _trade_to_update(trade, source)
        else:
            status = getattr(trade, "orderStatus", None)
            order = getattr(trade, "order", None)
            if status is None and order is None:
                return
            update = TradeUpdate(
                adapter_id=IBKR_ADAPTER_ID,
                adapter_order_id=_safe_get(order, "orderId") or _safe_get(status, "orderId"),
                adapter_order_ref=(str(_safe_get(order, "permId")) if _safe_get(order, "permId") not in (None, "") else None),
                adapter_metadata={"schemaVersion": 1, "native": {"openClose": str(_safe_get(order, "openClose") or "")}},
                status=getattr(status, "status", None),
                filled=_optional_float(getattr(status, "filled", None)),
                remaining=_optional_float(getattr(status, "remaining", None)),
                avg_fill_price=_optional_float(getattr(status, "avgFillPrice", None)),
                last_fill_price=_optional_float(getattr(status, "lastFillPrice", None)),
                event_time=datetime.now(timezone.utc),
                message={
                    "source": source,
                    "order": _order_to_dict(order),
                    "status": _order_status_to_dict(status),
                    "contract": _contract_to_dict(getattr(trade, "contract", None)),
                    "commissionReport": _commission_report_to_dict(
                        getattr(trade, "commissionReport", None)
                    ),
                },
            )
        self._dispatch_trade_update(update)

    def _on_order_status_event(self, *args: Any) -> None:
        if not args:
            return

        first = args[0]
        if hasattr(first, "orderStatus"):
            update = _trade_to_update(first, "orderStatusEvent")
            self._dispatch_trade_update(update)
            return

        order_id = args[0] if len(args) > 0 else None
        status = args[1] if len(args) > 1 else None
        filled = args[2] if len(args) > 2 else None
        remaining = args[3] if len(args) > 3 else None
        avg_price = args[4] if len(args) > 4 else None
        last_fill = args[7] if len(args) > 7 else None
        client_id = args[8] if len(args) > 8 else None

        message: Mapping[str, Any] = {
            "source": "orderStatusEvent",
            "client_id": client_id,
            "order": {},
            "status": {},
            "contract": {},
            "commissionReport": {},
            "raw": {
                "order_id": order_id,
                "status": status,
                "filled": filled,
                "remaining": remaining,
                "avg_fill_price": avg_price,
                "last_fill_price": last_fill,
            },
        }

        update = TradeUpdate(
            adapter_id=IBKR_ADAPTER_ID,
            adapter_order_id=order_id,
            adapter_metadata={"schemaVersion": 1, "native": {}},
            status=str(status) if status is not None else None,
            filled=_optional_float(filled),
            remaining=_optional_float(remaining),
            avg_fill_price=_optional_float(avg_price),
            last_fill_price=_optional_float(last_fill),
            event_time=datetime.now(timezone.utc),
            message=message,
        )
        self._dispatch_trade_update(update)

    def _on_commission_report_event(self, *args: Any) -> None:
        if not args:
            return

        trade: Any | None = None
        fill: Any | None = None
        standalone_report: Any | None = None

        def _looks_like_commission_report(value: Any) -> bool:
            if value is None:
                return False
            if hasattr(value, "orderStatus") or hasattr(value, "execution"):
                return False
            if _safe_get(value, "commission") is not None:
                return True
            if _get_pnl_value(value, "realized") is not None:
                return True
            if _get_pnl_value(value, "unrealized") is not None:
                return True
            return False

        for arg in args:
            if trade is None and hasattr(arg, "orderStatus"):
                trade = arg
                continue
            if fill is None and (
                hasattr(arg, "execution") or hasattr(arg, "commissionReport")
            ):
                fill = arg
                continue
            if standalone_report is None and _looks_like_commission_report(arg):
                standalone_report = arg

        if trade is None:
            execution = getattr(fill, "execution", fill) if fill is not None else None
            commission_report = standalone_report or getattr(fill, "commissionReport", None)
            update = _build_execution_update(
                execution,
                source="commissionReportEvent",
                fill=fill,
                commission_report=commission_report,
            )
            if update is None:
                return
            self._dispatch_trade_update(update)
            return

        status = getattr(trade, "orderStatus", None)
        commission_report = getattr(trade, "commissionReport", None)
        fill_report = getattr(fill, "commissionReport", None) if fill is not None else None

        if standalone_report is not None:
            if commission_report is None:
                commission_report = standalone_report
            if fill_report is None:
                fill_report = standalone_report

        update = _trade_to_update(
            trade,
            "commissionReportEvent",
            fill=fill,
            commission_report=commission_report,
            fill_commission_report=fill_report,
        )

        def _has_numeric(container: Any, attr: str) -> bool:
            if attr == "realizedPNL":
                value = _get_pnl_value(container, "realized")
            elif attr == "unrealizedPNL":
                value = _get_pnl_value(container, "unrealized")
            else:
                value = _safe_get(container, attr)
            return _optional_float(value) is not None

        if not (
            _has_numeric(status, "commission")
            or _has_numeric(commission_report, "commission")
            or _has_numeric(fill_report, "commission")
        ):
            update.commission = None

        if not (
            _has_numeric(status, "realizedPNL")
            or _has_numeric(commission_report, "realizedPNL")
            or _has_numeric(fill_report, "realizedPNL")
        ):
            update.realized_pnl = None

        if not (
            _has_numeric(status, "unrealizedPNL")
            or _has_numeric(commission_report, "unrealizedPNL")
            or _has_numeric(fill_report, "unrealizedPNL")
        ):
            update.unrealized_pnl = None

        self._dispatch_trade_update(update)

    def _on_exec_details_event(self, *args: Any) -> None:
        if not args:
            return

        first = args[0]
        if hasattr(first, "orderStatus"):
            trade = first
            fill = args[1] if len(args) > 1 else None
            update = _trade_to_update(trade, "execDetailsEvent", fill=fill)
            self._dispatch_trade_update(update)
            return

        req_id = args[0] if len(args) > 0 else None
        contract = args[1] if len(args) > 1 else None
        execution = args[2] if len(args) > 2 else None

        order_id = _safe_get(execution, "orderId")
        last_price = _optional_float(_safe_get(execution, "price"))
        last_quantity = _optional_float(_safe_get(execution, "shares"))
        cum_quantity = _optional_float(_safe_get(execution, "cumQty"))
        avg_price = _optional_float(_safe_get(execution, "avgPrice"))
        event_time: datetime | None = None
        exec_time = _safe_get(execution, "time")
        if exec_time:
            with suppress(Exception):
                event_time = _parse_ib_datetime(exec_time)

        update = _build_execution_update(
            execution,
            source="execDetailsEvent",
            contract=contract,
            req_id=req_id,
        )
        if update is None:
            return
        # IB uses reqId=-1 for unsolicited/live executions.  Non-negative
        # request ids are responses to reqExecutions and therefore replay
        # historical broker state.  Preserve the event for normal matching,
        # but tell consumers not to buffer or warn when that replay has no
        # corresponding local order (for example after an intentional schema
        # reset or for a broker-native order).
        try:
            update.suppress_retry = int(req_id) >= 0
        except (TypeError, ValueError):
            update.suppress_retry = False
        if update.adapter_order_id is None:
            update.adapter_order_id = order_id
        if update.filled is None:
            update.filled = cum_quantity
        if update.avg_fill_price is None:
            update.avg_fill_price = avg_price
        if update.last_fill_price is None:
            update.last_fill_price = last_price
        if update.last_fill_quantity is None:
            update.last_fill_quantity = last_quantity
        if update.event_time is None:
            update.event_time = event_time or datetime.now(timezone.utc)
        self._dispatch_trade_update(update)

    async def _run_with_ib(self, func: Callable[[IB], T]) -> T:
        return await self._execute_with_reconnect_sync(func)

    async def _run_with_ib_async(self, func: Callable[[IB], Awaitable[T]]) -> T:
        return await self._execute_with_reconnect_async(func)

    async def read_options(self, func: Callable[[IB], Awaitable[T]]) -> T:
        """Read on the current connection without reconnecting or replaying it.

        Runner must establish a new account generation after a connection change.
        This port deliberately does not use the legacy reconnect/retry wrapper.
        """
        return await self._read_connected_session(func)

    async def _read_connected_session(self, func: Callable[[IB], Awaitable[T]]) -> T:
        ib, connected_at = self._ib, self._connected_since
        if ib is None or not self.is_connected or not ib.isConnected():
            raise IBConnectionError("A current connected IB session is required")
        result = await func(ib)
        if (self._ib is not ib or self._connected_since != connected_at
                or not self.is_connected or not ib.isConnected()):
            raise IBConnectionError("IB connection changed during the native read")
        return result

    def option_event_connection(self):
        """Current native callback source; never initiates a connection."""
        ib = self._ib
        if ib is None or not self.is_connected or not ib.isConnected():
            raise IBConnectionError("Option events require the current connected IB session")
        return ib

    def _ensure_sync_executor(self) -> ThreadPoolExecutor:
        executor = self._sync_executor
        if executor is None:
            executor = ThreadPoolExecutor(
                max_workers=1,
                thread_name_prefix="ib-async-client",
            )
            self._sync_executor = executor
        return executor

    async def _run_in_sync_executor(self, func: Callable[[IB], T], ib: IB) -> T:
        loop = asyncio.get_running_loop()
        executor = self._ensure_sync_executor()
        return await loop.run_in_executor(
            executor,
            _run_ib_call_in_executor,
            func,
            ib,
            self,
        )

    async def _shutdown_sync_executor(self) -> None:
        executor = self._sync_executor
        if executor is None:
            return
        loop = asyncio.get_running_loop()
        try:
            await loop.run_in_executor(executor, _shutdown_executor_loop, self)
        finally:
            executor.shutdown(wait=True)
            self._sync_executor = None
            self._executor_loop = None

    async def _execute_with_reconnect_sync(self, func: Callable[[IB], T]) -> T:
        last_exc: Exception | None = None
        for attempt in range(5):
            ib = await self.ensure_connected()
            if self._trade_update_handler is not None:
                self._install_order_listeners(ib)
            if self._account_update_handler is not None:
                self._install_account_listeners(ib)
            try:
                if self._call_runner is not None:
                    return await self._call_runner(func, ib)
                return await self._run_in_sync_executor(func, ib)
            except ConnectionError as exc:
                if self._ib is not ib or self.connection_state_snapshot()["connected"]:
                    raise
                last_exc = exc
                LOGGER.warning(
                    "IB call failed due to connection error; scheduling reconnect (attempt %s)",
                    attempt + 1,
                )
                reason = f"sync_call_failure:{getattr(func, '__name__', 'sync_call')}"
                await self._schedule_reconnect(reason=reason, expected_ib=ib)
        assert last_exc is not None
        raise IBConnectionError("Lost connection to IB gateway") from last_exc

    async def _execute_with_reconnect_async(self, func: Callable[[IB], Awaitable[T]]) -> T:
        last_exc: Exception | None = None
        for attempt in range(5):
            ib = await self.ensure_connected()
            if self._trade_update_handler is not None:
                self._install_order_listeners(ib)
            if self._account_update_handler is not None:
                self._install_account_listeners(ib)
            try:
                # For async functions, we can call them directly since we're already in an async context
                return await func(ib)
            except ConnectionError as exc:
                if self._ib is not ib or self.connection_state_snapshot()["connected"]:
                    raise
                last_exc = exc
                LOGGER.warning(
                    "IB async call failed; scheduling reconnect (attempt %s, error=%s)",
                    attempt + 1,
                    type(exc).__name__,
                )
                reason = f"async_call_failure:{getattr(func, '__name__', 'async_call')}"
                await self._schedule_reconnect(reason=reason, expected_ib=ib)
            except asyncio.TimeoutError as exc:
                if self._ib is not ib:
                    raise
                last_exc = exc
                connected = False
                with suppress(Exception):
                    connected = bool(self.is_connected and ib.isConnected())
                if connected:
                    LOGGER.warning(
                        "IB async call timed out while connection is still healthy; not reconnecting (attempt %s, call=%s)",
                        attempt + 1,
                        getattr(func, "__name__", "async_call"),
                    )
                    raise
                LOGGER.warning(
                    "IB async call timed out with disconnected client; scheduling reconnect (attempt %s, call=%s)",
                    attempt + 1,
                    getattr(func, "__name__", "async_call"),
                )
                reason = f"async_call_timeout:{getattr(func, '__name__', 'async_call')}"
                await self._schedule_reconnect(reason=reason, expected_ib=ib)
        assert last_exc is not None
        raise IBConnectionError("Lost connection to IB gateway") from last_exc

    # -------------------- Core listeners & keepalive --------------------
    def _install_core_listeners_once(self, ib: IB) -> None:
        """Install core error listeners once to detect connectivity changes."""
        if self._error_listener is not None:
            return

        error_event = getattr(ib, "errorEvent", None)
        if error_event is None:
            return

        def _handle_error(*args: Any) -> None:
            if self._ib is not ib:
                return
            # Support both (code, msg, obj) and (reqId, code, msg, obj)
            if len(args) >= 4:
                _, code, msg, _ = args[:4]
            elif len(args) >= 2:
                code, msg = args[:2]
            else:
                return
            # Connectivity-related codes:
            # 1100 = connectivity lost
            # 1101 = connectivity restored, data lost and requests should be recovered
            # 1102 = connectivity restored, data maintained
            if code in {1100, 1101}:
                # The local API socket can survive an upstream loss. Keep the
                # session unavailable until the pending replacement is ready.
                self._upstream_lost = True
            if code in {1100, 1101, 2100, 2101}:
                self._cash_observations.clear()
                stream = getattr(ib, 'ati_positions', None)
                if stream is not None:
                    stream.invalidate()
            if code in {1100, 1101}:
                LOGGER.warning("IB disconnected or data lost (code %s): %s", code, msg)
                asyncio.create_task(
                    self._schedule_reconnect(reason=f"ib_error_{code}", expected_ib=ib)
                )
            elif code == _DISCONNECTED_LIVE_UPDATES_ERROR_CODE:
                LOGGER.warning("IB live update request disconnected (code %s): %s", code, msg)
            elif self._is_competing_live_session_error(code, msg):
                LOGGER.error(
                    "IB market data request rejected by IB (code %s): %s; keeping current session connected",
                    code,
                    msg,
                )
            elif code == 1102:
                if self._upstream_lost:
                    return  # The old portfolio observation was already invalidated.
                connected = False
                with suppress(Exception):
                    connected = bool(self._connected.is_set() and ib.isConnected())
                if not connected:
                    LOGGER.warning("IB restored notice while client remains disconnected: %s", msg)
                    asyncio.create_task(self._schedule_reconnect(reason="ib_error_1102_disconnected", expected_ib=ib))
                    return
                LOGGER.info("IB connectivity restored with data maintained (code 1102): %s", msg)
                self._notify_connection_state(
                    "restored",
                    reconnect_reason="ib_error_1102",
                    code=code,
                    message=str(msg),
                )
            else:
                LOGGER.debug("IB error %s: %s", code, msg)

        try:
            error_event += _handle_error  # type: ignore[operator]
        except Exception:  # pragma: no cover - event binding failures
            LOGGER.exception("Failed to attach errorEvent handler")
        else:
            self._error_listener = _handle_error

    def _remove_core_listeners(self, ib: IB) -> None:
        error_event = getattr(ib, "errorEvent", None)
        handler = self._error_listener
        if error_event is not None and handler is not None:
            try:
                error_event -= handler  # type: ignore[operator]
            except Exception:  # pragma: no cover - event removal failures
                LOGGER.exception("Failed to detach errorEvent handler")
        self._error_listener = None

    def _start_ping_loop(self) -> None:
        if self._ping_task is not None and not self._ping_task.done():
            return
        self._stop_event.clear()
        self._ping_task = asyncio.create_task(self._ping_loop(), name="ib_keepalive")

    async def _ping_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.sleep(self._ping_interval)
            except asyncio.CancelledError:  # pragma: no cover - cooperative cancellation
                return

            if not self._connected.is_set():
                LOGGER.debug("IB client disconnected in ping loop; triggering reconnect")
                await self._schedule_reconnect(reason="ping_loop_retry")
                continue

            ib = self._ib
            if ib is None:
                continue
            try:
                # Wrap the entire ping logic in a timeout to detect hanging connections
                ping_timeout = self._settings.connect_timeout + 5.0
                async with asyncio.timeout(ping_timeout):
                    method = getattr(ib, "reqCurrentTimeAsync", None)
                    if callable(method):
                        await method()
                    else:
                        sync_method = getattr(ib, "reqCurrentTime", None)
                        if callable(sync_method):
                            await self._run_in_sync_executor(lambda client: client.reqCurrentTime(), ib)
                        else:
                            # Fallback: perform a lightweight wait on updates
                            wait_async = getattr(ib, "waitOnUpdateAsync", None)
                            if callable(wait_async):
                                await wait_async(timeout=self._settings.connect_timeout)
                            else:
                                LOGGER.debug("No suitable keepalive method available on IB client")
            except Exception as exc:  # pragma: no cover - network failure
                LOGGER.warning("IB keepalive ping failed: %r; scheduling reconnect", exc)
                await self._schedule_reconnect(reason="keepalive_ping_failed", expected_ib=ib)

    async def _schedule_reconnect(self, *, reason: str | None = None, expected_ib: IB | None = None) -> None:
        if expected_ib is not None and self._ib is not expected_ib:
            return
        reconnect_reason = reason or "scheduled_reconnect"

        task = self._reconnect_task
        if task is None or task.done():
            async with self._reconnecting_lock:
                task = self._reconnect_task
                if task is None or task.done():
                    task = asyncio.create_task(
                        self._run_reconnect(reconnect_reason, expected_ib=expected_ib),
                        name="ib_reconnect",
                    )
                    self._reconnect_task = task
        else:
            LOGGER.debug(
                "Reconnect already in progress; coalescing request (reason=%s current_reason=%s)",
                reconnect_reason,
                self._pending_reconnect_reason,
            )

        assert task is not None
        try:
            await asyncio.shield(task)
        except Exception:
            # Keep reconnect failures observable in logs but avoid cascading
            # failures across every caller that coalesced into this task.
            LOGGER.debug("Reconnect task ended with error", exc_info=True)

    async def _run_reconnect(self, reconnect_reason: str, *, expected_ib: IB | None = None) -> None:
        if expected_ib is not None and self._ib is not expected_ib:
            if self._reconnect_task is asyncio.current_task():
                self._reconnect_task = None
            return
        self._pending_reconnect_reason = reconnect_reason
        self._notify_connection_state("reconnecting", reconnect_reason=reconnect_reason)
        LOGGER.debug(
            "Reconnecting to IB gateway: host=%s port=%s client_id=%s reason=%s",
            self._settings.host,
            self._settings.port,
            self._client_id,
            reconnect_reason,
        )

        try:
            # Apply a small cooldown before attempting reconnect to avoid tight loops
            now = time.monotonic()
            delay = max(self._reconnect_cooldown, self._next_reconnect_allowed - now)
            if delay > 0:
                await asyncio.sleep(delay)

            if expected_ib is not None and self._ib is not expected_ib:
                return
            if self._connected.is_set():
                self._connected.clear()
            ib = self._ib
            if ib is not None:
                with suppress(Exception):
                    await self.disconnect(reason=reconnect_reason)

            # Use exponential backoff ensure_connected
            ib2 = await self.ensure_connected()

            # Reinstall listeners and resubscribe
            self._install_core_listeners_once(ib2)
            await self._resubscribe_after_reconnect()
        except Exception as exc:  # pragma: no cover - persistent failure
            LOGGER.error("Reconnect failed: %r", exc)
            raise
        finally:
            current_task = asyncio.current_task()
            if self._reconnect_task is current_task:
                self._reconnect_task = None

    # -------------------- Resubscription registry --------------------
    def add_resub_task(self, coro_factory: Callable[[], Awaitable[None]]) -> None:
        """Register a coroutine factory to be executed after reconnect.

        Example:
            client.add_resub_task(lambda: client.req_mkt_data(contract))
        """
        self._resub_tasks.append(coro_factory)

    async def _resubscribe_after_reconnect(self) -> None:
        for fn in list(self._resub_tasks):
            try:
                await fn()
            except Exception as exc:  # pragma: no cover - subscription failure
                LOGGER.error("Resubscribe task failed: %r", exc)


def _cancel_historical_data(client: Any, bars: Any) -> None:
    cancel = getattr(client, "cancelHistoricalData", None)
    if not callable(cancel) or bars is None:
        return
    
    # According to ib_async docs, cancelHistoricalData requires bars parameter
    try:
        cancel(bars)
        LOGGER.debug(
            "Successfully cancelled historical data subscription",
            extra={"req_id": getattr(bars, "reqId", None)},
        )
    except Exception as e:
        LOGGER.debug(
            "Unable to cancel historical data subscription cleanly",
            extra={
                "req_id": getattr(bars, "reqId", None),
                "error": str(e)
            },
        )


def _cancel_market_data(client: Any, ticker: Any, contract: Any) -> None:
    cancel = getattr(client, "cancelMktData", None)
    if not callable(cancel):
        return

    req_id = getattr(ticker, "reqId", None)
    variants: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    if contract is not None:
        variants.append(((contract,), {}))
    if ticker is not None:
        variants.append(((ticker,), {}))
    if req_id is not None:
        variants.append(((req_id,), {}))

    if not variants:
        LOGGER.debug("No handle available for market data cancellation")
        return

    try:
        success = _call_with_variants(cancel, variants)
    except Exception as exc:  # pragma: no cover - defensive logging
        LOGGER.debug(
            "Unable to cancel market data stream cleanly",
            extra={
                "req_id": req_id,
                "contract": getattr(contract, "conId", None),
                "error": str(exc),
            },
        )
        return

    LOGGER.debug(
        "Market data cancellation attempted",
        extra={
            "req_id": req_id,
            "contract": getattr(contract, "conId", None),
            "success": success,
        },
    )


def _add_optional_numbers(base: float | None, delta: float | None) -> float | None:
    if delta is None:
        return base
    if base is None:
        return delta
    return base + delta


def _commission_report_has_effective_values(report: Any) -> bool:
    if report is None:
        return False
    exec_id = _safe_get(report, "execId") or _safe_get(report, "exec_id")
    if exec_id not in (None, "") and str(exec_id).strip():
        return True
    numeric_values = [
        _safe_get(report, "commission"),
        _get_pnl_value(report, "realized"),
        _get_pnl_value(report, "unrealized"),
    ]
    return any(
        value is not None and abs(value) > 1e-9
        for value in (_optional_float(item) for item in numeric_values)
    )


def _commission_report_has_nonzero_pnl(report: Any) -> bool:
    if report is None:
        return False
    return any(
        value is not None and abs(value) > 1e-9
        for value in (
            _optional_float(_get_pnl_value(report, "realized")),
            _optional_float(_get_pnl_value(report, "unrealized")),
        )
    )


def _effective_report_pnl_value(report: Any, component: str) -> float | None:
    value = _optional_float(_get_pnl_value(report, component))
    if value is None:
        return None
    if abs(value) > 1e-9:
        return value
    if _commission_report_has_nonzero_pnl(report):
        return value
    return None


def _is_trade_done(trade: Any) -> bool:
    if trade is None:
        return True

    is_done = getattr(trade, "isDone", None)
    if callable(is_done):
        try:
            return bool(is_done())
        except Exception:  # pragma: no cover - defensive safeguard
            return False

    status = getattr(trade, "orderStatus", None)
    state = getattr(status, "status", None)
    if isinstance(state, str):
        lowered = state.lower()
        if lowered in {"filled", "inactive", "cancelled", "pendingcancel", "pendinginactive"}:
            return True

    return False


def _has_trade_submission_ack(trade: Any, fallback_order: Any | None = None) -> bool:
    if trade is None:
        return True

    order = getattr(trade, "order", None) or fallback_order
    order_id = getattr(order, "orderId", None) if order is not None else None
    try:
        if order_id is not None and int(order_id) > 0:
            return True
    except Exception:
        pass

    perm_id = getattr(order, "permId", None) if order is not None else None
    if perm_id not in (None, "", 0, "0"):
        return True

    status = getattr(trade, "orderStatus", None)
    state = getattr(status, "status", None)
    if isinstance(state, str) and state.strip():
        return True

    return _is_trade_done(trade)


def _trade_to_update(
    trade: Any,
    source: str,
    *,
    fill: Any | None = None,
    commission_report: Any | None = None,
    fill_commission_report: Any | None = None,
) -> TradeUpdate:
    status = getattr(trade, "orderStatus", None)
    order = getattr(trade, "order", None)
    contract = getattr(trade, "contract", None)
    confirmed_early = _confirmed_early_fields(trade) if getattr(contract, "secType", None) == "STK" else {}
    commission_report_data = (
        commission_report if commission_report is not None else getattr(trade, "commissionReport", None)
    )

    adapter_order_id_raw = _safe_get(order, "orderId") or _safe_get(status, "orderId")
    adapter_order_id_int = _optional_int(adapter_order_id_raw)
    # IB historical completed rows erase the session id to zero. Preserve that
    # raw value below, but never let it replace a known positive native id.
    adapter_order_id = adapter_order_id_int if adapter_order_id_int is not None and adapter_order_id_int > 0 else None

    client_order_id: str | None = None
    client_ref = _safe_get(order, "orderRef") or _safe_get(order, "clientOrderId")
    if client_ref not in (None, ""):
        client_order_id = str(client_ref)

    update = TradeUpdate(
        adapter_id=IBKR_ADAPTER_ID,
        adapter_order_id=adapter_order_id,
        adapter_order_ref=(str(_safe_get(order, "permId")) if _safe_get(order, "permId") not in (None, "") else None),
        adapter_execution_id=(str(_safe_get(getattr(fill, "execution", None), "execId")) if fill is not None and _safe_get(getattr(fill, "execution", None), "execId") not in (None, "") else None),
        adapter_metadata={
            "schemaVersion": 1,
            "native": {"openClose": str(_safe_get(order, "openClose") or ""), **confirmed_early},
        },
        status=_safe_get(status, "status"),
        filled=_optional_float(_safe_get(status, "filled")),
        remaining=_optional_float(_safe_get(status, "remaining")),
        avg_fill_price=_optional_float(_safe_get(status, "avgFillPrice")),
        last_fill_price=_optional_float(_safe_get(status, "lastFillPrice")),
        last_fill_quantity=_optional_float(
            _safe_get(status, "lastFillQty") or _safe_get(status, "lastFillQuantity")
        ),
        commission=_optional_float(_safe_get(status, "commission")),
        realized_pnl=_optional_float(_get_pnl_value(status, "realized")),
        unrealized_pnl=_optional_float(_get_pnl_value(status, "unrealized")),
        event_time=datetime.now(timezone.utc),
        message=None,
        client_order_id=client_order_id,
    )

    native_order = _order_to_dict(order)
    presence, value = getattr(trade, "_ati_stop_open_close", (None, None))
    if presence is not None and contract.secType == "STK" and order.orderType == "STP":
        native_order["openClosePresent"] = presence
        if presence:
            native_order["reportedOpenClose"] = value
    for name in native_early_fields(order):
        native_order.pop(name, None)
    native_order.update(confirmed_early)
    message: dict[str, Any] = {
        "source": source,
        "order": native_order,
        "status": _order_status_to_dict(status),
        "contract": _contract_to_dict(contract),
        "commissionReport": _commission_report_to_dict(commission_report_data),
    }

    perm_id = _safe_get(order, "permId")
    if perm_id not in (None, ""):
        message["order_identifier"] = str(perm_id)

    rejection: dict[str, Any] = {}
    rejection_reasons: list[str] = []
    advanced_error = getattr(trade, "advancedError", None)
    if advanced_error not in (None, ""):
        rejection["advancedError"] = advanced_error
        rejection_reasons.append(str(advanced_error).strip())
    why_held = _safe_get(status, "whyHeld")
    if why_held not in (None, ""):
        rejection["whyHeld"] = why_held
        rejection_reasons.append(str(why_held).strip())
    warning_text = _safe_get(status, "warningText") or _safe_get(trade, "warningText")
    if warning_text not in (None, ""):
        warning_text_str = str(warning_text).strip()
        if warning_text_str:
            rejection["warningText"] = warning_text_str
            rejection_reasons.append(warning_text_str)
    log_entries = getattr(trade, "log", None)
    if log_entries:
        last_entry = log_entries[-1]
        log_info: dict[str, Any] = {}
        log_message = getattr(last_entry, "message", None)
        if log_message not in (None, ""):
            log_info["message"] = log_message
            rejection_reasons.append(str(log_message).strip())
        log_time = getattr(last_entry, "time", None)
        if log_time not in (None, ""):
            log_info["time"] = log_time
        if log_info:
            rejection["log"] = log_info
    if rejection:
        message["rejection"] = rejection
    if rejection_reasons:
        status_value = update.status
        status_text = str(status_value).strip().lower() if status_value is not None else ""
        rejection_states = {
            "rejected",
            "inactive",
            "cancelled",
            "apicancelled",
            "apicancel",
            "pendingcancel",
            "pendinginactive",
        }
        if status_text not in rejection_states:
            rejection_reasons = []
    if rejection_reasons:
        deduped = []
        seen = set()
        for reason in rejection_reasons:
            text = reason.strip()
            if not text:
                continue
            marker = text.lower()
            if marker in seen:
                continue
            seen.add(marker)
            deduped.append(text)
        if deduped:
            update.rejection_reason = "; ".join(deduped)

    status_text = str(update.status or "").strip().lower()
    if (
        source in {"trade.placeOrder", "trade.orderStatusEvent", "orderStatusEvent"}
        and status_text in {"", "inactive"}
        and update.rejection_reason is None
        and abs(float(update.filled or 0.0)) <= 1e-12
        and abs(float(update.remaining or 0.0)) <= 1e-12
        and fill is None
    ):
        update.status = "PendingSubmit"
        metadata = dict(update.adapter_metadata or {})
        diagnostics = dict(metadata.get("diagnostics") or {})
        diagnostics["initialNativeStatus"] = str(_safe_get(status, "status") or "")
        metadata["diagnostics"] = diagnostics
        metadata.setdefault("extensions", {})
        update.adapter_metadata = metadata

    if _commission_report_has_effective_values(commission_report_data):
        update.commission = _add_optional_numbers(
            update.commission, _optional_float(_safe_get(commission_report_data, "commission"))
        )
        update.realized_pnl = _add_optional_numbers(
            update.realized_pnl, _effective_report_pnl_value(commission_report_data, "realized")
        )
        update.unrealized_pnl = _add_optional_numbers(
            update.unrealized_pnl, _effective_report_pnl_value(commission_report_data, "unrealized")
        )
    if (
        fill_commission_report is not None
        and fill_commission_report is not commission_report_data
        and _commission_report_has_effective_values(fill_commission_report)
    ):
        update.commission = _add_optional_numbers(
            update.commission, _optional_float(_safe_get(fill_commission_report, "commission"))
        )
        update.realized_pnl = _add_optional_numbers(
            update.realized_pnl, _effective_report_pnl_value(fill_commission_report, "realized")
        )
        update.unrealized_pnl = _add_optional_numbers(
            update.unrealized_pnl, _effective_report_pnl_value(fill_commission_report, "unrealized")
        )

    if fill is not None:
        update = _fill_to_update(
            trade,
            fill,
            source=source,
            base_update=update,
            message=message,
            commission_report=fill_commission_report,
            base_commission_report=commission_report_data,
        )
    else:
        update.message = message

    return update


def _fill_to_update(
    trade: Any,
    fill: Any,
    *,
    source: str,
    base_update: TradeUpdate | None = None,
    message: dict[str, Any] | None = None,
    commission_report: Any | None = None,
    base_commission_report: Any | None = None,
) -> TradeUpdate:
    update = base_update or _trade_to_update(trade, source)
    payload = message or (dict(update.message) if update.message else {})

    execution = getattr(fill, "execution", fill)

    last_price = _optional_float(_safe_get(execution, "price"))
    if last_price is not None:
        update.last_fill_price = last_price

    last_quantity = _optional_float(_safe_get(execution, "shares"))
    if last_quantity is not None:
        update.last_fill_quantity = last_quantity

    cum_quantity = _optional_float(_safe_get(execution, "cumQty"))
    if cum_quantity is not None:
        update.filled = cum_quantity

    avg_price = _optional_float(_safe_get(execution, "avgPrice"))
    if avg_price is not None:
        update.avg_fill_price = avg_price

    timestamp = getattr(fill, "time", None) or _safe_get(execution, "time")
    if timestamp:
        with suppress(Exception):
            update.event_time = _parse_ib_datetime(timestamp)

    fill_report = commission_report if commission_report is not None else getattr(fill, "commissionReport", None)
    if fill_report is not None and fill_report is base_commission_report:
        pass
    else:
        pass

    # A submitted stock order may be unqualified (conId=0). The native
    # execution carries its own contract. Never infer a conId from a symbol.
    native = _contract_to_dict(getattr(fill, "contract", None))
    submitted = payload.get("contract") or {}
    if (submitted.get("secType") == native.get("secType") == "STK"
            and submitted.get("symbol") and submitted["symbol"] == native.get("symbol")
            and not submitted.get("conId") and type(native.get("conId")) is int and native["conId"] > 0
            and all(not submitted.get(k) or submitted[k] == native.get(k)
                    for k in ("currency", "localSymbol", "primaryExchange", "tradingClass"))):
        payload["contract"] = native
    payload["fill"] = {
        "time": timestamp,
        "execution": _execution_to_dict(execution),
        "commissionReport": _commission_report_to_dict(fill_report),
    }

    update.message = payload
    return update


def _build_execution_update(
    execution: Any,
    *,
    source: str,
    contract: Any | None = None,
    fill: Any | None = None,
    commission_report: Any | None = None,
    req_id: int | None = None,
) -> TradeUpdate | None:
    if execution is None and commission_report is None:
        return None

    exec_time = _safe_get(execution, "time")
    event_time: datetime | None = None
    if exec_time:
        with suppress(Exception):
            event_time = _parse_ib_datetime(exec_time)

    order_id = _safe_get(execution, "orderId")
    last_price = _optional_float(_safe_get(execution, "price"))
    last_quantity = _optional_float(_safe_get(execution, "shares"))
    cum_quantity = _optional_float(_safe_get(execution, "cumQty"))
    avg_price = _optional_float(_safe_get(execution, "avgPrice"))
    commission = _optional_float(_safe_get(execution, "commission"))
    realized_pnl = _optional_float(_get_pnl_value(execution, "realized"))
    unrealized_pnl = _optional_float(_get_pnl_value(execution, "unrealized"))

    if _commission_report_has_effective_values(commission_report):
        commission = _add_optional_numbers(
            commission, _optional_float(_safe_get(commission_report, "commission"))
        )
        realized_pnl = _add_optional_numbers(
            realized_pnl, _effective_report_pnl_value(commission_report, "realized")
        )
        unrealized_pnl = _add_optional_numbers(
            unrealized_pnl, _effective_report_pnl_value(commission_report, "unrealized")
        )

    message: dict[str, Any] = {
        "source": source,
        "contract": _contract_to_dict(contract),
        "order": {},
        "status": {},
        "commissionReport": _commission_report_to_dict(commission_report),
        "execution": _execution_to_dict(execution),
    }
    if req_id is not None:
        message["req_id"] = req_id

    if fill is not None:
        timestamp = getattr(fill, "time", None) or exec_time
        message["fill"] = {
            "time": timestamp,
            "execution": _execution_to_dict(execution),
            "commissionReport": _commission_report_to_dict(
                commission_report if commission_report is not None else getattr(fill, "commissionReport", None)
            ),
        }

    return TradeUpdate(
        adapter_id=IBKR_ADAPTER_ID,
        adapter_order_id=order_id,
        adapter_order_ref=(str(_safe_get(execution, "permId")) if _safe_get(execution, "permId") not in (None, "") else None),
        adapter_execution_id=(str(_safe_get(execution, "execId")) if _safe_get(execution, "execId") not in (None, "") else None),
        adapter_metadata={"schemaVersion": 1, "native": {}},
        filled=cum_quantity,
        avg_fill_price=avg_price,
        last_fill_price=last_price,
        last_fill_quantity=last_quantity,
        commission=commission,
        realized_pnl=realized_pnl,
        unrealized_pnl=unrealized_pnl,
        event_time=event_time or datetime.now(timezone.utc),
        message=message,
    )


def _cancel_market_depth(client: Any, ticker: Any, contract: Any) -> None:
    cancel = getattr(client, "cancelMktDepth", None)
    if not callable(cancel):
        return

    req_id = getattr(ticker, "reqId", None)
    variants: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    
    # ib_insync library expects contract object as primary parameter
    # Priority order: contract > ticker.contract > ticker object > req_id
    if contract is not None:
        variants.append(((contract,), {}))
        variants.append(((contract, True), {}))
        variants.append(((contract, False), {}))
    
    if ticker is not None and hasattr(ticker, "contract"):
        ticker_contract = getattr(ticker, "contract")
        if ticker_contract is not None:
            variants.append(((ticker_contract,), {}))
            variants.append(((ticker_contract, True), {}))
            variants.append(((ticker_contract, False), {}))
    
    if ticker is not None:
        variants.append(((ticker,), {}))
        variants.append(((ticker, True), {}))
        variants.append(((ticker, False), {}))
    
    # Fallback to req_id for direct IB API compatibility
    if req_id is not None:
        variants.append(((req_id,), {}))

    if not variants:
        LOGGER.debug("No handle available for market depth cancellation")
        return

    try:
        success = _call_with_variants(cancel, variants)
    except Exception as exc:  # pragma: no cover - defensive logging
        LOGGER.debug(
            "Unable to cancel market depth stream cleanly",
            extra={
                "req_id": req_id,
                "contract": getattr(contract, "conId", None),
                "error": str(exc),
            },
        )
        return

    LOGGER.debug(
        "Market depth cancellation attempted",
        extra={
            "req_id": req_id,
            "contract": getattr(contract, "conId", None),
            "success": success,
        },
    )


def _cancel_tick_by_tick(client: Any, ticker: Any, contract: Any, tick_type: str) -> None:
    cancel = getattr(client, "cancelTickByTickData", None)
    if not callable(cancel):
        return

    req_id = getattr(ticker, "reqId", None)
    variants: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    if contract is not None:
        variants.append(((contract,), {"tickType": tick_type}))
        variants.append(((contract,), {}))
    if ticker is not None:
        variants.append(((ticker,), {}))
        variants.append(((ticker,), {"tickType": tick_type}))
    if req_id is not None:
        variants.append(((req_id,), {}))
        variants.append(((req_id,), {"tickType": tick_type}))

    if not variants:
        LOGGER.debug(
            "No handle available for tick-by-tick cancellation",
            extra={"tick_type": tick_type},
        )
        return

    try:
        success = _call_with_variants(cancel, variants)
    except Exception as exc:  # pragma: no cover - defensive logging
        LOGGER.debug(
            "Unable to cancel tick-by-tick stream cleanly",
            extra={
                "req_id": req_id,
                "contract": getattr(contract, "conId", None),
                "tick_type": tick_type,
                "error": str(exc),
            },
        )
        return

    LOGGER.debug(
        "Tick-by-tick cancellation attempted",
        extra={
            "req_id": req_id,
            "contract": getattr(contract, "conId", None),
            "tick_type": tick_type,
            "success": success,
        },
    )


def _iter_unique_candidates(*candidates: Any) -> Iterable[Any]:
    seen: set[Any] = set()
    for candidate in candidates:
        if candidate is None:
            continue
        if isinstance(candidate, (str, bytes, int)):
            marker: Any = (type(candidate), candidate)
        else:
            marker = id(candidate)
        if marker in seen:
            continue
        seen.add(marker)
        yield candidate


def _call_with_variants(
    func: Callable[..., Any],
    variants: list[tuple[tuple[Any, ...], dict[str, Any]]],
) -> bool:
    attempted: set[tuple[tuple[Any, ...], tuple[tuple[str, Any], ...]]] = set()
    for args, kwargs in variants:
        key = (
            tuple(_hashable_marker(arg) for arg in args),
            tuple(sorted((name, _hashable_marker(value)) for name, value in kwargs.items())),
        )
        if key in attempted:
            continue
        attempted.add(key)
        try:
            func(*args, **kwargs)
        except TypeError:
            continue
        return True
    return False


def _hashable_marker(value: Any) -> Any:
    try:
        hash(value)
    except TypeError:
        return id(value)
    else:
        return value


def _run_ib_call_in_executor(
    func: Callable[[IB], T], ib: IB, client: "IBAsyncClient"
) -> T:
    loop = getattr(_EXECUTOR_THREAD_STATE, "loop", None)
    if loop is None or loop.is_closed():
        loop = asyncio.new_event_loop()
        _EXECUTOR_THREAD_STATE.loop = loop
        client._executor_loop = loop
    asyncio.set_event_loop(loop)
    try:
        return func(ib)
    finally:
        asyncio.set_event_loop(None)


def _shutdown_executor_loop(client: "IBAsyncClient") -> None:
    loop = getattr(_EXECUTOR_THREAD_STATE, "loop", None)
    if loop is None:
        loop = client._executor_loop
    if loop is None:
        return
    if loop.is_closed():
        _EXECUTOR_THREAD_STATE.loop = None
        if client._executor_loop is loop:
            client._executor_loop = None
        return
    try:
        asyncio.set_event_loop(loop)
        if sys.version_info >= (3, 7):
            loop.run_until_complete(loop.shutdown_asyncgens())
    except RuntimeError:
        pass
    finally:
        asyncio.set_event_loop(None)
        loop.close()
    _EXECUTOR_THREAD_STATE.loop = None
    if client._executor_loop is loop:
        client._executor_loop = None


def _safe_get(obj: Any, attr: str) -> Any:
    if obj is None:
        return None
    if attr == "commission":
        # IB API 3.1 deprecates reading CommissionReport.commission.
        # A reported zero is authoritative, even for a mixed-version payload.
        amount = obj.get("commissionAndFees") if isinstance(obj, Mapping) else getattr(obj, "commissionAndFees", None)
        if amount is not None:
            return amount
    if isinstance(obj, Mapping):
        return obj.get(attr)
    return getattr(obj, attr, None)


def _get_pnl_value(obj: Any, base_name: str) -> Any:
    """Retrieve PnL value from various IB field variants.

    IB sometimes reports PnL metrics using different field names depending on
    context and asset class. In addition to the canonical
    `realizedPNL`/`unrealizedPNL` (or mixed-case `PnL`), certain commission
    reports expose `mktRealizedPNL` and `mktUnrealizedPNL`.

    This helper normalizes access across these variants.
    """
    if obj is None:
        return None
    # Canonical key variants like realizedPNL / realizedPnL
    for suffix in ("PNL", "PnL"):
        value = _safe_get(obj, f"{base_name}{suffix}")
        if value is not None:
            return value
    # Market-to-market variants: mktRealizedPNL / mktUnrealizedPNL
    capitalized = base_name[:1].upper() + base_name[1:]
    for suffix in ("PNL", "PnL"):
        value = _safe_get(obj, f"mkt{capitalized}{suffix}")
        if value is not None:
            return value
    return None


def _optional_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(result):
        return None
    return result


def _optional_price(value: Any) -> float | None:
    result = _optional_float(value)
    if result is None:
        return None
    if not math.isfinite(result):
        return None
    if result < 0:
        return None
    return result


def _optional_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _require_contract(contract: Any) -> Any:
    if contract is None:
        raise IBMarketDataError("Contract must not be None")
    return contract


_IB_TIMESTAMP_ZONE = ZoneInfo("America/New_York")


def _localize_ib_datetime(value: datetime) -> datetime:
    if value.tzinfo is None:
        value = value.replace(tzinfo=_IB_TIMESTAMP_ZONE)
    return value.astimezone(timezone.utc)


def _parse_ib_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        return _localize_ib_datetime(value)
    if isinstance(value, date):
        return _localize_ib_datetime(datetime(value.year, value.month, value.day))
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value), tz=timezone.utc)

    text = str(value)
    for fmt in ("%Y%m%d %H:%M:%S", "%Y%m%d", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            dt = datetime.strptime(text, fmt)
            return _localize_ib_datetime(dt)
        except ValueError:
            continue
    return datetime.now(timezone.utc)


def _option_greeks_to_dict(value: Any) -> dict[str, Any] | None:
    if value is None:
        return None
    payload = {
        "impliedVol": _optional_float(getattr(value, "impliedVol", None)),
        "delta": _optional_float(getattr(value, "delta", None)),
        "gamma": _optional_float(getattr(value, "gamma", None)),
        "vega": _optional_float(getattr(value, "vega", None)),
        "theta": _optional_float(getattr(value, "theta", None)),
        "optPrice": _optional_price(getattr(value, "optPrice", None)),
        "pvDividend": _optional_float(getattr(value, "pvDividend", None)),
        "undPrice": _optional_price(getattr(value, "undPrice", None)),
    }
    if any(item is not None for item in payload.values()):
        return payload
    return None


def _ticker_to_snapshot(
    ticker: Any,
    *,
    contract: Any | None = None,
) -> dict[str, Any]:
    active_contract = getattr(ticker, "contract", None) or contract
    timestamp = getattr(ticker, "time", None)
    return {
        "contract": _contract_to_dict(active_contract),
        "timestamp": _parse_ib_datetime(timestamp).isoformat() if timestamp is not None else None,
        "bid": _optional_price(getattr(ticker, "bid", None)),
        "ask": _optional_price(getattr(ticker, "ask", None)),
        "last": _optional_price(getattr(ticker, "last", None)),
        "close": _optional_price(getattr(ticker, "close", None)),
        "open": _optional_price(getattr(ticker, "open", None)),
        "high": _optional_price(getattr(ticker, "high", None)),
        "low": _optional_price(getattr(ticker, "low", None)),
        "midpoint": _optional_price(getattr(ticker, "midpoint", lambda: None)()),
        "bidSize": _optional_float(getattr(ticker, "bidSize", None)),
        "askSize": _optional_float(getattr(ticker, "askSize", None)),
        "lastSize": _optional_float(getattr(ticker, "lastSize", None)),
        "volume": _optional_float(getattr(ticker, "volume", None)),
        "callOpenInterest": _optional_float(getattr(ticker, "callOpenInterest", None)),
        "putOpenInterest": _optional_float(getattr(ticker, "putOpenInterest", None)),
        "histVolatility": _optional_float(getattr(ticker, "histVolatility", None)),
        "impliedVolatility": _optional_float(getattr(ticker, "impliedVolatility", None)),
        "markPrice": _optional_price(getattr(ticker, "marketPrice", lambda: None)()),
        "modelGreeks": _option_greeks_to_dict(getattr(ticker, "modelGreeks", None)),
        "bidGreeks": _option_greeks_to_dict(getattr(ticker, "bidGreeks", None)),
        "askGreeks": _option_greeks_to_dict(getattr(ticker, "askGreeks", None)),
        "lastGreeks": _option_greeks_to_dict(getattr(ticker, "lastGreeks", None)),
        "fundamentalRatios": _fundamental_ratios_to_dict(
            getattr(ticker, "fundamentalRatios", None)
        ),
    }


def _fundamental_ratios_to_dict(value: Any) -> dict[str, Any] | None:
    if value is None:
        return None
    raw = value if isinstance(value, Mapping) else getattr(value, "__dict__", None)
    if not isinstance(raw, Mapping):
        return None
    payload = {
        str(key): parsed
        for key, item in raw.items()
        if (parsed := _optional_float(item)) is not None
    }
    return payload or None


def _snapshot_has_market_data(snapshot: Mapping[str, Any]) -> bool:
    direct_fields = (
        snapshot.get("bid"),
        snapshot.get("ask"),
        snapshot.get("last"),
        snapshot.get("close"),
        snapshot.get("volume"),
        snapshot.get("callOpenInterest"),
        snapshot.get("putOpenInterest"),
        snapshot.get("impliedVolatility"),
    )
    if any(value is not None for value in direct_fields):
        return True
    for key in ("modelGreeks", "bidGreeks", "askGreeks", "lastGreeks"):
        payload = snapshot.get(key)
        if isinstance(payload, Mapping) and any(item is not None for item in payload.values()):
            return True
    return False


def _contract_details_to_dict(item: Any) -> dict[str, Any]:
    contract = getattr(item, "contract", None) or getattr(item, "summary", None)
    result = {
        "contract": _contract_to_dict(contract),
        "marketName": _safe_get(item, "marketName"),
        "longName": _safe_get(item, "longName"),
        "minTick": _optional_float(_safe_get(item, "minTick")),
        "orderTypes": _safe_get(item, "orderTypes"),
        "validExchanges": _safe_get(item, "validExchanges"),
        "priceMagnifier": _optional_int(_safe_get(item, "priceMagnifier")),
        "underConId": _optional_int(_safe_get(item, "underConId")),
        "tradingHours": _safe_get(item, "tradingHours"),
        "liquidHours": _safe_get(item, "liquidHours"),
        "timeZoneId": _safe_get(item, "timeZoneId"),
        "industry": _safe_get(item, "industry"),
        "category": _safe_get(item, "category"),
        "subcategory": _safe_get(item, "subcategory"),
        "minSize": _optional_float(_safe_get(item, "minSize")),
        "sizeIncrement": _optional_float(_safe_get(item, "sizeIncrement")),
        "suggestedSizeIncrement": _optional_float(_safe_get(item, "suggestedSizeIncrement")),
        "contractMonth": _safe_get(item, "contractMonth"),
        "realExpirationDate": _safe_get(item, "realExpirationDate"),
    }
    return {key: value for key, value in result.items() if value not in (None, "", [], {})}


def _option_parameter_to_dict(item: Any) -> dict[str, Any]:
    expirations = sorted(str(value) for value in list(getattr(item, "expirations", []) or []) if value)
    strikes: list[float] = []
    for value in list(getattr(item, "strikes", []) or []):
        parsed = _optional_float(value)
        if parsed is not None:
            strikes.append(parsed)
    return {
        "exchange": _safe_get(item, "exchange"),
        "underlyingConId": _optional_int(_safe_get(item, "underlyingConId")),
        "tradingClass": _safe_get(item, "tradingClass"),
        "multiplier": _safe_get(item, "multiplier"),
        "expirations": expirations,
        "strikes": sorted(set(strikes)),
    }


def _contract_to_dict(contract: Any) -> dict[str, Any]:
    if contract is None:
        return {}
    fields = [
        "conId",
        "symbol",
        "secType",
        "currency",
        "multiplier",
        "exchange",
        "primaryExchange",
        "localSymbol",
        "tradingClass",
        "lastTradeDateOrContractMonth",
    ]
    result: dict[str, Any] = {}
    for field in fields:
        value = getattr(contract, field, None)
        if value not in (None, ""):
            result[field] = value
    return result


def _order_to_dict(order: Any) -> dict[str, Any]:
    if order is None:
        return {}
    fields = [
        "orderId",
        "parentId",
        "ocaGroup",
        "orderRef",
        "clientId",
        "permId",
        "action",
        "openClose",
        "orderType",
        "totalQuantity",
        "lmtPrice",
        "auxPrice",
        "tif",
        "outsideRth",
        "includeEarly",
        "conditionsIncludeEarly",
        "account",
    ]
    result: dict[str, Any] = {}
    for field in fields:
        value = getattr(order, field, None)
        if value not in (None, ""):
            result[field] = value
    return result


def _order_status_to_dict(status: Any) -> dict[str, Any]:
    if status is None:
        return {}
    fields = [
        "status",
        "filled",
        "remaining",
        "avgFillPrice",
        "lastFillPrice",
        "permId",
        "parentId",
        "clientId",
        "whyHeld",
        "warningText",
    ]
    result: dict[str, Any] = {}
    for field in fields:
        value = getattr(status, field, None)
        if value not in (None, ""):
            result[field] = value
    return result


def _commission_report_to_dict(report: Any) -> dict[str, Any]:
    if report is None:
        return {}
    fields = [
        "execId",
        "commission",
        "currency",
        "realizedPNL",
        "unrealizedPNL",
        # Include market-to-market variants to surface details used by downstream
        "mktRealizedPNL",
        "mktUnrealizedPNL",
        "yield",
        "yieldRedemptionDate",
    ]
    result: dict[str, Any] = {}
    for field in fields:
        attr = field
        if field == "yield":
            attr = "yield_"
        value = _safe_get(report, attr)
        if value not in (None, ""):
            result[field] = value
    return result


def _execution_to_dict(execution: Any) -> dict[str, Any]:
    if execution is None:
        return {}
    fields = [
        "execId",
        "acctNumber",
        "orderId",
        "price",
        "shares",
        "cumQty",
        "avgPrice",
        "permId",
        "clientId",
        "time",
        "side",
        "exchange",
        # Optional native fields only. Venue, liquidity and time are not auction indicators.
        "auctionType",
        "auctionSource",
        "lastLiquidity",
    ]
    result: dict[str, Any] = {}
    for field in fields:
        value = _safe_get(execution, field)
        if value not in (None, ""):
            if field == "time" and isinstance(value, datetime) and value.utcoffset() is None:
                # Keep ambiguous time unzoned. Generic transport normalises naive datetimes to UTC.
                value = value.isoformat()
            result[field] = value
    return result


def _queue_offer(queue: "asyncio.Queue[T]", item: T) -> None:
    try:
        queue.put_nowait(item)
    except asyncio.QueueFull:
        try:
            queue.get_nowait()
        except asyncio.QueueEmpty:
            pass
        try:
            queue.put_nowait(item)
        except asyncio.QueueFull:  # pragma: no cover - defensive
            pass


def _optional_bool(value: Any) -> bool | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in {"", "none", "null"}:
            return None
        if lowered in {"true", "t", "yes", "y", "1"}:
            return True
        if lowered in {"false", "f", "no", "n", "0"}:
            return False
    return bool(value)


def _build_historical_bar(bar: Any) -> HistoricalBar:
    timestamp = getattr(bar, "date", None)
    if timestamp in (None, ""):
        timestamp = getattr(bar, "time", None)
    if timestamp in (None, ""):
        timestamp = datetime.now(timezone.utc)
    return HistoricalBar(
        time=_parse_ib_datetime(timestamp),
        open=float(getattr(bar, "open", 0.0) or 0.0),
        high=float(getattr(bar, "high", 0.0) or 0.0),
        low=float(getattr(bar, "low", 0.0) or 0.0),
        close=float(getattr(bar, "close", 0.0) or 0.0),
        volume=float(getattr(bar, "volume", 0.0) or 0.0),
        wap=_optional_float(getattr(bar, "wap", None)),
        count=_optional_int(getattr(bar, "barCount", None)),
    )


def _bar_size_delta(bar_size: str | None) -> timedelta | None:
    if not bar_size:
        return None
    parts = str(bar_size).strip().lower().split()
    if not parts:
        return None
    try:
        amount = int(float(parts[0]))
    except (TypeError, ValueError):
        return None
    if amount <= 0:
        return None
    unit = parts[1] if len(parts) > 1 else ""
    if unit.startswith("sec"):
        return timedelta(seconds=amount)
    if unit.startswith("min"):
        return timedelta(minutes=amount)
    if unit.startswith("hour"):
        return timedelta(hours=amount)
    if unit.startswith("day"):
        return timedelta(days=amount)
    if unit.startswith("week"):
        return timedelta(weeks=amount)
    return None


def _historical_bar_is_closed(
    bar: HistoricalBar,
    bar_size: str | None,
    *,
    now: datetime | None = None,
) -> bool:
    delta = _bar_size_delta(bar_size)
    if delta is None:
        return True
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    else:
        current = current.astimezone(timezone.utc)
    timestamp = bar.time
    if timestamp.tzinfo is None:
        timestamp = timestamp.replace(tzinfo=timezone.utc)
    else:
        timestamp = timestamp.astimezone(timezone.utc)
    return timestamp + delta <= current


def _normalise_utc_datetime(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _historical_stream_allows_open_updates(bar_size: str | None) -> bool:
    delta = _bar_size_delta(bar_size)
    if delta is None:
        return False
    return delta < timedelta(seconds=60)


def _latest_closed_historical_bar(
    bars: Any,
    bar_size: str | None,
    *,
    now: datetime | None = None,
) -> Any | None:
    for raw_bar in reversed(list(bars)):
        try:
            bar = _build_historical_bar(raw_bar)
        except Exception:  # pragma: no cover - defensive
            continue
        if _historical_bar_is_closed(bar, bar_size, now=now):
            return raw_bar
    return None


def _build_dom_snapshot(
    ticker: Any, exchanges: tuple[dict[str, Any], ...] | None = None
) -> DOMSnapshot:
    bids = tuple(
        DOMLevel(
            price=float(getattr(level, "price", 0.0) or 0.0),
            size=float(getattr(level, "size", 0.0) or 0.0),
            market_maker=getattr(level, "marketMaker", None),
            position=int(getattr(level, "position", 0) or 0),
        )
        for level in getattr(ticker, "domBids", [])
    )
    asks = tuple(
        DOMLevel(
            price=float(getattr(level, "price", 0.0) or 0.0),
            size=float(getattr(level, "size", 0.0) or 0.0),
            market_maker=getattr(level, "marketMaker", None),
            position=int(getattr(level, "position", 0) or 0),
        )
        for level in getattr(ticker, "domAsks", [])
    )
    return DOMSnapshot(
        bids=bids,
        asks=asks,
        timestamp=datetime.now(timezone.utc),
        exchanges=tuple(exchanges or ()),
    )


def _resolve_reference_ticker(ib: Any, contract: Any, fallback: Any) -> Any:
    ticker_func = getattr(ib, "ticker", None)
    if callable(ticker_func):
        try:
            reference = ticker_func(contract)
        except Exception:  # pragma: no cover - defensive
            LOGGER.debug("Failed to resolve ticker() reference", exc_info=True)
        else:
            if reference is not None:
                return reference
    return fallback


def _iter_tickers(container: Any) -> tuple[Any, ...]:
    if container is None:
        return ()
    if isinstance(container, tuple):
        return container
    if isinstance(container, list):
        return tuple(container)
    if isinstance(container, set):
        return tuple(container)
    return (container,)


def _tickers_match(left: Any, right: Any) -> bool:
    if left is right:
        return True
    left_contract = getattr(left, "contract", None)
    right_contract = getattr(right, "contract", None)
    if left_contract is right_contract and left_contract is not None:
        return True
    left_id = _optional_int(getattr(left_contract, "conId", None))
    right_id = _optional_int(getattr(right_contract, "conId", None))
    if left_id is not None and right_id is not None and left_id == right_id:
        return True
    left_symbol = getattr(left_contract, "symbol", None)
    right_symbol = getattr(right_contract, "symbol", None)
    left_sec_type = getattr(left_contract, "secType", None)
    right_sec_type = getattr(right_contract, "secType", None)
    left_exchange = getattr(left_contract, "exchange", None)
    right_exchange = getattr(right_contract, "exchange", None)
    if left_symbol and right_symbol and left_symbol == right_symbol:
        if not left_sec_type or not right_sec_type or left_sec_type == right_sec_type:
            if not left_exchange or not right_exchange or left_exchange == right_exchange:
                return True
    return False


def _build_depth_exchanges(raw: Any, contract: Any) -> tuple[dict[str, Any], ...]:
    result: list[dict[str, Any]] = []
    iterable = raw if isinstance(raw, (list, tuple)) else list(raw or [])
    for entry in iterable:
        payload: dict[str, Any] = {}
        for attr in (
            "exchange",
            "secType",
            "listingExchange",
            "description",
            "dataType",
        ):
            value = getattr(entry, attr, None)
            if value not in (None, ""):
                payload[attr] = value
        agg_group = _optional_int(getattr(entry, "aggGroup", None))
        if agg_group is not None:
            payload["aggGroup"] = agg_group
        if not payload:
            continue
        result.append(payload)
    if not result:
        return tuple()
    contract_exchange = getattr(contract, "exchange", None)
    if contract_exchange:
        filtered = [item for item in result if item.get("exchange") in (contract_exchange, None)]
        if filtered:
            result = filtered
    return tuple(result)


def _build_realtime_price(ticker: Any) -> RealTimePrice:
    contract = getattr(ticker, "contract", None)
    symbol = getattr(contract, "symbol", None) if contract else None
    price = RealTimePrice(
        symbol=symbol or "",
        bid=_optional_price(getattr(ticker, "bid", None)),
        ask=_optional_price(getattr(ticker, "ask", None)),
        last=_optional_price(getattr(ticker, "last", None)),
        last_size=_optional_price(getattr(ticker, "lastSize", None)),
        close=_optional_price(getattr(ticker, "close", None)),
        timestamp=datetime.now(timezone.utc),
        bid_size=_optional_price(getattr(ticker, "bidSize", None)),
        ask_size=_optional_price(getattr(ticker, "askSize", None)),
        open=_optional_price(getattr(ticker, "open", None)),
        high=_optional_price(getattr(ticker, "high", None)),
        low=_optional_price(getattr(ticker, "low", None)),
        volume=_optional_price(getattr(ticker, "volume", None)),
    )
    if getattr(contract, "secType", None) == "STK":
        feed = getattr(ticker, "marketDataType", None)
        price.live_quote = feed == 1 if feed in (1, 2, 3, 4) else None
    return price


def _build_tick_by_tick(
    tick: Any,
) -> TickByTickBidAsk | TickByTickLast | TickByTickMidPoint | None:
    timestamp = _native_tick_time(getattr(tick, "time", None))
    if timestamp is None:
        return None
    if hasattr(tick, "bidPrice") and hasattr(tick, "askPrice"):
        attrib = getattr(tick, "tickAttribBidAsk", None)
        return TickByTickBidAsk(
            time=timestamp,
            bid_price=float(getattr(tick, "bidPrice", 0.0) or 0.0),
            ask_price=float(getattr(tick, "askPrice", 0.0) or 0.0),
            bid_size=float(getattr(tick, "bidSize", 0.0) or 0.0),
            ask_size=float(getattr(tick, "askSize", 0.0) or 0.0),
            bid_past_low=_optional_bool(getattr(attrib, "bidPastLow", None)),
            ask_past_high=_optional_bool(getattr(attrib, "askPastHigh", None)),
        )
    if hasattr(tick, "midPoint"):
        return TickByTickMidPoint(
            time=timestamp,
            mid_price=float(getattr(tick, "midPoint", 0.0) or 0.0),
        )
    if hasattr(tick, "price"):
        attrib = getattr(tick, "tickAttribLast", None)
        return TickByTickLast(
            time=timestamp,
            price=float(getattr(tick, "price", 0.0) or 0.0),
            size=float(getattr(tick, "size", 0.0) or 0.0),
            exchange=getattr(tick, "exchange", None),
            special_conditions=getattr(tick, "specialConditions", None),
            past_limit=_optional_bool(getattr(attrib, "pastLimit", None)),
            unreported=_optional_bool(getattr(attrib, "unreported", None)),
        )
    return None


def _native_tick_time(value: Any) -> datetime | None:
    # A trade's source clock must come from the provider.
    try:
        if isinstance(value, datetime):
            timestamp = value
        elif isinstance(value, (int, float)) and not isinstance(value, bool):
            timestamp = datetime.fromtimestamp(value, tz=timezone.utc)
        elif isinstance(value, str):
            timestamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
        else:
            return None
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            return None
    except (ValueError, TypeError, OverflowError, OSError):
        return None
    return timestamp


def _build_historical_tick(
    tick: Any,
) -> HistoricalTickBidAsk | HistoricalTickLast | None:
    timestamp = _native_tick_time(getattr(tick, "time", None))
    if timestamp is None:
        return None
    if hasattr(tick, "priceBid") and hasattr(tick, "priceAsk"):
        attrib = getattr(tick, "tickAttribBidAsk", None)
        return HistoricalTickBidAsk(
            time=timestamp,
            bid_price=float(getattr(tick, "priceBid", 0.0) or 0.0),
            ask_price=float(getattr(tick, "priceAsk", 0.0) or 0.0),
            bid_size=float(getattr(tick, "sizeBid", 0.0) or 0.0),
            ask_size=float(getattr(tick, "sizeAsk", 0.0) or 0.0),
            bid_past_low=_optional_bool(getattr(attrib, "bidPastLow", None)),
            ask_past_high=_optional_bool(getattr(attrib, "askPastHigh", None)),
        )
    if hasattr(tick, "price"):
        attrib = getattr(tick, "tickAttribLast", None)
        return HistoricalTickLast(
            time=timestamp,
            price=float(getattr(tick, "price", 0.0) or 0.0),
            size=float(getattr(tick, "size", 0.0) or 0.0),
            exchange=getattr(tick, "exchange", None),
            special_conditions=getattr(tick, "specialConditions", None),
            past_limit=_optional_bool(getattr(attrib, "pastLimit", None)),
            unreported=_optional_bool(getattr(attrib, "unreported", None)),
        )
    return None


_SCANNER_SUBSCRIPTION_KEYS = {
    "numberOfRows", "instrument", "locationCode", "scanCode", "abovePrice",
    "belowPrice", "aboveVolume", "marketCapAbove", "marketCapBelow",
    "moodyRatingAbove", "moodyRatingBelow", "spRatingAbove", "spRatingBelow",
    "maturityDateAbove", "maturityDateBelow", "couponRateAbove", "couponRateBelow",
    "excludeConvertible", "averageOptionVolumeAbove", "scannerSettingPairs",
    "stockTypeFilter",
}


def _format_ib_content_datetime(value: datetime) -> str:
    normalized = value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    # The news cursor has second precision. Keep the last fractional
    # second in the response so the caller can apply its exact cutoff.
    if normalized.microsecond:
        normalized += timedelta(seconds=1)
    return normalized.strftime("%Y-%m-%d %H:%M:%S")


def _parse_ib_content_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc) if value.tzinfo else value.replace(tzinfo=timezone.utc)
    token = str(value or "").strip()
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y%m%d  %H:%M:%S"):
        try:
            return datetime.strptime(token, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    raise IBScreenerError(
        "IB historical news returned an invalid timestamp",
        code="screener_news_payload_invalid",
    )


def _project_ib_content_error(exc: Exception, *, operation: str) -> IBScreenerError:
    code = _optional_int(
        getattr(exc, "errorCode", None)
        or getattr(exc, "code", None)
        or getattr(exc, "error_code", None)
    )
    message = str(exc)
    lowered = message.lower()
    if operation == "news_providers" and code == _COMPETING_LIVE_SESSION_ERROR_CODE:
        stable_code = "screener_market_data_competing_session"
    elif code == 10358 or ("fundamental" in lowered and "not allowed" in lowered):
        stable_code = "screener_fundamental_permission_denied"
    elif "news" in lowered and ("not allowed" in lowered or "permission" in lowered):
        stable_code = "screener_news_permission_denied"
    else:
        stable_code = f"screener_{operation}_failed"
    return IBScreenerError(
        message or f"IB {operation} failed",
        code=stable_code,
        details={"nativeCode": code, "operation": operation},
    )


def _event_add(event: Any, callback: Callable[..., None]) -> None:
    if event is None:
        return
    try:
        event += callback
    except Exception as exc:
        raise IBScreenerError(
            "IB scanner event subscription failed",
            code="screener_stream_event_binding_failed",
        ) from exc


def _event_remove(event: Any, callback: Callable[..., None]) -> None:
    if event is None:
        return
    with suppress(Exception):
        event -= callback


def _map_scanner_error(code: int | None, message: str, *, closing: bool) -> IBScreenerError | None:
    lowered = message.lower()
    if code in {2104, 2106, 2107, 2108, 2158} or any(
        marker in lowered
        for marker in (
            "connection is ok",
            "farm is connecting",
            "inactive but should be available",
        )
    ):
        return None
    if code == _SCREENER_SECONDARY_ERROR_CODE:
        return None
    if code == 162 and (closing or "subscription cancelled" in lowered):
        return None
    stable_code = "screener_scanner_request_failed"
    if code == _SCREENER_SUBSCRIPTION_LIMIT_ERROR_CODE:
        stable_code = "screener_scanner_subscription_limit"
    elif code == 162:
        stable_code = "screener_scanner_code_disabled"
    elif code == _SCREENER_PERMISSION_ERROR_CODE:
        stable_code = "screener_scanner_filter_not_allowed"
    elif code == _COMPETING_LIVE_SESSION_ERROR_CODE:
        stable_code = "screener_market_data_competing_session"
    return IBScreenerError(
        message or "IB scanner request failed",
        code=stable_code,
        details={"nativeCode": code, "operation": "scanner_subscription"},
    )


def _scanner_request_from_legacy(
    payload: Mapping[str, Any],
    tag_filters: Iterable[Mapping[str, Any]] | None,
) -> ScreenerDiscoveryRequest:
    filters = payload.get("filters") or payload.get("tag_filters") or payload.get("tagFilters")
    if filters is None:
        filters = tag_filters
    parameters: dict[str, Any] = {}
    for entry in filters or ():
        if not isinstance(entry, Mapping):
            continue
        key = str(entry.get("tag") or entry.get("name") or "").strip()
        if not key:
            continue
        parameters[key] = entry.get("value") if "value" in entry else entry.get("tagValue")
    return ScreenerDiscoveryRequest(
        source_key=str(payload.get("scanCode") or payload.get("scan_code") or ""),
        instrument=str(payload.get("instrument") or ""),
        location_code=str(payload.get("locationCode") or payload.get("location_code") or ""),
        max_rows=int(payload.get("numberOfRows") or payload.get("number_of_rows") or 50),
        parameters=parameters,
    )


def _scanner_snapshot(source_key: str, entries: Iterable[Any], *, req_id: int | None) -> ScreenerSnapshot:
    rows: list[ScreenerSymbolRow] = []
    for entry in entries:
        payload = _scanner_data_to_dict(entry)
        symbol = str(payload.get("symbol") or "").strip()
        if not symbol:
            continue
        rows.append(
            ScreenerSymbolRow(
                rank=int(payload.get("rank") or 0),
                symbol=symbol,
                contract_id=_optional_int(payload.get("conId")),
                sec_type=payload.get("secType"),
                exchange=payload.get("exchange"),
                primary_exchange=payload.get("primaryExchange"),
                currency=payload.get("currency"),
                local_symbol=payload.get("localSymbol"),
                trading_class=payload.get("tradingClass"),
                native_fields=dict(payload.get("nativeFields") or {}),
            )
        )
    return ScreenerSnapshot(
        source_key=source_key,
        rows=tuple(rows),
        received_at=datetime.now(timezone.utc),
        native_request_id=req_id,
    )


def _screener_row_to_legacy_payload(row: ScreenerSymbolRow) -> dict[str, Any]:
    return {
        "rank": row.rank, "symbol": row.symbol, "conId": row.contract_id,
        "secType": row.sec_type, "exchange": row.exchange,
        "primaryExchange": row.primary_exchange, "currency": row.currency,
        "localSymbol": row.local_symbol, "tradingClass": row.trading_class,
        "nativeFields": row.native_fields,
    }


def _build_scanner_subscription(
    payload: Mapping[str, Any],
    tag_filters: Iterable[Mapping[str, Any]] | None = None,
) -> tuple[Any, list[Any]]:
    if ScannerSubscription is None:
        subscription: Any = {}
    else:
        subscription = ScannerSubscription()

    key_map = {
        "scan_code": "scanCode",
        "scanCode": "scanCode",
        "location_code": "locationCode",
        "locationCode": "locationCode",
        "number_of_rows": "numberOfRows",
        "numberOfRows": "numberOfRows",
        "instrument": "instrument",
    }

    for raw_key, value in payload.items():
        if raw_key in {"filters", "tag_filters", "tagFilters"}:
            continue
        key = key_map.get(raw_key, raw_key)
        if key not in _SCANNER_SUBSCRIPTION_KEYS:
            raise IBScreenerError(
                f"Unknown IB scanner subscription field `{raw_key}`",
                code="screener_scanner_parameter_invalid",
                details={"field": str(raw_key)},
            )
        value = _validated_scanner_subscription_value(key, value)
        if isinstance(subscription, dict):
            subscription[key] = value
            continue
        try:
            setattr(subscription, key, value)
        except Exception:
            continue

    tags: list[Any] = []
    filters = payload.get("filters") or payload.get("tag_filters") or payload.get("tagFilters")
    if filters is None:
        filters = tag_filters
    if filters:
        for entry in filters:
            if not isinstance(entry, Mapping):
                continue
            tag = entry.get("tag") or entry.get("name")
            value = entry.get("value") if "value" in entry else entry.get("tagValue")
            if tag is None or value is None:
                continue
            if not isinstance(tag, str) or not tag.strip():
                raise IBScreenerError(
                    "IB scanner filter tag must be a non-empty string",
                    code="screener_scanner_parameter_invalid",
                    details={"field": "filters.tag"},
                )
            if isinstance(value, (Mapping, list, tuple, set)):
                raise IBScreenerError(
                    f"IB scanner filter `{tag}` requires a scalar value",
                    code="screener_scanner_parameter_invalid",
                    details={"field": str(tag)},
                )
            if TagValue is not None:
                try:
                    tags.append(TagValue(str(tag), str(value)))
                    continue
                except Exception:
                    pass
            tags.append({"tag": str(tag), "value": str(value)})

    return subscription, tags


def _validated_scanner_subscription_value(key: str, value: Any) -> Any:
    if key == "numberOfRows":
        if isinstance(value, bool):
            valid = False
        else:
            try:
                value = int(value)
            except (TypeError, ValueError):
                valid = False
            else:
                valid = 1 <= value <= 50
        if not valid:
            raise IBScreenerError(
                "IB scanner numberOfRows must be an integer between 1 and 50",
                code="screener_scanner_parameter_invalid",
                details={"field": key},
            )
        return value
    if key in {"scanCode", "instrument", "locationCode"}:
        if not isinstance(value, str) or not value.strip():
            raise IBScreenerError(
                f"IB scanner {key} must be a non-empty string",
                code="screener_scanner_parameter_invalid",
                details={"field": key},
            )
        return value.strip()
    raise IBScreenerError(
        f"Unknown IB scanner subscription field `{key}`",
        code="screener_scanner_parameter_invalid",
        details={"field": key},
    )


def _scanner_data_to_dict(entry: Any) -> dict[str, Any]:
    if isinstance(entry, Mapping):
        payload = dict(entry)
        payload["nativeFields"] = {
            **dict(payload.get("nativeFields") or {}),
            **{
                key: payload[key]
                for key in ("distance", "benchmark", "projection", "legsStr")
                if payload.get(key) not in (None, "")
            },
        }
        return payload
    payload: dict[str, Any] = {}
    rank = getattr(entry, "rank", None)
    if rank is not None:
        payload["rank"] = rank
    contract = getattr(entry, "contractDetails", None) or getattr(entry, "contract", None)
    if contract is not None:
        base_contract = getattr(contract, "contract", None) or contract
        raw_symbol = getattr(base_contract, "symbol", None)
        local_symbol = getattr(base_contract, "localSymbol", None)
        payload["symbol_raw"] = raw_symbol
        payload["localSymbol"] = local_symbol
        payload["symbol"] = local_symbol or raw_symbol
        payload["exchange"] = getattr(base_contract, "exchange", None)
        payload["primaryExchange"] = getattr(base_contract, "primaryExchange", None)
        payload["currency"] = getattr(base_contract, "currency", None)
        payload["secType"] = getattr(base_contract, "secType", None)
        payload["conId"] = getattr(base_contract, "conId", None)
        payload["tradingClass"] = getattr(base_contract, "tradingClass", None)
        if not payload.get("symbol"):
            try:
                LOGGER.warning(
                    "Scanner entry missing symbol | contractDetails=%s base_contract=%s",
                    contract,
                    base_contract,
                )
            except Exception:
                LOGGER.debug("Failed to log scanner contractDetails snapshot", exc_info=True)
    else:
        payload["symbol"] = getattr(entry, "symbol", None)
    payload["nativeFields"] = {
        key: value
        for key in ("distance", "benchmark", "projection", "legsStr")
        if (value := getattr(entry, key, None)) not in (None, "")
    }
    if hasattr(entry, "details") and not contract:
        payload["details"] = getattr(entry, "details", None)
    return payload


__all__ = [
    "IBAsyncClient",
    "AccountSummaryItem",
    "PositionItem",
]
