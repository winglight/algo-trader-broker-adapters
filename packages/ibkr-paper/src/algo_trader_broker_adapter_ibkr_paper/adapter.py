"""IBKR Paper adapter plugin.

This module is intentionally outside broker_runner core and imports the IB
wrapper only when the plugin entrypoint is selected.
"""

from __future__ import annotations

from ._version import VERSION

import asyncio
import copy
from dataclasses import asdict
from datetime import UTC, date, datetime
from typing import Any, AsyncIterator, Awaitable, Callable, Iterable, Mapping

from algo_trader_broker_sdk import (
    AccountSummaryItem,
    BrokerFundamentalReport,
    BrokerHistoricalNewsItem,
    BrokerHistoricalNewsRequest,
    BrokerNewsArticle,
    BrokerNewsArticleRequest,
    BrokerNewsProvider,
    BrokerAdapterManifest,
    BrokerCapabilities,
    BrokerCapabilityError,
    BrokerConnectionError,
    BrokerContractError,
    BrokerError,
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
    ScreenerDiscoveryRequest,
    ScreenerSnapshot,
    StockOrderRequest,
    TickByTickBidAsk,
    TickByTickLast,
    TickByTickMidPoint,
    TradeUpdate,
)


from .options_reads import IBOptionReads
from .options_orders import IBOptionOrders


def dom_not_supported() -> BrokerCapabilityError:
    return BrokerCapabilityError(
        "DOM strategies are deprecated and incompatible with broker runner v1",
        code="dom_not_supported",
    )


def options_trading_not_supported() -> BrokerCapabilityError:
    return BrokerCapabilityError(
        "Options trading is not supported by broker runner v1",
        code="options_trading_not_supported",
    )


def _map_ib_order_result(result: Any, *, open_close: str | None) -> OrderResult:
    native_status = str(result.status or "")
    status = (
        "PendingSubmit"
        if native_status in {"", "Inactive"}
        and float(result.filled or 0.0) == 0.0
        and not getattr(result, "rejection_reason", None)
        else native_status
    )
    return OrderResult(
        adapter_id="ibkr_paper",
        adapter_order_id=str(result.order_id),
        adapter_order_ref=(str(result.perm_id) if result.perm_id not in (None, "") else None),
        status=status,
        filled=float(result.filled or 0.0),
        remaining=float(result.remaining or 0.0),
        avg_fill_price=result.avg_fill_price,
        contract=dict(result.contract or {}),
        adapter_metadata={
            "schemaVersion": 1,
            "native": {"openClose": open_close or "", **(getattr(result, "native_early", None) or {})},
            "diagnostics": (
                {"initialNativeStatus": native_status}
                if status != native_status
                else {}
            ),
            "extensions": {},
        },
    )


def _ib_datetime_payload(value: Any) -> Any:
    if value is None:
        return value
    if isinstance(value, datetime):
        parsed = value
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        else:
            parsed = parsed.astimezone(UTC)
        return parsed.strftime("%Y%m%d-%H:%M:%S")
    if not isinstance(value, str):
        return value
    token = value.strip()
    if not token:
        return value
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
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    else:
        parsed = parsed.astimezone(UTC)
    return parsed.strftime("%Y%m%d-%H:%M:%S")


def _ib_market_kwargs(kwargs: Mapping[str, Any]) -> dict[str, Any]:
    normalized = dict(kwargs)
    for key in ("start_datetime", "end_datetime"):
        if key in normalized:
            normalized[key] = _ib_datetime_payload(normalized[key])
    return normalized


def _iter_exception_chain(exc: BaseException) -> Iterable[BaseException]:
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        yield current
        current = current.__cause__ or current.__context__


def _is_transient_ib_disconnect(exc: BaseException) -> bool:
    for item in _iter_exception_chain(exc):
        if isinstance(item, (asyncio.TimeoutError, ConnectionError)):
            return True
        name = type(item).__name__.lower()
        text = str(item).lower()
        if name in {"ibconnectionerror", "connecterror", "connecttimeout", "readtimeout"}:
            return True
        if any(
            token in text
            for token in (
                "lost connection",
                "unable to connect",
                "disconnected client",
                "not connected",
                "connection reset",
                "all connection attempts failed",
                "timed out",
            )
        ):
            return True
    return False


class IBKRPaperAdapter(IBOptionReads, IBOptionOrders):
    def configure_option_flex(self, settings: Mapping[str, Any]) -> None:
        """Set the local allowlist for retained historical documents."""
        accounts = settings.get("ib_flex_accounts") or ""
        self._flex_archive_accounts = (
            frozenset(item.strip() for item in accounts.split(",") if item.strip())
            if isinstance(accounts, str) else frozenset(accounts)
        )

    adapter_id = "ibkr_paper"

    def __init__(
        self,
        settings: Mapping[str, Any],
        *,
        client: Any | None = None,
        supervisor: Any | None = None,
    ) -> None:
        from .settings import native_account_is_exact
        self._option_environment = str(settings.get("ib_environment", "paper")).strip().lower()
        self._live_mnq_enabled = settings.get("ib_live_mnq_enabled") is True
        self._configured_account = _optional_str(settings.get("ib_account"))
        if self._option_environment not in {"paper", "live"}:
            raise BrokerContractError("ib_environment must be paper or live")
        if self._configured_account is not None and not native_account_is_exact(self._configured_account):
            raise BrokerContractError("IB configured account must be an exact native reference")
        self._init_option_reads()
        self.configure_option_flex(settings)
        if client is not None:
            self._settings = settings
            self._client = client
            self._supervisor = supervisor or _NoopSupervisor()
            self._qualification_timeout = _float(
                settings.get("ib_qualification_timeout")
                or settings.get("ib_contract_qualification_timeout"),
                8.0,
            )
            return

        from .client import IBAsyncClient
        from .settings import IBGatewaySettings
        from .supervisor import IBClientSupervisor

        ib_settings = IBGatewaySettings(
            environment=self._option_environment,
            host=str(settings.get("ib_gateway_host") or settings.get("ib_host") or "127.0.0.1"),
            port=_int(settings.get("ib_gateway_port") or settings.get("ib_port"), 4002),
            client_id=_int(settings.get("ib_client_id"), 40),
            connect_timeout=_float(settings.get("ib_connect_timeout"), 15.0),
            read_only=_bool(settings.get("ib_read_only"), False),
            account=_optional_str(settings.get("ib_account")),
            market_data_depth_rows=_int(settings.get("ib_market_data_depth_rows"), 10),
            market_data_queue_size=_int(settings.get("ib_market_data_queue_size"), 64),
            historical_timeout=_float(settings.get("ib_historical_timeout"), 300.0),
        )
        ib_settings.validate()
        self._settings = ib_settings
        self._client = IBAsyncClient(ib_settings)
        self._supervisor = IBClientSupervisor(lambda: self._client, name="broker-runner-ibkr-paper")
        self._qualification_timeout = _float(
            settings.get("ib_qualification_timeout")
            or settings.get("ib_contract_qualification_timeout"),
            8.0,
        )

    async def start(self) -> None:
        await self._supervisor.start()

    async def close(self) -> None:
        self._option_display_reads.close()
        if getattr(self, "_option_event_binding", None) is not None:
            self.set_option_event_handler(self._option_event_binding, None)
        await self._supervisor.stop()

    async def connect(self) -> None:
        await self._client.connect()

    async def disconnect(self, reason: str | None = None) -> None:
        self._option_display_reads.close()
        self._option_volume_connection.close()
        if getattr(self, "_option_event_binding", None) is not None:
            self.set_option_event_handler(self._option_event_binding, None)
        await self._client.disconnect(reason=reason)

    async def reconnect(self, *, reason: str | None = None) -> None:
        self._option_display_reads.close()
        self._option_volume_connection.close()
        await self._client.reconnect(reason=reason)

    async def ensure_connected(self) -> None:
        await self._client.ensure_connected()

    def _connection_is_healthy(self) -> bool:
        # A market/qualification timeout is not proof that the shared socket died.
        try:
            return self._client.connection_state_snapshot().get("connected") is True
        except Exception:
            return False

    async def _call_with_transient_reconnect(
        self,
        operation: str,
        call_factory: Callable[[], Awaitable[Any]],
        *,
        attempts: int = 2,
    ) -> Any:
        attempts = max(1, attempts)
        last_exc: BaseException | None = None
        for attempt in range(attempts):
            try:
                return await call_factory()
            except Exception as exc:
                last_exc = exc
                if not _is_transient_ib_disconnect(exc) or self._connection_is_healthy():
                    raise
                reason = f"{operation}_ib_disconnect"
                if attempt >= attempts - 1:
                    raise BrokerConnectionError(
                        f"IB connection unavailable during {operation}",
                        details={
                            "operation": operation,
                            "reconnect_reason": reason,
                            "error_type": type(exc).__name__,
                            "error": str(exc),
                        },
                    ) from exc
                try:
                    await asyncio.wait_for(self.reconnect(reason=reason), timeout=5.0)
                except (Exception, asyncio.CancelledError):
                    pass
                await asyncio.sleep(0.2 * (attempt + 1))
        if last_exc is not None:
            raise BrokerConnectionError(
                f"IB connection unavailable during {operation}",
                details={"operation": operation, "error": str(last_exc)},
            ) from last_exc
        raise BrokerConnectionError(
            f"IB connection unavailable during {operation}",
            details={"operation": operation},
        )

    def option_recovery_policy(self):
        from algo_trader_broker_sdk.options_backfill import OptionRecoveryPolicy
        return OptionRecoveryPolicy("CALLBACK_RECONCILIATION")

    def decode_option_identity(self, event):
        from .options_identity import pending_identity
        return pending_identity(event)

    def manifest(self) -> BrokerAdapterManifest:
        return BrokerAdapterManifest(
            adapter_id=self.adapter_id,
            provider_id="IBKR",
            display_name="IBKR Paper Adapter" if self._option_environment == "paper" else "IBKR Live Adapter",
            adapter_version=VERSION,
            protocol_version="1.1",
            environment=self._option_environment.upper(),
            entrypoint="algo_trader_broker_adapter_ibkr_paper:create_adapter",
            capabilities=self.capabilities(),
        )

    def capabilities(self) -> BrokerCapabilities:
        return BrokerCapabilities(
            default_time_in_force="DAY",
            adapter_name=self.adapter_id,
            environment=self._option_environment.upper(),
            asset_classes={"STK", "FUT"},
            order_types={"MKT", "LMT", "STP", "STP LMT"},
            time_in_force={"DAY", "GTC", "OPG"},
            market_data_streams={"historical_bars", "realtime_price", "tick_by_tick"},
            account_features={"summary", "positions", "pnl", "position_updates"},
            supports_fractional=False,
            supports_shorting=True,
            supports_replace=False,
            supports_partial_fills=True,
            supports_screener=True,
            supports_options=False,
            options_protocol_version="options/1.0",
            supports_futures=True,
            default_asset_class="FUT",
            symbol_examples={
                "FUT": ["MNQ", "MES", "M2K"],
                "STK": ["AAPL", "TSLA", "NVDA"],
            },
            native={
                "scanner": {
                    "supported": True,
                    "streaming": True,
                    "snapshotSemantics": "FULL_REPLACE",
                    "maxConcurrentSubscriptions": 10,
                    "maxRowsPerSnapshot": 50,
                    "verifiedAt": "2026-08-11T01:27:00Z",
                },
                "screener": {
                    "provider": "ib",
                    "logicalDefinitionVersion": "screener.definition.v1",
                    "discoveryCombination": "ALL",
                    "newsMetadata": True,
                    "fundamentalReports": True,
                },
            },
        )

    @staticmethod
    def equity_opening_transport():
        from .opening_orders import OPENING_TRANSPORT
        return dict(OPENING_TRANSPORT)

    async def equity_execution_evidence(self, *, account: str, symbols: tuple[str, ...]):
        from .equity_execution import read
        return await read(self, account=account, symbols=symbols)

    def connection_state_snapshot(self) -> BrokerConnectionState:
        snapshot = self._client.connection_state_snapshot()
        return BrokerConnectionState(
            connected=bool(snapshot.get("connected")),
            adapter=self.adapter_id,
            state="connected" if snapshot.get("connected") else "disconnected",
            connected_since=snapshot.get("connected_since"),
            reconnect_reason=snapshot.get("reconnect_reason"),
            host=snapshot.get("host"),
            port=snapshot.get("port"),
            client_id=snapshot.get("client_id"),
        )

    def set_trade_update_handler(
        self, handler: Callable[[TradeUpdate], Awaitable[None]] | None
    ) -> None:
        self._client.set_trade_update_handler(handler)

    def set_position_update_handler(
        self, handler: Callable[[list[PositionItem]], Awaitable[None]] | None
    ) -> None:
        self._client.set_position_update_handler(handler)  # type: ignore[arg-type]

    def set_account_update_handler(
        self, handler: Callable[[list[AccountSummaryItem]], Awaitable[None]] | None
    ) -> None:
        self._client.set_account_update_handler(handler)  # type: ignore[arg-type]

    def add_connection_listener(
        self, listener: Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
    ) -> None:
        self._client.add_connection_listener(listener)

    def remove_connection_listener(
        self, listener: Callable[[str, Mapping[str, Any]], Awaitable[None] | None]
    ) -> None:
        self._client.remove_connection_listener(listener)

    def add_resub_task(self, coro_factory: Callable[[], Awaitable[None]]) -> None:
        self._client.add_resub_task(coro_factory)

    async def get_account_summary(self, account: str | None = None) -> list[AccountSummaryItem]:
        return await self._client.get_account_summary(account)  # type: ignore[return-value]

    async def get_account_pnl(
        self,
        account: str | None = None,
        *,
        model_code: str | None = None,
        timeout: float = 5.0,
    ) -> dict[str, float | None] | None:
        # Let IBAsyncClient resolve the managed account. Passing account IDs
        # through broker_runner creates noisy URLs and does not improve reqPnL.
        return await self._client.get_account_pnl(None, model_code=model_code, timeout=timeout)

    async def get_positions(self) -> list[PositionItem]:
        return await self._client.get_positions()  # type: ignore[return-value]

    async def place_stock_order(self, request: StockOrderRequest) -> OrderResult:
        return await self._place_stock_order(request)

    submission_gate_version = 1

    async def place_stock_order_guarded(self, request: StockOrderRequest, gate) -> OrderResult:
        return await self._place_stock_order(request, gate=gate)

    async def _place_stock_order(self, request: StockOrderRequest, *, gate=None) -> OrderResult:
        from .orders import StockOrderRequest as IBStockOrderRequest
        from .opening_orders import is_opening, require_gate, validate_stock

        opening = is_opening(request.order_type, request.tif)
        if opening:
            require_gate(gate)
            if request.position_effect not in ("OPEN", "CLOSE"):
                raise BrokerOrderError("OPG needs an explicit position effect", code="ib_opening_order_invalid")
            if self._configured_account and request.account != self._configured_account:
                raise BrokerOrderError("OPG account mismatch", code="ib_opening_order_invalid")
        payload = asdict(request)
        adapter_parameters = payload.pop("adapter_parameters", {})
        bound_entry = adapter_parameters.pop("managedStockEntry", None)
        if bound_entry is not None and not (
            gate is not None and isinstance(bound_entry, dict) and request.contract_id
            and request.order_type == "STP" and request.tif == "GTC" and request.position_effect == "CLOSE"
        ):
            raise BrokerOrderError("Linked stock protection requires a guarded closing stop")
        for native, field in (("includeEarly", "include_early"),
                              ("conditionsIncludeEarly", "conditions_include_early")):
            if native in adapter_parameters:
                value = adapter_parameters.pop(native)
                if type(value) is not bool or request.currency.strip().upper() != "USD":
                    raise BrokerOrderError(f"{native} requires a Boolean for a USD stock order",
                                           code="invalid_adapter_parameters")
                payload[field] = value
        if payload.get("include_early") is True and request.exchange.strip().upper() != "SMART":
            raise BrokerOrderError("includeEarly requires SMART stock routing", code="invalid_adapter_parameters")
        if request.exchange.strip().upper() == "EARLY" and request.outside_rth is True:
            raise BrokerOrderError("Direct EARLY routing does not accept outsideRth", code="invalid_adapter_parameters")
        if adapter_parameters:
            raise BrokerOrderError(
                "IBKR Paper does not accept unrecognized adapter_parameters",
                code="invalid_adapter_parameters",
                details={"keys": sorted(adapter_parameters)},
            )
        effect = payload.pop("position_effect", None)
        native_order_id = payload.pop("adapter_order_id", None)
        payload["open_close"] = "O" if effect == "OPEN" else "C" if effect == "CLOSE" else None
        if native_order_id is not None:
            try:
                payload["order_id"] = int(native_order_id)
            except (TypeError, ValueError) as exc:
                raise BrokerOrderError("IBKR order identifier must be numeric") from exc
        kwargs = {} if gate is None else {"submission_gate": gate}
        if bound_entry is not None:
            kwargs["bound_entry"] = bound_entry
        native_request = IBStockOrderRequest(**payload)
        if opening:
            validate_stock(native_request)
        result = await self._client.place_stock_order(native_request, **kwargs)
        return _map_ib_order_result(result, open_close=payload.get("open_close"))

    async def place_future_order(self, request: FutureOrderRequest) -> OrderResult:
        return await self._place_future_order(request)

    async def place_future_order_guarded(self, request: FutureOrderRequest, gate) -> OrderResult:
        if self._option_environment == "live" and (request.symbol != "MNQ" or not self._live_mnq_enabled):
            raise BrokerOrderError("Guarded LIVE futures require the configured MNQ limit",
                                   code="ib_live_futures_limit_required")
        return await self._place_future_order(request, gate=gate)

    async def _place_future_order(self, request: FutureOrderRequest, *, gate=None) -> OrderResult:
        from .orders import FutureOrderRequest as IBFutureOrderRequest
        from .opening_orders import reject_nonstock_opening

        reject_nonstock_opening(request.order_type, request.tif)
        payload = asdict(request)
        adapter_parameters = payload.pop("adapter_parameters", {})
        outside_rth = adapter_parameters.pop("outsideRth", None)
        if adapter_parameters:
            raise BrokerOrderError(
                "IBKR Paper does not accept unrecognized adapter_parameters",
                code="invalid_adapter_parameters",
                details={"keys": sorted(adapter_parameters)},
            )
        effect = payload.pop("position_effect", None)
        native_order_id = payload.pop("adapter_order_id", None)
        if outside_rth is not None and (
            outside_rth is not True or effect != "CLOSE" or request.order_type != "STP" or native_order_id is not None
        ):
            raise BrokerOrderError("outsideRth requires a new futures closing stop", code="invalid_adapter_parameters")
        payload["outside_rth"] = outside_rth
        payload["open_close"] = "O" if effect == "OPEN" else "C" if effect == "CLOSE" else None
        if native_order_id is not None:
            try:
                payload["order_id"] = int(native_order_id)
            except (TypeError, ValueError) as exc:
                raise BrokerOrderError("IBKR order identifier must be numeric") from exc
        kwargs = {} if gate is None else {'submission_gate': gate}
        result = await self._client.place_future_order(IBFutureOrderRequest(**payload), **kwargs)
        return _map_ib_order_result(result, open_close=payload.get("open_close"))

    async def place_option_order(self, request: OptionOrderRequest) -> OrderResult:
        raise options_trading_not_supported()

    async def cancel_order(self, order_id: int | str) -> None:
        await self._client.cancel_order(order_id)

    cash_order_control_version = 1

    async def cancel_cash_order_from_callback(self, request, gate, evidence):
        from .cash_control import cancel_from_callback
        return await cancel_from_callback(self, request, gate, evidence)

    async def request_open_orders(self) -> list[TradeUpdate]:
        return await self._client.request_open_orders()

    async def request_open_orders_for_quantity_limit(self) -> list[TradeUpdate]:
        return await self._client.request_open_orders_for_quantity_limit()

    async def count_open_orders_for_deployment(self) -> int:
        return await self._client.count_open_orders_for_deployment()

    async def request_executions(self, since: datetime | str | None = None) -> list[TradeUpdate]:
        return await self._client.request_executions(since)

    async def recover_future_stop_executions(self, acknowledgements) -> list[TradeUpdate]:
        from .future_stop_recovery import recover

        return await self._client._read_connected_session(lambda ib: recover(ib, acknowledgements))

    async def request_completed_orders(self) -> list[TradeUpdate]:
        return await self._client.request_completed_orders()

    def _build_contract(self, contract: Mapping[str, Any] | Any) -> Any:
        if not isinstance(contract, Mapping):
            return contract
        from .contract_builder import ContractParams, IBContractFactory
        # A serialized unqualified descriptor may include the SDK's zero
        # sentinel. It is not a qualified native identity: retaining it in
        # metadata would select the conId-only path and drop option economics.
        metadata = dict(contract)
        for name in ('conId','con_id','contractId','contract_id'):
            if metadata.get(name) in (0,'0'):
                metadata.pop(name)
        symbol = str(contract.get('symbol') or '')
        sec_type = str(contract.get('secType') or contract.get('sec_type') or 'STK')
        currency = str(contract.get('currency') or 'USD')
        if sec_type in {'CASH','FX'} and len(symbol) == 3 and len(currency) == 3:
            symbol += currency
        params = ContractParams(
            symbol=symbol,
            sec_type=sec_type,
            exchange=str(contract.get("exchange") or "SMART"),
            currency=currency,
            primary_exchange=contract.get("primaryExchange") or contract.get("primary_exchange"),
            local_symbol=contract.get("localSymbol") or contract.get("local_symbol"),
            trading_class=contract.get("tradingClass") or contract.get("trading_class"),
            con_id=contract.get("conId") or contract.get("contract_id"),
            last_trade_date_or_contract_month=(
                contract.get("lastTradeDateOrContractMonth")
                or contract.get("last_trade_date")
                or contract.get("contractMonth")
                or contract.get("contract_month")
            ),
            include_expired=contract.get("includeExpired") or contract.get("include_expired"),
            multiplier=contract.get("multiplier"),
            metadata=metadata,
        )
        return IBContractFactory().build(params).contract

    async def _qualify_contract_object(self, contract: Mapping[str, Any] | Any) -> Any:
        built = self._build_contract(contract)
        qualified = await asyncio.wait_for(
            self._client.qualify_contract(built),
            timeout=max(1.0, self._qualification_timeout),
        )
        if qualified is not None:
            return qualified
        fallback = copy.copy(built)
        if getattr(fallback, "conId", None):
            fallback.conId = 0
        return fallback

    async def _raise_qualification_timeout(
        self, *, reason: str, operation: str
    ) -> None:
        if not self._connection_is_healthy():
            try:
                await asyncio.wait_for(self.reconnect(reason=reason), timeout=5.0)
            except asyncio.CancelledError:
                if asyncio.current_task().cancelling():
                    raise
            except Exception:
                pass
        raise BrokerConnectionError(
            f"IB contract qualification timed out during {operation}",
            details={
                "operation": operation,
                "timeout_seconds": max(1.0, self._qualification_timeout),
                "reconnect_reason": reason,
            },
        )

    async def qualify_contract(self, contract: Mapping[str, Any]) -> dict[str, Any]:
        try:
            qualified = await self._qualify_contract_object(contract)
        except asyncio.TimeoutError:
            await self._raise_qualification_timeout(
                reason="contract_qualification_timeout",
                operation="qualify_contract",
            )
        return _contract_to_payload(qualified)

    async def qualify_cash_stock(self, contract: Mapping[str, Any], *, limit_price: str):
        from .cash_qualification import qualify
        return qualify(await self.request_contract_details(contract), contract, limit_price)

    async def request_contract_details(self, contract: Mapping[str, Any]) -> list[dict[str, Any]]:
        try:
            qualified = await self._qualify_contract_object(contract)
        except BrokerError as exc:
            if exc.details.get("qualificationResult") != "NO_UNIQUE_CONTRACT":
                raise
            raise BrokerError("IBKR did not qualify a unique contract for this request",
                              code="broker_contract_qualification_unresolved") from exc
        except asyncio.TimeoutError:
            await self._raise_qualification_timeout(
                reason="contract_details_qualification_timeout",
                operation="request_contract_details",
            )
        return await self._client.request_contract_details(qualified)

    def _research_contract(self, contract: Mapping[str, Any]):
        """Preserve historical lookup identity without trading front-month defaults."""
        if contract.get("secType") == "FUT":
            from ib_async import Future

            # Runner has validated the read-only IB fields. An omitted expiry
            # requests the catalog, or exactly the supplied conId/localSymbol.
            return Future(**{k: v for k, v in contract.items() if k != "secType" and v is not None})
        return self._build_contract(contract)

    async def research_history_contracts(self, contract: Mapping[str, Any]):
        from .client import _contract_details_to_dict
        from .research_history import contracts

        native = self._research_contract(contract)
        async def on_connection(ib):
            return [_contract_details_to_dict(row) for row in await contracts(ib, native, self._qualification_timeout)]

        return await self._client.read_options(on_connection)

    async def research_history_bars(self, contract: Mapping[str, Any], *, end, duration, bar_size, what_to_show, use_rth):
        from math import isfinite
        from .client import _build_historical_bar, _coerce_ib_datetime
        from .research_history import bars

        native = self._research_contract(contract)
        async def on_connection(ib):
            rows = await bars(ib, native, end=_coerce_ib_datetime(end), duration=duration, bar_size=bar_size,
                              what_to_show=what_to_show, use_rth=use_rth,
                              timeout=min(self._settings.historical_timeout, 120))
            daily = any(unit in bar_size for unit in ('day', 'week', 'month'))
            result = []
            for row in rows:
                stamp = row.date
                if not isinstance(stamp, datetime) or stamp.utcoffset() is None:
                    if not daily or not isinstance(stamp, date) or isinstance(stamp, datetime):
                        raise BrokerContractError('IBKR historical response has no native bar timestamp')
                values = (row.open, row.high, row.low, row.close, row.volume)
                if any(value is None or isinstance(value, bool) or not isfinite(float(value)) for value in values):
                    raise BrokerContractError('IBKR historical response has missing or invalid bar values')
                bar = _build_historical_bar(row)
                if not isinstance(stamp, datetime):
                    bar.time = datetime.combine(stamp, datetime.min.time(), UTC)
                result.append(bar)
            return result

        return await self._client.read_options(on_connection)

    async def request_session_calendar(self, contract, **kwargs):
        from .session_calendar import request_calendar
        return await request_calendar(self,contract,**kwargs)

    async def request_option_parameters(
        self, *, symbol: str, con_id: int, sec_type: str = "STK", exchange: str = ""
    ) -> list[dict[str, Any]]:
        raise options_trading_not_supported()

    async def request_scanner_parameters(self) -> str:
        return await self._client.request_scanner_parameters()

    async def request_scanner_data(
        self,
        payload: Mapping[str, Any],
        *,
        tag_filters: Iterable[Mapping[str, Any]] | None = None,
        stream_seconds: float | None = None,
    ) -> list[dict[str, Any]]:
        return await self._client.request_scanner_data(
            payload, tag_filters=tag_filters, stream_seconds=stream_seconds
        )

    async def stream_scanner_data(
        self,
        request: ScreenerDiscoveryRequest,
    ) -> AsyncIterator[ScreenerSnapshot]:
        async for snapshot in self._client.stream_scanner_data(request):
            yield snapshot

    async def request_news_providers(self) -> list[BrokerNewsProvider]:
        return await self._client.request_news_providers()

    async def request_news_article(self, request: BrokerNewsArticleRequest) -> BrokerNewsArticle:
        return await self._client.request_news_article(request)

    async def request_historical_news(
        self,
        request: BrokerHistoricalNewsRequest,
    ) -> list[BrokerHistoricalNewsItem]:
        return await self._client.request_historical_news(request)

    async def request_fundamental_report(
        self,
        contract: Mapping[str, Any],
        *,
        report_type: str,
    ) -> BrokerFundamentalReport:
        qualified = await self._qualify_contract_object(contract)
        return await self._client.request_fundamental_report(
            qualified,
            report_type=report_type,
        )

    async def request_market_snapshot(
        self,
        contract: Mapping[str, Any],
        *,
        generic_tick_list: str = "",
        snapshot_timeout: float | None = None,
    ) -> dict[str, Any]:
        try:
            qualified = await self._qualify_contract_object(contract)
        except asyncio.TimeoutError:
            await self._raise_qualification_timeout(
                reason="market_snapshot_qualification_timeout",
                operation="request_market_snapshot",
            )
        return await self._call_with_transient_reconnect(
            "request_market_snapshot",
            lambda: self._client.request_market_snapshot(
                qualified,
                generic_tick_list=generic_tick_list,
                snapshot_timeout=snapshot_timeout,
            ),
        )

    async def request_option_snapshot(
        self, contract: Mapping[str, Any], *, snapshot_timeout: float | None = None
    ) -> dict[str, Any]:
        raise options_trading_not_supported()

    async def request_option_greeks(
        self, contract: Mapping[str, Any], *, snapshot_timeout: float | None = None
    ) -> dict[str, Any]:
        raise options_trading_not_supported()

    async def get_historical_data(self, contract: Mapping[str, Any], **kwargs: Any) -> list[HistoricalBar]:
        try:
            qualified = await self._qualify_contract_object(contract)
        except asyncio.TimeoutError:
            await self._raise_qualification_timeout(
                reason="historical_data_qualification_timeout",
                operation="get_historical_data",
            )
        market_kwargs = _ib_market_kwargs(kwargs)
        return await self._call_with_transient_reconnect(
            "get_historical_data",
            lambda: self._client.get_historical_data(qualified, **market_kwargs),
        )  # type: ignore[return-value]

    async def get_historical_ticks(
        self, contract: Mapping[str, Any], **kwargs: Any
    ) -> list[HistoricalTickBidAsk | HistoricalTickLast]:
        try:
            qualified = await self._qualify_contract_object(contract)
        except asyncio.TimeoutError:
            await self._raise_qualification_timeout(
                reason="historical_ticks_qualification_timeout",
                operation="get_historical_ticks",
            )
        market_kwargs = _ib_market_kwargs(kwargs)
        return await self._call_with_transient_reconnect(
            "get_historical_ticks",
            lambda: self._client.get_historical_ticks(qualified, **market_kwargs),
        )  # type: ignore[return-value]

    async def stream_historical_bars(self, contract: Mapping[str, Any], **kwargs: Any) -> AsyncIterator[HistoricalBar]:
        try:
            qualified = await self._qualify_contract_object(contract)
        except asyncio.TimeoutError:
            await self._raise_qualification_timeout(
                reason="historical_stream_qualification_timeout",
                operation="stream_historical_bars",
            )
        market_kwargs = _ib_market_kwargs(kwargs)
        return await self._call_with_transient_reconnect(
            "stream_historical_bars",
            lambda: self._client.stream_historical_bars(qualified, **market_kwargs),
        )  # type: ignore[return-value]

    async def stream_real_time_price(
        self, contract: Mapping[str, Any], *, snapshot: bool = False
    ) -> AsyncIterator[RealTimePrice]:
        try:
            qualified = await self._qualify_contract_object(contract)
        except asyncio.TimeoutError:
            await self._raise_qualification_timeout(
                reason="realtime_price_qualification_timeout",
                operation="stream_real_time_price",
            )
        return await self._call_with_transient_reconnect(
            "stream_real_time_price",
            lambda: self._client.stream_real_time_price(qualified, snapshot=snapshot),
        )  # type: ignore[return-value]

    async def stream_tick_by_tick_data(self, contract: Mapping[str, Any], **kwargs: Any) -> AsyncIterator[TickByTickBidAsk | TickByTickLast | TickByTickMidPoint]:
        try:
            qualified = await self._qualify_contract_object(contract)
        except asyncio.TimeoutError:
            await self._raise_qualification_timeout(
                reason="tick_by_tick_qualification_timeout",
                operation="stream_tick_by_tick_data",
            )
        market_kwargs = _ib_market_kwargs(kwargs)
        # The native request starts when the async generator is iterated.
        return self._client.stream_tick_by_tick_data(qualified, **market_kwargs)

    async def stream_market_depth(
        self, contract: Mapping[str, Any], *, depth: int | None = None
    ) -> AsyncIterator[DOMSnapshot]:
        raise dom_not_supported()


def create_adapter(settings: Mapping[str, Any]) -> IBKRPaperAdapter:
    return IBKRPaperAdapter(settings)


class _NoopSupervisor:
    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None


def _contract_to_payload(contract: Any) -> dict[str, Any]:
    return {
        "conId": getattr(contract, "conId", None),
        "symbol": getattr(contract, "symbol", None),
        "secType": getattr(contract, "secType", None),
        "exchange": getattr(contract, "exchange", None),
        "currency": getattr(contract, "currency", None),
        "localSymbol": getattr(contract, "localSymbol", None),
        "tradingClass": getattr(contract, "tradingClass", None),
        "primaryExchange": getattr(contract, "primaryExchange", None),
    }


def _optional_str(value: Any) -> str | None:
    if value in (None, ""):
        return None
    return str(value)


def _int(value: Any, default: int) -> int:
    try:
        if value in (None, ""):
            return default
        return int(value)
    except Exception:
        return default


def _float(value: Any, default: float) -> float:
    try:
        if value in (None, ""):
            return default
        return float(value)
    except Exception:
        return default


def _bool(value: Any, default: bool) -> bool:
    if value in (None, ""):
        return default
    return str(value).strip().lower() in {"1", "true", "yes", "on"}
