from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock, Mock

import pytest
from ati_shared_sdk.common.schemas.crypto_perpetual import (
    FundingLedgerEntryV1,
    PerpetualPositionRiskV1,
)
from ati_shared_sdk.common.schemas.multi_asset_market_data import (
    MarketDataObjectEnvelopeV1,
)

from algo_trader_broker_sdk import BrokerConnectionError, BrokerContractError, BrokerOrderError
from algo_trader_broker_adapter_ccxt_crypto_perpetual import PerpetualContext
from algo_trader_broker_adapter_ccxt_crypto_perpetual.adapter import (
    _FUNDING_REFRESH_INTERVAL_SECONDS,
)
from algo_trader_broker_adapter_ccxt_crypto_perpetual.client import (
    OKXDemoPerpetualClient,
)
from algo_trader_broker_adapter_ccxt_crypto_perpetual.quantizer import (
    PerpetualMarketRules,
    native_identifier,
)
from algo_trader_broker_adapter_ccxt_crypto_perpetual.mapping import (
    decimal,
    market_data_object,
    position_payload,
    timestamp,
)
from algo_trader_broker_adapter_ccxt_crypto_perpetual.settings import (
    CCXTCryptoPerpetualSettings,
)

from .fakes import FakeBackend, market


def _settings(**overrides: object) -> dict[str, object]:
    result: dict[str, object] = {
        "exchange_id": "okx",
        "sandbox": True,
        "live": False,
        "api_key": "demo-key",
        "secret": "demo-secret",
        "passphrase": "demo-passphrase",
        "allowed_symbols": "BTC/USDT:USDT,ETH/USDT:USDT",
        "execution_target_id": "okx-perpetual-demo-paper-1",
        "market_data_target_id": "okx-perpetual-demo-market-1",
        "position_mode": "ONE_WAY",
        "margin_mode": "ISOLATED",
        "fixed_leverage": 2,
    }
    result.update(overrides)
    return result


def test_funding_refresh_interval_stays_below_risk_freshness_boundary() -> None:
    assert _FUNDING_REFRESH_INTERVAL_SECONDS < 60


def test_market_data_clamps_subsecond_provider_clock_lead() -> None:
    future_timestamp = int((datetime.now(UTC) + timedelta(milliseconds=500)).timestamp() * 1000)
    payload = market_data_object(
        {"timestamp": future_timestamp, "indexPrice": "63000.1"},
        object_type="index",
        symbol="BTC/USDT:USDT",
        market_data_target_id="okx-perpetual-demo-market-1",
        metadata_hash="a" * 64,
        sequence=1,
    )

    validated = MarketDataObjectEnvelopeV1.model_validate(payload)
    assert validated.event_time <= validated.available_at <= validated.observed_at


def _order(**overrides: object) -> dict[str, object]:
    result: dict[str, object] = {
        "schemaVersion": "broker-order-request.v2",
        "commandId": "phase5-command-1",
        "clientOrderId": "phase5-client-order-1",
        "executionTargetId": "okx-perpetual-demo-paper-1",
        "instrumentId": "crypto-perpetual:BTC-USDT:USDT:OKX",
        "side": "BUY",
        "orderType": "LIMIT",
        "quantityDecimal": "10",
        "limitPriceDecimal": "60000.15",
        "stopPriceDecimal": None,
        "timeInForce": "GTC",
        "reduceOnly": False,
        "positionEffect": "OPEN",
        "positionGroupId": "phase5-paper",
        "legId": None,
    }
    result.update(overrides)
    return result


def test_settings_are_demo_only_one_way_isolated_2x() -> None:
    settings = CCXTCryptoPerpetualSettings.from_mapping(_settings())
    assert settings.fixed_leverage == 2
    assert settings.execution_target_id == "okx-perpetual-demo-paper-1"
    assert settings.redacted()["credential_fingerprint"]
    assert "demo-secret" not in str(settings.redacted())

    for overrides in (
        {"live": True},
        {"sandbox": False},
        {"position_mode": "HEDGE"},
        {"margin_mode": "CROSS"},
        {"fixed_leverage": 1},
    ):
        with pytest.raises(BrokerContractError):
            CCXTCryptoPerpetualSettings.from_mapping(_settings(**overrides))


def test_market_metadata_requires_linear_usdt_swap_and_broker_contract_step() -> None:
    rules = PerpetualMarketRules.from_ccxt("BTC/USDT:USDT", market("BTC/USDT:USDT"))
    assert str(rules.contract_multiplier) == "0.01"
    assert str(rules.quantity_step) == "0.01"
    assert str(rules.quantize_contracts("0.01")) == "0.01"
    with pytest.raises(BrokerOrderError, match="below minimum"):
        rules.quantize_contracts("0.001")
    with pytest.raises(BrokerOrderError, match="broker contract step"):
        rules.quantize_contracts("0.015")

    inverse = market("BTC/USDT:USDT")
    inverse["linear"] = False
    inverse["inverse"] = True
    with pytest.raises(BrokerContractError, match="linear"):
        PerpetualMarketRules.from_ccxt("BTC/USDT:USDT", inverse)


def test_okx_native_identifiers_are_alphanumeric_and_bounded() -> None:
    client_id = native_identifier("p5e-zf-fixed-1", maximum_length=32)
    tag = native_identifier("phase5-command-1", maximum_length=16)

    assert client_id.isalnum() and len(client_id) == 32
    assert tag.isalnum() and len(tag) == 16
    assert native_identifier("AlreadyValid123", maximum_length=32) == "AlreadyValid123"


def test_broker_float_is_converted_only_at_external_mapping_boundary() -> None:
    assert decimal(0.01) == Decimal("0.01")
    assert timestamp("1786867200000") == "2026-08-16T08:00:00.000Z"
    with pytest.raises(ValueError, match="non-finite"):
        decimal(float("nan"))


@pytest.mark.asyncio
async def test_index_stream_subscribes_to_okx_index_instrument() -> None:
    client = object.__new__(OKXDemoPerpetualClient)
    exchange = AsyncMock()
    exchange.watch_mark_price.return_value = {"last": "63000"}
    client._exchange = exchange

    assert await client.watch_index_price("BTC/USDT:USDT") == {"last": "63000"}
    exchange.watch_mark_price.assert_awaited_once_with(
        "BTC/USDT",
        {"channel": "index-tickers"},
    )


@pytest.mark.asyncio
async def test_perpetual_client_retries_reads_but_not_mutations(monkeypatch) -> None:
    client = object.__new__(OKXDemoPerpetualClient)
    client._semaphore = asyncio.Semaphore(1)
    exchange = AsyncMock()
    exchange.fetch_time.side_effect = [TimeoutError("temporary"), 1786867200000]
    exchange.create_order.side_effect = TimeoutError("unknown outcome")
    client._exchange = exchange
    sleep = AsyncMock()
    monkeypatch.setattr(
        "algo_trader_broker_adapter_ccxt_crypto_perpetual.client.asyncio.sleep",
        sleep,
    )

    assert await client.fetch_time() == 1786867200000
    assert exchange.fetch_time.await_count == 2
    sleep.assert_awaited_once_with(1.0)
    with pytest.raises(BrokerConnectionError, match="create_order request failed"):
        await client.create_order("BTC/USDT:USDT", "limit", "buy", "0.01", "1", {})
    assert exchange.create_order.await_count == 1

    exchange.create_order.side_effect = ValueError(
        'okx {"code":"1","data":[{"sCode":"51000","sMsg":"Parameter tag error"}]}'
    )
    with pytest.raises(BrokerOrderError) as rejected:
        await client.create_order("BTC/USDT:USDT", "limit", "buy", "0.01", "1", {})
    assert rejected.value.code == "provider_order_error"
    assert rejected.value.details["outcome_unknown"] is False
    assert rejected.value.details["broker.provider_code"] == "51000"
    assert rejected.value.details["broker.provider_message"] == "Parameter tag error"


@pytest.mark.asyncio
async def test_perpetual_stream_reconnect_uses_bounded_backoff(monkeypatch) -> None:
    adapter = PerpetualContext(_settings(), backend=FakeBackend())
    reset = BrokerConnectionError(
        "temporary websocket failure",
        details={"websocketResetHandled": True},
    )
    adapter._client.watch_orders = AsyncMock(
        side_effect=[reset, reset, asyncio.CancelledError()]
    )
    sleep = AsyncMock()
    monkeypatch.setattr(
        "algo_trader_broker_adapter_ccxt_crypto_perpetual.adapter.asyncio.sleep",
        sleep,
    )

    with pytest.raises(asyncio.CancelledError):
        await adapter._watch_orders()

    assert [item.args[0] for item in sleep.await_args_list] == [1.0, 2.0]


@pytest.mark.asyncio
async def test_perpetual_websocket_reset_isolated_from_rest_client() -> None:
    client = object.__new__(OKXDemoPerpetualClient)
    client._websocket_reset_locks = {
        "public": asyncio.Lock(),
        "private_orders": asyncio.Lock(),
    }
    client._websocket_generations = {"public": 0, "private_orders": 0}
    client._exchange = AsyncMock()
    client._public_ws_exchange = AsyncMock()
    client._private_ws_exchanges = {
        "orders": AsyncMock(),
        "positions": AsyncMock(),
        "balance": AsyncMock(),
    }
    orders = client._private_ws_exchanges["orders"]
    orders.watch_orders.side_effect = TimeoutError("ping-pong timed out")

    with pytest.raises(BrokerConnectionError) as captured:
        await client.watch_orders()

    assert captured.value.details["websocketResetHandled"] is True
    assert captured.value.details["nextWebsocketGeneration"] == 1
    assert captured.value.details["websocketBoundary"] == "private_orders"
    orders.close.assert_not_awaited()
    client._private_ws_exchanges["positions"].close.assert_not_awaited()
    client._private_ws_exchanges["balance"].close.assert_not_awaited()
    client._public_ws_exchange.close.assert_not_awaited()
    client._exchange.close.assert_not_awaited()

    orders.reset_mock()
    client._websocket_generations["private_orders"] = 2

    async def sibling_reset() -> None:
        client._websocket_generations["private_orders"] = 3
        raise RuntimeError("closed by sibling")

    orders.watch_orders.side_effect = sibling_reset
    with pytest.raises(BrokerConnectionError) as sibling:
        await client._watch("watch_orders")
    assert sibling.value.details["websocketResetHandled"] is True
    assert sibling.value.details["resetPerformed"] is False
    orders.close.assert_not_awaited()


@pytest.mark.asyncio
async def test_perpetual_client_loads_only_swap_and_index_markets() -> None:
    client = object.__new__(OKXDemoPerpetualClient)
    client._semaphore = asyncio.Semaphore(1)
    markets = [
        {"id": "BTC-USDT-SWAP", "symbol": "BTC/USDT:USDT"},
        {"id": "ETH-USDT-SWAP", "symbol": "ETH/USDT:USDT"},
        {"id": "BTC-USDT", "symbol": "BTC/USDT"},
        {"id": "ETH-USDT", "symbol": "ETH/USDT"},
        {"id": "BTC-USD-OPTION", "symbol": "BTC/USD:BTC-OPTION"},
    ]
    exchange = AsyncMock()
    exchange.fetch_markets.return_value = markets
    exchange.set_markets = lambda selected: {row["symbol"]: row for row in selected}
    client._exchange = exchange

    loaded = await client.load_markets()

    exchange.fetch_markets.assert_awaited_once_with()
    assert set(loaded) == {"BTC/USDT:USDT", "ETH/USDT:USDT"}
    assert "BTC/USD:BTC-OPTION" not in loaded


@pytest.mark.asyncio
async def test_index_price_uses_okx_index_ticker_contract() -> None:
    client = object.__new__(OKXDemoPerpetualClient)
    client._semaphore = asyncio.Semaphore(1)
    exchange = AsyncMock()
    exchange.public_get_market_index_tickers.return_value = {
        "data": [{"instId": "BTC-USDT", "idxPx": "63000.1", "ts": "1"}]
    }
    client._exchange = exchange

    result = await client.fetch_index_price("BTC/USDT:USDT")

    assert result["indexPrice"] == "63000.1"
    exchange.public_get_market_index_tickers.assert_awaited_once_with({"instId": "BTC-USDT"})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field",
    [
        "indexPrice",
        "liquidationPrice",
        "initialMargin",
        "maintenanceMargin",
        "marginRatio",
        "maintenanceTierId",
    ],
)
async def test_non_flat_position_requires_complete_risk_evidence(field: str) -> None:
    backend = FakeBackend()
    position = (await backend.fetch_positions(list(_settings()["allowed_symbols"].split(","))))[0]
    position.pop(field)
    rules = PerpetualMarketRules.from_ccxt("BTC/USDT:USDT", market("BTC/USDT:USDT"))

    with pytest.raises(ValueError, match="required risk fields"):
        position_payload(
            position,
            rules=rules,
            account_id="okx-demo-perpetual",
            execution_target_id="okx-perpetual-demo-paper-1",
        )


@pytest.mark.asyncio
async def test_connect_reads_back_mode_leverage_and_reconciles() -> None:
    backend = FakeBackend()
    adapter = PerpetualContext(_settings(), backend=backend)

    await adapter.connect()

    assert adapter.connection_state_snapshot().connected is True
    assert adapter.connection_state_snapshot().state == "trading_ready"
    assert adapter.adapter_id == "ccxt_crypto"
    assert not hasattr(adapter, "manifest")
    assert not hasattr(adapter, "capabilities")
    summary = {item.tag: item for item in await adapter.get_account_summary()}
    assert summary["AssetClass"].value == "CRYPTO_PERPETUAL"
    assert summary["AssetClass"].currency == ""
    reconciliation = await adapter.reconcile_v2()
    assert reconciliation["executionTargetId"] == "okx-perpetual-demo-paper-1"
    assert reconciliation["positions"][0]["quantityDecimal"] == "10"
    risks = await adapter.position_risk_v1()
    assert risks[0]["baseExposureDecimal"] == "0.1"
    assert risks[0]["markNotionalDecimal"] == "6000"
    assert risks[0]["liquidationDistanceDecimal"] == "0.5"
    funding = await adapter.funding_ledger_v1()
    assert funding[0]["brokerLedgerId"] == "funding-bill-1"
    assert funding[0]["amountDecimal"] == "-0.06"
    PerpetualPositionRiskV1.model_validate(risks[0])
    FundingLedgerEntryV1.model_validate(funding[0])


@pytest.mark.asyncio
async def test_duplicate_funding_rows_reconcile_to_one_ledger_entry() -> None:
    backend = FakeBackend()
    original = backend.fetch_funding_history

    async def duplicated(symbol: str) -> list[dict[str, object]]:
        rows = await original(symbol)
        return [*rows, *(dict(row) for row in rows)]

    backend.fetch_funding_history = duplicated
    adapter = PerpetualContext(_settings(), backend=backend)

    await adapter.connect()

    ledger = await adapter.funding_ledger_v1()
    assert len(ledger) == 1
    assert ledger[0]["brokerLedgerId"] == "funding-bill-1"


@pytest.mark.asyncio
async def test_reconciliation_omits_zero_contract_positions() -> None:
    backend = FakeBackend()
    backend.position_contracts = "0"
    adapter = PerpetualContext(_settings(), backend=backend)

    await adapter.connect()

    assert adapter.cached_reconciliation_v2()["positions"] == []
    assert await adapter.get_positions() == []
    assert await adapter.position_risk_v1() == []


@pytest.mark.asyncio
async def test_cached_reconciliation_and_order_path_do_not_repeat_provider_reads() -> None:
    backend = FakeBackend()
    backend.fetch_balance = AsyncMock(wraps=backend.fetch_balance)
    backend.fetch_funding_rate = AsyncMock(wraps=backend.fetch_funding_rate)
    adapter = PerpetualContext(_settings(), backend=backend)
    await adapter.connect()

    first = adapter.cached_reconciliation_v2()
    first["positions"].clear()
    second = adapter.cached_reconciliation_v2()
    await adapter.market_data_objects_v1()
    await adapter.market_data_objects_v1()
    await adapter.place_order_v2(_order())

    assert second["positions"]
    assert backend.fetch_balance.await_count == 1
    assert backend.fetch_funding_rate.await_count == 2


@pytest.mark.asyncio
async def test_fresh_cached_reconciliation_remains_readable_during_stream_recovery() -> None:
    adapter = PerpetualContext(_settings(), backend=FakeBackend())
    await adapter.connect()
    adapter._state = "blocked"

    snapshot = adapter.cached_reconciliation_v2()

    assert snapshot["executionTargetId"] == "okx-perpetual-demo-paper-1"


@pytest.mark.asyncio
async def test_stale_native_snapshot_is_refreshed_once_for_concurrent_requests() -> None:
    backend = FakeBackend()
    backend.fetch_balance = AsyncMock(wraps=backend.fetch_balance)
    adapter = PerpetualContext(_settings(reconcile_interval_seconds=60), backend=backend)
    await adapter.connect()
    backend.fetch_balance.reset_mock()
    adapter._last_reconciliation_monotonic = time.monotonic() - 121
    try:
        snapshots = await asyncio.gather(*(adapter.native_snapshot() for _ in range(4)))
        assert all(snapshot == snapshots[0] for snapshot in snapshots)
        backend.fetch_balance.assert_awaited_once()
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_market_data_heartbeat_keeps_successful_target_refreshes() -> None:
    backend = FakeBackend()
    adapter = PerpetualContext(_settings(), backend=backend)
    await adapter.connect()
    observed_at = datetime.now(UTC)
    stale_at = (observed_at - timedelta(seconds=3)).isoformat().replace("+00:00", "Z")
    for rows in adapter._market_data_cache.values():
        for row in rows:
            if row["objectType"] in {"mark", "index"}:
                row["availableAt"] = stale_at

    original_mark = backend.fetch_mark_price

    async def partially_unavailable(symbol: str):
        if symbol == "ETH/USDT:USDT":
            raise TimeoutError("one target timed out")
        return await original_mark(symbol)

    backend.fetch_mark_price = AsyncMock(side_effect=partially_unavailable)

    refreshed = await adapter._refresh_stale_mark_index(observed_at=observed_at)

    assert refreshed == 3
    btc = {
        row["objectType"]: row
        for row in adapter._market_data_cache["BTC/USDT:USDT"]
    }
    eth = {
        row["objectType"]: row
        for row in adapter._market_data_cache["ETH/USDT:USDT"]
    }
    assert btc["mark"]["availableAt"] != stale_at
    assert btc["index"]["availableAt"] != stale_at
    assert eth["index"]["availableAt"] != stale_at
    assert eth["mark"]["availableAt"] == stale_at


@pytest.mark.asyncio
async def test_fast_reconciliation_reuses_runtime_policy_until_full_interval() -> None:
    backend = FakeBackend()
    backend.load_markets = AsyncMock(wraps=backend.load_markets)
    adapter = PerpetualContext(
        _settings(full_reconcile_interval_seconds=900), backend=backend
    )
    await adapter.connect()
    backend.load_markets.reset_mock()
    adapter._last_runtime_validation_monotonic = time.monotonic() - 120

    await adapter.reconcile_v2(force_runtime_validation=False)

    backend.load_markets.assert_not_awaited()


@pytest.mark.asyncio
async def test_websocket_reconciliation_is_coalesced_within_fast_interval() -> None:
    backend = FakeBackend()
    backend.fetch_balance = AsyncMock(wraps=backend.fetch_balance)
    adapter = PerpetualContext(_settings(reconcile_interval_seconds=60), backend=backend)
    await adapter.connect()
    backend.fetch_balance.reset_mock()

    first = await adapter._reconcile_if_due()
    adapter._last_reconciliation_monotonic = time.monotonic() - 61
    second = await adapter._reconcile_if_due()

    assert first is False
    assert second is True
    backend.fetch_balance.assert_awaited_once_with()


@pytest.mark.asyncio
async def test_startup_failure_recovers_without_restarting_unified_adapter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    adapter = PerpetualContext(_settings(), backend=FakeBackend())
    snapshot = {
        "schemaVersion": "broker-reconciliation.v1",
        "executionTargetId": "okx-perpetual-demo-paper-1",
        "orderUpdates": [],
        "fills": [],
        "positions": [],
        "balances": [],
    }
    adapter.reconcile_v2 = AsyncMock(
        side_effect=[BrokerConnectionError("transient timeout"), snapshot]
    )
    adapter._refresh_market_data_cache = AsyncMock()
    adapter._start_streams = Mock()
    monkeypatch.setattr(
        "algo_trader_broker_adapter_ccxt_crypto_perpetual.adapter.random.uniform",
        lambda _start, _end: 0.0,
    )

    with pytest.raises(BrokerConnectionError, match="transient timeout"):
        await adapter.start()

    await asyncio.wait_for(adapter._recovery_task, timeout=2)

    assert adapter.connection_diagnostics()["state"] == "trading_ready"
    assert adapter.connection_state_snapshot().reconnect_reason == "startup_recovered"
    assert adapter.reconcile_v2.await_count == 2
    adapter._start_streams.assert_called_once_with()


@pytest.mark.asyncio
async def test_connect_blocks_hedged_cross_or_non_2x_state() -> None:
    for field, value in (
        ("hedged", True),
        ("margin_mode", "cross"),
        ("leverage", "3"),
    ):
        backend = FakeBackend()
        setattr(backend, field, value)
        adapter = PerpetualContext(_settings(), backend=backend)
        with pytest.raises(BrokerConnectionError):
            await adapter.connect()
        assert adapter.connection_state_snapshot().state == "blocked"


@pytest.mark.asyncio
async def test_connect_blocks_spot_only_account_mode_before_ordering() -> None:
    backend = FakeBackend()
    backend.account_level = "1"
    adapter = PerpetualContext(_settings(), backend=backend)

    with pytest.raises(BrokerConnectionError) as blocked:
        await adapter.connect()

    assert blocked.value.details["code"] == "perpetual_account_mode_unsupported"
    assert adapter.connection_state_snapshot().state == "blocked"
    assert adapter.connection_diagnostics()["policyReadback"]["accountMode"] == {
        "accountLevel": "1",
        "positionMode": "net_mode",
        "matches": False,
    }


@pytest.mark.asyncio
async def test_clock_skew_is_measured_at_time_response_boundary() -> None:
    backend = FakeBackend()
    original = backend.fetch_leverage

    async def delayed_leverage(symbol: str) -> dict[str, object]:
        await asyncio.sleep(0.3)
        return await original(symbol)

    backend.fetch_leverage = delayed_leverage
    adapter = PerpetualContext(
        _settings(clock_skew_block_ms=250),
        backend=backend,
    )

    await adapter.connect()

    assert adapter.connection_state_snapshot().state == "trading_ready"


@pytest.mark.asyncio
async def test_clock_skew_above_stop_threshold_blocks_startup() -> None:
    backend = FakeBackend()

    async def skewed_time() -> int:
        return int(datetime.now(UTC).timestamp() * 1000) + 2_000

    backend.fetch_time = skewed_time
    adapter = PerpetualContext(
        _settings(clock_skew_block_ms=1_000),
        backend=backend,
    )

    with pytest.raises(BrokerConnectionError, match="clock skew"):
        await adapter.connect()

    assert adapter.connection_state_snapshot().state == "blocked"
    await adapter.close()


@pytest.mark.asyncio
async def test_reconciliation_blocks_runtime_policy_or_metadata_drift() -> None:
    backend = FakeBackend()
    adapter = PerpetualContext(_settings(), backend=backend)
    await adapter.connect()

    backend.leverage = "3"
    with pytest.raises(BrokerConnectionError, match="drifted"):
        await adapter.reconcile_v2()
    diagnostics = adapter.connection_diagnostics()
    assert diagnostics["state"] == "blocked"
    assert diagnostics["policyReadback"]["matches"] is False

    backend.leverage = "2"
    backend.tick_size = "0.2"
    with pytest.raises(BrokerConnectionError, match="metadata changed"):
        await adapter.reconcile_v2()


@pytest.mark.asyncio
async def test_reconciliation_generation_is_monotonic_and_stream_failure_recovers(
    monkeypatch,
) -> None:
    backend = FakeBackend()
    adapter = PerpetualContext(_settings(), backend=backend)
    generations: list[int] = []
    lifecycle: list[tuple[str, int]] = []
    connection_states: list[tuple[str, dict[str, object]]] = []

    adapter.set_reconciliation_handler(
        lambda _snapshot, generation: (
            generations.append(generation),
            lifecycle.append(("reconcile", generation)),
        )
    )
    adapter.add_connection_listener(
        lambda state, payload: connection_states.append((state, dict(payload)))
    )
    await adapter.connect()
    await adapter.reconcile_v2()

    assert generations == [1, 2]
    assert adapter.connection_diagnostics()["reconciliationGeneration"] == 2

    async def immediate_sleep(_delay: float) -> None:
        return None

    monkeypatch.setattr(
        "algo_trader_broker_adapter_ccxt_crypto_perpetual.adapter.asyncio.sleep",
        immediate_sleep,
    )
    adapter._start_streams = lambda: lifecycle.append(
        ("streams", adapter.connection_diagnostics()["reconciliationGeneration"])
    )
    await adapter._stream_failed("market_data", TimeoutError("test"))
    assert adapter.connection_state_snapshot().state == "blocked"
    assert adapter.connection_diagnostics()["lastStreamFailure"]["stream"] == "market_data"
    assert adapter.connection_diagnostics()["lastStreamFailure"]["errorType"] == "TimeoutError"
    assert adapter._recovery_task is not None
    await adapter._recovery_task

    assert generations == [1, 2, 3]
    assert lifecycle[-2:] == [("reconcile", 3), ("streams", 3)]
    assert adapter.connection_state_snapshot().state == "trading_ready"
    assert connection_states[-1][0] == "connected"
    assert connection_states[-1][1]["executionTargetId"] == ("okx-perpetual-demo-paper-1")
    await adapter.close()
    assert adapter._recovery_task is None


@pytest.mark.asyncio
async def test_v2_order_compiles_only_reviewed_native_params() -> None:
    backend = FakeBackend()
    adapter = PerpetualContext(_settings(), backend=backend)
    await adapter.connect()

    result = await adapter.place_order_v2(_order())

    assert result["status"] == "SUBMITTED"
    assert result["instrumentId"] == "crypto-perpetual:BTC-USDT:USDT:OKX"
    submitted = backend.created[0]
    assert submitted["amount"] == "10"
    assert submitted["price"] == "60000.1"
    assert submitted["params"] == {
        "tdMode": "isolated",
        "posSide": "net",
        "reduceOnly": False,
        "timeInForce": "GTC",
        "clOrdId": native_identifier("phase5-client-order-1", maximum_length=32),
    }


@pytest.mark.asyncio
async def test_ioc_is_compiled_into_the_native_order_request() -> None:
    backend = FakeBackend()
    adapter = PerpetualContext(_settings(), backend=backend)
    await adapter.connect()

    await adapter.place_order_v2(_order(timeInForce="IOC"))

    assert backend.created[0]["params"]["timeInForce"] == "IOC"


@pytest.mark.asyncio
async def test_reduce_only_requires_close_and_broker_contract_step() -> None:
    backend = FakeBackend()
    adapter = PerpetualContext(_settings(), backend=backend)
    await adapter.connect()

    with pytest.raises(BrokerOrderError, match="declared together"):
        await adapter.place_order_v2(_order(reduceOnly=True, positionEffect="OPEN"))
    with pytest.raises(BrokerOrderError, match="broker contract step"):
        await adapter.place_order_v2(_order(quantityDecimal="1.005"))

    result = await adapter.place_order_v2(
        _order(
            side="SELL",
            quantityDecimal="10",
            reduceOnly=True,
            positionEffect="CLOSE",
        )
    )
    assert result["status"] == "SUBMITTED"
    assert backend.created[-1]["params"]["reduceOnly"] is True


@pytest.mark.asyncio
async def test_market_objects_have_target_sequence_and_distinct_types() -> None:
    adapter = PerpetualContext(_settings(), backend=FakeBackend())
    await adapter.connect()

    objects = await adapter.market_data_objects_v1()

    assert len(objects) == 6
    assert {item["objectType"] for item in objects} == {"mark", "index", "funding"}
    assert [item["sequence"] for item in objects] == [1, 2, 3, 4, 5, 6]
    assert {item["marketDataTargetId"] for item in objects} == {"okx-perpetual-demo-market-1"}
    assert {item["source"] for item in objects} == {"OKX"}
    assert all(len(item["metadataHash"]) == 64 for item in objects)
    for item in objects:
        MarketDataObjectEnvelopeV1.model_validate(item)


@pytest.mark.asyncio
async def test_market_data_heartbeat_refreshes_only_stale_mark_and_index() -> None:
    backend = FakeBackend()
    adapter = PerpetualContext(_settings(), backend=backend)
    await adapter.connect()
    observed_at = datetime.now(UTC)
    stale_at = (observed_at - timedelta(seconds=3)).isoformat().replace("+00:00", "Z")
    funding_before: dict[str, str] = {}
    for symbol, rows in adapter._market_data_cache.items():
        for row in rows:
            if row["objectType"] in {"mark", "index"}:
                row["availableAt"] = stale_at
            else:
                funding_before[symbol] = str(row["availableAt"])

    backend.fetch_mark_price = AsyncMock(side_effect=backend.fetch_mark_price)
    backend.fetch_index_price = AsyncMock(side_effect=backend.fetch_index_price)
    backend.fetch_funding_rate = AsyncMock(side_effect=backend.fetch_funding_rate)

    refreshed = await adapter._refresh_stale_mark_index(observed_at=observed_at)

    assert refreshed == 4
    assert backend.fetch_mark_price.await_count == 2
    assert backend.fetch_index_price.await_count == 2
    backend.fetch_funding_rate.assert_not_awaited()
    for symbol, rows in adapter._market_data_cache.items():
        by_type = {row["objectType"]: row for row in rows}
        assert by_type["mark"]["availableAt"] != stale_at
        assert by_type["index"]["availableAt"] != stale_at
        assert by_type["funding"]["availableAt"] == funding_before[symbol]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("object_type", "method_name", "payload", "payload_key"),
    [
        ("mark", "watch_mark_price", {"last": "60001"}, "markPriceDecimal"),
        ("index", "watch_index_price", {"last": "59991"}, "indexPriceDecimal"),
        (
            "funding",
            "fetch_funding_rate",
            {
                "fundingRate": "0.0001",
                "fundingTimestamp": int(
                    (datetime.now(UTC) + timedelta(hours=8)).timestamp() * 1000
                ),
            },
            "fundingRateDecimal",
        ),
    ],
)
async def test_dedicated_market_stream_emits_one_target_scoped_object(
    object_type: str,
    method_name: str,
    payload: dict[str, object],
    payload_key: str,
) -> None:
    backend = FakeBackend()
    stream = AsyncMock(return_value=payload)
    setattr(backend, method_name, stream)
    adapter = PerpetualContext(_settings(), backend=backend)
    await adapter.connect()
    stream.reset_mock()
    captured: list[dict[str, object]] = []

    async def handler(rows: list[dict[str, object]]) -> None:
        captured.extend(rows)
        raise asyncio.CancelledError

    adapter.set_market_data_update_handler(handler)
    with pytest.raises(asyncio.CancelledError):
        await adapter._watch_market_data("BTC/USDT:USDT", object_type)

    stream.assert_awaited_once_with("BTC/USDT:USDT")
    assert len(captured) == 1
    assert captured[0]["objectType"] == object_type
    assert captured[0]["marketDataTargetId"] == "okx-perpetual-demo-market-1"
    assert payload_key in captured[0]["payload"]
    MarketDataObjectEnvelopeV1.model_validate(captured[0])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("position_side", "close_side"),
    [("long", "SELL"), ("short", "BUY")],
)
async def test_reduce_only_supports_partial_and_full_close_without_crossing_zero(
    position_side: str,
    close_side: str,
) -> None:
    backend = FakeBackend()
    backend.position_side = position_side
    adapter = PerpetualContext(_settings(), backend=backend)
    await adapter.connect()

    for quantity in ("4", "10"):
        result = await adapter.place_order_v2(
            _order(
                side=close_side,
                quantityDecimal=quantity,
                reduceOnly=True,
                positionEffect="CLOSE",
            )
        )
        assert result["status"] == "SUBMITTED"
        assert backend.created[-1]["amount"] == quantity
        assert backend.created[-1]["params"]["reduceOnly"] is True

    with pytest.raises(BrokerOrderError, match="cross zero"):
        await adapter.place_order_v2(
            _order(
                side=close_side,
                quantityDecimal="11",
                reduceOnly=True,
                positionEffect="CLOSE",
            )
        )
    wrong_side = "BUY" if close_side == "SELL" else "SELL"
    with pytest.raises(BrokerOrderError, match="cross zero"):
        await adapter.place_order_v2(
            _order(
                side=wrong_side,
                quantityDecimal="1",
                reduceOnly=True,
                positionEffect="CLOSE",
            )
        )


@pytest.mark.asyncio
async def test_cancel_is_target_and_instrument_scoped() -> None:
    backend = FakeBackend()
    adapter = PerpetualContext(_settings(), backend=backend)
    await adapter.connect()

    result = await adapter.cancel_order_v2(
        {
            "commandId": "cancel-1",
            "executionTargetId": "okx-perpetual-demo-paper-1",
            "brokerOrderId": "order-1",
            "instrumentId": "crypto-perpetual:BTC-USDT:USDT:OKX",
        }
    )
    assert result["status"] == "CANCELLED"
    assert backend.cancelled == [("order-1", "BTC/USDT:USDT")]


@pytest.mark.asyncio
async def test_private_mutation_outcomes_never_download_order_results() -> None:
    adapter = PerpetualContext(_settings(), backend=FakeBackend())
    await adapter.connect()
    adapter._client.create_order = AsyncMock(side_effect=BrokerConnectionError("Timed out"))
    adapter._client.cancel_order = AsyncMock(return_value={"id": "order-1", "info": {"ordId": "order-1", "sCode": "0"}})
    adapter._client.fetch_order = AsyncMock(side_effect=AssertionError("No order downloads"))
    adapter._client.fetch_order_by_client_id = AsyncMock(side_effect=AssertionError("No order scans"))
    with pytest.raises(BrokerOrderError) as unknown:
        await adapter.place_order_v2(_order())
    assert unknown.value.code == "order_outcome_unknown"
    with pytest.raises(BrokerOrderError) as pending:
        await adapter.cancel_order_v2({
            "commandId": "cancel-ack",
            "executionTargetId": "okx-perpetual-demo-paper-1",
            "brokerOrderId": "order-1",
            "instrumentId": "crypto-perpetual:BTC-USDT:USDT:OKX",
        })
    assert pending.value.code == "cancel_outcome_unknown"
    adapter._client.create_order.assert_awaited_once()
    adapter._client.cancel_order.assert_awaited_once()
    adapter._client.fetch_order.assert_not_awaited()
    adapter._client.fetch_order_by_client_id.assert_not_awaited()
    await adapter.close()
