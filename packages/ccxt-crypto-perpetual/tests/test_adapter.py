from __future__ import annotations

import asyncio
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock, Mock

import pytest
import pytest_asyncio
from ati_shared_sdk.common.schemas.crypto_perpetual import (
    FundingLedgerEntryV1,
    PerpetualPositionRiskV1,
)
from ati_shared_sdk.common.schemas.multi_asset_market_data import (
    MarketDataObjectEnvelopeV1,
)

from algo_trader_broker_sdk import BrokerCapabilityError, BrokerConnectionError, BrokerContractError, BrokerOrderError
from algo_trader_broker_adapter_ccxt_crypto_perpetual import PerpetualContext
from algo_trader_broker_adapter_ccxt_crypto_perpetual.adapter import (
    _FUNDING_REFRESH_INTERVAL_SECONDS,
)
from algo_trader_broker_adapter_ccxt_crypto_perpetual.client import (
    OKXDemoPerpetualClient,
)
from algo_trader_broker_adapter_ccxt_crypto_perpetual.order_snapshot import read_order_snapshot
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


@pytest.mark.asyncio
async def test_order_snapshot_looks_up_client_id_and_requires_complete_native_fills():
    client_id = "ati123"
    symbol, native_id = "BTC/USDC:USDC", "BTC-USDC-SWAP"
    order = {"info": {"ordId":"10001", "instId":native_id, "clOrdId":client_id,
                      "uTime":"1770000001000", "state":"filled", "side":"sell", "accFillSz":"1.23"}}
    row = {"ordId":"10001","instId":native_id,"tradeId":"201","side":"sell","fillTime":"1770000001000",
           "fillSz":"1.23","fillPx":"60900.1","fee":"-0.086","feeCcy":"USDC"}
    read = AsyncMock(side_effect=[order, [{"info": row}]])
    result = await read_order_snapshot(read, symbol, native_id, client_id)
    assert result == (order, [{"info": row}])
    assert [call.args for call in read.await_args_list] == [
        ("fetch_order", client_id, symbol, {"clientOrderId":client_id}),
        ("fetch_order_trades", "10001", symbol, None, 100),
    ]

    read.side_effect = [order, [{"info": {**row,"fillSz":"0.61"}}]]
    with pytest.raises(BrokerConnectionError, match="incomplete native executions"):
        await read_order_snapshot(read, symbol, native_id, client_id)

    large_order = {"info": {**order["info"], "accFillSz":"1.01"}}
    fills = [{"info": {**row, "tradeId":str(i), "billId":str(999-i), "fillSz":"0.01"}}
             for i in range(101)]
    read.reset_mock(side_effect=True)
    read.side_effect = [large_order, fills[:100], fills[100:]]
    assert await read_order_snapshot(read, symbol, native_id, client_id) == (large_order, fills)
    assert read.await_args.args == ("fetch_order_trades", "10001", symbol, None, 100, {"after":"900"})


@pytest_asyncio.fixture
async def contexts():
    adapters = []

    def make(settings, **kwargs):
        adapter = PerpetualContext(settings, **kwargs)
        adapters.append(adapter)
        return adapter

    yield make
    for adapter in reversed(adapters):
        if not adapter._closing:
            await adapter.close()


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


def test_settings_default_to_demo_one_way_isolated_2x() -> None:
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


@pytest.mark.asyncio
async def test_okx_live_linear_swap_transport_reads_distinct_usdc_product() -> None:
    pytest.importorskip("ccxt.pro")
    live_settings = {"live": True, "sandbox": False, "allowed_symbols": ["BTC/USDC:USDC"],
                     "execution_target_id": "", "market_data_target_id": ""}
    config = CCXTCryptoPerpetualSettings.from_mapping(
        _settings(**live_settings)
    )
    client = OKXDemoPerpetualClient(config)
    try:
        assert config.execution_target_id.startswith("okx-perpetual-live-")
        other = CCXTCryptoPerpetualSettings.from_mapping(_settings(**live_settings, api_key="other-offline-key"))
        assert other.execution_target_id != config.execution_target_id
        assert client._private_ws_exchanges["orders"].get_url("orders", "private").startswith("wss://ws.okx.com")
        assert "x-simulated-trading" not in client._exchange.headers
        market = client._exchange.parse_market({
            "instId": "BTC-USDC-SWAP", "instType": "SWAP", "uly": "BTC-USDC",
            "settleCcy": "USDC", "ctVal": "0.01", "ctMult": "1", "ctValCcy": "BTC",
            "ctType": "linear", "lotSz": "0.01", "minSz": "0.01", "tickSz": "0.1", "state": "live",
        })
        client._exchange.fetch_markets = AsyncMock(return_value=[market])
        loaded = await client.load_markets()
        rules = PerpetualMarketRules.from_ccxt("BTC/USDC:USDC", loaded["BTC/USDC:USDC"])
        assert rules.quantize_contracts("0.23") == Decimal("0.23")
        assert rules.native_instrument_id == "BTC-USDC-SWAP"
        client._exchange.request = AsyncMock(return_value={
            "code": "0", "data": [{"ordId": "test-swap-live", "clOrdId": "offline", "sCode": "0"}],
        })
        await client.create_order("BTC/USDC:USDC", "limit", "sell", "0.23", "60000",
                                  {"tdMode": "isolated", "posSide": "net", "reduceOnly": True, "clOrdId": "offline"})
        assert client._exchange.request.await_count == 1
        args = client._exchange.request.await_args.args
        assert args[:3] == ("trade/batch-orders", "private", "POST")
        assert len(args[3]) == 1
        payload = args[3][0]
        assert payload["instId"] == "BTC-USDC-SWAP"
        assert payload["sz"] == "0.23"
        assert payload["reduceOnly"] is True
    finally:
        await client.close()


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
    client._settings = CCXTCryptoPerpetualSettings.from_mapping(_settings())
    client._semaphore = asyncio.Semaphore(1)
    exchange = AsyncMock()
    exchange.options = {"sandboxMode": True}
    exchange.headers = {"x-simulated-trading": "1"}
    exchange.urls = {"api": {"rest": "https://www.okx.com"}}
    exchange.hostname = "www.okx.com"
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
    orders.watch_private_frame.side_effect = TimeoutError("ping-pong timed out")

    with pytest.raises(BrokerConnectionError) as captured:
        await client._watch("watch_private_frame", "orders", boundary="private_orders")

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

    async def sibling_reset(_stream: str) -> None:
        client._websocket_generations["private_orders"] = 3
        raise RuntimeError("closed by sibling")

    orders.watch_private_frame.side_effect = sibling_reset
    with pytest.raises(BrokerConnectionError) as sibling:
        await client._watch("watch_private_frame", "orders", boundary="private_orders")
    assert sibling.value.details["websocketResetHandled"] is True
    assert sibling.value.details["resetPerformed"] is False
    orders.close.assert_not_awaited()


@pytest.mark.asyncio
async def test_perpetual_client_loads_only_swap_and_index_markets() -> None:
    client = object.__new__(OKXDemoPerpetualClient)
    client._settings = CCXTCryptoPerpetualSettings.from_mapping(_settings())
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
    position = {"info": backend.position_row()}
    native_field = {
        "indexPrice": "idxPx", "liquidationPrice": "liqPx", "initialMargin": "imr",
        "maintenanceMargin": "mmr", "marginRatio": "mgnRatio", "maintenanceTierId": "tier",
    }[field]
    position["info"].pop(native_field)
    rules = PerpetualMarketRules.from_ccxt("BTC/USDT:USDT", market("BTC/USDT:USDT"))

    with pytest.raises(ValueError, match="required risk fields"):
        position_payload(
            position,
            rules=rules,
            account_id="okx-demo-perpetual",
            execution_target_id="okx-perpetual-demo-paper-1",
        )


@pytest.mark.asyncio
async def test_connect_uses_current_private_snapshots_and_preserves_unknown_funding(contexts) -> None:
    adapter = contexts(_settings(), backend=FakeBackend())
    await adapter.connect()
    try:
        assert adapter.connection_state_snapshot().state == "trading_ready"
        assert adapter.adapter_id == "ccxt_crypto"
        assert not hasattr(adapter, "manifest")
        assert not hasattr(adapter, "capabilities")
        assert adapter.connection_diagnostics()["privateObservationsReady"] is True
        assert adapter.connection_diagnostics()["fundingLedgerCoverage"] == "unavailable"
        summary = {item.tag: item.value for item in await adapter.get_account_summary()}
        assert summary == {"AssetClass": "CRYPTO_PERPETUAL", "NetLiquidation": "1000",
                           "AvailableFunds": "700", "InitialMargin": "300"}
        positions = await adapter.get_positions()
        assert positions[0].position == 10
        risks = await adapter.position_risk_v1()
        assert risks[0]["baseExposureDecimal"] == "0.1"
        assert risks[0]["markNotionalDecimal"] == "6000"
        assert risks[0]["liquidationDistanceDecimal"] == "0.5"
        PerpetualPositionRiskV1.model_validate(risks[0])
        with pytest.raises(BrokerCapabilityError, match="itemized funding receipts"):
            await adapter.funding_ledger_v1()
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_live_funding_bills_preserve_signed_usdc_amounts(contexts) -> None:
    symbol = "BTC/USDC:USDC"
    backend = FakeBackend()
    now_ms = str(int((datetime.now(UTC) - timedelta(minutes=1)).timestamp() * 1000))
    native = market(symbol)
    native.update(id="BTC-USDC-SWAP", settle="USDC")

    async def read_bills(native_id: str, subtype: str) -> list[dict[str, str]]:
        assert native_id == "BTC-USDC-SWAP"
        return [{
            "billId": f"bill-{subtype}",
            "instId": native_id,
            "instType": "SWAP",
            "subType": subtype,
            "ccy": "USDC",
            "pnl": "-0.01234567" if subtype == "173" else "0.02345678",
            "ts": now_ms,
        }]

    backend.fetch_funding_bills = read_bills
    adapter = contexts(_settings(sandbox=False, live=True, allowed_symbols=symbol,
                                execution_target_id="", market_data_target_id=""), backend=backend)
    adapter._connected = True
    adapter._rules = {symbol: PerpetualMarketRules.from_ccxt(symbol, native)}
    assert adapter.funding_ledger_coverage() == "broker_bill_read"

    entries = [FundingLedgerEntryV1.model_validate(row) for row in await adapter.funding_ledger_v1()]

    assert [(entry.currency, entry.amount_decimal) for entry in entries] == [
        ("USDC", "-0.01234567"), ("USDC", "0.02345678"),
    ]
    assert all(entry.source == "BROKER_ACTUAL" for entry in entries)
    assert all(entry.funding_rate_decimal is None and entry.signed_contracts_decimal is None
               and entry.mark_notional_decimal is None for entry in entries)


@pytest.mark.asyncio
async def test_empty_private_position_snapshot_is_flat(contexts) -> None:
    backend = FakeBackend()
    backend.position_contracts = "0"
    adapter = contexts(_settings(), backend=backend)
    await adapter.connect()
    try:
        assert await adapter.get_positions() == []
        assert await adapter.position_risk_v1() == []
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_stale_private_observations_block_using_only_local_state(contexts) -> None:
    backend = FakeBackend()
    adapter = contexts(_settings(), backend=backend)
    await adapter.connect()
    adapter._account.observed_at = time.monotonic() - 121
    try:
        with pytest.raises(BrokerConnectionError, match="incomplete or stale"):
            await adapter.place_order_v2(_order())
        with pytest.raises(BrokerConnectionError, match="incomplete or stale"):
            await adapter.get_account_summary()
        assert backend.created == []
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_startup_waits_for_snapshot_pages_and_swap_order_ack(contexts) -> None:
    backend = FakeBackend()
    backend.order_ack.clear()
    await backend.private_frames["positions"].put(backend.snapshot("positions", last=False))
    adapter = contexts(_settings(), backend=backend)
    start = asyncio.create_task(adapter.connect())
    try:
        await asyncio.sleep(0.01)
        assert not start.done()
        assert not adapter.connection_diagnostics()["privateObservationsReady"]
        page = backend.snapshot("positions", page=2)
        page["data"] = []
        await backend.private_frames["positions"].put(page)
        await asyncio.sleep(0.01)
        assert not start.done()
        backend.order_ack.set()
        await asyncio.wait_for(start, 1)
        assert (await adapter.get_positions())[0].position == 10
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_missing_position_risk_is_not_reported_as_flat(contexts) -> None:
    backend = FakeBackend()
    frame = backend.snapshot("positions")
    frame["data"][0].pop("imr")
    frame["data"][0].pop("tier")
    await backend.private_frames["positions"].put(frame)
    adapter = contexts(_settings(), backend=backend)
    await adapter.connect()
    try:
        assert (await adapter.get_positions())[0].position == 10
        assert (await adapter.get_account_pnl())["unrealized_pnl"] == 500
        with pytest.raises(BrokerConnectionError, match="risk fields are incomplete"):
            await adapter.position_risk_v1()
        with pytest.raises(BrokerOrderError) as blocked:
            await adapter.place_order_v2(_order())
        assert blocked.value.code == "position_risk_unknown"
        assert backend.created == []
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_market_data_heartbeat_keeps_successful_target_refreshes(contexts) -> None:
    backend = FakeBackend()
    adapter = contexts(_settings(), backend=backend)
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
async def test_order_reuses_runtime_policy_until_full_interval(contexts) -> None:
    backend = FakeBackend()
    backend.load_markets = AsyncMock(wraps=backend.load_markets)
    adapter = contexts(
        _settings(full_reconcile_interval_seconds=900), backend=backend
    )
    await adapter.connect()
    backend.load_markets.reset_mock()
    adapter._last_runtime_validation_monotonic = time.monotonic() - 120

    await adapter.place_order_v2(_order())

    backend.load_markets.assert_not_awaited()
    await adapter.close()


@pytest.mark.asyncio
async def test_startup_failure_recovers_without_restarting_unified_adapter(
    monkeypatch: pytest.MonkeyPatch, contexts) -> None:
    adapter = contexts(_settings(), backend=FakeBackend())
    validate = adapter._validate_runtime_contract
    async def validate_after_failure(*, force):
        if adapter._validate_runtime_contract.await_count == 1:
            raise BrokerConnectionError("transient timeout")
        return await validate(force=force)

    adapter._validate_runtime_contract = AsyncMock(side_effect=validate_after_failure)
    monkeypatch.setattr(
        "algo_trader_broker_adapter_ccxt_crypto_perpetual.adapter.random.uniform",
        lambda _start, _end: 0.0,
    )

    with pytest.raises(BrokerConnectionError, match="transient timeout"):
        await adapter.start()

    await asyncio.wait_for(adapter._recovery_task, timeout=2)

    assert adapter.connection_diagnostics()["state"] == "trading_ready"
    assert adapter.connection_state_snapshot().reconnect_reason == "startup_recovered"
    assert adapter._validate_runtime_contract.await_count == 2
    await adapter.close()


@pytest.mark.asyncio
async def test_connect_blocks_hedged_cross_or_non_2x_state(contexts) -> None:
    for field, value in (
        ("hedged", True),
        ("margin_mode", "cross"),
        ("leverage", "3"),
    ):
        backend = FakeBackend()
        setattr(backend, field, value)
        adapter = contexts(_settings(), backend=backend)
        with pytest.raises(BrokerConnectionError):
            await adapter.connect()
        assert adapter.connection_state_snapshot().state == "blocked"


@pytest.mark.asyncio
async def test_connect_blocks_spot_only_account_mode_before_ordering(contexts) -> None:
    backend = FakeBackend()
    backend.account_level = "1"
    adapter = contexts(_settings(), backend=backend)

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
async def test_clock_skew_is_measured_at_time_response_boundary(contexts) -> None:
    backend = FakeBackend()
    original = backend.fetch_leverage

    async def delayed_leverage(symbol: str) -> dict[str, object]:
        await asyncio.sleep(0.3)
        return await original(symbol)

    backend.fetch_leverage = delayed_leverage
    adapter = contexts(
        _settings(clock_skew_block_ms=250),
        backend=backend,
    )

    await adapter.connect()

    assert adapter.connection_state_snapshot().state == "trading_ready"


@pytest.mark.asyncio
async def test_clock_skew_above_stop_threshold_blocks_startup(contexts) -> None:
    backend = FakeBackend()

    async def skewed_time() -> int:
        return int(datetime.now(UTC).timestamp() * 1000) + 2_000

    backend.fetch_time = skewed_time
    adapter = contexts(
        _settings(clock_skew_block_ms=1_000),
        backend=backend,
    )

    with pytest.raises(BrokerConnectionError, match="clock skew"):
        await adapter.connect()

    assert adapter.connection_state_snapshot().state == "blocked"
    await adapter.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(("field", "value", "error"), [
    ("leverage", "3", "drifted"), ("tick_size", "0.2", "metadata changed"),
])
async def test_order_blocks_runtime_policy_or_metadata_drift(field, value, error, contexts) -> None:
    backend = FakeBackend()
    adapter = contexts(_settings(), backend=backend)
    await adapter.connect()
    adapter._last_runtime_validation_monotonic = time.monotonic() - 901
    setattr(backend, field, value)
    try:
        with pytest.raises(BrokerConnectionError, match=error):
            await adapter.place_order_v2(_order())
        assert adapter.connection_state_snapshot().state == "blocked"
        assert not adapter.connection_diagnostics()["privateObservationsReady"]
        assert backend.created == []
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_private_stream_loss_requires_fresh_pushed_state(monkeypatch, contexts) -> None:
    backend = FakeBackend()
    adapter = contexts(_settings(), backend=backend)
    connection_states = []
    disconnected = asyncio.Event()

    def record_state(state, payload):
        connection_states.append((state, dict(payload)))
        if state == "disconnected":
            disconnected.set()

    adapter.add_connection_listener(record_state)
    await adapter.connect()
    initial_generation = adapter.connection_diagnostics()["privateObservationGeneration"]
    backend.order_ack.clear()
    await backend.private_frames["positions"].put(TimeoutError("test"))
    try:
        await asyncio.wait_for(disconnected.wait(), 1)
        assert not adapter.connection_diagnostics()["privateObservationsReady"]
        assert adapter.connection_state_snapshot().state == "blocked"
        assert adapter.connection_diagnostics()["lastStreamFailure"]["stream"] == "positions"
        with pytest.raises(BrokerOrderError):
            await adapter.place_order_v2(_order())
        backend.order_ack.set()
        await asyncio.wait_for(adapter._recovery_task, 2)
        assert backend.private_resets == 1
        assert adapter.connection_diagnostics()["privateObservationGeneration"] > initial_generation
        assert adapter.connection_diagnostics()["privateObservationsReady"]
        assert connection_states[-1][0] == "connected"
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_v2_order_compiles_only_reviewed_native_params(contexts) -> None:
    backend = FakeBackend()
    adapter = contexts(_settings(), backend=backend)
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
async def test_ioc_is_compiled_into_the_native_order_request(contexts) -> None:
    backend = FakeBackend()
    adapter = contexts(_settings(), backend=backend)
    await adapter.connect()

    await adapter.place_order_v2(_order(timeInForce="IOC"))

    assert backend.created[0]["params"]["timeInForce"] == "IOC"


@pytest.mark.asyncio
async def test_reduce_only_requires_close_and_broker_contract_step(contexts) -> None:
    backend = FakeBackend()
    adapter = contexts(_settings(), backend=backend)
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
async def test_market_objects_have_target_sequence_and_distinct_types(contexts) -> None:
    adapter = contexts(_settings(), backend=FakeBackend())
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
async def test_market_data_heartbeat_refreshes_only_stale_mark_and_index(contexts) -> None:
    backend = FakeBackend()
    adapter = contexts(_settings(), backend=backend)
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
    payload_key: str, contexts) -> None:
    backend = FakeBackend()
    adapter = contexts(_settings(), backend=backend)
    await adapter.connect()
    await adapter._stop_streams()
    stream = AsyncMock(return_value=payload)
    setattr(backend, method_name, stream)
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
    close_side: str, contexts) -> None:
    backend = FakeBackend()
    backend.position_side = position_side
    adapter = contexts(_settings(), backend=backend)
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
async def test_cancel_is_target_and_instrument_scoped(contexts) -> None:
    backend = FakeBackend()
    adapter = contexts(_settings(), backend=backend)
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
async def test_private_mutation_outcomes_never_download_order_results(contexts) -> None:
    adapter = contexts(_settings(), backend=FakeBackend())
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


@pytest.mark.asyncio
async def test_native_sdk_preserves_private_page_order_and_rejects_retired_connection() -> None:
    pytest.importorskip("ccxt.pro")
    client = OKXDemoPerpetualClient(CCXTCryptoPerpetualSettings.from_mapping(_settings()))
    exchange = client._private_ws_exchanges["positions"]
    socket = Mock()
    first = FakeBackend().snapshot("positions", last=False)
    last = FakeBackend().snapshot("positions", page=2)
    last["data"] = []
    exchange.authenticate = AsyncMock()
    exchange.fetch = AsyncMock(side_effect=AssertionError("unexpected HTTP request"))

    async def receive_frames(_url, _message_hash, _request, _subscribe_hash):
        exchange.handle_message(socket, first)
        exchange.handle_message(socket, last)

    exchange.watch = AsyncMock(side_effect=receive_frames)
    try:
        assert await client.watch_private_frame("positions") == first
        assert await client.watch_private_frame("positions") == last
        exchange.watch.assert_awaited_once_with(
            "wss://wspap.okx.com:8443/ws/v5/private?brokerId=9999",
            "positions", {"op": "subscribe", "args": [{"channel": "positions", "instType": "SWAP"}]},
            "positions",
        )
        exchange.fetch.assert_not_awaited()
        orders = client._private_ws_exchanges["orders"]
        orders.handle_message(socket, {"event": "subscribe", "arg": {"channel": "orders", "instType": "SPOT"}})
        assert not client._orders_subscribed.is_set()
        orders.handle_message(socket, {"event": "subscribe", "arg": {"channel": "orders", "instType": "SWAP"}})
        await asyncio.wait_for(client.wait_order_subscription(), 0.1)
        await client.close_private_streams()
        assert not client._orders_subscribed.is_set()
        orders.handle_message(socket, {"event": "subscribe", "arg": {"channel": "orders", "instType": "SWAP"}})
        exchange.handle_message(socket, last)
        assert not client._orders_subscribed.is_set()
        assert not client._private_frames["positions"]
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_order_and_fill_callbacks_are_scoped_and_deduplicated(contexts) -> None:
    backend = FakeBackend()
    adapter = contexts(_settings(), backend=backend)
    published = []
    seen = asyncio.Event()

    async def publish(update):
        published.append(update)
        seen.set()

    adapter.set_trade_update_handler(publish)
    await adapter.connect()
    now = str(int(time.time() * 1000))
    order = {
        "instId": "BTC-USDT-SWAP", "ordId": "o-1", "clOrdId": "native-id",
        "side": "buy", "state": "filled", "sz": "2", "accFillSz": "2",
        "avgPx": "55000", "uTime": now, "tradeId": "f-1", "fillTime": now,
        "fillSz": "1", "fillPx": "55000", "fee": "-20", "feeCcy": "USDT",
    }
    frame = {"arg": {"channel": "orders", "instType": "SWAP", "uid": "demo-uid"}, "data": [
        order,
        {**order, "tradeId": "f-2", "fillFee": "-0.12", "fillFeeCcy": "USDT"},
        order,
        {**order, "state": "live", "uTime": str(int(now) - 1), "fillSz": "", "tradeId": ""},
        {**order, "instId": "BTC-USDT", "ordId": "o-spot"},
    ]}
    await backend.private_frames["orders"].put(frame)
    await asyncio.wait_for(seen.wait(), 1)
    assert await adapter.request_open_orders() == []
    assert [item.adapter_order_id for item in await adapter.request_completed_orders()] == ["o-1"]
    executions = await adapter.request_executions()
    assert [(item.adapter_execution_id, item.commission) for item in executions] == [
        ("f-1", None), ("f-2", 0.12),
    ]
    assert all(item.status is None for item in executions)
    assert executions[1].adapter_metadata["native"] == {
        "venue": "OKX", "fillPriceDecimal": "55000", "fillQuantityDecimal": "1",
        "fee": {"amount": "0.12", "currency": "USDT"},
    }
    assert len(published) == 3


@pytest.mark.asyncio
async def test_skipped_position_page_and_different_account_are_rejected(contexts) -> None:
    backend = FakeBackend()
    adapter = contexts(_settings(), backend=backend)
    await backend.private_frames["positions"].put(backend.snapshot("positions", page=2))
    with pytest.raises(BrokerConnectionError, match="skipped a page"):
        await adapter.connect()
    assert not adapter.connection_diagnostics()["privateObservationsReady"]
    assert backend.created == []

    another_backend = FakeBackend()
    wrong = another_backend.snapshot("balance")
    wrong["arg"]["uid"] = "different-account"
    await another_backend.private_frames["balance"].put(wrong)
    another = contexts(_settings(), backend=another_backend)
    with pytest.raises(BrokerConnectionError, match="does not match the bound subscription"):
        await another.connect()
    assert not another.connection_diagnostics()["privateObservationsReady"]
    assert another_backend.created == []
