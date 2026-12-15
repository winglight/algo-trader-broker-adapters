from __future__ import annotations

import asyncio
from collections import deque
from copy import deepcopy
from datetime import UTC, datetime, timedelta

import pytest
from unittest.mock import AsyncMock, Mock
from algo_trader_broker_adapter_ccxt_crypto import CCXTCryptoAdapter
from algo_trader_broker_sdk import BrokerConnectionError, BrokerOrderError

from .fakes import BALANCE, MARKETS, ORDER, FakeClient, settings


@pytest.mark.asyncio
async def test_historical_bars_paginate_across_ccxt_default_page_limit() -> None:
    start = datetime(2026, 8, 17, tzinfo=UTC)
    interval = timedelta(minutes=5)
    rows = [
        [
            int((start + index * interval).timestamp() * 1000),
            "1",
            "2",
            "0.5",
            "1.5",
            "10",
        ]
        for index in range(250)
    ]

    class _PagedClient(FakeClient):
        async def fetch_ohlcv(self, symbol, timeframe, since=None, limit=None):
            self.calls.append(("fetch_ohlcv", (symbol, timeframe, since, limit)))
            eligible = [row for row in rows if since is None or row[0] >= since]
            return eligible[: limit or 100]

    backend = _PagedClient()
    adapter = CCXTCryptoAdapter(settings(), backend=backend)
    adapter._connected = True
    end = start + 249 * interval

    bars = await adapter.get_historical_data(
        {"symbol": "BTC/USDT"},
        end_datetime=end.isoformat(),
        duration="2 D",
        bar_size="5 mins",
    )

    assert len(bars) == 250
    assert bars[0].time == start
    assert bars[-1].time == end
    fetch_calls = [call for call in backend.calls if call[0] == "fetch_ohlcv"]
    assert len(fetch_calls) == 3
    assert all(call[1][3] == 100 for call in fetch_calls)


@pytest.mark.asyncio
async def test_unified_adapter_exposes_and_routes_both_target_isolated_domains() -> None:
    adapter = CCXTCryptoAdapter(
        settings(
            perpetual_enabled=True,
            perpetual_allowed_symbols="BTC/USDT:USDT,ETH/USDT:USDT",
            perpetual_execution_target_id="okx-perpetual-demo-paper-1",
            perpetual_market_data_target_id="okx-perpetual-demo-market-1",
            perpetual_fixed_leverage=2,
        ),
        backend=FakeClient(),
        perpetual_backend=object(),
    )
    manifest = adapter.manifest()
    assert manifest.adapter_id == "ccxt_crypto"
    assert manifest.capabilities.asset_classes == {
        "CRYPTO_SPOT",
        "CRYPTO_PERPETUAL",
    }
    assert "multi_account" in manifest.capabilities.account_features
    assert manifest.capabilities.native["executionTargets"] == {
        "CRYPTO_SPOT": "okx-spot-demo-paper-1",
        "CRYPTO_PERPETUAL": "okx-perpetual-demo-paper-1",
    }
    assert adapter._perpetual is not None
    adapter._connected = True
    adapter._perpetual.place_order_v2 = AsyncMock(return_value={"status": "SUBMITTED"})

    result = await adapter.place_order_v2({"executionTargetId": "okx-perpetual-demo-paper-1"})

    assert result == {"status": "SUBMITTED"}
    adapter._perpetual.place_order_v2.assert_awaited_once()

    connection_events = []
    adapter.add_connection_listener(
        lambda state, payload: connection_events.append((state, dict(payload)))
    )
    adapter._perpetual.disconnect = AsyncMock()
    await adapter.disconnect(reason="test_unified_disconnect")

    adapter._perpetual.disconnect.assert_awaited_once_with("test_unified_disconnect")
    assert adapter.connection_state_snapshot().state == "disconnected"
    assert connection_events[-1][1]["executionTargetId"] == "okx-spot-demo-paper-1"
    assert connection_events[-1][1]["marketDataTargetId"] == "okx-spot-demo-market-1"

    market_handler = AsyncMock()
    adapter._perpetual.set_market_data_update_handler = Mock()
    adapter.set_market_data_update_handler(market_handler)
    adapter._perpetual.set_market_data_update_handler.assert_called_once_with(market_handler)


@pytest.mark.asyncio
async def test_spot_outage_does_not_block_perpetual_risk_view() -> None:
    adapter = CCXTCryptoAdapter(settings(perpetual_enabled=True),
        backend=FakeClient(), perpetual_backend=object())
    adapter._perpetual.position_risk_v1 = AsyncMock(return_value=[])
    assert await adapter.position_risk_v1("okx-perpetual-demo-paper-1") == []
    adapter._perpetual.position_risk_v1.assert_awaited_once()


@pytest.mark.asyncio
async def test_spot_stream_reconnect_uses_bounded_backoff(monkeypatch) -> None:
    adapter = CCXTCryptoAdapter(settings(), backend=FakeClient())
    adapter._connected = True
    adapter._load_and_validate_markets = AsyncMock(side_effect=[
        BrokerConnectionError("metadata unavailable"), BrokerConnectionError("metadata unavailable"),
        asyncio.CancelledError()])
    sleep = AsyncMock()
    monkeypatch.setattr("algo_trader_broker_adapter_ccxt_crypto.adapter.asyncio.sleep", sleep)
    monkeypatch.setattr("algo_trader_broker_adapter_ccxt_crypto.adapter.random.uniform", lambda *_: 0)
    with pytest.raises(asyncio.CancelledError):
        await adapter._recover_private_streams()
    assert [item.args[0] for item in sleep.await_args_list] == [1.0, 2.0, 4.0]


def order_payload(**overrides):
    payload = {
        "schemaVersion": "broker-order-request.v2",
        "commandId": "command-1",
        "clientOrderId": "client123",
        "executionTargetId": "okx-spot-demo-paper-1",
        "instrumentId": "crypto-spot:BTC-USDT:OKX",
        "side": "BUY",
        "orderType": "MARKET",
        "quantityDecimal": "0.001",
        "limitPriceDecimal": None,
        "stopPriceDecimal": None,
        "timeInForce": "GTC",
        "reduceOnly": False,
        "positionEffect": "AUTO",
        "positionGroupId": "crypto-canary",
        "legId": None,
    }
    payload.update(overrides)
    return payload


@pytest.mark.asyncio
async def test_deployed_profile_starts_with_market_account_and_order_access() -> None:
    backend = FakeClient()
    adapter = CCXTCryptoAdapter(settings(), backend=backend)
    await adapter.start()

    assert adapter.connection_state_snapshot().state == "trading_ready"
    assert await adapter.market_metadata_v2()
    assert await adapter.request_market_snapshot({"symbol": "BTC/USDT"})
    assert await adapter.request_open_orders() == []
    await adapter.close()


@pytest.mark.asyncio
async def test_perpetual_contract_qualification_and_market_snapshot() -> None:
    adapter = CCXTCryptoAdapter(
        settings(perpetual_enabled=True),
        backend=FakeClient(),
        perpetual_backend=object(),
    )
    adapter._connected = True
    adapter._perpetual.ensure_connected = AsyncMock()
    adapter._perpetual.market_metadata_v2 = AsyncMock(
        return_value=[
            {
                "symbol": "BTC/USDT:USDT",
                "instrumentId": "crypto-perpetual:BTC-USDT:USDT:OKX",
                "nativeInstrumentId": "BTC-USDT-SWAP",
                "settlementCurrency": "USDT",
                "tickSize": "0.1",
            }
        ]
    )
    adapter._perpetual.fetch_ticker = AsyncMock(return_value={
        "bid": 120000.0, "ask": 120000.2, "last": 120000.1,
        "timestamp": int(datetime(2026, 8, 20, 1, tzinfo=UTC).timestamp() * 1000),
    })
    adapter._perpetual.fetch_ohlcv = AsyncMock(
        return_value=[[1787184000000, "119900", "120100", "119800", "120000", "12.5"]]
    )

    qualified = await adapter.qualify_contract({"symbol": "BTC/USDT:USDT"})
    snapshot = await adapter.request_market_snapshot({"symbol": "BTC/USDT:USDT"})
    bars = await adapter.get_historical_data(
        {"symbol": "BTC/USDT:USDT"},
        end_datetime="2026-08-20T00:00:00+00:00",
        duration="1 D",
        bar_size="5 mins",
    )

    assert qualified == {
        "symbol": "BTC/USDT:USDT",
        "secType": "CRYPTO_PERPETUAL",
        "exchange": "OKX",
        "currency": "USDT",
        "localSymbol": "BTC-USDT-SWAP",
        "instrumentId": "crypto-perpetual:BTC-USDT:USDT:OKX",
        "minTick": "0.1",
    }
    assert snapshot == {
        "symbol": "BTC/USDT:USDT",
        "bid": 120000.0,
        "ask": 120000.2,
        "last": 120000.1,
        "timestamp": "2026-08-20T01:00:00Z",
        "quoteTimestamp": "2026-08-20T01:00:00Z",
    }
    assert len(bars) == 1
    assert bars[0].close == 120000.0
    adapter._perpetual.fetch_ohlcv.assert_awaited_once_with(
        "BTC/USDT:USDT",
        "5m",
        since=1787097600000,
        limit=100,
    )


@pytest.mark.asyncio
async def test_spot_starts_when_internal_perpetual_context_is_blocked() -> None:
    backend = FakeClient()
    adapter = CCXTCryptoAdapter(
        settings(perpetual_enabled=True),
        backend=backend,
        perpetual_backend=object(),
    )
    adapter._perpetual.start = AsyncMock(
        side_effect=BrokerConnectionError(
            "unsupported account mode",
            details={"code": "perpetual_account_mode_unsupported"},
        )
    )
    adapter._perpetual.close = AsyncMock()

    await adapter.start()

    assert adapter.connection_state_snapshot().state == "trading_ready"
    adapter._perpetual.start.assert_awaited_once()
    await adapter.close()


@pytest.mark.asyncio
async def test_spot_clock_skew_uses_the_successful_request_midpoint() -> None:
    backend = FakeClient()
    backend.fetch_time_sample = AsyncMock(
        return_value=(1_786_867_200_000, 1_786_867_199_900, 1_786_867_200_100)
    )
    adapter = CCXTCryptoAdapter(
        settings(clock_skew_block_ms=250),
        backend=backend,
    )

    assert await adapter._clock_skew_ms() == 0


@pytest.mark.asyncio
async def test_order_and_execution_reads_use_only_received_spot_callbacks() -> None:
    backend = FakeClient()
    adapter = CCXTCryptoAdapter(settings(), backend=backend)
    await adapter.start()
    calls_after_start = list(backend.calls)

    assert await adapter.request_open_orders() == []
    assert await adapter.request_completed_orders() == []
    terminal = {**ORDER, "status": "closed", "filled": "0.001"}
    backend.order_updates.put_nowait([terminal, ORDER])
    backend.execution_updates.put_nowait([{
        "id": "fill-1", "order": ORDER["id"], "symbol": "BTC/USDT", "side": "buy",
        "price": "10000", "amount": "0.001", "timestamp": ORDER["timestamp"],
        "fee": {"cost": "0.01", "currency": "USDT"},
    }])
    await asyncio.sleep(0)
    assert await adapter.request_open_orders() == []
    assert len(await adapter.request_completed_orders()) == 1
    executions = await adapter.request_executions()
    assert len(executions) == 1
    assert executions[0].adapter_execution_id == "fill-1"
    assert executions[0].commission == pytest.approx(0.01)
    accounting = executions[0].adapter_metadata["extensions"]["accounting"]
    assert accounting["realizedPnl"] == {
        "model": "matched_fill_ledger_v1",
        "currency": "USDT",
        "priceMultiplier": 1.0,
        "includeCommission": True,
    }
    assert await adapter.request_executions("2100-01-01T00:00:00+00:00") == []

    assert backend.calls == calls_after_start
    await adapter.close()


@pytest.mark.asyncio
async def test_legacy_execution_converts_base_asset_fee_to_quote_currency() -> None:
    backend = FakeClient()
    backend.execution_updates.put_nowait([{
        "id": "fill-base-fee", "order": ORDER["id"], "symbol": "BTC/USDT", "side": "buy",
        "price": "63607.9", "amount": "0.0001", "timestamp": ORDER["timestamp"],
        "fee": {"cost": "0.0000001", "currency": "BTC"},
    }])
    adapter = CCXTCryptoAdapter(settings(), backend=backend)
    await adapter.start()
    execution = (await adapter.request_executions())[0]

    assert execution.commission == pytest.approx(0.00636079)
    report = execution.message["commissionReport"]
    assert report["commission"] == pytest.approx(0.00636079)
    assert report["currency"] == "USDT"
    assert execution.adapter_metadata["native"]["fee"] == {
        "amount": "0.0000001",
        "currency": "BTC",
    }
    await adapter.close()


@pytest.mark.asyncio
async def test_public_stream_methods_follow_runner_awaitable_contract(caplog) -> None:
    caplog.set_level("INFO")
    backend = FakeClient()
    adapter = CCXTCryptoAdapter(settings(), backend=backend)
    await adapter.start()

    ticker_stream = await adapter.stream_real_time_price({"symbol": "BTC/USDT"}, snapshot=True)
    ticker = await anext(ticker_stream)
    assert ticker.symbol == "BTC/USDT"
    assert ticker.last == 10000.0

    trade_stream = await adapter.stream_tick_by_tick_data(
        {"symbol": "BTC/USDT"}, tick_type="Last", number_of_ticks=1
    )
    trade = await anext(trade_stream)
    assert trade.price == 10000.0
    assert trade.size == 0.001

    bar_stream = await adapter.stream_historical_bars({"symbol": "BTC/USDT"}, bar_size="1 min")
    bar = await anext(bar_stream)
    assert bar.close == 1.5

    events = [getattr(record, "event", None) for record in caplog.records]
    assert "broker.crypto.metadata_accepted" in events
    assert events.count("broker.crypto.public_stream_ready") == 3
    assert "broker.crypto.readiness_changed" in events

    await adapter.close()


@pytest.mark.asyncio
async def test_trade_stream_discards_cached_stale_and_duplicate_rows() -> None:
    class CachedTradeClient(FakeClient):
        async def watch_trades(self, symbol):
            self.calls.append(("watch_trades", symbol))
            now_ms = int(datetime.now(UTC).timestamp() * 1000)
            fresh = {
                "id": "fresh-1",
                "price": "10001",
                "amount": "0.002",
                "timestamp": now_ms,
            }
            return [
                {
                    "id": "stale-1",
                    "price": "9999",
                    "amount": "0.001",
                    "timestamp": now_ms - 121_000,
                },
                fresh,
                dict(fresh),
                {
                    "id": "fresh-2",
                    "price": "10002",
                    "amount": "0.003",
                    "timestamp": now_ms + 1,
                },
            ]

    adapter = CCXTCryptoAdapter(settings(), backend=CachedTradeClient())
    await adapter.start()
    stream = await adapter.stream_tick_by_tick_data({"symbol": "BTC/USDT"}, number_of_ticks=2)

    first = await anext(stream)
    second = await anext(stream)

    assert (first.price, first.size) == (10001.0, 0.002)
    assert (second.price, second.size) == (10002.0, 0.003)
    await adapter.close()


@pytest.mark.asyncio
async def test_ticker_stream_discards_cached_stale_and_duplicate_rows() -> None:
    class CachedTickerClient(FakeClient):
        def __init__(self) -> None:
            super().__init__()
            now_ms = int(datetime.now(UTC).timestamp() * 1000)
            fresh = {
                "bid": "10000",
                "ask": "10002",
                "last": "10001",
                "close": "9999",
                "timestamp": now_ms,
            }
            self.tickers = deque(
                [
                    {
                        "bid": "9998",
                        "ask": "10000",
                        "last": "9999",
                        "close": "9997",
                        "timestamp": now_ms - 121_000,
                    },
                    fresh,
                    dict(fresh),
                    {
                        "bid": "10001",
                        "ask": "10003",
                        "last": "10002",
                        "close": "9999",
                        "timestamp": now_ms + 1,
                    },
                ]
            )

        async def watch_ticker(self, symbol):
            self.calls.append(("watch_ticker", symbol))
            return self.tickers.popleft()

    adapter = CCXTCryptoAdapter(settings(), backend=CachedTickerClient())
    await adapter.start()
    stream = await adapter.stream_real_time_price({"symbol": "BTC/USDT"})

    first = await anext(stream)
    second = await anext(stream)

    assert (first.bid, first.ask, first.last) == (10000.0, 10002.0, 10001.0)
    assert (second.bid, second.ask, second.last) == (10001.0, 10003.0, 10002.0)
    await adapter.close()


@pytest.mark.asyncio
async def test_account_summary_aggregates_assets_into_stable_valuation_units() -> None:
    class ValuedBalanceClient(FakeClient):
        async def watch_balance(self):
            balance = await super().watch_balance()
            for item in balance["info"]["data"][0]["details"]:
                if item["ccy"] == "BTC":
                    item.update({"cashBal": "1", "availBal": "0.5", "eqUsd": "9900"})
                if item["ccy"] == "ETH":
                    item.update({"cashBal": "2", "availBal": "1", "eqUsd": "19800"})
                if item["ccy"] == "USDT":
                    item.update({"eqUsd": "999"})
            return balance

    backend = ValuedBalanceClient()
    adapter = CCXTCryptoAdapter(
        settings(
            api_key="key",
            secret="secret",
            passphrase="passphrase",
        ),
        backend=backend,
    )
    await adapter.start()

    summary = await adapter.get_account_summary()
    by_tag = {item.tag: item for item in summary}

    assert len(by_tag) == len(summary)
    assert by_tag["AssetClass"].value == "CRYPTO_SPOT"
    assert by_tag["AssetClass"].currency == ""
    assert by_tag["NetLiquidation"].currency == "USD"
    assert by_tag["NetLiquidation"].value == "30699"
    assert by_tag["AvailableFunds"].value == "15849"
    assert by_tag["NetLiquidationUSDT"].currency == "USDT"
    assert by_tag["NetLiquidationUSDT"].value == "31000"
    assert by_tag["NetLiquidationUSDC"].currency == "USDC"
    assert by_tag["NetLiquidationUSDC"].value == "30699"
    assert {value for name, value in backend.calls if name == "fetch_ticker"} == {
        "BTC/USDT",
        "ETH/USDT",
    }

    await adapter.close()


@pytest.mark.asyncio
async def test_market_order_uses_base_quantity_cash_and_client_identity() -> None:
    backend = FakeClient()
    adapter = CCXTCryptoAdapter(
        settings(
            api_key="key",
            secret="secret",
            passphrase="passphrase",
        ),
        backend=backend,
    )
    await adapter.start()
    result = await adapter.place_order_v2(order_payload())
    create = next(value for name, value in backend.calls if name == "create_order")
    assert create[:5] == ("BTC/USDT", "market", "buy", "0.001", None)
    assert create[5] == {"tdMode": "cash", "clOrdId": "client123", "tgtCcy": "base_ccy"}
    assert result["identity"]["brokerOrderId"] == "10001"
    assert result["clientOrderId"] == "client123"
    before_read = list(backend.calls)
    orders = await adapter.request_open_orders()
    assert any(row.adapter_order_id == "10001" for row in orders)
    assert backend.calls == before_read
    await adapter.close()


@pytest.mark.asyncio
async def test_live_usdc_spot_accepts_exact_order_and_native_fill_on_unified_book() -> None:
    backend = FakeClient()
    symbol = "BTC/USDC"
    market = deepcopy(MARKETS["BTC/USDT"])
    market["id"] = "BTC-USD"
    market["info"]["instId"] = "BTC-USD"
    backend.load_markets = AsyncMock(return_value={symbol: market})
    backend.create_order = AsyncMock(return_value={
        **ORDER, "symbol": symbol, "amount": "0.01234567",
        "info": {**ORDER["info"], "instId": "BTC-USD", "tradeQuoteCcy": "USDC"},
    })
    adapter = CCXTCryptoAdapter(settings(
        sandbox=False, live=True, allowed_symbols=symbol, execution_target_id="", market_data_target_id="",
    ), backend=backend)
    published = asyncio.Event()
    updates = []

    async def handle(update):
        if update.adapter_execution_id:
            updates.append(update)
            published.set()

    adapter.set_trade_update_handler(handle)
    try:
        await adapter.start()
        manifest = adapter.manifest()
        assert manifest.environment == "LIVE"
        target = manifest.capabilities.native["executionTargets"]["CRYPTO_SPOT"]
        result = await adapter.place_order_v2(order_payload(
            executionTargetId=target, instrumentId="crypto-spot:BTC-USDC:OKX", quantityDecimal="0.01234567",
        ))
        assert result["identity"]["executionTargetId"] == target
        assert backend.create_order.await_args.args[3] == "0.01234567"
        assert backend.create_order.await_args.args[5]["tradeQuoteCcy"] == "USDC"

        trade = {
            "id": "part-1", "order": result["identity"]["brokerOrderId"], "symbol": symbol,
            "side": "buy", "timestamp": ORDER["timestamp"], "price": 10000.1, "amount": 0.00617283,
            "info": {"instId": "BTC-USD", "tradeQuoteCcy": "USDC", "fillSz": "0.00617283",
                     "fillPx": "10000.1", "fee": "-0.00000123", "feeCcy": "BTC"},
        }
        backend.execution_updates.put_nowait([
            {**trade, "id": "other-currency", "info": {**trade["info"], "tradeQuoteCcy": "USD"}},
            trade,
        ])
        await asyncio.wait_for(published.wait(), 1)
        assert [update.adapter_execution_id for update in updates] == ["part-1"]
        assert updates[0].status is None
        assert updates[0].adapter_metadata["native"]["fillQuantityDecimal"] == "0.00617283"
        assert updates[0].adapter_metadata["native"]["fee"] == {"amount": "0.00000123", "currency": "BTC"}
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_limit_order_quantizes_and_rejects_native_parameters() -> None:
    backend = FakeClient()
    adapter = CCXTCryptoAdapter(
        settings(
            api_key="key",
            secret="secret",
            passphrase="passphrase",
        ),
        backend=backend,
    )
    await adapter.start()
    await adapter.place_order_v2(order_payload(orderType="LIMIT", limitPriceDecimal="10000.09"))
    create = next(value for name, value in backend.calls if name == "create_order")
    assert create[4] == "10000"
    assert create[5] == {"tdMode": "cash", "clOrdId": "client123"}
    await adapter.close()


@pytest.mark.asyncio
async def test_timeout_never_downloads_results_or_resubmits() -> None:
    backend = FakeClient()
    backend.create_timeout = True
    adapter = CCXTCryptoAdapter(
        settings(
            api_key="key",
            secret="secret",
            passphrase="passphrase",
        ),
        backend=backend,
    )
    await adapter.start()
    with pytest.raises(BrokerOrderError) as exc:
        await adapter.place_order_v2(order_payload())
    assert exc.value.code == "order_outcome_unknown"
    assert exc.value.details["callback_required"] is True
    assert [name for name, _ in backend.calls].count("create_order") == 1
    assert not any(name.startswith("fetch_order") for name, _ in backend.calls)
    await adapter.close()


@pytest.mark.asyncio
async def test_unresolved_timeout_is_unknown_and_suppresses_retry(caplog) -> None:
    backend = FakeClient()
    backend.create_timeout = True
    adapter = CCXTCryptoAdapter(
        settings(
            api_key="key",
            secret="secret",
            passphrase="passphrase",
        ),
        backend=backend,
    )
    await adapter.start()
    with pytest.raises(BrokerOrderError) as exc:
        await adapter.place_order_v2(order_payload())
    assert exc.value.code == "order_outcome_unknown"
    assert exc.value.details["retry_allowed"] is False
    assert len([name for name, _ in backend.calls if name == "create_order"]) == 1
    assert any(
        getattr(record, "event", None) == "broker.crypto.order_unknown" for record in caplog.records
    )
    await adapter.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('timed_out', [False, True])
async def test_cancel_waits_for_terminal_callback_without_downloading_order(timed_out) -> None:
    backend = FakeClient()
    backend.cancel_timeout = timed_out
    backend.fetch_order = AsyncMock(side_effect=AssertionError('No order downloads'))
    adapter = CCXTCryptoAdapter(
        settings(
            api_key="key",
            secret="secret",
            passphrase="passphrase",
        ),
        backend=backend,
    )
    await adapter.start()
    with pytest.raises(BrokerOrderError) as exc:
        await adapter.cancel_order_v2(
            {
                "commandId": "cancel-command-1",
                "executionTargetId": "okx-spot-demo-paper-1",
                "brokerOrderId": "10001",
                "instrumentId": "crypto-spot:BTC-USDT:OKX",
            }
        )
    assert exc.value.code == "order_outcome_unknown"
    assert [name for name, _ in backend.calls].count("cancel_order") == 1
    backend.fetch_order.assert_not_awaited()
    await adapter.close()


@pytest.mark.asyncio
async def test_spot_start_waits_for_the_order_subscription_receipt() -> None:
    backend = FakeClient()
    subscription = asyncio.Event()
    backend.wait_spot_order_subscription = subscription.wait
    adapter = CCXTCryptoAdapter(settings(), backend=backend)
    start = asyncio.create_task(adapter.start())
    try:
        await asyncio.wait_for(adapter._private_ready.wait(), timeout=1)
        assert not start.done()
        assert not adapter.connection_state_snapshot().connected
        subscription.set()
        await asyncio.wait_for(start, timeout=1)
        diagnostics = adapter.connection_diagnostics()["contexts"]["CRYPTO_SPOT"]
        assert diagnostics["balanceSnapshotReady"]
        assert diagnostics["ordersCoverage"] == "POST_SUBSCRIPTION_ONLY"
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_old_spot_observations_are_discarded_on_reconnect() -> None:
    backend = FakeClient()
    backend.order_updates.put_nowait([ORDER])
    adapter = CCXTCryptoAdapter(settings(), backend=backend)
    await adapter.start()
    assert await adapter.request_open_orders()
    await adapter.reconnect(reason="test")
    assert await adapter.request_open_orders() == []
    assert await adapter.get_account_summary()
    await adapter.close()


@pytest.mark.asyncio
async def test_spot_stream_failure_fences_inflight_submit_until_new_callbacks(monkeypatch) -> None:
    class InterruptedClient(FakeClient):
        async def watch_orders(self):
            updates = await super().watch_orders()
            if isinstance(updates, Exception):
                raise updates
            return updates

    monkeypatch.setattr("algo_trader_broker_adapter_ccxt_crypto.adapter.random.uniform", lambda *_: 0)
    backend = InterruptedClient()
    adapter = CCXTCryptoAdapter(settings(), backend=backend)
    backend.order_updates.put_nowait([ORDER])
    await adapter.start()
    assert await adapter.request_open_orders()
    ticker_started, return_ticker, disconnected = asyncio.Event(), asyncio.Event(), asyncio.Event()
    read_ticker = backend.fetch_ticker

    async def delayed_ticker(symbol):
        ticker_started.set()
        await return_ticker.wait()
        return await read_ticker(symbol)

    def observe_connection(state, payload):
        if state == "disconnected":
            disconnected.set()

    backend.fetch_ticker = delayed_ticker
    adapter.add_connection_listener(observe_connection)
    pending = asyncio.create_task(adapter.place_order_v2(order_payload()))
    try:
        await asyncio.wait_for(ticker_started.wait(), timeout=1)
        await backend.order_updates.put(BrokerConnectionError("private stream disconnected"))
        await asyncio.wait_for(disconnected.wait(), timeout=1)
        return_ticker.set()
        with pytest.raises(BrokerOrderError) as rejected:
            await pending
        assert rejected.value.code == "trading_not_ready"
        assert not any(operation == "create_order" for operation, _ in backend.calls)
        await asyncio.wait_for(asyncio.shield(adapter._recovery_task), timeout=3)
        assert adapter.connection_state_snapshot().state == "trading_ready"
        assert await adapter.request_open_orders() == []
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_private_stream_first_events_are_logged(caplog) -> None:
    caplog.set_level("INFO")

    class FirstEventClient(FakeClient):
        def __init__(self) -> None:
            super().__init__()
            self.seen: set[str] = set()
            self.wait_forever = asyncio.Event()

        async def _first(self, stream, value):
            if stream not in self.seen:
                self.seen.add(stream)
                return value
            await self.wait_forever.wait()
            raise AssertionError("unreachable")

        async def watch_orders(self):
            return await self._first("orders", [])

        async def watch_balance(self):
            return await self._first("balance", deepcopy(BALANCE))

        async def watch_my_trades(self):
            return await self._first("trades", [])

    backend = FirstEventClient()
    adapter = CCXTCryptoAdapter(
        settings(
            api_key="key",
            secret="secret",
            passphrase="passphrase",
        ),
        backend=backend,
    )
    await adapter.start()
    await asyncio.sleep(0.01)
    await adapter.close()

    ready_streams = {
        getattr(record, "broker.stream", None)
        for record in caplog.records
        if getattr(record, "event", None) == "broker.crypto.private_stream_ready"
    }
    assert ready_streams == {"orders", "balance", "trades"}
