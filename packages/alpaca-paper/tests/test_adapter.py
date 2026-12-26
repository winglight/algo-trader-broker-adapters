from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any

import pytest

from algo_trader_broker_adapter_alpaca_paper import AlpacaPaperAdapter
from algo_trader_broker_sdk import (
    BrokerCapabilityError,
    BrokerOrderError,
    FutureOrderRequest,
    OptionOrderRequest,
    StockOrderRequest,
)


SETTINGS = {
    "alpaca_api_key_id": "test-key",
    "alpaca_secret_key": "test-secret",
}


class FakeStream:
    def __init__(self, values: list[Any]) -> None:
        self.values = list(values)
        self.closed = False

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self.values:
            raise StopAsyncIteration
        return self.values.pop(0)

    async def close(self) -> None:
        self.closed = True


class FakeBackend:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.trade_handler = None
        self.account = {
            "id": "paper-account",
            "currency": "USD",
            "equity": "100000",
            "last_equity": "99000",
            "cash": "50000",
            "buying_power": "200000",
        }
        self.positions = [
            {
                "symbol": "AAPL",
                "qty": "3",
                "avg_entry_price": "200",
                "exchange": "NASDAQ",
            }
        ]
        self.asset = {
            "id": "asset-uuid",
            "class": "us_equity",
            "exchange": "NASDAQ",
            "active": True,
            "tradable": True,
            "shortable": True,
            "fractionable": True,
        }
        self.order = {
            "id": "order-uuid",
            "asset_class": "us_equity",
            "client_order_id": "client-123",
            "symbol": "AAPL",
            "qty": "2",
            "filled_qty": "0",
            "status": "accepted",
            "created_at": "2026-07-15T14:30:00Z",
        }
        self.submit_timeout = False
        self.reconcile_order = None

    async def get_account(self):
        self.calls.append(("get_account", None))
        return self.account

    async def get_positions(self):
        self.calls.append(("get_positions", None))
        return self.positions

    async def get_asset(self, symbol):
        self.calls.append(("get_asset", symbol))
        return self.asset

    async def start_trade_updates(self, handler, failure_handler):
        self.trade_handler = handler
        self.failure_handler = failure_handler
        self.calls.append(("start_trade_updates", None))

    async def stop_trade_updates(self):
        self.calls.append(("stop_trade_updates", None))

    async def close(self):
        self.calls.append(("close", None))

    def make_order_request(self, request):
        return request

    def make_timeframe(self, bar_size):
        return bar_size if bar_size in {"1 min", "5 mins", "1 day"} else None

    async def submit_order(self, request):
        self.calls.append(("submit_order", request))
        if self.submit_timeout:
            raise asyncio.TimeoutError
        return self.order

    async def get_order_by_client_id(self, client_order_id):
        self.calls.append(("get_order_by_client_id", client_order_id))
        return self.reconcile_order

    async def get_order_by_id(self, order_id):
        self.calls.append(("get_order_by_id", order_id))
        return self.order

    async def cancel_order(self, order_id):
        self.calls.append(("cancel_order", order_id))

    async def get_orders(self, *, status, after=None):
        self.calls.append(("get_orders", (status, after)))
        return [self.order]

    async def get_fill_activities(self, since):
        self.calls.append(("get_fill_activities", since))
        return [
            {
                "id": "fill-uuid",
                "order_id": "order-uuid",
                "symbol": "AAPL",
                "qty": "2",
                "price": "201",
                "transaction_time": "2026-07-15T14:31:00Z",
            }
        ]

    async def get_snapshot(self, symbol):
        self.calls.append(("get_snapshot", symbol))
        return {
            "latest_trade": {
                "price": "201.2",
                "size": "2",
                "timestamp": "2026-07-15T14:31:00Z",
            },
            "latest_quote": {
                "bid_price": "201.1",
                "ask_price": "201.3",
                "bid_size": "10",
                "ask_size": "12",
                "timestamp": "2026-07-15T14:31:00Z",
            },
            "daily_bar": {"close": "200.5"},
        }

    async def get_bars(self, symbol, *, timeframe, start, end):
        self.calls.append(("get_bars", (symbol, timeframe, start, end)))
        return [
            {
                "timestamp": "2026-07-15T14:30:00Z",
                "open": "200",
                "high": "202",
                "low": "199",
                "close": "201",
                "volume": "1000",
                "vwap": "200.5",
                "trade_count": 50,
            }
        ]

    async def stream_stock(self, symbol, kind):
        self.calls.append(("stream_stock", (symbol, kind)))
        if kind == "bars":
            return FakeStream(
                [
                    {
                        "timestamp": "2026-07-15T14:31:00Z",
                        "open": 201,
                        "high": 202,
                        "low": 200,
                        "close": 201.5,
                        "volume": 100,
                    }
                ]
            )
        if kind == "quotes":
            return FakeStream(
                [
                    {
                        "timestamp": "2026-07-15T14:31:00Z",
                        "bid_price": 201.1,
                        "ask_price": 201.3,
                        "bid_size": 10,
                        "ask_size": 12,
                    }
                ]
            )
        return FakeStream(
            [
                {
                    "timestamp": "2026-07-15T14:31:00Z",
                    "price": 201.2,
                    "size": 2,
                    "exchange": "V",
                }
            ]
        )


async def connected(backend: FakeBackend | None = None):
    backend = backend or FakeBackend()
    adapter = AlpacaPaperAdapter(SETTINGS, backend=backend)
    await adapter.start()
    return adapter, backend


def test_stock_latest_price_declares_native_snapshot_capability() -> None:
    adapter = AlpacaPaperAdapter(SETTINGS, backend=FakeBackend())
    assert set(adapter.capabilities().latest_price_snapshot_assets) == {"STK", "ETF"}


@pytest.mark.asyncio
async def test_lifecycle_account_positions_and_pnl() -> None:
    adapter, backend = await connected()

    summary = await adapter.get_account_summary()
    with pytest.raises(BrokerCapabilityError, match="complete_stock_positions"):
        await adapter.get_positions()
    pnl = await adapter.get_account_pnl()
    await adapter.close()

    assert adapter.connection_state_snapshot().connected is False
    assert {item.tag for item in summary} >= {"NetLiquidation", "CashBalance", "BuyingPower"}
    assert ("get_positions", None) not in backend.calls
    assert pnl == {"daily": 1000.0, "realized": None, "unrealized": None}
    assert ("start_trade_updates", None) in backend.calls


@pytest.mark.asyncio
async def test_native_equity_position_callback_guards_closing_without_download():
    adapter, backend = await connected()
    request = StockOrderRequest(symbol="AAPL", side="SELL", quantity=2, order_type="MKT",
        client_order_id="cash-close", position_effect="CLOSE")
    fill = {"event":"fill", "execution_id":"first-fill", "timestamp":"2026-07-15T14:31:00Z",
        "position_qty":"3", "order":{**backend.order, "status":"filled", "filled_qty":"2"}}
    try:
        with pytest.raises(BrokerOrderError, match="no current position"):
            await adapter.place_stock_order(request)
        assert not any(op == "submit_order" for op, _ in backend.calls)
        await backend.trade_handler(fill)
        await backend.trade_handler({**fill, "position_qty":"0", "timestamp":"2026-07-15T14:30:00Z"})
        assert await adapter.observed_stock_quantity("AAPL") == 3
        assert await adapter.observed_stock_quantity("SPY") is None
        await adapter.place_stock_order(request)
        await backend.trade_handler({**fill, "position_qty":"4"})
        assert await adapter.observed_stock_quantity("AAPL") is None
        await backend.trade_handler({**fill, "position_qty":"0", "timestamp":"2026-07-15T14:32:00Z"})
        assert await adapter.observed_stock_quantity("AAPL") == 0
        with pytest.raises(BrokerOrderError, match="exceeds the native position"):
            await adapter.place_stock_order(request)
        old_handler = backend.trade_handler
        await adapter.reconnect()
        await old_handler({**fill, "timestamp":"2026-07-15T14:33:00Z"})
        assert await adapter.observed_stock_quantity("AAPL") is None
        assert [op for op, _ in backend.calls].count("submit_order") == 1
        assert ("get_positions", None) not in backend.calls
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_submit_rejects_client_order_id_over_vendor_limit_before_api_call() -> None:
    adapter, backend = await connected()
    request = StockOrderRequest(
        symbol="AAPL",
        side="BUY",
        quantity=1,
        order_type="MKT",
        tif="DAY",
        client_order_id="x" * 49,
    )

    with pytest.raises(BrokerOrderError) as exc_info:
        await adapter.place_stock_order(request)

    await adapter.close()
    assert exc_info.value.code == "client_order_id_invalid"
    assert not any(name == "submit_order" for name, _value in backend.calls)


@pytest.mark.asyncio
async def test_whole_share_order_is_submitted_once_with_client_identity() -> None:
    adapter, backend = await connected()

    result = await adapter.place_stock_order(
        StockOrderRequest(
            symbol="aapl",
            side="BUY",
            quantity=2,
            order_type="MKT",
            client_order_id="client-123",
        )
    )

    assert result.adapter_order_id == "order-uuid"
    assert result.adapter_order_ref == "client-123"
    assert result.status == "PendingSubmit"
    assert len([call for call in backend.calls if call[0] == "submit_order"]) == 1


@pytest.mark.asyncio
async def test_submit_timeout_awaits_callback_without_query_or_resubmission() -> None:
    backend = FakeBackend()
    backend.submit_timeout = True
    backend.reconcile_order = backend.order
    adapter, _ = await connected(backend)

    with pytest.raises(BrokerOrderError) as error:
        await adapter.place_stock_order(
            StockOrderRequest(
                symbol="AAPL",
                side="BUY",
                quantity=2,
                order_type="MKT",
                client_order_id="client-123",
            )
        )

    assert error.value.code == "broker_order_outcome_unknown"
    assert await adapter.request_open_orders() == []
    await backend.trade_handler({"event":"new", "order":backend.order})
    assert [event.adapter_order_id for event in await adapter.request_open_orders()] == ["order-uuid"]
    assert len([call for call in backend.calls if call[0] == "submit_order"]) == 1
    assert ("get_order_by_client_id", "client-123") not in backend.calls


@pytest.mark.asyncio
async def test_unresolved_submit_timeout_has_stable_unknown_outcome() -> None:
    backend = FakeBackend()
    backend.submit_timeout = True
    adapter, _ = await connected(backend)

    with pytest.raises(BrokerOrderError) as exc:
        await adapter.place_stock_order(
            StockOrderRequest(
                symbol="AAPL",
                side="BUY",
                quantity=2,
                order_type="MKT",
                client_order_id="client-123",
            )
        )

    assert exc.value.code == "broker_order_outcome_unknown"
    assert len([call for call in backend.calls if call[0] == "submit_order"]) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "order_request",
    [
        StockOrderRequest(symbol="AAPL", side="BUY", quantity=0.5, order_type="MKT", client_order_id="c"),
        StockOrderRequest(symbol="AAPL", side="BUY", quantity=1, order_type="MKT", client_order_id=None),
        StockOrderRequest(symbol="AAPL", side="BUY", quantity=1, order_type="MKT", client_order_id="c", outside_rth=True),
    ],
)
async def test_invalid_orders_are_rejected_before_submit(
    order_request: StockOrderRequest,
) -> None:
    adapter, backend = await connected()

    with pytest.raises((BrokerOrderError, BrokerCapabilityError)):
        await adapter.place_stock_order(order_request)

    assert not [call for call in backend.calls if call[0] == "submit_order"]


@pytest.mark.asyncio
async def test_future_options_dom_and_scanner_are_explicitly_rejected() -> None:
    adapter, _ = await connected()

    with pytest.raises(BrokerCapabilityError):
        await adapter.place_future_order(
            FutureOrderRequest(symbol="MNQ", side="BUY", quantity=1, order_type="MKT")
        )
    with pytest.raises(BrokerCapabilityError):
        await adapter.place_option_order(
            OptionOrderRequest(symbol="AAPL", side="BUY", quantity=1, order_type="MKT")
        )
    with pytest.raises(BrokerCapabilityError):
        await adapter.stream_market_depth({"symbol": "AAPL"})
    with pytest.raises(BrokerCapabilityError):
        await adapter.request_scanner_parameters()


@pytest.mark.asyncio
async def test_callback_fill_history_deduplicates_and_preserves_terminal_status() -> None:
    adapter, backend = await connected()
    order = backend.order
    await backend.trade_handler({"event":"new", "order":order})
    await adapter.cancel_order(order["id"])
    fill = {"event":"fill", "execution_id":"execution-uuid", "timestamp":"2026-07-15T14:31:00Z", "price":"201",
        "qty":"2", "order":{**order, "status":"filled", "filled_qty":"2"}}
    await backend.trade_handler(fill)
    await backend.trade_handler(fill)
    await backend.trade_handler({"event":"new", "timestamp":"2026-07-15T14:32:00Z", "order":order})

    assert await adapter.request_open_orders() == []
    rows = await adapter.request_completed_orders()
    assert [(row.status, row.adapter_execution_id) for row in rows] == [("Filled", None)]
    with pytest.raises(BrokerOrderError, match="working order callback"):
        await adapter.cancel_order(order["id"])
    since = datetime(2026, 7, 15, tzinfo=UTC)
    fills = await adapter.request_executions(since)
    assert [(row.adapter_order_id, row.adapter_execution_id) for row in fills] == [("order-uuid", "execution-uuid")]
    assert await adapter.request_executions(datetime(2026, 7, 16, tzinfo=UTC)) == []
    interrupted_stream = backend.trade_handler
    await adapter.reconnect()
    await interrupted_stream(fill)
    assert await adapter.request_executions(since) == []
    assert await adapter.request_completed_orders() == []
    assert adapter.capabilities().native["orderSnapshotsComplete"] is False
    assert [call for call in backend.calls if call[0] == "cancel_order"] == [("cancel_order", "order-uuid")]
    assert not {"get_orders", "get_fill_activities", "get_order_by_id"}.intersection(call[0] for call in backend.calls)


@pytest.mark.asyncio
async def test_market_snapshot_history_and_live_bar_preserve_utc() -> None:
    adapter, _ = await connected()
    contract = {"symbol": "AAPL", "secType": "STK", "currency": "USD"}

    snapshot = await adapter.request_market_snapshot(contract)
    history = await adapter.get_historical_data(contract, duration="1 D", bar_size="5 mins")
    live = await adapter.stream_historical_bars(contract, bar_size="1 min")
    live_items = [item async for item in live]

    assert snapshot["last"] == 201.2
    assert snapshot["dataQuality"] == "CURRENT"
    assert history[0].time.tzinfo is UTC
    assert live_items[0].close == 201.5


@pytest.mark.asyncio
async def test_quote_freshness_is_independent_of_latest_trade_and_price_bands_are_explicit():
    backend = FakeBackend()
    original = backend.get_snapshot

    async def snapshot(symbol):
        result = await original(symbol)
        result['latest_quote']['timestamp'] = '2026-07-15T14:00:00Z'
        return result

    backend.get_snapshot = snapshot
    adapter, _ = await connected(backend)
    contract = {'symbol': 'AAPL', 'secType': 'STK', 'currency': 'USD'}
    quote = await adapter.request_market_snapshot(contract)
    assert quote['timestamp'] == '2026-07-15T14:31:00+00:00'
    assert quote['quoteTimestamp'] == '2026-07-15T14:00:00+00:00'
    details = await adapter.request_contract_details(contract)
    assert details[0]['priceIncrements'] == [
        {'lowEdge': '0', 'increment': '0.0001'}, {'lowEdge': '1', 'increment': '0.01'},
    ]


@pytest.mark.asyncio
async def test_regular_history_keeps_daily_session_labels_only_for_daily_bars() -> None:
    adapter, backend = await connected()
    contract = {"symbol": "AAPL", "secType": "STK", "currency": "USD"}
    original = backend.get_bars

    async def midnight(*args, **kwargs):
        bars = await original(*args, **kwargs)
        return [dict(bar, timestamp="2026-07-15T04:00:00Z") for bar in bars]

    backend.get_bars = midnight
    daily = await adapter.get_historical_data(contract, bar_size="1 day", use_rth=True)
    assert daily[0].time == datetime(2026, 7, 15, 4, tzinfo=UTC)
    assert await adapter.get_historical_data(contract, bar_size="5 mins", use_rth=True) == []


@pytest.mark.asyncio
async def test_historical_data_accepts_broker_protocol_blank_end_datetime() -> None:
    adapter, _ = await connected()
    contract = {"symbol": "AAPL", "secType": "STK", "currency": "USD"}

    history = await adapter.get_historical_data(
        contract,
        end_datetime="",
        duration="1 D",
        bar_size="5 mins",
        use_rth=False,
    )

    assert history[0].close == 201.0


@pytest.mark.asyncio
async def test_trade_update_handler_uses_execution_id_and_refreshes_snapshots() -> None:
    adapter, backend = await connected()
    updates = []

    async def handler(update):
        updates.append(update)

    adapter.set_trade_update_handler(handler)
    await backend.trade_handler(
        {
            "event": "fill",
            "execution_id": "execution-uuid",
            "timestamp": "2026-07-15T14:31:00Z",
            "price": "201",
            "qty": "2",
            "order": {**backend.order, "status": "filled", "filled_qty": "2"},
        }
    )

    assert updates[0].adapter_execution_id == "execution-uuid"
    assert updates[0].status == "Filled"
    assert len([call for call in backend.calls if call[0] == "get_account"]) >= 2


@pytest.mark.asyncio
async def test_paper_inventory_without_a_trade_callback():
    from unittest.mock import AsyncMock
    adapter, backend = await connected()
    backend.paper_inventory = AsyncMock(return_value=[
        {**backend.positions[0], "asset_class":"us_equity", "qty":"-3"},
        {"asset_class":"us_option", "symbol":"AAPL260116C00250000"}])
    backend.paper_working = AsyncMock(return_value=[backend.order])
    try:
        assert await adapter.observed_stock_quantity("AAPL") == -3
        assert await adapter.observed_stock_quantity("SPY") == 0
        assert (await adapter.request_open_orders())[0].message["contract"]["symbol"] == "AAPL"
        backend.paper_working.return_value = [backend.order]*500
        with pytest.raises(Exception, match="incomplete"):
            await adapter.request_open_orders()
    finally:
        await adapter.close()


@pytest.mark.asyncio
async def test_paper_positions_read_concurrently_and_fail_closed():
    from unittest.mock import AsyncMock
    adapter, backend = await connected()
    started = asyncio.Event()

    async def account():
        await started.wait()
        return {"id": "paper"}

    async def inventory():
        started.set()
        return []

    backend.get_account = account
    backend.paper_inventory = inventory
    try:
        assert await asyncio.wait_for(adapter.get_positions(), timeout=2) == []
        backend.paper_inventory = AsyncMock(side_effect=TimeoutError("inventory unavailable"))
        with pytest.raises(TimeoutError):
            await adapter.get_positions()
        backend.paper_inventory = inventory
        backend.get_account = AsyncMock(side_effect=TimeoutError("account unavailable"))
        with pytest.raises(TimeoutError):
            await adapter.get_positions()
    finally:
        await adapter.close()
