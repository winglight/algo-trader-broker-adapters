"""No connection is opened. Validate the real IB wire representation before any socket."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from ib_async import IB, LimitOrder, Stock
from ib_async._proto.orders import createPlaceOrderRequestProto
from ib_async.util import UNSET_DOUBLE

from algo_trader_broker_adapter_ibkr_paper.adapter import IBKRPaperAdapter
from algo_trader_broker_adapter_ibkr_paper.client import IBAsyncClient, _order_to_dict
from algo_trader_broker_adapter_ibkr_paper import orders
from algo_trader_broker_sdk import BrokerOrderError, FutureOrderRequest, StockOrderRequest
from algo_trader_broker_sdk.submission_gate import SubmissionGate


def order(**kw):
    return StockOrderRequest(
        **{
            "symbol": "QQQ",
            "side": "BUY",
            "order_type": "MKT",
            "tif": "OPG",
            "quantity": 5,
            "position_effect": "OPEN",
            "account": "acct",
            "client_order_id": "test-01",
            **kw,
        }
    )


def setup():
    ib = IB()
    ib.isConnected = Mock(return_value=True)
    ib.managedAccounts = Mock(return_value=["acct"])
    ib.placeOrder = Mock(side_effect=AssertionError("unexpected send"))
    client = object.__new__(IBAsyncClient)
    client.ensure_connected = AsyncMock(return_value=ib)
    client._trade_update_handler = client._account_update_handler = None
    adapter = IBKRPaperAdapter({}, client=client)
    gate = SubmissionGate(AsyncMock(), Mock())
    return ib, client, adapter, gate


@pytest.mark.asyncio
@pytest.mark.parametrize("symbol", ["SPY", "QQQ", "IWM", "TLT", "IEF", "GLD"])
@pytest.mark.parametrize("kind,price", [("MKT", None), ("LMT", 97.35)])
@pytest.mark.parametrize("side", ["BUY", "SELL"])
async def test_guarded_opening_order_wire(symbol, kind, price, side):
    ib, _, adapter, gate = setup()

    def send(contract, native):
        assert gate.consumed
        gate.validate.assert_awaited_once()
        gate.check_current.assert_called_once()
        m = createPlaceOrderRequestProto(111, contract, native)
        assert (
            m.contract.secType,
            m.contract.symbol,
            m.contract.exchange,
            m.contract.currency,
        ) == ("STK", symbol, "SMART", "USD")
        assert (m.order.action, m.order.orderType, m.order.tif) == (side, kind, "OPG")
        assert m.order.totalQuantity == "5" and m.order.transmit
        assert (
            not m.order.outsideRth
            and not m.order.includeEarly
            and not m.order.conditionsIncludeEarly
        )
        assert m.order.account == "acct" and m.order.orderRef == "test-01"
        assert not m.order.HasField("auxPrice")
        assert m.order.HasField("lmtPrice") is (price is not None)
        if price is not None:
            assert m.order.lmtPrice == price
        assert _order_to_dict(native)["tif"] == "OPG"
        native.orderId = 111
        return SimpleNamespace(
            order=native,
            contract=contract,
            orderStatus=SimpleNamespace(status="Submitted", filled=0, remaining=5, avgFillPrice=0),
        )

    ib.placeOrder.side_effect = send
    result = await adapter.place_stock_order_guarded(
        order(symbol=symbol, order_type=kind, limit_price=price, side=side), gate
    )
    assert result.adapter_order_id == "111" and result.status == "Submitted"
    ib.placeOrder.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kw",
    [
        {"tif": "opg"},
        {"tif": "OPG "},
        {"tif": "MOO"},
        {"tif": "LOO"},
        {"order_type": "MOO", "tif": "DAY"},
        {"order_type": "LOO", "tif": "GTC"},
        {"order_type": "STP", "stop_price": 19},
        {"order_type": "STP LMT", "stop_price": 19, "limit_price": 18},
        {"order_type": "MKT", "limit_price": 0},
        {"stop_price": 1},
        {"quantity": 0},
        {"quantity": -1},
        {"quantity": 0.5},
        {"quantity": float("inf")},
        {"quantity": True},
        {"side": "invalid"},
        {"position_effect": None},
        {"position_effect": "invalid"},
        {"currency": "EUR"},
        {"exchange": "EARLY"},
        {"exchange": "OVERNIGHT"},
        {"outside_rth": True},
        {"adapter_parameters": {"includeEarly": True}},
        {"adapter_parameters": {"conditionsIncludeEarly": True}},
        {"adapter_parameters": {"openingAuthorized": True}},
        {"adapter_order_id": "5"},
        {"account": None},
        {"client_order_id": " "},
        {"symbol": "APPL"},
        {"symbol": "MNQ"},
        {"symbol": "BTCUSD"},
        *[
            {"order_type": "LMT", "limit_price": p}
            for p in (None, True, 0, -1, "1", float("nan"), float("inf"), UNSET_DOUBLE)
        ],
    ],
)
async def test_malformed_opening_never_connects_or_falls_back(kw):
    ib, client, adapter, gate = setup()
    with pytest.raises(BrokerOrderError):
        await adapter.place_stock_order_guarded(order(**kw), gate)
    ib.placeOrder.assert_not_called()
    client.ensure_connected.assert_not_awaited()
    gate.validate.assert_not_awaited()


@pytest.mark.asyncio
async def test_unguarded_or_wrong_target_blocked():
    ib, client, adapter, gate = setup()
    with pytest.raises(BrokerOrderError):
        await adapter.place_stock_order(order())
    with pytest.raises(BrokerOrderError):
        await adapter.place_stock_order_guarded(order(), Mock())
    adapter._configured_account = "another"
    with pytest.raises(BrokerOrderError):
        await adapter.place_stock_order_guarded(order(), gate)
    with pytest.raises(BrokerOrderError):
        await adapter.place_future_order_guarded(
            FutureOrderRequest("MNQ", "BUY", 1, "MKT", tif="OPG"), gate
        )
    for cls in (orders.FutureOrderRequest, orders.OptionOrderRequest):
        with pytest.raises(BrokerOrderError):
            cls("ABC", "BUY", 1, "MKT", tif="OPG").build()
    client.ensure_connected.assert_not_awaited()
    ib.placeOrder.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["expired", "lost", "account", "queued", "authorization"])
async def test_guard_fails_before_send(change):
    ib, _, adapter, gate = setup()

    async def validate():
        if change == "lost":
            ib.isConnected.return_value = False
        if change == "account":
            ib.managedAccounts.return_value = ["other"]
        if change == "queued":
            ib.client._msgQ.append(b"unrelated")
        if change == "authorization":
            raise BrokerOrderError("no authorization")

    gate.validate = validate
    if change == "expired":
        gate.check_current.side_effect = BrokerOrderError("expired")
    from algo_trader_broker_sdk import BrokerConnectionError

    with pytest.raises((BrokerOrderError, BrokerConnectionError)):
        await adapter.place_stock_order_guarded(order(), gate)
    assert not gate.consumed
    ib.placeOrder.assert_not_called()


@pytest.mark.asyncio
async def test_unknown_outcome_is_never_retried_as_day():
    ib, _, adapter, gate = setup()
    ib.placeOrder.side_effect = TimeoutError()
    with pytest.raises(BrokerOrderError) as failure:
        await adapter.place_stock_order_guarded(order(), gate)
    assert failure.value.code == "broker_order_outcome_unknown" and gate.consumed
    ib.placeOrder.assert_called_once()
    assert ib.placeOrder.call_args.args[1].tif == "OPG"


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,price", [("LMT", 99.0), ("MKT", None)])
async def test_day_amendment_cannot_inherit_working_opg(kind, price):
    ib, _, adapter, gate = setup()
    existing = LimitOrder("BUY", 5, 98.00, account="acct", orderRef="test-01", orderId=7, tif="OPG")
    trade = SimpleNamespace(
        order=existing,
        contract=Stock("QQQ", "SMART", "USD"),
        orderStatus=SimpleNamespace(status="Submitted"),
    )
    ib.openTrades = lambda: [trade]
    with pytest.raises(BrokerOrderError):
        await adapter.place_stock_order_guarded(
            order(order_type=kind, tif="DAY", limit_price=price, adapter_order_id="7"), gate
        )
    assert not gate.consumed and existing.lmtPrice == 98.00 and existing.tif == "OPG"
    ib.placeOrder.assert_not_called()


@pytest.mark.parametrize("tif", ["DAY", "GTC"])
def test_existing_stock_tif_unaffected(tif):
    _, native = orders.StockOrderRequest("SPY", "BUY", 1, "MKT", tif=tif).build()
    assert native.tif == tif


@pytest.mark.asyncio
@pytest.mark.parametrize("changed", [False, True])
async def test_opg_close_rechecks_native_quantity_at_the_gate(changed):
    from algo_trader_broker_sdk import BrokerContractError

    ib, _, adapter, gate = setup()
    exact = Stock("QQQ", "SMART", "USD", conId=11)
    ib.reqContractDetailsAsync = AsyncMock(return_value=[SimpleNamespace(contract=exact)])
    position = dict(
        quantity="5", contract=dict(conId=11, secType="STK", symbol="QQQ", currency="USD")
    )
    ib.ati_positions = SimpleNamespace(
        snapshot=lambda account: dict(complete=True, positions=[position])
    )

    def send(contract, native):
        assert gate.consumed
        assert (contract.conId, native.tif, native.openClose, native.action) == (
            11,
            "OPG",
            "C",
            "SELL",
        )
        native.orderId = 111
        return SimpleNamespace(
            order=native,
            contract=contract,
            orderStatus=SimpleNamespace(status="Submitted", filled=0, remaining=5, avgFillPrice=0),
        )

    ib.placeOrder.side_effect = send
    req = order(side="SELL", position_effect="CLOSE")
    if changed:
        gate.validate.side_effect = lambda: position.update(quantity="4")
        with pytest.raises(BrokerContractError):
            await adapter.place_stock_order_guarded(req, gate)
        assert not gate.consumed
        ib.placeOrder.assert_not_called()
    else:
        await adapter.place_stock_order_guarded(req, gate)
        ib.placeOrder.assert_called_once()
