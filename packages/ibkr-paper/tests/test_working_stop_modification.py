import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from ib_async import Contract, OrderState, StopOrder

from algo_trader_broker_adapter_ibkr_paper.adapter import IBKRPaperAdapter
from algo_trader_broker_adapter_ibkr_paper.client import (
    IBAsyncClient, IBOrderError, _ib_with_stop_session_readback, _order_to_dict,
)
from algo_trader_broker_sdk import FutureOrderRequest


def test_stop_modification_copies_native_fields_and_preserves_identity():
    async def scenario():
        adapter = object.__new__(IBAsyncClient)
        adapter._open_orders_lock = asyncio.Lock()
        contract = Contract(conId=11)
        existing = StopOrder("BUY", 2, 105, orderId=89, account="DU1", tif="GTC", permId=42,
                             parentId=13, ocaGroup="bracket-13", outsideRth=True, triggerMethod=4)
        trade = SimpleNamespace(order=existing, contract=contract, orderStatus=SimpleNamespace(status="PreSubmitted"))
        ib = SimpleNamespace(openTrades=lambda: [trade], wrapper=SimpleNamespace(clientId=41),
                             reqOpenOrdersAsync=AsyncMock())
        request = StopOrder("BUY", 3, 105.75, orderId=89, account="DU1")
        modified = await adapter._copy_working_stop(ib, contract, request)
        assert (modified.auxPrice, modified.totalQuantity) == (105.75, 3)
        assert (existing.auxPrice, existing.totalQuantity) == (105, 2)
        assert (modified.orderId, modified.permId, modified.parentId) == (89, 42, 13)
        assert (modified.tif, modified.ocaGroup, modified.outsideRth, modified.triggerMethod) == (
            "GTC", "bracket-13", True, 4,
        )
        ib.openTrades = lambda: [trade, trade]
        with pytest.raises(IBOrderError):
            await adapter._copy_working_stop(ib, contract, request)
        ib.openTrades = lambda: [trade]
        trade.orderStatus.status = "Filled"
        with pytest.raises(IBOrderError):
            await adapter._copy_working_stop(ib, contract, request)
        ib.reqOpenOrdersAsync.assert_not_awaited()

    asyncio.run(scenario())


@pytest.mark.asyncio
async def test_new_futures_closing_stop_passes_eth_to_native_order():
    adapter = object.__new__(IBKRPaperAdapter)
    client = object.__new__(IBAsyncClient)
    adapter._client = client
    contract = Contract(conId=11, secType="FUT", symbol="MNQ")
    client.ensure_connected = AsyncMock()
    client.qualify_contract = AsyncMock(return_value=contract)
    client._trade_update_handler = client._account_update_handler = None
    client._place_order_async = AsyncMock(return_value=SimpleNamespace(
        order_id=89, perm_id="42", status="PreSubmitted", filled=0, remaining=2,
        avg_fill_price=None, contract={"conId": 11},
    ))

    await adapter.place_future_order(FutureOrderRequest(
        symbol="MNQ", side="BUY", quantity=2, order_type="STP", stop_price=105,
        contract_id=11, last_trade_date="20261218", account="DU1", position_effect="CLOSE",
        tif="GTC", adapter_parameters={"outsideRth": True},
    ))
    placed = client._place_order_async.await_args.args[2]
    assert _order_to_dict(placed)["outsideRth"] is True
    assert placed.tif == "GTC"


@pytest.mark.parametrize("asset,symbol", [("FUT", "MNQ"), ("STK", "QQQ")])
def test_native_open_order_refreshes_cached_stop_session(asset, symbol):
    ib = _ib_with_stop_session_readback()
    contract = Contract(conId=11, secType=asset, symbol=symbol)
    state = OrderState(status="PreSubmitted")
    for outside_rth in (False, True, False):
        order = StopOrder("BUY", 2, 105, orderId=89, clientId=40, permId=42, outsideRth=outside_rth)
        ib.wrapper.openOrder(89, contract, order, state)
        assert _order_to_dict(ib.wrapper.permId2Trade[42].order)["outsideRth"] is outside_rth


@pytest.mark.asyncio
async def test_entry_limit_amends_only_price_on_the_exact_working_order():
    from ib_async import LimitOrder

    adapter = object.__new__(IBAsyncClient)
    adapter._open_orders_lock = asyncio.Lock()
    contract = Contract(conId=11, secType="FUT", symbol="MNQ", currency="USD")
    existing = LimitOrder("BUY", 2, 100, orderId=89, account="DU1", tif="GTC", permId=42,
                          orderRef="copilot-entry", openClose="O", outsideRth=True)
    trade = SimpleNamespace(order=existing, contract=contract, orderStatus=SimpleNamespace(status="Submitted"))
    ib = SimpleNamespace(openTrades=lambda: [trade], wrapper=SimpleNamespace(clientId=41),
                         reqOpenOrdersAsync=AsyncMock())
    request = LimitOrder("BUY", 2, 99.75, orderId=89, account="DU1", orderRef="copilot-entry", openClose="O")
    native, amended = await adapter._copy_working_entry_limit(ib, contract, request)
    assert native is contract and amended.lmtPrice == 99.75 and existing.lmtPrice == 100
    assert (amended.orderId, amended.permId, amended.tif, amended.totalQuantity, amended.outsideRth) == (
        89, 42, "GTC", 2, True,
    )
    request.orderRef = "other-order"
    with pytest.raises(IBOrderError):
        await adapter._copy_working_entry_limit(ib, contract, request)
    ib.reqOpenOrdersAsync.assert_not_awaited()
    request.orderRef = existing.orderRef
    trade.orderStatus.status = "Filled"
    with pytest.raises(IBOrderError):
        await adapter._copy_working_entry_limit(ib, contract, request)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["none", "flat", "other_client", "replaced", "tightened", "filled", "unguarded", "explicit", "unknown"])
async def test_stock_close_rechecks_inventory_despite_replayed_default_open_flag(change):
    from algo_trader_broker_sdk.submission_gate import SubmissionGate
    from algo_trader_broker_sdk import StockOrderRequest, BrokerContractError

    adapter = object.__new__(IBKRPaperAdapter)
    client = adapter._client = object.__new__(IBAsyncClient)
    contract = Contract(conId=11, secType="STK", symbol="QQQ", currency="USD")
    reference = "stp-" + "a" * 32
    existing = StopOrder("BUY", 100, 680.49, orderId=89, clientId=40, permId=42,
                         account="DU1", orderRef=reference, tif="GTC", triggerMethod=4)
    assert existing.openClose == "O"
    trade = SimpleNamespace(contract=contract, order=existing, orderStatus=SimpleNamespace(status="PreSubmitted", filled=0, remaining=100))
    trade._ati_stop_open_close = (False, "O")
    position = dict(quantity="-100", contract=dict(conId=11, secType="STK", symbol="QQQ", currency="USD"))
    ib = SimpleNamespace(openTrades=lambda: [trade], client=SimpleNamespace(clientId=40),
        isConnected=lambda: True, reqContractDetailsAsync=AsyncMock(return_value=[SimpleNamespace(contract=contract)]),
        ati_positions=SimpleNamespace(snapshot=lambda account: dict(complete=True, positions=[position])))
    client.ensure_connected = AsyncMock(return_value=ib)
    client._trade_update_handler = client._account_update_handler = None
    client._place_order_async = AsyncMock(return_value=SimpleNamespace(order_id=89, perm_id="42",
        status="PreSubmitted", filled=0, remaining=100, avg_fill_price=None, contract={"conId": 11}))

    async def authorize():
        if change == "flat":
            position["quantity"] = "0"
        elif change == "other_client":
            ib.client.clientId = 41
        elif change == "replaced":
            existing.permId = 43
        elif change == "tightened":
            existing.auxPrice = 680.15
        elif change == "filled":
            trade.orderStatus.filled = 1
        elif change == "explicit":
            trade._ati_stop_open_close = (True, "O")
        elif change == "unknown":
            trade._ati_stop_open_close = (None, None)

    gate = SubmissionGate(authorize, lambda: None)
    request = StockOrderRequest(symbol="QQQ", side="BUY", quantity=100, order_type="STP", stop_price=680.25,
        contract_id=11, account="DU1", position_effect="CLOSE", tif="GTC",
        adapter_order_id="89", client_order_id=reference)
    if change == "none":
        await adapter.place_stock_order_guarded(request, gate)
        assert gate.consumed
        client._place_order_async.assert_awaited_once()
        amended = client._place_order_async.await_args.args[2]
        assert (amended.auxPrice, amended.totalQuantity, amended.openClose) == (680.25, 100, "C")
        assert (amended.orderId, amended.permId, amended.triggerMethod) == (89, 42, 4)
        assert float(existing.auxPrice) == 680.49
    else:
        with pytest.raises((BrokerContractError, IBOrderError), match="Cash close exceeds|Working stock stop|requires guarded"):
            await adapter.place_stock_order_guarded(request, None if change == "unguarded" else gate)
        assert not gate.consumed
        client._place_order_async.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("wire", [None, "O", "C"])
async def test_stock_open_close_wire_presence_survives_decoder_defaults(wire):
    from ib_async._pb.OpenOrder_pb2 import OpenOrder
    from algo_trader_broker_adapter_ibkr_paper.client import _trade_to_update

    ib = _ib_with_stop_session_readback()
    opened = OpenOrder(orderId=89)
    opened.contract.symbol, opened.contract.secType = "QQQ", "STK"
    opened.order.orderType, opened.order.permId, opened.order.clientId = "STP", 42, 40
    opened.orderState.status = "PreSubmitted"
    if wire:
        opened.order.openClose = wire
    ib.client.decoder.processProtoBuf(5, opened.SerializeToString())
    trade = ib.wrapper.permId2Trade[42]
    native = _trade_to_update(trade, "callback_cache.open_orders").message["order"]
    assert native["openClose"] == (wire or "O")
    assert native["openClosePresent"] is (wire is not None)
    assert native.get("reportedOpenClose") == wire


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["none", "additional_stop", "other_entry", "stale_position", "filled", "replaced", "loosen"])
async def test_linked_partial_entry_resizes_one_native_stop_without_a_cancel(change):
    from ib_async import LimitOrder
    from algo_trader_broker_sdk import StockOrderRequest, BrokerContractError
    from algo_trader_broker_sdk.submission_gate import SubmissionGate

    adapter = object.__new__(IBKRPaperAdapter)
    client = adapter._client = object.__new__(IBAsyncClient)
    contract = Contract(conId=11, secType="STK", symbol="QQQ", currency="USD")
    entry = LimitOrder("SELL", 100, 676.93, orderId=51, permId=71, orderRef="ext-entry",
                       account="DU1", tif="DAY", outsideRth=True)
    trades = [SimpleNamespace(contract=contract, order=entry,
                              orderStatus=SimpleNamespace(status="Submitted", filled=40, remaining=60))]
    position = dict(quantity="-40", contract=dict(conId=11, secType="STK", symbol="QQQ", currency="USD"))
    ib = SimpleNamespace(openTrades=lambda: trades, client=SimpleNamespace(clientId=40),
        isConnected=lambda: True, reqContractDetailsAsync=AsyncMock(return_value=[SimpleNamespace(contract=contract)]),
        ati_positions=SimpleNamespace(snapshot=lambda account: dict(complete=True, positions=[position])))
    client.ensure_connected = AsyncMock(return_value=ib)
    client._trade_update_handler = client._account_update_handler = None
    client._place_order_async = AsyncMock(return_value=SimpleNamespace(order_id=89, perm_id="42",
        status="PreSubmitted", filled=0, remaining=40, avg_fill_price=None, contract={"conId": 11}))
    binding = dict(orderId="51", permanent="71", reference=entry.orderRef, filled=40, total=100, resizeFrom=None)
    request = StockOrderRequest(symbol="QQQ", side="BUY", quantity=40, order_type="STP", stop_price=680.25,
        contract_id=11, account="DU1", position_effect="CLOSE", tif="GTC", client_order_id="stp-" + "b" * 32,
        adapter_parameters=dict(managedStockEntry=binding))

    async def first():
        if change == "other_entry":
            entry.permId = 72
        elif change == "additional_stop":
            trades.append(SimpleNamespace(contract=contract, order=StopOrder("BUY", 40, 680, account="DU1"),
                                          orderStatus=SimpleNamespace(status="Submitted")))

    gate = SubmissionGate(first, lambda: None)
    if change in ("other_entry", "additional_stop"):
        with pytest.raises(BrokerContractError, match="Unexpected working order"):
            await adapter.place_stock_order_guarded(request, gate)
        assert not gate.consumed
        client._place_order_async.assert_not_awaited()
        return
    await adapter.place_stock_order_guarded(request, gate)
    stop = client._place_order_async.await_args.args[2]
    assert gate.consumed and stop.openClose == "C" and stop.totalQuantity == 40
    stop.orderId, stop.permId, stop.clientId, stop.openClose = 89, 42, 40, "O"
    working = SimpleNamespace(contract=contract, order=stop, _ati_stop_open_close=(False, "O"),
                              orderStatus=SimpleNamespace(status="PreSubmitted", filled=0, remaining=40))
    trades[:] = [working]
    position["quantity"] = "-100"
    request.quantity, request.adapter_order_id = 100, "89"
    request.adapter_parameters["managedStockEntry"].update(filled=100, resizeFrom=40)

    async def second():
        if change == "filled":
            working.orderStatus.filled = 1
        elif change == "replaced":
            stop.permId = 44
        elif change == "stale_position":
            position["quantity"] = "-40"
        elif change == "loosen":
            stop.auxPrice = 680

    gate = SubmissionGate(second, lambda: None)
    if change == "none":
        await adapter.place_stock_order_guarded(request, gate)
        amended = client._place_order_async.await_args.args[2]
        assert gate.consumed and client._place_order_async.await_count == 2
        assert (amended.orderId, amended.permId, amended.totalQuantity, amended.openClose) == (89, 42, 100, "C")
        assert stop.totalQuantity == 40 and amended.orderRef == stop.orderRef
    else:
        with pytest.raises((IBOrderError, BrokerContractError)):
            await adapter.place_stock_order_guarded(request, gate)
        assert not gate.consumed and client._place_order_async.await_count == 1


@pytest.mark.asyncio
async def test_stock_closing_stop_requests_outside_rth_on_native_order():
    from algo_trader_broker_sdk import StockOrderRequest

    adapter = object.__new__(IBKRPaperAdapter)
    adapter._client = SimpleNamespace(place_stock_order=AsyncMock(return_value=SimpleNamespace(
        order_id=89, perm_id="42", status="PreSubmitted", filled=0, remaining=100,
        avg_fill_price=None, contract={"conId": 11},
    )))
    await adapter.place_stock_order(StockOrderRequest(
        symbol="QQQ", side="BUY", quantity=100, order_type="STP", stop_price=680.49,
        contract_id=11, account="DU1", position_effect="CLOSE", tif="GTC", outside_rth=True,
    ))
    contract, native = adapter._client.place_stock_order.await_args.args[0].build()
    assert contract.conId == 11 and native.outsideRth is True
    assert (native.orderType, native.openClose, native.tif, str(native.auxPrice)) == ("STP", "C", "GTC", "680.49")
