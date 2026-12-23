import json

import pytest
from algo_trader_broker_sdk import trade_update_to_payload

from algo_trader_broker_adapter_ibkr_paper.client import (
    _ib_with_stop_session_readback,
    _trade_to_update,
)
from algo_trader_broker_adapter_ibkr_paper.exceptions import IBOrderError
from algo_trader_broker_adapter_ibkr_paper.orders import StockOrderRequest


def _order(**kwargs):
    return StockOrderRequest("QQQ", "BUY", 1, "LMT", limit_price=100, **kwargs).build()


@pytest.mark.asyncio
@pytest.mark.parametrize("flags", [
    {},
    {"include_early": True, "conditions_include_early": False},
    {"include_early": False, "conditions_include_early": True},
])
async def test_untransmitted_order_explicitly_encodes_false_on_the_wire(monkeypatch, flags):
    pb = pytest.importorskip("ib_async._pb.PlaceOrderRequest_pb2")
    from ib_async import TimeCondition
    from ib_async._pb_msgids import PLACE_ORDER, PROTOBUF_MSG_ID

    ib = _ib_with_stop_session_readback()
    ib.client.connState = ib.client.CONNECTED
    ib.client._serverVersion = 228
    frames = []
    monkeypatch.setattr(ib.client.conn, "sendMsg", frames.append)
    contract, order = _order(**flags)
    order.transmit = False
    condition_time = "20990101 20:30:00 US/Eastern"
    if flags:
        order.conditions = [TimeCondition(time=condition_time)]

    ib.client.placeOrder(42, contract, order)

    frame, = frames
    assert int.from_bytes(frame[:4], "big") == len(frame) - 4
    assert int.from_bytes(frame[4:8], "big") == PROTOBUF_MSG_ID + PLACE_ORDER
    request = pb.PlaceOrderRequest.FromString(frame[8:])
    assert request.order.HasField("transmit") and request.order.transmit is False
    assert request.order.HasField("includeEarly") is bool(flags)
    assert request.order.HasField("conditionsIncludeEarly") is bool(flags)
    if flags:
        assert request.order.includeEarly is flags["include_early"]
        assert request.order.conditionsIncludeEarly is flags["conditions_include_early"]
        condition, = request.order.conditions
        assert condition.type == 3 and condition.time == condition_time


@pytest.mark.asyncio
async def test_early_order_bytes_and_replies_preserve_explicit_false():
    pb = pytest.importorskip("ib_async._pb.PlaceOrderRequest_pb2")
    from ib_async._pb.CompletedOrder_pb2 import CompletedOrder
    from ib_async._pb.OpenOrder_pb2 import OpenOrder
    from ib_async._pb_msgids import PLACE_ORDER

    ib = _ib_with_stop_session_readback()
    client_id, order_id, perm_id = 7, 42, 31415
    ib.wrapper.clientId = client_id
    captured = []
    ib.client.sendProto = lambda message_id, data: captured.append((message_id, data))
    contract, order = _order(include_early=False, conditions_include_early=True)

    ib.client._serverVersion = 227
    with pytest.raises(IBOrderError, match="protocol 228"):
        ib.client.placeOrder(order_id, contract, order)
    assert captured == []

    ib.client._serverVersion = 228
    ib.client.placeOrder(order_id, contract, order)
    message_id, data = captured.pop()
    assert message_id == PLACE_ORDER
    request = pb.PlaceOrderRequest.FromString(data)
    assert request.order.HasField("transmit") and request.order.transmit is True
    assert request.order.HasField("includeEarly") and request.order.includeEarly is False
    assert request.order.HasField("conditionsIncludeEarly") and request.order.conditionsIncludeEarly is True

    ib.client.placeOrder(order_id, *_order())
    omitted = pb.PlaceOrderRequest.FromString(captured.pop()[1])
    assert not omitted.order.HasField("includeEarly")
    assert not omitted.order.HasField("conditionsIncludeEarly")

    opened = OpenOrder(orderId=order_id, contract=request.contract, order=omitted.order)
    opened.order.clientId = client_id
    opened.order.permId = perm_id
    opened.orderState.status = "Submitted"
    updates = []
    ib.openOrderEvent += lambda trade: updates.append(_trade_to_update(trade, "openOrder"))
    ib.client.decoder.processProtoBuf(5, opened.SerializeToString())
    assert updates[-1].adapter_metadata["native"] == {"openClose": "O"}
    assert "includeEarly" not in updates[-1].message["order"]

    opened.order.includeEarly = True
    opened.order.conditionsIncludeEarly = False
    ib.client.decoder.processProtoBuf(5, opened.SerializeToString())
    assert updates[-1].adapter_metadata["native"] == {
        "openClose": "O", "includeEarly": True, "conditionsIncludeEarly": False,
    }
    assert updates[-1].message["order"]["conditionsIncludeEarly"] is False

    completed = CompletedOrder(contract=opened.contract, order=opened.order)
    completed.order.includeEarly = False
    completed.order.ClearField("conditionsIncludeEarly")
    completed.orderState.completedStatus = "Filled"
    ib.client.decoder.processProtoBuf(101, completed.SerializeToString())
    trade = ib.wrapper.permId2Trade[perm_id]
    update = _trade_to_update(trade, "completedOrder")
    assert update.status == "Filled"
    assert update.adapter_metadata["native"] == {
        "openClose": "O", "includeEarly": False, "conditionsIncludeEarly": False,
    }
    assert update.message["order"]["includeEarly"] is False
    wire = json.loads(json.dumps(trade_update_to_payload(update)))
    assert wire["message"]["order"]["totalQuantity"] == "1"
    assert wire["adapter_metadata"]["native"]["includeEarly"] is False
    assert captured == []


def test_legacy_client_rejects_early_order_fields():
    from ib_async import Order

    if hasattr(Order(), "includeEarly"):
        pytest.skip("requires the legacy client without EARLY fields")
    with pytest.raises(IBOrderError, match="does not expose IB EARLY fields"):
        _order(include_early=False)
