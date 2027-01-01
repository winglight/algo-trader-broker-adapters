import asyncio
from types import SimpleNamespace

import pytest
from algo_trader_broker_adapter_ibkr_paper.client import _ib_with_stop_session_readback
from algo_trader_broker_adapter_ibkr_paper.order_sequence import reserve_order_turn, track_order_ids, wait_for_order_turn
from algo_trader_broker_adapter_ibkr_paper.options_orders import acknowledgement
from algo_trader_broker_sdk import BrokerContractError, BrokerOrderError


@pytest.mark.asyncio
async def test_preview_and_other_orders_cannot_overtake_persisting_order():
    connection = SimpleNamespace()
    sent = []

    async def preview():
        await wait_for_order_turn(connection)
        sent.append('preview')

    async with reserve_order_turn(connection) as release:
        task = asyncio.create_task(preview())
        await asyncio.sleep(0)
        await wait_for_order_turn(SimpleNamespace())  # independent socket
        assert not sent
        sent.append('submitted')
        release()
        # Waiting on a broker receipt must not block other senders.
        await asyncio.wait_for(task, 1)
        assert sent == ['submitted', 'preview']


@pytest.mark.asyncio
async def test_cancelled_preparation_releases_order_turn():
    connection = SimpleNamespace()
    with pytest.raises(asyncio.CancelledError):
        async with reserve_order_turn(connection):
            raise asyncio.CancelledError
    await asyncio.wait_for(wait_for_order_turn(connection), 1)


def test_duplicate_order_id_cannot_link_to_another_order():
    request = SimpleNamespace(command_id='fixture', client_order_id='fixture-order', groups=1, legs=())
    prepared = SimpleNamespace(orderId=11)
    error = dict(kind='error', code=103, order_id=11)
    for records in ([dict(error, order_id=12)], [error, dict(kind='openOrder', order_id=11)]):
        with pytest.raises(BrokerContractError, match='duplicate order ID conflicts'):
            acknowledgement(request, prepared, records)


def socket_with_ids(initial=100):
    ib = _ib_with_stop_session_readback()
    ib.client._apiReady = True
    ib.wrapper.nextValidId(initial)
    return ib, track_order_ids(ib)


@pytest.mark.asyncio
async def test_status_without_trade_advances_floor_even_during_a_reserved_turn():
    ib, ids = socket_with_ids()
    ib.wrapper.orderStatus(950, 'Submitted', 0, 1, 0, 990, 0, 0, 41, '')
    async with reserve_order_turn(ib):
        reserved = ib.client.getReqId()
        assert reserved == 951
        # An ordinary data request does not invalidate an order reservation.
        assert ib.client.getReqId() == 952
        ids.verify(reserved)
        ib.wrapper.nextValidId(1200)
        ib.wrapper.nextValidId(101)
        with pytest.raises(BrokerOrderError, match='no longer valid'):
            ids.verify(reserved)
        assert ib.client.getReqId() == 1200


@pytest.mark.asyncio
async def test_updated_id_reply_and_103_never_resend_an_order(monkeypatch):
    ib, ids = socket_with_ids()
    sent = []
    monkeypatch.setattr(ib.client, 'placeOrder', lambda *args: sent.append(args))
    replies = iter([302, 105])
    def reply(count):
        assert count == -1
        asyncio.get_running_loop().call_soon(ib.wrapper.nextValidId, next(replies))
    monkeypatch.setattr(ib.client, 'reqIds', reply)
    assert await ids.sync() == 302
    assert ib.client.getReqId() == 302
    ib.errorEvent.emit(302, 103, 'Duplicate order id', None)
    with pytest.raises(BrokerOrderError, match='no longer valid'):
        ids.verify(303)
    await wait_for_order_turn(ib)
    assert ib.client.getReqId() == 303
    ids.verify(303)
    assert sent == []


@pytest.mark.asyncio
async def test_late_id_reply_isolated_from_next_request_and_other_sockets(monkeypatch):
    ib, ids = socket_with_ids()
    other, other_ids = socket_with_ids(42)
    requested = []
    monkeypatch.setattr(ib.client, 'reqIds', requested.append)
    with pytest.raises(BrokerOrderError, match='did not arrive'):
        await ids.sync(.005)
    with pytest.raises(BrokerOrderError, match='unavailable'):
        await ids.sync()
    assert requested == [-1]
    ib.wrapper.nextValidId(550)
    assert other.client.getReqId() == 42 and other_ids.minimum == 42
    monkeypatch.setattr(ib.client, 'reqIds', lambda _: ib.wrapper.nextValidId(551))
    assert await ids.sync() == 551
    assert ib.client.getReqId() == 551


@pytest.mark.asyncio
async def test_103_during_sync_cannot_clear_the_fence(monkeypatch):
    ib, ids = socket_with_ids()
    def reject(count):
        ib.errorEvent.emit(107, 103, 'Duplicate order id', None)
        ib.wrapper.nextValidId(100)
    monkeypatch.setattr(ib.client, 'reqIds', reject)
    with pytest.raises(BrokerOrderError, match='during synchronization'):
        await ids.sync()
    assert ids.needs_sync
    monkeypatch.setattr(ib.client, 'reqIds', lambda _: ib.wrapper.nextValidId(110))
    await wait_for_order_turn(ib)
    assert not ids.needs_sync and ib.client.getReqId() == 110


@pytest.mark.asyncio
async def test_native_request_and_status_only_protobuf_frames(monkeypatch):
    proto = pytest.importorskip('ib_async._pb.NextValidId_pb2')
    from ib_async._pb.IdsRequest_pb2 import IdsRequest
    from ib_async._pb.OrderStatus_pb2 import OrderStatus
    from ib_async._pb_msgids import PROTOBUF_MSG_ID, REQ_IDS

    ib, ids = socket_with_ids()
    ib.client.connState = ib.client.CONNECTED
    ib.client._serverVersion = ib.client.MaxClientVersion
    frames = []
    def send(frame):
        frames.append(frame)
        response = proto.NextValidId(orderId=255)
        ib.client.decoder.processProtoBuf(9, response.SerializeToString())
    monkeypatch.setattr(ib.client.conn, 'sendMsg', send)
    assert await ids.sync() == 255
    frame, = frames
    assert int.from_bytes(frame[4:8], 'big') == PROTOBUF_MSG_ID + REQ_IDS
    assert IdsRequest.FromString(frame[8:]).numIds == -1
    status = OrderStatus(orderId=900, clientId=30, permId=123, status='Submitted', filled='0', remaining='1')
    ib.client.decoder.processProtoBuf(3, status.SerializeToString())
    assert ib.client.getReqId() == 901 and ids.source == 'orderStatus'
