"""Preserve order ID sequencing on a single IB socket, including what-if orders."""
import asyncio
import logging
from contextlib import asynccontextmanager

from algo_trader_broker_sdk import BrokerOrderError

log = logging.getLogger(__name__)


class OrderIds:
    """Track broker order bounds separately from local market-data request IDs."""

    def __init__(self, ib):
        self.client = ib.client
        self.minimum = 1
        self.source = 'initial'
        self.pending = None
        self.needs_sync = False
        self.rejections = 0
        wrapper = ib.wrapper
        next_valid, opened, status = wrapper.nextValidId, wrapper.openOrder, wrapper.orderStatus

        def next_id(reqId):
            next_valid(reqId)
            if type(reqId) is not int or not 0 <= reqId <= 2147483647:
                return
            self.advance(max(1, reqId), 'nextValidId')
            if self.pending is not None:
                reply, self.pending = self.pending, None
                if not reply.done():
                    reply.set_result(reqId)

        def open_order(order_id, *args, **kwargs):
            self.observe(order_id, 'openOrder')
            return opened(order_id, *args, **kwargs)

        def order_status(orderId, *args, **kwargs):
            # ib_async can discard a status without a Trade (including an
            # order from a different client). It still advances IB's floor.
            self.observe(orderId, 'orderStatus')
            return status(orderId, *args, **kwargs)

        wrapper.nextValidId = next_id
        wrapper.openOrder = open_order
        wrapper.orderStatus = order_status
        ib.errorEvent += self.on_error

    def advance(self, minimum, source):
        if minimum > self.minimum:
            self.minimum, self.source = minimum, source
        self.client.updateReqId(self.minimum)

    def observe(self, order_id, source):
        if type(order_id) is int and order_id > 0:
            self.advance(order_id + 1, source)

    def on_error(self, req_id, code, *args):
        if code == 103:
            self.observe(req_id, 'IB103')
            self.rejections += 1
            self.needs_sync = True
            log.warning('IB rejected order ID client=%s id=%s minimum=%s source=%s; next send needs sync',
                        self.client.clientId, req_id, self.minimum, self.source)

    async def sync(self, timeout=2.0):
        # reqIds has no correlation ID. Never let a late answer from a
        # timed-out request satisfy a new request on this socket.
        if self.pending is not None or timeout <= 0:
            raise BrokerOrderError('IB order ID synchronization unavailable', code='broker_submission_fenced')
        self.needs_sync = True
        rejections = self.rejections
        self.pending = reply = asyncio.get_running_loop().create_future()
        try:
            self.client.reqIds(-1)
            value = await asyncio.wait_for(reply, timeout)
        except asyncio.TimeoutError as exc:
            raise BrokerOrderError('IB nextValidId did not arrive before send', code='broker_submission_fenced') from exc
        if rejections != self.rejections:
            raise BrokerOrderError('IB rejected an ID during synchronization', code='broker_submission_fenced')
        self.needs_sync = False
        return value

    def verify(self, order_id):
        if self.needs_sync or not self.minimum <= order_id <= 2147483647:
            log.warning('IB order fenced before send client=%s id=%s minimum=%s source=%s',
                        self.client.clientId, order_id, self.minimum, self.source)
            raise BrokerOrderError('IB order ID no longer valid before send', code='broker_submission_fenced')


def track_order_ids(ib):
    if '_ati_order_ids' not in vars(ib):
        ib._ati_order_ids = OrderIds(ib)
    return ib._ati_order_ids


@asynccontextmanager
async def reserve_order_turn(ib):
    # All IB calls for this connection run on its owning event loop. An
    # option preparation persists its ID asynchronously before the send.
    lock = vars(ib).setdefault('_ati_order_sequence', asyncio.Lock())
    await lock.acquire()
    held = True

    def release():
        nonlocal held
        if held:
            held = False
            lock.release()

    try:
        yield release
    finally:
        release()


async def wait_for_order_turn(ib):
    # A synchronous sender allocates and writes in one loop turn. It only
    # needs to wait for a previously allocated asynchronous preparation.
    async with reserve_order_turn(ib):
        ids = vars(ib).get('_ati_order_ids')
        if ids is not None and ids.needs_sync:
            await ids.sync()
