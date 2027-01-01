"""Preserve order ID sequencing on a single IB socket, including what-if orders."""
import asyncio
from contextlib import asynccontextmanager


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
        pass
