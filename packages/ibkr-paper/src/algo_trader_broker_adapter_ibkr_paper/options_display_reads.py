"""Bounded two-stage delivery for closed research pages, never execution reads."""
import asyncio
from dataclasses import replace
from uuid import uuid4

from algo_trader_broker_sdk import BrokerConnectionError


async def wait_for_page(changed, ready_count, total, publish, snapshot, *, seconds):
    """Release a first group without dropping the outstanding subscriptions."""
    loop = asyncio.get_running_loop()
    start = loop.time()
    end = start + seconds
    first = released = None
    while True:
        changed.clear()
        count = ready_count()
        now = loop.time()
        if count and first is None:
            first = now
        if count == total or now >= end:
            break
        wake = end
        if first is not None and publish is not None and released is None:
            # Coalesce the initial burst. A slow strike must not hold all
            # ready strikes until the native deadline.
            flush = max(start + .55, first + .12)
            if now >= flush:
                publish(snapshot())
                released = now
            else:
                wake = min(wake, flush)
        try:
            async with asyncio.timeout_at(wake):
                await changed.wait()
        except TimeoutError:
            pass
    return (round((first-start)*1000) if first is not None else None,
            round((released-start)*1000) if released is not None else None)


class DisplayReads:
    """Only the bounded native task owns the socket, admission and cleanup."""
    def __init__(self):
        self.tasks = set()
        self.tails = {}

    def close(self):
        self.tails.clear()
        for task in tuple(self.tasks):
            task.cancel()

    async def run(self, request, read):
        loop = asyncio.get_running_loop()
        # Full DTO equality includes connection generation, account, feed,
        # bound economic identities, original qualification clocks and limits.
        tail = self.tails.pop(request, None)
        if tail is not None:
            wanted = {b.canonical_id for b in request.bindings}
            try:
                result = await asyncio.shield(tail)
            except asyncio.CancelledError:
                if not tail.cancelled():
                    raise
                raise BrokerConnectionError('Option display connection changed') from None
            quotes = tuple(q for q in result.quotes if q.canonical_id in wanted)
            missing = tuple(cid for cid in result.missing_contract_ids if cid in wanted)
            return replace(result, snapshot_id=str(uuid4()), quotes=quotes, missing_contract_ids=missing,
                           complete=not missing)
        if len(request.bindings) < 8:
            return await read(None)
        first = loop.create_future()
        repair = None

        def publish(snapshot):
            nonlocal repair
            if first.done() or not snapshot.quotes or not snapshot.missing_contract_ids:
                return
            missing = set(snapshot.missing_contract_ids)
            repair = replace(request, bindings=tuple(b for b in request.bindings if b.canonical_id in missing))
            self.tails[repair] = task
            first.set_result(snapshot)

        def forget():
            if repair is not None and self.tails.get(repair) is task:
                self.tails.pop(repair)

        def done(completed):
            self.tasks.discard(completed)
            if completed.cancelled() or completed.exception() is not None:
                forget()
            elif repair is not None:
                # Only bridge the follow-up RPC. Never renew quote clocks.
                loop.call_later(1, forget)

        task = loop.create_task(read(publish), name='ib-display-snapshot')
        self.tasks.add(task)
        task.add_done_callback(done)
        try:
            await asyncio.wait((first, task), return_when=asyncio.FIRST_COMPLETED)
            if task.cancelled():
                raise BrokerConnectionError('Option display connection changed')
            if task.done():
                forget()
                return task.result()
            return first.result()
        except asyncio.CancelledError:
            first.cancel()
            forget()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            raise
