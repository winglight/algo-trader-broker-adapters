"""Bound historical headline requests on a single connected IB socket."""

import asyncio
from time import monotonic

from .exceptions import IBScreenerError
from .native_requests import finish_request, request_future, start_request
from .news_article import _failure

# Market has a 15s budget for the complete page, including qualification,
# context checks and optional article bodies. ib_async's default is 60s.
HEADLINE_TIMEOUT = 6.0
PROVIDER_TIMEOUT = 3.0


def _refused(code, message):
    # No raw upstream error text (which can contain account details).
    if code == 10197:
        reason = "screener_market_data_competing_session"
    elif _failure(code, message) == "DENIED":
        reason = "screener_news_permission_denied"
    else:
        reason = "screener_news_failed"
    return IBScreenerError(
        "IB historical news request refused",
        code=reason,
        details={"nativeCode": code, "operation": "historical_news"},
    )


async def _native(ib, args):
    send = getattr(getattr(ib, "client", None), "reqHistoricalNews", None)
    if not callable(send):
        return await ib.reqHistoricalNewsAsync(*args)

    # With RaiseRequestErrors=False a refusal normally returns the accumulated
    # rows (even a partial page). Use a refusal result only for this request.
    if hasattr(ib.wrapper, "requests"):
        with ib._reqIdRequest(refusal=_refused) as opened:
            send(opened.reqId, *args, [])
        try:
            return await opened.future
        finally:
            # A unique reqId is never reused on this socket. No wire cancel
            # exists for historical news. Late replies have no live recipient.
            if opened.future.cancelled():
                ib.wrapper.requests.withdraw(opened.key)

    # Legacy text clients have no per-request refusal callback.
    req_id = ib.client.getReqId()
    future = start_request(ib.wrapper, req_id)
    failure = None

    def on_error(key, code, message, *unused):
        nonlocal failure
        if key == req_id and future.done():
            failure = _refused(code, message)

    ib.errorEvent += on_error
    try:
        send(req_id, *args, [])
        rows = await future
        return failure or rows
    finally:
        ib.errorEvent -= on_error
        if request_future(ib.wrapper, req_id) is future:
            finish_request(ib.wrapper, req_id)
        getattr(ib.wrapper, "_results", {}).pop(req_id, None)


class HistoricalNewsReads:
    """Shared by all callers on this connection, including screeners and MCP."""

    def __init__(self, session):
        self.session = session
        self._slots = asyncio.Semaphore(2)
        self._timeouts = 0
        self._retry_at = 0.0
        self._probing = False

    async def fetch(self, ib, *args):
        if self._probing or monotonic() < self._retry_at:
            raise IBScreenerError("IB historical news is cooling down", code="screener_news_cooldown")
        # Reject excess work rather than queueing requests beyond Market's
        # deadline. After repeated timeouts only one new probe may be sent.
        if self._slots.locked():
            raise IBScreenerError("IB historical news is busy", code="screener_news_busy")
        async with self._slots:
            self._probing = bool(self._retry_at)
            try:
                async with asyncio.timeout(HEADLINE_TIMEOUT):
                    result = await _native(ib, args)
                if result is None:
                    raise TimeoutError
            except TimeoutError as exc:
                self._timeouts = min(4, self._timeouts + 1)
                if self._timeouts >= 2:
                    self._retry_at = monotonic() + 30 * 2 ** (self._timeouts - 2)
                raise IBScreenerError("IB historical news timed out", code="screener_news_timeout") from exc
            except Exception as exc:
                code = getattr(exc, "errorCode", None) or getattr(exc, "code", None)
                raise _refused(code if type(code) is int else None, exc) from exc
            finally:
                self._probing = False
            if isinstance(result, IBScreenerError):
                raise result
            self._timeouts = 0
            self._retry_at = 0.0
            return result
