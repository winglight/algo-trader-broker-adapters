"""Bound historical headline requests on a single connected IB socket."""

import asyncio
import logging
from time import monotonic

from .exceptions import IBScreenerError
from .native_requests import finish_request, request_future, start_request
from .news_article import _failure

# Market has a 15s budget for the complete page, including qualification,
# context checks and optional article bodies. ib_async's default is 60s.
HEADLINE_TIMEOUT = 6.0
PROVIDER_TIMEOUT = 3.0
LOGGER = logging.getLogger(__name__)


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
        self._recent: dict[int, tuple[float, int]] = {}
        self._yield_until = 0.0
        self._suppressed = 0
        self.prefer_latest = False

    @property
    def recovery_probe(self) -> bool:
        return self._retry_at > 0

    @property
    def timeouts(self) -> int:
        return self._timeouts

    def _defer(self, contract_id, now):
        # Track actual requests only. A fixed 60s polling order should not let
        # the same contract take every probe after a long shared cooldown.
        last_try = self._recent.get(contract_id, (0, 0))[1]
        self._recent[contract_id] = (now, last_try)
        if self._probing or now < self._retry_at:
            return True
        self._recent = {key: value for key, value in self._recent.items() if now - value[0] <= 90}
        if any(attempt < last_try for _, attempt in self._recent.values()):
            # Allow the other live channels one sweep, but never wait for a
            # vanished caller indefinitely. No background reads or replays.
            if not self._yield_until:
                self._yield_until = now + 20
            return now < self._yield_until
        return False

    async def fetch(self, ib, *args):
        started = monotonic()
        contract_id = args[0]
        if self.recovery_probe and self._defer(contract_id, started):
            self._suppressed += 1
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
                now = monotonic()
                self._timeouts += 1
                self._recent[contract_id] = (now, self._timeouts)
                if self._timeouts >= 2:
                    delay = 30 * 2 ** min(2, self._timeouts - 2)
                    self._retry_at = now + delay
                    self._yield_until = 0.0
                    LOGGER.warning(
                        "IB historical news cooldown timeouts=%d retry_seconds=%d elapsed_ms=%d suppressed=%d cursor=%s",
                        self._timeouts, delay, round((now - started) * 1000), self._suppressed,
                        "latest" if len(args) >= 4 and args[2:4] == ("", "") else "dated",
                    )
                raise IBScreenerError("IB historical news timed out", code="screener_news_timeout") from exc
            except Exception as exc:
                code = getattr(exc, "errorCode", None) or getattr(exc, "code", None)
                raise _refused(code if type(code) is int else None, exc) from exc
            finally:
                self._probing = False
            if isinstance(result, IBScreenerError):
                raise result
            if self.recovery_probe:
                LOGGER.info(
                    "IB historical news recovered timeouts=%d elapsed_ms=%d rows=%d suppressed=%d",
                    self._timeouts, round((monotonic() - started) * 1000), len(result), self._suppressed,
                )
            self._timeouts = 0
            self._retry_at = 0.0
            self._recent.clear()
            self._suppressed = 0
            return result
