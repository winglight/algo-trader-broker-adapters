"""Finite, request-owned news article reads. Only bounded plain text leaves IB."""

import asyncio
import re
from html.parser import HTMLParser

from algo_trader_broker_sdk import BrokerNewsArticle, BrokerNewsArticleRequest

from .native_requests import finish_request, request_future, start_request

ARTICLE_TIMEOUT = 2.0
MAX_INPUT = 256_000
MAX_TEXT = 16_000


class _Text(HTMLParser):
    hidden_tags = {"head", "script", "style", "noscript", "template", "svg", "iframe"}
    breaks = {"br", "p", "li", "div", "hr", "tr", "td", "th", "blockquote", "h1", "h2", "h3"}

    def __init__(self):
        super().__init__()
        self.hidden = []
        self.parts = []

    def handle_starttag(self, tag, attrs):
        if tag in self.hidden_tags:
            self.hidden.append(tag)
        elif tag in self.breaks and not self.hidden:
            self.parts.append("\n")

    def handle_endtag(self, tag):
        if self.hidden and tag == self.hidden[-1]:
            self.hidden.pop()
        elif tag in self.breaks and not self.hidden:
            self.parts.append("\n")

    def handle_data(self, data):
        if not self.hidden:
            self.parts.append(data)


def _normalize(article):
    if getattr(article, "articleType", None) == 1:
        # IB type 1 is base64-encoded binary, typically PDF. Never forward or decode it.
        return "UNSUPPORTED", None
    raw = getattr(article, "articleText", None)
    if getattr(article, "articleType", None) != 0 or not isinstance(raw, str):
        return "INVALID", None
    parser = _Text()
    parser.feed(raw[:MAX_INPUT])
    parser.close()
    text = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]", " ", "".join(parser.parts))
    text = "\n".join(filter(None, (" ".join(line.split()) for line in text.splitlines())))
    if not text:
        return "EMPTY", None
    return ("TRUNCATED" if len(raw) > MAX_INPUT or len(text) > MAX_TEXT else "OK"), text[:MAX_TEXT]


def _failure(code, message):
    if code in {354, 10089, 10167, 10168, 10186} or any(
        word in str(message).lower() for word in
        ("permission", "subscription", "not subscribed", "not allowed", "entitlement", "not authorized")
    ):
        return "DENIED"
    return "UNAVAILABLE"


async def read_article(ib, request: BrokerNewsArticleRequest) -> BrokerNewsArticle:
    def result(status, text=None):
        return BrokerNewsArticle(request.provider_code, request.article_id, status, text)

    send = getattr(ib.client, "reqNewsArticle", None)
    if not callable(send):
        return result("UNSUPPORTED")
    # We must own the request ID. With RaiseRequestErrors off, ib_async resolves
    # failed requests as an empty list and emits the actual cause on errorEvent.
    req_id = future = opened = None
    registry = getattr(ib.wrapper, "requests", None)
    table = getattr(registry, "newsArticle", None)
    failure = None

    def on_error(key, code, message, *unused):
        nonlocal failure
        if req_id is not None and key == req_id:
            failure = _failure(code, message)

    try:
        ib.errorEvent += on_error
        if table is not None and callable(getattr(ib, "_reqIdRequest", None)):
            # Newer ib_async dispatches replies to a per-message request table.
            with ib._reqIdRequest(table) as opened:
                req_id, future = opened.reqId, opened.future
                send(req_id, request.provider_code, request.article_id, [])
        else:
            req_id = ib.client.getReqId()
            future = start_request(ib.wrapper, req_id)
            send(req_id, request.provider_code, request.article_id, [])
        async with asyncio.timeout(ARTICLE_TIMEOUT):
            article = await future
        if failure:
            return result(failure)
        return result(*_normalize(article))
    except TimeoutError:
        return result(failure or "TIMEOUT")
    except (ValueError, AssertionError):
        return result(failure or "INVALID")
    except Exception as exc:
        # Do not send native error messages, account identifiers or HTML to logs or callers.
        return result(failure or _failure(getattr(exc, "errorCode", None), exc))
    finally:
        ib.errorEvent -= on_error
        if opened is not None:
            if future.cancelled() and not opened.withdrawn:
                registry.withdraw(opened.key)
        elif future is not None and request_future(ib.wrapper, req_id) is future:
            finish_request(ib.wrapper, req_id)
        # 2.x may leave its initial empty result container after an explicit
        # NewsArticle response. 3.x owns cleanup via its typed request registry.
        if not hasattr(ib.wrapper, "requests"):
            getattr(ib.wrapper, "_results", {}).pop(req_id, None)
