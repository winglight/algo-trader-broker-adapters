"""Request-owned registration across the IB text and protobuf clients."""

from __future__ import annotations


async def connect_market_data_socket(ib, host, port, *, client_id, timeout):
    """Handshake without the high-level client's account initialization."""
    # Supported ib_async releases can issue a positions request during
    # IB.connectAsync even when StartupFetch is empty.
    ib.wrapper.clientId = client_id
    await ib.client.connectAsync(host, port, client_id, timeout=timeout)
    if not ib.client.isReady():
        raise ConnectionError("IB market-data socket is not ready after its handshake")


def _key(key):
    from ib_async._requests import ReqIdKey, SingletonKey

    return ReqIdKey(key) if isinstance(key, int) else SingletonKey(key)


def start_request(wrapper, key, contract=None, *, container=None):
    registry = getattr(wrapper, "requests", None)
    if registry is None:
        return wrapper.startReq(key, contract, container=container)
    return registry.open(_key(key), contract=contract, container=container).future


def request_future(wrapper, key):
    registry = getattr(wrapper, "requests", None)
    if registry is None:
        return getattr(wrapper, "_futures", {}).get(key)
    request = registry.get(_key(key))
    return request.future if request is not None else None


def finish_request(wrapper, key):
    registry = getattr(wrapper, "requests", None)
    if registry is None:
        wrapper._endReq(key)
    elif isinstance(key, int):
        # ReqIds are unique on this socket. Keep late responses isolated from
        # later requests, including late responses after a finite read fails.
        registry.withdraw(_key(key))
    # The v3 singleton registry retains abandoned responses itself. In
    # particular, a late open/completed reply must not settle a newer request.


def complete_legacy_position_request(wrapper, req_id):
    # PositionMultiEnd is a no-op in 2.x. In 3.0 the original callback
    # completes the typed request after our observer returns.
    if not hasattr(wrapper, "requests"):
        wrapper._endReq(req_id)


def retain_quote_observations(wrapper):
    if not hasattr(wrapper, "subscriptions") or getattr(wrapper, "_ati_quote_observations", False):
        return
    from ib_async import TickData

    log_tick = wrapper._logTick
    quote_ticks = {0, 1, 2, 3, 8, 27, 28, 66, 67, 69, 70}

    def log_observation(ticker, tick_type, price, size):
        before = len(ticker.ticks)
        log_tick(ticker, tick_type, price, size)
        if tick_type in quote_ticks and len(ticker.ticks) == before:
            # v3 drops empty sides and zero volume/OI from the tick log.
            # Consumers need the received event to invalidate prices and to
            # distinguish an actual zero from a missing observation.
            ticker.ticks.append(TickData(wrapper.lastTime, tick_type, price, size))

    wrapper._logTick = log_observation
    wrapper._ati_quote_observations = True


def register_ticker(wrapper, req_id, ticker, contract):
    registry = getattr(wrapper, "subscriptions", None)
    if registry is None:
        wrapper.reqId2Ticker[req_id] = ticker
        wrapper._reqId2Contract[req_id] = contract
        return
    from ib_async._subscriptions import MktDataSub

    retain_quote_observations(wrapper)
    # A snapshot registration keeps this request's Ticker unpooled. Whether
    # IB sends a snapshot or a stream is set independently on reqMktData.
    registry.add(MktDataSub(reqId=req_id, contract=contract, ticker=ticker, snapshot=True))


def unregister_ticker(wrapper, req_id):
    registry = getattr(wrapper, "subscriptions", None)
    if registry is None:
        wrapper.reqId2Ticker.pop(req_id, None)
        wrapper._reqId2Contract.pop(req_id, None)
        return
    sub = registry.get_sub(req_id)
    if sub is not None:
        sub.close(send_cancel=False)


def find_ticker_request(wrapper, ticker, contract):
    registry = getattr(wrapper, "subscriptions", None)
    if registry is None:
        return wrapper.ticker2ReqId["mktData"][ticker]
    sub = registry.find_market_data_for_contract(contract, "mktData")
    if sub is None or sub.ticker is not ticker:
        raise RuntimeError("IB market-data registration does not belong to this Ticker")
    return sub.reqId


def register_historical_stream(wrapper, req_id, rows, contract):
    registry = getattr(wrapper, "subscriptions", None)
    if registry is None:
        wrapper.startSubscription(req_id, rows, contract)
        return
    from ib_async._subscriptions import HistoricalBarsSub

    registry.add(HistoricalBarsSub(reqId=req_id, contract=contract, bars=rows))


def unregister_historical_stream(wrapper, rows):
    registry = getattr(wrapper, "subscriptions", None)
    if registry is None:
        wrapper.endSubscription(rows)
        return
    sub = registry.get_sub(rows.reqId)
    if sub is not None:
        sub.close(send_cancel=False)
