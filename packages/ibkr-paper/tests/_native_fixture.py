"""Read request and market-data registrations without a live connection."""


def requests(wrapper):
    if not hasattr(wrapper, "requests"):
        return wrapper._futures
    return {
        getattr(entry.key, "reqId", getattr(entry.key, "name", None)): entry.future
        for entry in wrapper.requests
    }


def settle_request(wrapper, key, result=None):
    if not hasattr(wrapper, "requests"):
        wrapper._endReq(key, result=result)
        return
    from ib_async._requests import ReqIdKey, SingletonKey

    native_key = ReqIdKey(key) if isinstance(key, int) else SingletonKey(key)
    if result is None:
        wrapper.requests.set_result(native_key)
    else:
        wrapper.requests.set_result(native_key, result)


def market_data(wrapper):
    if not hasattr(wrapper, "subscriptions"):
        return wrapper.reqId2Ticker
    return {sub.reqId: sub.ticker for sub in wrapper.subscriptions if hasattr(sub, "ticker")}


def market_contracts(wrapper):
    if not hasattr(wrapper, "subscriptions"):
        return wrapper._reqId2Contract
    return {sub.reqId: sub.contract for sub in wrapper.subscriptions if hasattr(sub, "ticker")}


def start_market_data(wrapper, req_id, contract):
    if not hasattr(wrapper, "subscriptions"):
        return wrapper.startTicker(req_id, contract, "mktData")
    from ib_async._subscriptions import MktDataSub

    ticker = wrapper.subscriptions.get_or_create_ticker(contract)
    wrapper.subscriptions.add(MktDataSub(reqId=req_id, contract=contract, ticker=ticker))
    return ticker
