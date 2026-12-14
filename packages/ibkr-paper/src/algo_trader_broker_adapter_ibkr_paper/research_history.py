"""Request-owned IBKR research reads on the Broker Runner's active socket."""

import asyncio
from contextlib import suppress
from algo_trader_broker_sdk import BrokerConnectionError, BrokerError
from ati_shared_sdk.common.market_data.ibkr_runner import ibkr_provider_diagnostic
from ib_async.wrapper import RequestError

from .native_requests import finish_request, request_future, start_request


async def read_native(ib, contract, send_request, timeout, *, cancel=None, operation):
    request_id = ib.client.getReqId()
    future = start_request(ib.wrapper, request_id, contract)
    errors = []

    def receive_error(observed_id, code, message, *_):
        if code in {2104, 2106, 2107, 2108, 2158}:
            return
        if not errors and (observed_id == request_id or observed_id == -1 and code in {1100, 1101, 2105, 2110, 2172}):
            errors.append((code, message))

    def rejected():
        code, message = errors[0]
        return BrokerError(ibkr_provider_diagnostic(message), code='broker_market_data_error',
                           details={'provider_code': code, 'operation': operation, 'request_id': request_id})

    ib.errorEvent += receive_error
    try:
        send_request(request_id, contract)
        try:
            rows = await asyncio.wait_for(asyncio.shield(future), timeout)
        except RequestError:
            # The native error callback is emitted in the same decode pass.
            rows = []
            if not errors:
                raise
        if errors:
            code, message = errors[0]
            if operation == 'history' and code == 162 and 'hmds query returned no data' in str(message).lower():
                return []
            raise rejected()
        if len(rows) > 100000:
            raise BrokerError('IBKR research result exceeded the allowed batch size', code='broker_market_data_error')
        return rows
    except TimeoutError as error:
        if errors:
            raise rejected() from None
        raise BrokerConnectionError(f'IBKR research {operation} timed out') from error
    finally:
        ib.errorEvent -= receive_error
        if cancel is not None and request_future(ib.wrapper, request_id) is not None:
            with suppress(ConnectionError):
                cancel(request_id)
        finish_request(ib.wrapper, request_id)


async def contracts(ib, contract, timeout):
    return await read_native(ib, contract, ib.client.reqContractDetails, timeout, operation='qualification')


async def bars(ib, contract, *, end, duration, bar_size, what_to_show, use_rth, timeout):
    def send(request_id, native):
        ib.client.reqHistoricalData(request_id, native, end, duration, bar_size, what_to_show,
                                   use_rth, 2, False, [])

    return await read_native(ib, contract, send, timeout, cancel=ib.client.cancelHistoricalData, operation='history')
