from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as N
from unittest.mock import AsyncMock

import pytest
from algo_trader_broker_sdk import BrokerContractError
from algo_trader_broker_adapter_alpaca_paper.options_reads import AlpacaOptionReads


@pytest.mark.asyncio
@pytest.mark.parametrize('age,backend_changed',[(2,False),(6,False),(-1,False),(2,True)])
async def test_only_same_native_identity_within_five_seconds_avoids_redundant_read(age,backend_changed):
    backend=object();bound=N(scope='exact-scope')
    original=datetime.now(timezone.utc)-timedelta(seconds=age)
    adapter=N(_backend=object() if backend_changed else backend,
        _option_identity_observation=(bound,backend,original),
        _option_still_bound=lambda value: None,_option_bound=AsyncMock())
    await AlpacaOptionReads._option_require_native_identity(adapter,bound)
    if 0<=age<=5 and not backend_changed:
        adapter._option_bound.assert_not_awaited()
        assert adapter._option_identity_observation[2]==original
    else:
        adapter._option_bound.assert_awaited_once_with('exact-scope',read_account=True)


@pytest.mark.asyncio
async def test_connection_change_rejects_even_cached_native_identity():
    def changed(bound):raise BrokerContractError('Connection changed')
    adapter=N(_option_still_bound=changed,_option_bound=AsyncMock())
    with pytest.raises(BrokerContractError):
        await AlpacaOptionReads._option_require_native_identity(adapter,object())
    adapter._option_bound.assert_not_awaited()


@pytest.mark.asyncio
async def test_financial_observation_keeps_native_scope_while_awaiting_funds():
    import asyncio
    import json
    from dataclasses import replace
    from .test_option_account_metadata_cache import account
    from .test_option_raw_events import VERIFIED

    started, release = asyncio.Event(), asyncio.Event()
    adapter, backend, _ = await account()

    async def read(path):
        assert path == '/v2/account'
        started.set()
        await release.wait()
        return json.dumps({'id':VERIFIED.native_account_ref}).encode()

    backend.get_option_resource.side_effect = read
    pending = asyncio.create_task(adapter.option_account_state(VERIFIED.scope))
    await started.wait()
    next_scope = replace(VERIFIED.scope, expected_generation=VERIFIED.scope.expected_generation+1)
    adapter.bind_option_account(replace(VERIFIED, scope=next_scope))
    release.set()
    with pytest.raises(BrokerContractError, match='connection changed'):
        await pending
    backend.get_option_resource.assert_awaited_once_with('/v2/account')
