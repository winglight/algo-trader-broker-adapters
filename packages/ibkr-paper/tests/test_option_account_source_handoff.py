"""Cold static qualification can trigger one new native financial capture."""
from datetime import datetime,timedelta,timezone
from types import SimpleNamespace as N
from unittest.mock import AsyncMock, Mock

import pytest
from algo_trader_broker_adapter_ibkr_paper.options_account import fresh_account_capture


@pytest.mark.asyncio
@pytest.mark.parametrize('old_seconds,second_seconds,expected_calls',[(0,0,1),(2,0,2),(10,9,2),(-1,0,1)])
async def test_native_account_capture_is_bounded_and_never_renews_an_old_clock(monkeypatch,old_seconds,second_seconds,expected_calls):
    import algo_trader_broker_adapter_ibkr_paper.options_account as module
    now=datetime.now(timezone.utc)
    class Clock(datetime):
        @classmethod
        def now(cls,tz=None):return now
    monkeypatch.setattr(module,'datetime',Clock)
    first=N(observed_at=(now-timedelta(seconds=old_seconds)).isoformat().replace('+00:00','Z'),archive='original-native-archive')
    second=N(observed_at=(now-timedelta(seconds=second_seconds)).isoformat().replace('+00:00','Z'),archive='second-native-archive')
    original=first.observed_at
    capture=AsyncMock(side_effect=[first,second])
    ib,bound=object(),object()
    result=await fresh_account_capture(capture,ib,bound)
    assert capture.await_count==expected_calls
    assert all(call.args==(ib,bound) for call in capture.await_args_list)
    assert result is (second if expected_calls==2 else first)
    assert first.observed_at==original
    if second_seconds==9:assert result.observed_at==second.observed_at


@pytest.mark.asyncio
async def test_account_display_only_reads_current_native_sources(monkeypatch):
    import asyncio
    import algo_trader_broker_adapter_ibkr_paper.options_account as module

    stamp = '2026-12-08T15:00:00Z'
    bound = N(native_account_ref='PAPER')
    ib = N(client=N(**{name: Mock(side_effect=AssertionError("Result queries are retired"))
                       for name in ("reqAllOpenOrders", "reqPositions", "reqExecutions", "reqCompletedOrders")}))

    async def option_read(request, read):
        assert request == 'scope'
        return await read(ib, bound)

    adapter = N(_option_account_read_lock=asyncio.Lock(), _qualification_timeout=1, _option_read=option_read)
    money = AsyncMock(return_value=dict(started_at=stamp, values=[
        dict(tag=key, currency='USD', value=amount)
        for key, amount in [('NetLiquidation', '100'), ('TotalCashValue', '80'), ('AvailableFunds', '60')]
    ]))
    positions = Mock(return_value=dict(complete=True, positions=[
        dict(contract=dict(secType='OPT', conId=42, symbol='SPY', localSymbol='SPY 723C', currency='USD'),
             quantity=1, average_cost='7.33', received_at=stamp),
        dict(contract=dict(secType='STK')),
    ]))
    orders = Mock(return_value=dict(orders=[
        dict(contract=dict(secType='BAG', symbol='SPY'), order=dict(permId=9, clientId=3), order_id=8),
        dict(contract=dict(secType='STK')),
    ]))
    monkeypatch.setattr(module, 'account_values', money)
    monkeypatch.setattr(module, 'held_positions', positions)
    monkeypatch.setattr(module, 'working_callbacks', orders)

    result = await module.account_display(adapter, 'scope')

    assert result['as_of'] == stamp
    assert result['equity_cash'] == '100' and result['option_buying_power'] == '60'
    assert [item['provider_contract_id'] for item in result['positions']] == ['42']
    assert [item['broker_order_id'] for item in result['open_orders']] == ['9']
    money.assert_awaited_once_with(ib, 'PAPER', timeout=1)
    positions.assert_called_once_with(ib, 'PAPER')
    orders.assert_called_once_with(ib, 'PAPER')
    for method in vars(ib.client).values():
        method.assert_not_called()
