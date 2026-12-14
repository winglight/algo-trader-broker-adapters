from datetime import datetime, timedelta, timezone
from hashlib import sha256
from unittest.mock import AsyncMock, call
import json

import pytest

from algo_trader_broker_adapter_alpaca_paper.option_callbacks import FEES_INCOMPLETE, LIFECYCLE_INCOMPLETE, SOURCE
from algo_trader_broker_adapter_alpaca_paper.options_reads import contract_from_native
from algo_trader_broker_adapter_alpaca_paper.raw_stream import CapturedTradeFrame
from algo_trader_broker_sdk import dataclass_to_payload
from algo_trader_broker_sdk.options import ActivityQuery, QualificationResult

from .test_adapter import connected
from .test_option_raw_events import Backend, VERIFIED


OPTION = '00000000-0000-4000-8000-000000000001'
STOCK = '00000000-0000-4000-8000-000000000002'
SECOND_OPTION = '00000000-0000-4000-8000-000000000003'
ORDER = '00000000-0000-4000-8000-000000000004'
SYMBOL = 'SPY261027C00774000'
SECOND_SYMBOL = 'SPY261027C00775000'


def metadata(native=OPTION, symbol=SYMBOL, strike='774'):
    return dict(id=native, underlying_symbol='SPY', root_symbol='SPY', style='american', multiplier='100', size='100',
        underlying_asset_id=STOCK, deliverables=[dict(type='equity', symbol='SPY', asset_id=STOCK, amount='100',
        allocation_percentage='100', delayed_settlement=False)], type='call', symbol=symbol,
        expiration_date='2026-10-27', strike_price=strike, status='active', tradable=True)


def frame(event, at, order, **fields):
    return json.dumps({'stream': 'trade_updates', 'data':
        {'event': event, 'timestamp': at, 'order': {**order, 'updated_at': at}, **fields}}).encode()


def earlier(seconds):
    return (datetime.now(timezone.utc) - timedelta(seconds=seconds)).isoformat().replace('+00:00','Z')


async def account():
    adapter, backend = await connected(Backend())
    native_account = dict(id=VERIFIED.native_account_ref, currency='USD', equity='1000', cash='900', options_buying_power='899')
    async def read(path, **kwargs):
        assert path == '/v2/account'
        return json.dumps(native_account).encode()
    backend.get_option_resource = AsyncMock(side_effect=read)
    sink = AsyncMock()
    adapter.bind_option_account(VERIFIED)
    adapter.set_option_event_handler(VERIFIED, sink)
    return adapter, backend, sink


@pytest.mark.asyncio
async def test_account_reads_cold_start_expose_funds_and_unknown_coverage_without_downloading_results():
    adapter, backend, sink = await account()
    result = await adapter.option_account_state(VERIFIED.scope, retain_lifecycle=AsyncMock())
    display = await adapter.option_account_display(VERIFIED.scope)
    lifecycle = await adapter.option_lifecycle_events(ActivityQuery(**dataclass_to_payload(VERIFIED.scope),
        since=None, cursor=None, limit=100))
    assert result.cash_available == '900' and result.option_buying_power == '899'
    assert result.result_source == SOURCE
    assert not any((result.positions_complete, result.orders_complete, result.executions_complete,
                    result.lifecycle_complete, result.fees_complete))
    assert result.positions == result.open_order_refs == result.activities == result.fees == ()
    assert result.cash_executions is None and result.fee_quality_reasons == (FEES_INCOMPLETE,)
    assert display['positions'] == display['open_orders'] == [] and display['orders_complete'] is False
    assert not lifecycle.complete and lifecycle.unresolved_refs == (LIFECYCLE_INCOMPLETE,)
    assert backend.get_option_resource.await_args_list == [call('/v2/account'), call('/v2/account')]
    sink.assert_not_awaited()


@pytest.mark.asyncio
async def test_single_option_callback_preserves_source_quantity_hash_and_qualification_clock():
    adapter, backend, sink = await account()
    item = metadata()
    qualified = earlier(30)
    binding = adapter._remember_contract(VERIFIED.scope, item, contract_from_native(item), json.dumps(item).encode(), qualified)
    order = dict(id=ORDER, symbol=SYMBOL, asset_id=OPTION, asset_class='us_option', status='partially_filled')
    at = earlier(10)
    raw = frame('partial_fill', at, order, position_qty='2', qty='1', price='1.31')
    await backend.trade_handler(CapturedTradeFrame(raw, backend.raw_handler))

    result = await adapter.option_account_state(VERIFIED.scope)
    pos, = result.positions
    assert pos.signed_contracts == 2 and pos.raw_cost_value is None
    assert pos.binding == binding and pos.binding.qualified_at == qualified
    assert pos.broker_as_of == at and pos.raw_payload_hash == sha256(raw).hexdigest()
    assert result.open_order_refs[0].broker_order_id == ORDER
    assert not result.positions_complete and not result.orders_complete
    assert sink.await_args.args[0].raw_payload == raw
    backend.get_option_resource.assert_awaited_once_with('/v2/account')


@pytest.mark.asyncio
async def test_multileg_positions_and_order_terminal_use_native_clocks_and_retained_metadata():
    adapter, backend, _ = await account()
    native_legs = [dict(symbol=SYMBOL, asset_id=OPTION, asset_class='us_option'),
                   dict(symbol=SECOND_SYMBOL, asset_id=SECOND_OPTION, asset_class='us_option')]
    order = dict(id=ORDER, symbol='', asset_class='', order_class='mleg', status='filled', legs=native_legs)
    completed = earlier(5)
    raw = frame('fill', completed, order, position_qtys={SYMBOL: '2', SECOND_SYMBOL: '-1'})
    await backend.trade_handler(CapturedTradeFrame(raw, backend.raw_handler))
    stale = frame('partial_fill', earlier(10), {**order, 'status': 'partially_filled'},
        position_qtys={SYMBOL: '20', SECOND_SYMBOL: '6'})
    await backend.trade_handler(CapturedTradeFrame(stale, backend.raw_handler))
    known = metadata()
    contract = contract_from_native(known)
    binding = adapter._remember_contract(VERIFIED.scope, known, contract, json.dumps(known).encode(), earlier(2))
    async def resolve(native, symbol):
        assert (native, symbol) == (SECOND_OPTION, SECOND_SYMBOL)
        item = metadata(SECOND_OPTION, SECOND_SYMBOL, '775')
        economic = contract_from_native(item)
        qualified = adapter._remember_contract(VERIFIED.scope, item, economic, json.dumps(item).encode(), earlier(4))
        return QualificationResult(economic.canonical_id, 'EXACT', qualified, economic, ())

    result = await adapter.option_account_state(VERIFIED.scope, resolve_contract=resolve)
    assert result.open_order_refs == () and not result.unresolved_positions
    assert {item.broker_position_ref: item.signed_contracts for item in result.positions} == {OPTION:2, SECOND_OPTION:-1}
    assert result.positions[0].binding == binding
    assert {row.broker_as_of for row in result.positions} == {completed}
    backend.get_option_resource.assert_awaited_once_with('/v2/account')


@pytest.mark.asyncio
async def test_option_callback_gap_and_failed_sink_do_not_publish_stale_or_unretained_inventory():
    adapter, backend, sink = await account()
    order = dict(id=ORDER, symbol=SYMBOL, asset_id=OPTION, asset_class='us_option', status='partially_filled')
    initial = frame('partial_fill', earlier(3), order, position_qty='1')
    await backend.trade_handler(CapturedTradeFrame(initial, backend.raw_handler))
    with pytest.raises(RuntimeError):
        sink.side_effect = RuntimeError('the journal write did not commit')
        queued = frame('fill', earlier(2), {**order, 'status':'filled'}, position_qty='7')
        await backend.trade_handler(CapturedTradeFrame(queued, backend.raw_handler))
    first = await adapter.option_account_state(VERIFIED.scope)
    assert first.unresolved_positions[0].signed_quantity == '1'
    assert first.open_order_refs[0].broker_order_id == ORDER
    sink.side_effect = None
    delayed = CapturedTradeFrame(queued, backend.raw_handler)
    await adapter.reconnect()
    adapter.bind_option_account(VERIFIED)
    adapter.set_option_event_handler(VERIFIED, AsyncMock())
    await backend.trade_handler(delayed)
    after = await adapter.option_account_state(VERIFIED.scope)
    assert after.positions == after.unresolved_positions == after.open_order_refs == ()
    assert not after.positions_complete


@pytest.mark.asyncio
async def test_stock_callbacks_preserve_symbol_coverage_and_original_position_frame():
    adapter, backend, _ = await account()
    order = dict(id=ORDER, symbol="SPY", asset_id=STOCK, asset_class="us_equity",
                 order_class="simple", status="filled", side="buy", filled_qty="1", qty="1")
    raw = frame("fill", earlier(1), order, execution_id=OPTION, position_qty="3", qty="1", price="500")
    await backend.trade_handler(CapturedTradeFrame(raw, None))
    retain = AsyncMock(side_effect=lambda data: sha256(data).hexdigest())

    observed = await adapter.option_account_state(VERIFIED.scope, retain_lifecycle=retain)
    stock = observed.stock_inventory
    assert stock is not None and not stock.complete
    assert stock.reason_codes == ("ALPACA_STOCK_CALLBACKS_PARTIAL",)
    assert [(item.instrument_id, item.signed_quantity, item.raw_ref) for item in stock.positions] == [
        (f"ALPACA:{STOCK}", "3", sha256(raw).hexdigest()),
    ]
    assert retain.await_args_list[0] == call(raw)
    assert not observed.positions_complete
    assert backend.get_option_resource.await_args_list == [call("/v2/account")]
    await backend.trade_handler(CapturedTradeFrame(
        frame("fill", earlier(0), order, execution_id=SECOND_OPTION, qty="1", price="500"), None))
    assert (await adapter.option_account_state(VERIFIED.scope, retain_lifecycle=retain)).stock_inventory is None
