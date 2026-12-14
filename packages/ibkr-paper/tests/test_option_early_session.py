from dataclasses import replace

import pytest
from ib_async import ContractDetails, Option

from algo_trader_broker_sdk import BrokerContractError, dataclass_to_payload
from algo_trader_broker_sdk.options import BrokerOptionBinding, OptionExecutionRequest, OptionLegIntent, option_from_payload
from algo_trader_broker_sdk.options_calendar import OptionCalendarQuery, OptionEarlySession, OptionTradingSession
from algo_trader_broker_sdk.options_capabilities import OptionCapability, OptionShapeCapability
from algo_trader_broker_adapter_ibkr_paper.options_account_native import raw_value
from algo_trader_broker_adapter_ibkr_paper.options_calendar import session
from algo_trader_broker_adapter_ibkr_paper.options_orders import acknowledgement, build_order
from algo_trader_broker_adapter_ibkr_paper.options_reconciliation import validate_order


DAY = '2026-12-11'
RTH = '20261211:0930-20261211:1615'
EARLY = '20261211:0730-20261211:0925'
SCOPE = dict(protocol_version='options/1.0', execution_target='a'*64, profile_id='fixture',
    expected_generation=1, account='fixture', environment='paper')
BINDING = BrokerOptionBinding('ibkr_paper', 'fixture', 'paper', 'fixture', 'opt_'+'b'*64,
    '940392100', 'QQQ   261211C00635000', 'SMART', '2026-12-11T13:42:55Z', 'fixture')


@pytest.mark.parametrize('trading_hours,leg_count,is_early', [
    (EARLY + ';' + RTH + ';20261212:CLOSED', 1, True),
    ('20261211:0715-0925,0930-1615', 1, True),
    (EARLY + ';' + RTH, 2, True),
    (RTH, 2, False),
    (RTH, 1, False),
    (EARLY + ';' + EARLY + ';' + RTH, 1, False),
])
def test_native_calendar_reports_broker_early_hours_for_each_contract(trading_hours, leg_count, is_early):
    second = replace(BINDING, canonical_id='opt_'+'c'*64, broker_contract_id='940392101')
    query = OptionCalendarQuery(**SCOPE, bindings=(BINDING, second)[:leg_count], trade_date=DAY)
    detail = ContractDetails(contract=Option('QQQ', '20261211', 635, 'C', 'SMART', currency='USD'),
        timeZoneId='US/Eastern', tradingHours=trading_hours, liquidHours=RTH)
    row = session(BINDING, detail, query)
    assert row.session_open_at == '2026-12-11T14:30:00Z'
    assert row.session_close_at == '2026-12-11T21:15:00Z'
    expected = OptionEarlySession('2026-12-11T12:30:00Z', '2026-12-11T14:25:00Z') if is_early else None
    assert row.early_session == expected
    assert option_from_payload(OptionTradingSession, dataclass_to_payload(row)) == row


@pytest.mark.parametrize('outside_rth', [None, True])
@pytest.mark.parametrize('combo', [False, True])
def test_native_option_retains_the_execution_session_through_ack_and_recovery(outside_rth, combo):
    second = replace(BINDING, canonical_id='opt_'+'c'*64, broker_contract_id='940392101',
        local_symbol='QQQ   261211C00640000')
    legs = (OptionLegIntent('L1', BINDING, 'BUY', 'OPEN', 1),)
    if combo:
        legs += (OptionLegIntent('L2', second, 'SELL', 'OPEN', 1),)
    request = OptionExecutionRequest(**SCOPE, command_id='fixture', client_order_id='fixture', plan_hash='b'*64,
        authorization_ref='fixture', quote_snapshot_ref='fixture', valid_until='2026-12-11T13:43:00Z',
        capability_revision='fixture', groups=1, order_type='LMT', signed_limit='4.12', tif='DAY', max_slippage='0',
        legs=legs, outside_rth=outside_rth)
    stored = dataclass_to_payload(request)
    assert ('outside_rth' in stored) is bool(outside_rth)
    assert option_from_payload(OptionExecutionRequest, stored) == request
    shape = OptionShapeCapability('VERTICAL' if combo else 'LONG_CALL', 'NATIVE', OptionCapability('IMPLEMENTED', (), ()),
        len(legs), 1, '0.01', zero_net_price=False, native_combo=combo, native_replace=False, mixed_open_close=False)
    contracts = tuple(Option('QQQ', '20261211', strike, 'C', 'SMART', conId=int(leg.binding.broker_contract_id),
        localSymbol=leg.binding.local_symbol, currency='USD') for leg, strike in zip(legs, (635, 640)))
    native, order = build_order(request, contracts, 'DU12345', 40, 123, shape)
    assert native.secType == ('BAG' if combo else 'OPT')
    assert (order.outsideRth, order.orderType, order.tif) == (bool(outside_rth), 'LMT', 'DAY')
    row = dict(kind='openOrder', contract=raw_value(native), order=raw_value(order), state={'status':'Submitted'})
    row['order']['permId'] = 456
    assert acknowledgement(request, order, [row]).status == 'ACKNOWLEDGED'
    validate_order(request, row, 'DU12345')
    row['order']['outsideRth'] = not order.outsideRth
    with pytest.raises(BrokerContractError, match='changed its order policy'):
        acknowledgement(request, order, [row])
    with pytest.raises(BrokerContractError, match='changed its retained quantity, limit or policy'):
        validate_order(request, row, 'DU12345')
