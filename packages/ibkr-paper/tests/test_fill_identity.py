from types import SimpleNamespace as NS

import pytest
from algo_trader_broker_adapter_ibkr_paper.client import _fill_to_update


@pytest.mark.parametrize("order_id,symbol,kind,ccy,expected", [
    (0, "QQQ", "STK", "USD", 42), (93, "QQQ", "STK", "USD", 93),
    (0, "SPY", "STK", "USD", 0), (0, "QQQ", "OPT", "USD", 0),
    (0, "QQQ", "STK", "CAD", 0),
])
def test_stock_fill_contract(order_id, symbol, kind, ccy, expected):
    contract = dict(symbol="QQQ", secType="STK", conId=order_id, currency="USD")
    fill = NS(contract=NS(conId=42, symbol=symbol, secType=kind, currency=ccy),
              execution=NS(execId="test", shares=40, price=500))
    message = dict(contract=contract)
    update = _fill_to_update(None, fill, source="execDetailsEvent", base_update=NS(), message=message)
    assert update.message["contract"]["conId"] == expected
    assert contract["conId"] == order_id
