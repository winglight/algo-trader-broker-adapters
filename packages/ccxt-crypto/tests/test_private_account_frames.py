from copy import deepcopy

import pytest

from algo_trader_broker_adapter_ccxt_crypto.mapping import balance_payloads, positions
from algo_trader_broker_adapter_ccxt_crypto.private_state import SpotPrivateState
from algo_trader_broker_sdk import BrokerConnectionError

from .fakes import BALANCE


def frame(*records, page=1, last=True, event="snapshot"):
    return {"info": {"eventType": event, "curPage": page, "lastPage": last,
                     "arg": {"channel": "account", "uid": "spot-demo"},
                     "data": [{"details": list(records)}]}}


def funds(currency, cash):
    return {"ccy": currency, "cashBal": cash, "availBal": cash, "liab": "0"}


def test_balance_is_available_only_after_every_native_snapshot_page():
    state = SpotPrivateState(("BTC/USDT", "ETH/USDT"))
    state.accept_balance(frame(funds("BTC", "1"), last=False))
    with pytest.raises(BrokerConnectionError, match="account snapshot has not arrived"):
        state.balance()
    state.accept_balance(frame(funds("ETH", "2"), funds("USDT", "1000"), page=2))
    state.accept_balance(frame(funds("ETH", "3"), event="event_update"))
    holding = positions(state.balance(), account_id="okx-demo", execution_target_id="spot")
    assert {row["instrumentId"]: row["quantityDecimal"] for row in holding} == {
        "crypto-spot:BTC-USDT:OKX": "1", "crypto-spot:ETH-USDT:OKX": "3"}
    assert all(row["averagePriceDecimal"] is None for row in holding)


def test_new_snapshot_clears_holdings_and_skipped_page_blocks_account_use():
    state = SpotPrivateState(("BTC/USDT", "ETH/USDT"))
    state.accept_balance(frame(funds("BTC", "1"), funds("USDT", "1000")))
    state.accept_balance(frame(funds("ETH", "2"), last=False))
    with pytest.raises(BrokerConnectionError, match="skipped a page"):
        state.accept_balance(frame(funds("USDT", "1000"), page=3))
    assert not state.balance_ready
    state.accept_balance(frame(funds("ETH", "2"), funds("USDT", "900")))
    assert positions(state.balance(), account_id="okx-demo", execution_target_id="spot")[0]["quantityDecimal"] == "0"


def test_preexisting_assets_are_not_attributed_to_fills_or_priced_as_cost():
    state = SpotPrivateState(("BTC/USDT", "ETH/USDT"))
    state.accept_balance(frame(funds("ETH", "1")))
    state.accept_balance(frame(funds("ETH", "1.002997"), event="event_update"))
    state.accept_balance(frame(funds("ETH", "1"), event="event_update"))
    holding = positions(state.balance(), account_id="okx-demo", execution_target_id="spot")[1]
    assert holding["quantityDecimal"] == "1"
    assert holding["averagePriceDecimal"] is None
    assert holding["positionGroupId"] is None
    assert not state.executions


@pytest.mark.parametrize("other_currency", ["OKB", "SOL"])
def test_balance_projection_keeps_supported_spot_currencies(other_currency):
    state = SpotPrivateState(("BTC/USDT", "ETH/USDT"))
    balance = deepcopy(BALANCE)
    balance["info"]["data"][0]["details"].append(funds(other_currency, "1"))
    state.accept_balance(balance)
    result = balance_payloads(state.balance(), account_id="okx-demo", execution_target_id="spot")
    assert {item["currency"] for item in result} == {"BTC", "ETH", "USDT"}


def test_nonzero_liability_prevents_account_readiness():
    state = SpotPrivateState(("BTC/USDT", "ETH/USDT"))
    with pytest.raises(BrokerConnectionError, match="non-zero liability"):
        state.accept_balance(frame({**funds("BTC", "1"), "liab": "0.1"}))
    assert not state.balance_ready
