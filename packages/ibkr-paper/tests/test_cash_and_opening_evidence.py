"""Native events and transport only. No socket, account or order placement."""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from ib_async import IB
from ib_async.objects import AccountValue

from algo_trader_broker_adapter_ibkr_paper.client import (
    IBAsyncClient,
    _trade_to_update,
    _execution_to_dict,
)
from algo_trader_broker_adapter_ibkr_paper.settings import IBGatewaySettings
from algo_trader_broker_sdk.serialization import trade_update_to_payload, dataclass_to_payload


def make_client():
    ib = IB()
    ib.managedAccounts = lambda: ["first", "other"]
    client = IBAsyncClient(IBGatewaySettings(client_id=20))
    client._ib = ib
    client.ensure_connected = AsyncMock(return_value=ib)
    client._dispatch_account_summary = Mock()
    return ib, client


@pytest.mark.asyncio
async def test_cash_callbacks_are_scoped_and_cached_reads_preserve_original_clock():
    ib, client = make_client()

    async def initial():
        ib.wrapper.accountSummary(7, "first", "SettledCash", "93.04", "USD")
        ib.wrapper.accountSummary(7, "first", "AvailableFunds", "80.00", "USD")
        ib.wrapper.accountSummary(7, "other", "SettledCash", "700", "USD")
        ib.wrapper.accountSummary(7, "first", "TotalCashValue", "120", "USD")

    ib.accountSummaryAsync = AsyncMock(side_effect=initial)
    client.set_account_update_handler(AsyncMock())
    client.set_account_update_handler(AsyncMock())
    rows = {row.tag: row for row in await client.get_account_summary()}
    assert "UnsettledCash" not in rows
    assert rows["SettledCash"].source == "accountSummaryEvent"
    assert rows["SettledCash"].value == "93.04"
    assert datetime.fromisoformat(rows["SettledCash"].observed_at).tzinfo == timezone.utc
    assert "observed_at" not in dataclass_to_payload(rows["TotalCashValue"])
    assert client._dispatch_account_summary.call_count == 3
    ib.accountValueEvent.emit(AccountValue("first", "UnsettledCash", "500", "USD", "model"))
    ib.accountValueEvent.emit(AccountValue("first", "UnsettledCash", "0", "USD", ""))
    ib.accountValueEvent.emit(AccountValue("first", "SettledCash", "7", "EUR", ""))
    both = {(r.tag, r.currency): r for r in await client.get_account_summary("first")}
    assert both["SettledCash", "USD"].observed_at == rows["SettledCash"].observed_at
    assert both["SettledCash", "EUR"].source == "accountValueEvent"
    assert both["UnsettledCash", "USD"].value == "0"
    assert client._dispatch_account_summary.call_count == 5
    assert ib.accountSummaryAsync.await_count == 1
    client.set_account_update_handler(None)
    assert not client._cash_observations
    ib.wrapper.accountSummary(7, "first", "SettledCash", "13", "USD")
    assert not client._cash_observations
    assert not any(row.observed_at for row in await client.get_account_summary())


@pytest.mark.asyncio
async def test_lost_session_and_changed_cache_cannot_reuse_an_old_clock():
    ib, client = make_client()
    client.set_account_update_handler(AsyncMock())
    ib.accountSummaryAsync = AsyncMock()
    ib.wrapper.accountSummary(2, "first", "SettledCash", "900", "USD")
    ib.wrapper.acctSummary[("first", "SettledCash", "USD")] = AccountValue(
        "first", "SettledCash", "100", "USD", ""
    )
    assert (await client.get_account_summary())[0].observed_at is None
    client._upstream_lost = True
    ib.wrapper.accountSummary(2, "first", "SettledCash", "900", "USD")
    assert (await client.get_account_summary())[0].observed_at is None
    assert client._dispatch_account_summary.call_count == 1


def test_real_execution_venue_preserved_without_inferring_an_auction():
    trade = SimpleNamespace(
        order=SimpleNamespace(orderId=1, orderType="LMT", tif="OPG", account="first"),
        contract=SimpleNamespace(
            secType="STK", symbol="QQQ", exchange="SMART", primaryExchange="NASDAQ", currency="USD"
        ),
        orderStatus=SimpleNamespace(status="Filled", filled=2, remaining=0),
    )
    stamp = datetime(2019, 8, 30, 13, 30, 0, tzinfo=timezone.utc)
    e = SimpleNamespace(
        execId="exec",
        acctNumber="first",
        orderId=1,
        side="BOT",
        exchange="ISLAND",
        lastLiquidity=2,
        price=188.93,
        shares=2,
        time=stamp,
    )
    fill = SimpleNamespace(time=stamp, execution=e, contract=trade.contract, commissionReport=None)
    wire = trade_update_to_payload(_trade_to_update(trade, "execDetailsEvent", fill=fill))[
        "message"
    ]
    assert wire["order"]["tif"] == "OPG" and wire["contract"]["exchange"] == "SMART"
    x = wire["fill"]["execution"]
    assert x["exchange"] == "ISLAND" and x["time"] == stamp.isoformat() and "auctionType" not in x
    e.time = stamp.replace(tzinfo=None)
    assert _execution_to_dict(e)["time"] == "2019-08-30T13:30:00"
