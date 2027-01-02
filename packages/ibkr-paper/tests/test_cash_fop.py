"""No provider required. Use the native wrapper and an outbound request spy."""

import asyncio
from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock
import pytest
from ib_async import Contract
from algo_trader_broker_adapter_ibkr_paper.cash_fop import CashFopFeed, series, matches

DAY = date(2027, 1, 4)


def option(**values):
    attrs = dict(
        secType="FOP",
        symbol="MNQ",
        currency="USD",
        conId=1234,
        exchange="CME",
        multiplier="2",
        tradingClass="MN1A",
        lastTradeDateOrContractMonth="20270104",
        strike=25000,
        right="C",
    )
    return Contract(**{**attrs, **values})


@pytest.mark.parametrize(
    "fields",
    [
        dict(multiplier="100"),
        dict(tradingClass="MNQ"),
        dict(secType="OPT"),
        dict(secType="BAG"),
        dict(lastTradeDateOrContractMonth="20270111"),
        dict(exchange="SMART"),
        dict(right=""),
    ],
)
def test_scope(fields):
    assert matches(option(), "MNQ", DAY)
    assert not matches(option(**fields), "MNQ", DAY)
    assert series("MES", date(2027, 1, 29)) == "MS5E"


def test_qualification_filters_and_preserves_underlying():
    async def test():
        feed = CashFopFeed()

        async def details(**q):
            if q["secType"] == "FUT":
                return [SimpleNamespace(contract=Contract(secType="FUT", conId=99, localSymbol="MNQH7"))]
            return [
                SimpleNamespace(contract=option(conId=i), underConId=u, underSecType="FUT")
                for i, u in [(8, 99), (9, 100)]
            ]

        feed.details = details
        data = await feed.catalog("MNQ", DAY, "MNQH7")
        assert [x["con_id"] for x in data["options"]] == [8]
        assert set(feed.contracts) == {8, 99}

    asyncio.run(test())


def test_owned_stream(monkeypatch):
    async def test():
        feed = CashFopFeed()
        client, wrapper = feed.ib.client, feed.ib.wrapper
        client.getReqId = Mock(return_value=77)
        client.isReady = Mock(return_value=True)
        client.reqMktData = Mock()
        client.cancelMktData = Mock()
        contract = option()
        feed.contracts[1234] = ("MNQ", contract)
        await feed.start([1234])
        client.reqMktData.assert_called_once_with(77, contract, "100,101", False, False, [])
        assert feed.rows[1234]["feed"] is None
        wrapper.marketDataType(77, 1)
        wrapper.priceSizeTick(77, 1, 2.5, 2)
        wrapper.priceSizeTick(77, 2, 2.75, 1)
        wrapper.tickOptionComputation(77, 13, 0, 0.25, 0.55, 2.6, 0, 0.02, 0.03, -0.4, 25001)
        wrapper.tickSize(77, 27, 22)
        wrapper.tickSize(77, 28, 10)
        row = feed.observe()[1234]
        assert (row["bid"], row["ask"], row["feed"], row["oi"], row["gamma"]) == (2.5, 2.75, 1, 22, 0.02)
        wrapper.tickOptionComputation(77, 13, 0, -1, -2, 2.6, 0, -2, -2, -2, 25001)
        assert feed.observe()[1234]["gamma"] is None
        wrapper.marketDataType(77, 3)
        assert feed.observe()[1234]["error"] == "not_live"
        await feed.release([900])
        client.cancelMktData.assert_not_called()
        await feed.release([1234])
        client.cancelMktData.assert_called_once_with(77)
        assert not feed.rows and not feed.tickets

    asyncio.run(test())


def test_unknown_or_excess():
    async def test():
        feed = CashFopFeed()
        with pytest.raises(ValueError):
            await feed.start([1])
        feed.contracts = dict.fromkeys(range(47))
        with pytest.raises(ValueError):
            await feed.start(list(range(47)))

    asyncio.run(test())
