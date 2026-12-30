"""Exercise read-only IB contract callbacks on a disconnected test double."""

from types import SimpleNamespace
from unittest.mock import Mock
import pytest
from ib_async import IB, Stock
from algo_trader_broker_adapter_ibkr_paper.adapter import IBKRPaperAdapter


def test_manifest_declares_explicit_opening_without_changing_the_default():
    adapter = IBKRPaperAdapter({}, client=object())
    assert adapter.equity_opening_transport() == {"MOO": ("MKT", "OPG"), "LOO": ("LMT", "OPG")}
    capabilities = adapter.manifest().capabilities
    assert capabilities.time_in_force == {"DAY", "GTC", "OPG"}
    assert capabilities.default_time_in_force == "DAY"
    assert not {"MOO", "LOO"} & capabilities.order_types


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "problem",
    ["none", "ambiguous", "wrong", "identity", "mixed", "lost", "invalid", "empty", "timeout"],
)
async def test_contract_metadata_is_not_account_permission(monkeypatch, problem):
    ib = IB()
    accounts = ["account"]
    if problem == "identity":
        accounts = ["other"]
    if problem == "mixed":
        accounts += ["other"]
    monkeypatch.setattr(ib, "managedAccounts", lambda: accounts)
    monkeypatch.setattr(ib.client, "getReqId", Mock(side_effect=[100, 101]))
    place = Mock(side_effect=AssertionError("No order generation permitted"))
    monkeypatch.setattr(ib, "placeOrder", place)
    calls = []

    def answer(req_id, contract):
        calls.append((contract.symbol, contract.secType, contract.currency, contract.exchange))
        if problem == "lost":
            accounts[0] = "changed"
        if problem == "timeout":
            return
        row = SimpleNamespace(
            contract=Stock(
                "SPY" if problem != "wrong" else "QQQ",
                "SMART",
                "USD",
                conId=0 if problem == "invalid" else 77,
            ),
            orderTypes="MKT,LMT,OPG,STP",
        )
        if problem != "empty":
            ib.wrapper.contractDetails(req_id, row)
        if problem == "ambiguous":
            ib.wrapper.contractDetails(req_id, row)
        ib.wrapper.contractDetailsEnd(req_id)

    monkeypatch.setattr(ib.client, "reqContractDetails", answer)

    async def session(read):
        return await read(ib)

    adapter = IBKRPaperAdapter(
        {"ib_qualification_timeout": 0.02}, client=SimpleNamespace(_read_connected_session=session)
    )
    evidence = await adapter.equity_execution_evidence(account="account", symbols=("SPY",))
    place.assert_not_called()
    if problem in ("mixed", "identity", "lost"):
        assert evidence is None
        if problem != "lost":
            assert not calls
        return
    assert calls == [("SPY", "STK", "USD", "SMART")]
    assert evidence.permissions == () and evidence.account == "account"
    if problem == "none":
        (row,) = evidence.contracts
        assert row.flags == ("LMT", "MKT", "OPG") and row.symbol == "SPY"
        assert len(row.evidence_sha256) == 64 and row.expires_at > row.observed_at
    else:
        assert evidence.contracts == ()
