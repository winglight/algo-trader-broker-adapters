"""Original P0 read flow against native ib_async objects, without a gateway."""

import asyncio
from dataclasses import asdict, replace
from datetime import datetime, timezone, timedelta
from decimal import Decimal
from copy import deepcopy
import json
from itertools import count
from hashlib import sha256
from types import SimpleNamespace

import pytest

from ._native_fixture import market_data, requests, start_market_data
from algo_trader_broker_adapter_ibkr_paper.native_requests import find_ticker_request
from ib_async import IB, ContractDetails, Option, OptionChain, Stock, Order, OrderState

from algo_trader_broker_adapter_ibkr_paper import IBKRPaperAdapter, options_reads
from algo_trader_broker_adapter_ibkr_paper.client import IBAsyncClient
from algo_trader_broker_adapter_ibkr_paper.settings import IBGatewaySettings
from algo_trader_broker_sdk import BrokerCapabilityError, BrokerContractError, BrokerOrderError, SubmissionGate
from algo_trader_broker_sdk.options_capabilities import require_options_extension
from algo_trader_broker_sdk.options import (
    BrokerOptionBinding, OptionContractQuery, OptionQuote, OptionScope, OptionVerifiedAccount, QualificationRequest,
    SnapshotRequest, option_contract_id, option_from_payload,
    OptionExecutionRequest, OptionLegIntent, ActivityQuery,
)
from algo_trader_broker_sdk import dataclass_to_payload


@pytest.mark.asyncio
async def test_expirations_and_atm_page_check_distinct_native_work(monkeypatch):
    monkeypatch.setattr(options_reads, 'option_session_date', lambda _: '2026-11-24')
    from types import SimpleNamespace
    scope = OptionScope('options/1.0', 'a'*64, 'fixture-profile', 1, 'fixture-account', 'paper')
    adapter = IBKRPaperAdapter({})
    chain_reads = []
    checked = []
    recovered = False
    async def secdef(*args):
        chain_reads.append(args)
        return [OptionChain('SMART', '100', 'QQQ', '100',
            {'20261125', '20261127'}, {480., 500., 501., 503., 510.})]
    async def connection(_, operation):
        return await operation(SimpleNamespace(reqSecDefOptParamsAsync=secdef), SimpleNamespace(scope=scope))
    async def underlying(_, symbol):
        assert symbol == 'QQQ'
        return 100
    async def details(_, key, *, foreground):
        assert foreground
        checked.append((key.expiry, key.strike, key.right))
        if not recovered and (key.strike, key.right) == ('501', 'C'):
            raise TimeoutError("contract verification timed out")
        return []
    monkeypatch.setattr(adapter, '_option_read', connection)
    monkeypatch.setattr(adapter, '_underlying', underlying)
    monkeypatch.setattr(adapter, '_catalog_details', details)
    query = OptionContractQuery(**asdict(scope), underlying='QQQ', expiry_from='2026-11-25',
        expiry_to='2026-11-27', right=None, strike_min=None, strike_max=None, cursor=None, limit=4)
    dates = await adapter.list_option_contracts(replace(query, expirations_only=True))
    assert dates.listed_expirations == ('2026-11-25', '2026-11-27') and not checked
    by_strike = replace(query, expiry_to=query.expiry_from, strike_center='501', strike_page=0)
    first = await adapter.list_option_contracts(by_strike)
    assert first.checked_candidates == 4 and first.next_strike_page == 1 and first.next_cursor is None
    assert first.unverified_candidates == 1
    assert checked == [('2026-11-25', strike, right) for strike in ('501','500') for right in ('C','P')]
    recovered = True
    retry = await adapter.list_option_contracts(by_strike)
    assert retry.unverified_candidates == 0
    second = await adapter.list_option_contracts(replace(by_strike, strike_page=1))
    assert second.unverified_candidates == 0
    assert checked[8:] == [('2026-11-25', strike, right) for strike in ('503','510') for right in ('C','P')]
    assert len(chain_reads) == 1, 'expiry and checked pages reuse the same native listing'


@pytest.mark.asyncio
async def test_unbounded_exact_expiry_pages_actual_listings_without_qualifying_guessed_strikes(monkeypatch):
    monkeypatch.setattr(options_reads, 'option_session_date', lambda _: '2026-11-24')
    from types import SimpleNamespace
    from ib_async.wrapper import RequestError

    scope = OptionScope('options/1.0', 'a' * 64, 'fixture-profile', 1, 'fixture-account', 'paper')
    adapter = IBKRPaperAdapter({})
    calls = []
    error_code = None

    def detail(strike, right, identity, expiry='20261211', root='NVDA'):
        return ContractDetails(contract=Option('NVDA', expiry, strike, right, 'SMART', multiplier='100',
            currency='USD', tradingClass=root, conId=identity,
            localSymbol=f'{root:<6}{expiry[2:]}{right}{int(strike * 1000):08d}'),
            underConId=100, underSymbol='NVDA', underSecType='STK', validExchanges='SMART,CBOE', minTick=.01)

    async def contract_details(instrument):
        calls.append(instrument)
        assert (instrument.symbol, instrument.lastTradeDateOrContractMonth, instrument.strike, instrument.right,
                instrument.exchange, instrument.currency, instrument.multiplier, instrument.tradingClass) == (
                    'NVDA', '20261211', 0, '', 'SMART', 'USD', '100', 'NVDA')
        if error_code:
            raise RequestError(1, error_code, 'No security definition has been found for the request')
        return [detail(150, 'P', 3), detail(140, 'C', 1), detail(145, 'C', 2), detail(140, 'C', 1),
                detail(143, 'P', 4, root='NVDA1'), detail(145, 'P', 5, expiry='20261218')]

    async def connection(_, operation):
        return await operation(SimpleNamespace(reqContractDetailsAsync=contract_details), SimpleNamespace(scope=scope))

    async def parameters(_, symbol):
        assert symbol == 'NVDA'
        return 100, OptionChain('SMART', '100', 'NVDA', '100', {'20261211', '20261218'}, {1., 140., 145., 150., 999.})

    monkeypatch.setattr(adapter, '_option_read', connection)
    monkeypatch.setattr(adapter, '_option_chain_parameters', parameters)
    query = OptionContractQuery(**asdict(scope), underlying='NVDA', expiry_from='2026-12-11',
        expiry_to='2026-12-11', strike_min=None, strike_max=None, right=None, cursor=None, limit=2)
    first = await adapter.list_option_contracts(query)
    assert first.next_cursor and not first.complete
    with pytest.raises(BrokerContractError, match='Invalid or expired IB catalog cursor'):
        await adapter.list_option_contracts(replace(query, limit=1, cursor=first.next_cursor))
    last = await adapter.list_option_contracts(replace(query, cursor=first.next_cursor))
    assert len(calls) == 1
    assert last.next_cursor is None and last.complete and last.observed_at == first.observed_at
    assert [(c.key.strike, c.key.right) for c in (*first.contracts, *last.contracts)] == [
        ('140', 'C'), ('145', 'C'), ('150', 'P')]
    assert [binding.broker_contract_id for binding in (*first.bindings, *last.bindings)] == ['1', '2', '3']
    # A position lookup can requalify a single leg after the listing.
    binding, known, native = adapter._option_catalog["1"]
    later = replace(binding, qualified_at=(options_reads.timestamp(first.observed_at)
                    + timedelta(seconds=1)).isoformat().replace("+00:00", "Z"))
    adapter._option_catalog["1"] = (later, known, native)
    warm = await adapter.list_option_contracts(query)
    assert warm.observed_at == first.observed_at and warm.bindings == first.bindings
    assert adapter._option_catalog["1"][0] == later
    # Exercise broker errors on a cold listing, after proving warm reuse.
    assert (await adapter.list_option_contracts(query)).contracts == first.contracts
    assert len(calls) == 1
    monkeypatch.setattr(options_reads, 'NATIVE_EXPIRY_LISTING_TTL', 0)
    error_code = 200
    empty = await adapter.list_option_contracts(query)
    assert empty.complete and not empty.contracts and empty.next_cursor is None
    error_code = 321
    with pytest.raises(RequestError):
        await adapter.list_option_contracts(query)


@pytest.mark.asyncio
async def test_cash_secured_put_native_capability(monkeypatch):
    from types import SimpleNamespace
    scope = OptionScope('options/1.0', 'a'*64, 'fixture-profile', 1, 'fixture-account', 'paper')
    adapter = IBKRPaperAdapter({})
    async def read(request, operation):
        assert request == scope
        return await operation(None, SimpleNamespace(scope=scope))
    monkeypatch.setattr(adapter, '_option_read', read)
    caps = await adapter.option_capabilities(scope)
    shape = caps.require_entry(scope=scope, structure='CASH_SECURED_PUT', route='NATIVE',
        feed='IBKR_LIVE', now=datetime.now(timezone.utc))
    assert shape.max_legs == shape.max_ratio == 1 and not shape.native_combo


@pytest.mark.asyncio
async def test_standard_contract_discovery_qualification_and_live_snapshot(monkeypatch):
    await read_flow(monkeypatch, exercise_orders=True)


@pytest.mark.asyncio
async def test_option_execution_book_cache_requires_fresh_executable_quote_on_bound_account(monkeypatch):
    scope = OptionScope('options/1.0', 'a'*64, 'fixture-profile', 1, 'fixture-account', 'paper')
    adapter = IBKRPaperAdapter({})
    bound = SimpleNamespace(scope=scope)
    adapter._option_account_binding = bound
    async def read(_request, operation):
        return await operation(None, bound)
    monkeypatch.setattr(adapter,'_option_read',read)
    monkeypatch.setattr(adapter,'_option_bound_contracts',lambda request,**_: request.bindings)
    at = options_reads.now_wire()
    binding = BrokerOptionBinding(adapter_id='ibkr_paper',adapter_version='fixture',environment='paper',
        account_scope=scope.account,canonical_id='opt_'+'b'*64,broker_contract_id='1590',local_symbol='SPY OPT',
        exchange='SMART',qualified_at=at,metadata_version='fixture')
    request = SnapshotRequest(**dataclass_to_payload(scope),bindings=(binding,),feed='IBKR_LIVE',purpose='PROTECTION',
        max_age_ms=1000,max_leg_skew_ms=1000)
    quote = OptionQuote(binding.canonical_id,'1.25','1.3',5,7,at,at,'IBKR','IBKR_LIVE','EXECUTABLE',scope.account,
        None,None,None,None,None,None,None,None,None)
    assert await adapter.option_cached_executable_snapshot(request) is None
    adapter._remember_option_book(bound,quote)
    assert (await adapter.option_cached_executable_snapshot(request)).quotes == (quote,)
    # Ordinary protection snapshots use the identical subscribed native book.
    # This fixture provides no broker snapshot port, so a new read would fail.
    assert (await adapter.option_snapshot(request)).quotes == (quote,)
    adapter._remember_option_book(bound,replace(quote,quality='RESEARCH_ONLY'))
    assert await adapter.option_cached_executable_snapshot(request) is None
    adapter._remember_option_book(bound,quote)
    adapter._option_account_binding = SimpleNamespace(scope=replace(scope,expected_generation=2))
    assert await adapter.option_cached_executable_snapshot(request) is None


@pytest.mark.asyncio
async def test_entry_snapshot_waits_for_later_native_greeks(monkeypatch):
    await read_flow(monkeypatch, delayed_greeks=True)


@pytest.mark.asyncio
async def test_research_keeps_request_until_later_greeks_after_oi_and_volume(monkeypatch):
    await read_flow(monkeypatch, delayed_greeks=True, research_early_metrics=True)


@pytest.mark.asyncio
async def test_screening_without_volume_waits_for_oi_and_later_greeks_only(monkeypatch):
    await read_flow(monkeypatch, delayed_greeks=True, research_early_metrics=True, optional_volume=True)


@pytest.mark.asyncio
async def test_account_joins_independent_position_and_funds_callbacks_after_history(monkeypatch):
    await read_flow(monkeypatch, parallel_account_sources=True)


@pytest.mark.asyncio
async def test_account_uses_existing_static_qualification_without_renewing_its_clock(monkeypatch):
    await read_flow(monkeypatch, cached_position_metadata=True)


def flex_xml(contract, binding, *, account="DU-OPTIONS-FIXTURE", kind="Assignment", day="20261007"):
    """Synthetic locked EAE layout; not an account-certified IB statement."""
    from xml.etree.ElementTree import Element, SubElement, tostring
    key = contract.key
    root = Element("FlexQueryResponse", queryName="ATI option lifecycle fixture", type="AF")
    statements = SubElement(root, "FlexStatements", count="1")
    statement = SubElement(statements, "FlexStatement", accountId=account, fromDate=day, toDate=day,
                           whenGenerated=day + ";220000")
    rows = SubElement(statement, "OptionEAE")
    delta = 1 if kind == "Assignment" else -1
    parent = dict(accountId=account, currency="USD", assetCategory="OPT", symbol=binding.local_symbol,
        conid=binding.broker_contract_id, underlyingConid="100", underlyingSymbol=key.underlying,
        multiplier="100", strike=key.strike, expiry=key.expiry.replace("-", ""), putCall=key.right,
        date=day, transactionType=kind, quantity=str(delta), tradePrice="0", proceeds="0",
        commisionsAndTax="0", tradeID="10001")
    if kind != "Expiration":
        shares = -delta * 100 * (1 if key.right == "C" else -1)
        parent["relatedTradeID"] = "10002"
        SubElement(rows, "OptionEAE", accountId=account, currency="USD", assetCategory="STK",
            symbol=key.underlying, conid="100", date=day, transactionType="Buy" if shares > 0 else "Sell",
            quantity=str(shares), tradePrice=key.strike, proceeds=str(-Decimal(shares) * Decimal(key.strike)),
            commisionsAndTax="0", tradeID="10002", relatedTradeID="10001")
    SubElement(rows, "OptionEAE", **parent)
    for name in ("Trades", "OpenPositions", "CashTransactions"):
        section = SubElement(statement, name)
        if name == "CashTransactions":
            for identity, kind, cash in (("31001", "Other Fees", "-0.12"),
                                          ("31002", "Commission Adjustments", "0.02")):
                SubElement(section, "CashTransaction", accountId=account, transactionID=identity,
                    currency="USD", type=kind, amount=cash, dateTime=day + ";190000")
    return tostring(root)


async def read_flow(monkeypatch, *, scope=None, consume_account=None, consume_snapshot=None, exercise_orders=False, gate_factory=None, consume_event=None, cancel_sender=None, preview_reader=None, calendar_reader=None, delayed_greeks=False, research_early_metrics=False, parallel_account_sources=False, cached_position_metadata=False, optional_volume=False):
    expiry = (datetime.now(timezone.utc) + timedelta(days=30)).date()
    expiry_native, expiry_occ = expiry.strftime("%Y%m%d"), expiry.strftime("%y%m%d")
    ib = IB()
    monkeypatch.setattr(ib, "isConnected", lambda: True)
    monkeypatch.setattr(ib, "managedAccounts", lambda: ["DU-OPTIONS-FIXTURE"])
    request_ids, canceled, queries = count(1000), [], []
    pending_details = peak_details = 0
    monkeypatch.setattr(ib.client, "getReqId", lambda: next(request_ids))
    monkeypatch.setattr(ib.client, "cancelMktData", canceled.append)

    async def contract_details(contract):
        nonlocal pending_details, peak_details
        queries.append(contract)
        if contract.secType == "STK":
            return [ContractDetails(contract=Stock("SPY", "SMART", "USD", conId=100))]
        if contract.conId:
            strike = contract.conId - 1000
        else:
            assert (contract.symbol, contract.exchange, contract.tradingClass, contract.multiplier) == ("SPY", "SMART", "SPY", "100")
            strike = int(contract.strike)
            pending_details += 1
            peak_details = max(peak_details, pending_details)
            await asyncio.sleep(0)
            pending_details -= 1
        native = Option("SPY", expiry_native, strike, "C", "SMART", multiplier="100", currency="USD",
                        tradingClass="SPY", conId=1000 + strike, localSymbol=f"SPY   {expiry_occ}C{strike * 1000:08d}")
        return [ContractDetails(contract=native, underConId=100, underSymbol="SPY", underSecType="STK",
                                validExchanges="SMART,CBOE", minTick=0.01, marketRuleIds="26,26",
                                timeZoneId="US/Eastern", tradingHours="20261008:0930-20261008:1615",
                                liquidHours="20261008:0930-20261008:1615;20261009:0930-20261009:1300;"
                                            "20261010:CLOSED;20261012:0930-20261012:1600;20261012:CLOSED")]

    async def parameters(*args):
        assert args == ("SPY", "", "STK", 100)
        # Match ib_async's actual securityDefinitionOptionParameter decoder.
        return [OptionChain("SMART", "100", "SPY", "100", {expiry_native}, {590.0, 595.0})]

    def subscribe(req_id, contract, generic, snapshot, regulatory, options):
        assert generic == ("101" if optional_volume else "100,101") and snapshot is False and regulatory is False

        def unavailable():
            ib.wrapper.lastTime = datetime.now(timezone.utc)
            ib.wrapper.marketDataType(req_id, 1)
            ib.wrapper.priceSizeTick(req_id, 1, -1, 0)
            ib.wrapper.priceSizeTick(req_id, 2, -1, 0)
            ib.wrapper.tcpDataProcessed()

        def receive():
            ib.wrapper.lastTime = datetime.now(timezone.utc)
            ib.wrapper.marketDataType(req_id, 1)
            ib.wrapper.priceSizeTick(req_id, 1, 1.25, 5)
            ib.wrapper.priceSizeTick(req_id, 2, 1.30, 7)
            if research_early_metrics:
                ib.wrapper.tickSize(req_id, 27 if contract.right == 'C' else 28, 100)
                if not optional_volume:
                    ib.wrapper.tickSize(req_id, 8, 100)
            def receive_greeks():
                ib.wrapper.tickOptionComputation(req_id, 13, 0, .25, .550000000000045, 1.275, .01, .02, .12, -.03, 590.)
                ib.wrapper.tcpDataProcessed()
            if delayed_greeks:
                asyncio.get_running_loop().call_later(.02, receive_greeks)
            else:
                receive_greeks()
            ib.wrapper.tcpDataProcessed()
        asyncio.get_running_loop().call_soon(unavailable)
        asyncio.get_running_loop().call_later(.01, receive)

    monkeypatch.setattr(ib, "reqContractDetailsAsync", contract_details)
    monkeypatch.setattr(ib, "reqSecDefOptParamsAsync", parameters)
    monkeypatch.setattr(ib.client, "reqMktData", subscribe)
    client = IBAsyncClient(IBGatewaySettings())
    client._ib = ib
    client._connected.set()
    client._connected_since = datetime.now(timezone.utc)
    adapter = IBKRPaperAdapter({}, client=client)
    assert require_options_extension(adapter) is adapter
    scope = scope or OptionScope("options/1.0", "a" * 64, "fixture-profile", 1, "fixture-account", "paper")
    values = asdict(scope)
    adapter.bind_option_account(OptionVerifiedAccount(scope, "IBKR", "DU-OPTIONS-FIXTURE"))
    try:
        capabilities = await adapter.option_capabilities(scope)
        assert capabilities.discovery.status == capabilities.quotes.status == "IMPLEMENTED"
        assert capabilities.greeks.status == "IMPLEMENTED"
        assert len(capabilities.shapes) == 12
        assert capabilities.require_entry(scope=scope, structure="CASH_SECURED_PUT", route="NATIVE",
            feed="IBKR_LIVE", now=datetime.now(timezone.utc)).max_legs == 1
        shape = capabilities.require_entry(scope=scope, structure="LONG_CALL", route="NATIVE",
            feed="IBKR_LIVE", now=datetime.now(timezone.utc))
        assert shape.capability.status == "IMPLEMENTED" and shape.net_tick == "0.01"
        query = OptionContractQuery(**values, underlying="SPY", expiry_from=expiry.isoformat(), expiry_to=expiry.isoformat(),
            right="C", strike_min="590", strike_max="595", cursor=None, limit=1)
        first = await adapter.list_option_contracts(query)
        assert not first.complete and first.next_cursor
        second = await adapter.list_option_contracts(replace(query, cursor=first.next_cursor))
        assert second.complete and second.next_cursor is None
        contracts = first.contracts + second.contracts
        assert len(contracts) == 2
        assert [c.key.strike for c in contracts] == ["590", "595"]
        single_page = await adapter.list_option_contracts(replace(query, limit=2))
        assert single_page.complete and single_page.contracts == contracts
        assert peak_details == 2
        assert all(c.canonical_id == option_contract_id(c.key) for c in contracts)
        qualified = await adapter.qualify_option_contracts(QualificationRequest(**values, contracts=contracts))
        assert [r.status for r in qualified.results] == ["EXACT", "EXACT"]
        bindings = tuple(r.binding for r in qualified.results)
        assert [b.broker_contract_id for b in bindings] == ["1590", "1595"]
        # Another consumer's ticker for the same conId survives this finite read.
        native = adapter._option_catalog["1590"][2].contract
        existing = start_market_data(ib.wrapper, 900, native)
        request = SnapshotRequest(**values, bindings=bindings, feed="IBKR_LIVE", purpose="ENTRY" if delayed_greeks and not research_early_metrics else "RESEARCH",
                                  max_age_ms=5000, max_leg_skew_ms=1000)
        cached = adapter._option_catalog['1590']
        before_midnight = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(minutes=1)
        adapter._option_catalog['1590'] = (replace(cached[0], qualified_at=before_midnight.isoformat().replace('+00:00','Z')), *cached[1:])
        previous_queries = len(queries)
        requalified = await adapter.qualify_option_contracts(QualificationRequest(**values, contracts=contracts))
        assert len(queries) > previous_queries  # Actual native details, never a relabelled clock.
        assert requalified.results[0].binding.qualified_at == adapter._option_catalog['1590'][0].qualified_at
        assert requalified.results[0].binding.qualified_at != before_midnight.isoformat().replace('+00:00','Z')
        assert bindings[0].qualified_at == cached[0].qualified_at  # Original request stays immutable.
        assert adapter._option_bound_contracts(request, fresh=True)[0].conId == 1590
        with pytest.raises(BrokerContractError, match='current exact native qualification'):
            adapter._option_bound_contracts(replace(request, bindings=(replace(bindings[0],metadata_version='changed'),bindings[1])))
        assert 'volume_optional' not in dataclass_to_payload(request)
        expected_cancellations = [1000, 1001]
        if optional_volume:
            request = replace(request, volume_optional=True)
            assert option_from_payload(SnapshotRequest, dataclass_to_payload(request)) == request
            for change in (dict(purpose='ENTRY'), dict(purpose='PROTECTION'),
                           dict(prefer_closed_reference=True), dict(feed='IBKR_OPEN_INTEREST')):
                with pytest.raises(BrokerContractError, match='Optional volume'):
                    replace(request, **change)
            with monkeypatch.context() as scoped:
                scoped.setattr(adapter, '_qualification_timeout', 8.0)
                original = ib.client.reqMktData
                def sparse(req_id, contract, *args):
                    if contract.conId != 1595:
                        original(req_id, contract, *args)
                scoped.setattr(ib.client, 'reqMktData', sparse)
                async with asyncio.timeout(2):
                    partial = await adapter.option_snapshot(request)
                assert [q.canonical_id for q in partial.quotes] == [bindings[0].canonical_id]
                assert tuple(partial.missing_contract_ids) == (bindings[1].canonical_id,)
                expected_cancellations.extend([1002, 1003])
            async with asyncio.timeout(.6):
                snapshot = await adapter.option_snapshot(request)
            assert all(q.oi == 100 and q.volume is None for q in snapshot.quotes)
            optional_volume = False
            request = replace(request, volume_optional=None)
        else:
            snapshot = await adapter.option_snapshot(request)
        assert snapshot.complete and not snapshot.missing_contract_ids
        assert all((q.bid, q.ask, q.bid_size, q.ask_size, q.quality) == ("1.25", "1.3", 5, 7, "EXECUTABLE")
                   for q in snapshot.quotes)
        assert all(q.provider == "IBKR" and q.greeks_as_of == q.native_greeks.observed_at
                   and (q.delta, q.gamma, q.vega_per_vol_point, q.theta_per_day, q.iv_decimal)
                   == ("0.55", "0.02", "0.12", "-0.03", "0.25") for q in snapshot.quotes)
        if request.purpose == "ENTRY":
            fast = await adapter.option_snapshot(request)
            assert fast.quotes == snapshot.quotes and fast.snapshot_id != snapshot.snapshot_id
            assert canceled == [1000, 1001]
        assert capabilities.greeks.reason_codes == ()
        assert all(q.native_greeks.inputs_asof is None and q.native_greeks.units == "PER_SHARE_PER_VOL_POINT_PER_DAY"
                   and q.native_greeks.model_version is None for q in snapshot.quotes)
        assert [json.loads(q.native_greeks.raw_json)["values"]["delta"] for q in snapshot.quotes] == ["0.550000000000045"] * 2
        with pytest.raises(BrokerContractError, match="Unverified native Greeks"):
            replace(snapshot.quotes[0], native_greeks=replace(snapshot.quotes[0].native_greeks,
                units="UNKNOWN", reason_codes=("GREEKS_UNITS_UNVERIFIED",)))
        with pytest.raises(BrokerContractError, match="actual observation time"):
            replace(snapshot.quotes[0], greeks_as_of="2026-10-01T00:00:00Z")
        assert "tickOptionComputation" not in ib.wrapper.__dict__
        assert option_from_payload(type(snapshot), dataclass_to_payload(snapshot)) == snapshot
        if consume_snapshot is not None:
            await consume_snapshot(adapter, scope, contracts, bindings, snapshot)
        assert canceled == expected_cancellations and market_data(ib.wrapper) == {900: existing}
        assert find_ticker_request(ib.wrapper, existing, existing.contract) == 900

        delayed_greeks = False
        await market_data_flow(adapter, ib, request, monkeypatch, calendar_reader=calendar_reader)

        canceled_accounts, retained = [], {}
        decoder = ib.client.decoder
        protobuf = hasattr(decoder, "processProtoBuf")
        if protobuf:
            from ib_async._pb.AccountUpdateMulti_pb2 import AccountUpdateMulti
            from ib_async._pb.AccountUpdateMultiEnd_pb2 import AccountUpdateMultiEnd

        def account_values(req_id, account, model, ledger_only):
            assert (account, model, ledger_only) == ("DU-OPTIONS-FIXTURE", "", False)
            def receive():
                for tag, value, currency in (("Currency", "USD", "BASE"),
                        ("NetLiquidation", "10000.123456789012", "USD"), ("TotalCashValue", "9000", "USD"),
                        ("AvailableFunds", "8000", "USD"), ("BuyingPower", "32000", "USD"),
                        ("accountReady", "true", "")):
                    if protobuf:
                        row = AccountUpdateMulti(reqId=req_id, account=account, modelCode=model,
                                                 key=tag, value=value, currency=currency)
                        decoder.processProtoBuf(73, row.SerializeToString())
                    else:
                        decoder.interpret(["73", "1", str(req_id), account, model, tag, value, currency])
                if protobuf:
                    decoder.processProtoBuf(74, AccountUpdateMultiEnd(reqId=req_id).SerializeToString())
                else:
                    decoder.interpret(["74", "1", str(req_id)])
            asyncio.get_running_loop().call_soon(receive)

        from algo_trader_broker_adapter_ibkr_paper.options_account_native import PortfolioSubscription

        account = "DU-OPTIONS-FIXTURE"
        monkeypatch.setattr(ib.client, 'reqAccountUpdates', lambda subscribe, target: None)
        ib.ati_positions = PortfolioSubscription(ib, account, lambda: None)
        for strike, qty, cost in ((590, "2", 240.), (595, "-2", 90.)):
            contract = adapter._option_catalog[str(1000 + strike)][2].contract
            ib.wrapper.updatePortfolio(contract, Decimal(qty), 2.5 if strike == 590 else 1.0,
                500.0 if strike == 590 else -200.0, cost,
                20.0 if strike == 590 else -20.0, 0.0, account)
        ib.wrapper.updatePortfolio(Stock("SPY", "SMART", "USD", conId=100), Decimal('-100'), 0., 0., 0., 0., 0., account)
        ib.wrapper.accountDownloadEnd(account)
        ib.wrapper.openOrder(17, native, Order(orderId=17, clientId=40, permId=19001,
            account=account, totalQuantity=2, action="BUY", orderType="LMT", lmtPrice=1.25),
            OrderState(status="Submitted"))

        async def retain(raw):
            digest = sha256(raw).hexdigest()
            retained[digest] = raw
            return digest

        monkeypatch.setattr(ib.client, "reqAccountUpdatesMulti", account_values)
        monkeypatch.setattr(ib.client, "cancelAccountUpdatesMulti", canceled_accounts.append)
        def unexpected_trade_history(*_):
            pytest.fail('Financial snapshot must not download trade results')
        for method in ("reqPositionsMulti", "reqAllOpenOrders", "reqCompletedOrders", "reqExecutions"):
            monkeypatch.setattr(ib.client, method, unexpected_trade_history)
        permissions = await adapter.option_account_permissions(scope)
        assert permissions.approval_status == "UNKNOWN" and permissions.permitted_structures == ()
        assert permissions.approval_authority == permissions.trading_authority == "ORDER_VALIDATION"
        assert "IB_OPTION_APPROVAL_UNOBSERVED" in permissions.advisory_reason_codes
        assert permissions.data_entitlement == "ALLOWED" and permissions.bp_semantics == "AVAILABLE_FUNDS"
        from algo_trader_broker_adapter_ibkr_paper import flex
        from types import SimpleNamespace
        from unittest.mock import AsyncMock
        from urllib.request import OpenerDirector
        from algo_trader_broker_adapter_ibkr_paper.options_lifecycle import parse

        adapter.configure_option_flex(dict(ib_flex_token="fixture-secret", ib_flex_query_id="123",
            ib_flex_accounts=account))
        report = flex_xml(contracts[1], bindings[1])
        accounts = frozenset({account})

        def unexpected_download(*args, **kwargs):
            pytest.fail("Lifecycle history must never download Flex reports")

        monkeypatch.setattr(OpenerDirector, "open", unexpected_download)
        store = SimpleNamespace(page=AsyncMock(return_value=None))
        query = ActivityQuery(**values, since=None, cursor=None, limit=200)
        page = await adapter.option_lifecycle_events(query, retain_evidence=retain, flex_state=store)
        assert not page.complete and page.unresolved_refs == ("IB_LIFECYCLE_CALLBACK_UNAVAILABLE",)

        async def resolve(native, symbol):
            return next(item for item in qualified.results if item.binding.broker_contract_id == native
                        and item.binding.local_symbol == symbol)

        historical = await parse(report, account=account, accounts=accounts,
            resolve_contract=resolve, retain=retain)
        store.page.return_value = historical
        page = await adapter.option_lifecycle_events(query, retain_evidence=retain, flex_state=store)
        assert page == historical and page.complete
        store.page.assert_awaited_with(None, 200)
        # The original current-account read must not touch either retained or
        # remote Flex data, even when the caller supplies an old report store.
        store.page = AsyncMock(side_effect=AssertionError("Current account must not read Flex"))
        store.source_statement = AsyncMock(side_effect=AssertionError("Current account must not read Flex"))
        if parallel_account_sources:
            from algo_trader_broker_adapter_ibkr_paper import options_account as account_module
            native_values = account_module.account_values
            original_position_time = next(iter(ib.ati_positions.rows.values()))['received_at']
            async def delayed_values(*args, **kwargs):
                await asyncio.sleep(0.02)
                return await native_values(*args, **kwargs)
            monkeypatch.setattr(account_module, 'account_values', delayed_values)
        before_bindings = {key: value[0] for key, value in adapter._option_catalog.items()}
        if cached_position_metadata:
            async def unexpected_qualification(*args, **kwargs):
                raise AssertionError('Fresh metadata must not delay new positions/funds with another qualification')
            monkeypatch.setattr(ib, 'reqContractDetailsAsync', unexpected_qualification)
        state = await adapter.option_account_state(scope, retain_lifecycle=retain, flex_state=store)
        if cached_position_metadata:
            assert all(position.binding == before_bindings[position.binding.broker_contract_id] for position in state.positions)
            monkeypatch.setattr(ib, 'reqContractDetailsAsync', contract_details)
        if parallel_account_sources:
            assert state.positions[0].broker_as_of == original_position_time
            monkeypatch.setattr(account_module, 'account_values', native_values)
        store.page.assert_not_awaited()
        store.source_statement.assert_not_awaited()
        store.page = AsyncMock(return_value=historical)
        assert sha256(report).hexdigest() in retained
        assert not state.activities and not state.fees
        from algo_trader_broker_adapter_ibkr_paper.options_cash_fees import parse as parse_fees
        report_fees, _ = await parse_fees(report, account="DU-OPTIONS-FIXTURE", retain=retain)
        assert [(fee.source, fee.activity_id, fee.fee_cash, fee.effective_date,
                 fee.effective_at, fee.broker_execution_id) for fee in report_fees] == [
            ("IB_FLEX_ACCOUNT_FEE", "31001", "0.12", "2026-10-07", None, None),
            ("IB_FLEX_ACCOUNT_FEE", "31002", "-0.02", "2026-10-07", None, None)]
        assert not state.fees_complete
        assert all(fee.raw_ref in retained for fee in report_fees)
        lifecycle = page.events[0]
        assert (lifecycle.kind, lifecycle.signed_option_contracts_delta, lifecycle.delivered_shares,
                lifecycle.cash_delta, lifecycle.effective_date, lifecycle.effective_at) == (
                    "ASSIGNMENT", 1, -100, "59500", "2026-10-07", None)
        assert lifecycle.raw_ref in retained and b"fixture-secret" not in b"".join(retained.values())
        repeated = await adapter.option_lifecycle_events(ActivityQuery(**values, since=None, cursor=None, limit=200),
            retain_evidence=retain, flex_state=store)
        assert repeated.events[0].raw_ref == lifecycle.raw_ref
        for kind, day, shares, cash in (("Exercise", "20261007", 100, "-59000"),
                                       ("Expiration", expiry_native, 0, "0")):
            page = await parse(flex_xml(contracts[0], bindings[0], kind=kind, day=day),
                account="DU-OPTIONS-FIXTURE", accounts=accounts, resolve_contract=resolve, retain=retain)
            assert page.complete and len(page.events) == 1
            assert (page.events[0].kind, page.events[0].signed_option_contracts_delta,
                    page.events[0].delivered_shares, page.events[0].cash_delta) == (kind.upper(), -1, shares, cash)
        incomplete = await parse(report.replace(b' relatedTradeID="10001"', b'').replace(b' relatedTradeID="10002"', b''),
            account="DU-OPTIONS-FIXTURE", accounts=accounts, resolve_contract=resolve, retain=retain)
        assert not incomplete.complete and not incomplete.events and incomplete.unresolved_refs
        with pytest.raises(BrokerContractError, match="DTD"):
            flex.xml(b'<!DOCTYPE root [<!ENTITY secret SYSTEM "file:///etc/passwd">]><root>&secret;</root>')
        assert (state.equity_cash, state.cash_available, state.option_buying_power) == ("10000.123456789012", "9000", "8000")
        assert {v.name: v.value for v in state.raw_buying_power} == {"AvailableFunds": "8000", "BuyingPower": "32000"}
        assert [p.signed_contracts for p in state.positions] == [2, -2]
        assert [p.raw_cost_value for p in state.positions] == ["240", "90"]
        assert all(p.raw_cost_unit == "CASH_PER_CONTRACT" and p.raw_ref in retained for p in state.positions)
        proofs = [json.loads(retained[p.raw_ref]) for p in state.positions]
        assert [proof["cost_cash"] for proof in proofs] == ["480", "-180"]
        assert all(proof["source"] == "IB_POSITION_COST_SAMPLE" and proof["account"] == "DU-OPTIONS-FIXTURE" for proof in proofs)
        assert "IB_POSITION_COST_UNIT_UNVERIFIED" not in state.quality_reasons
        assert state.positions_complete and not state.unresolved_positions
        stock = state.stock_inventory
        assert stock.complete and stock.source == 'IB_ACCOUNT_PORTFOLIO_STREAM'
        assert [(item.instrument_id,item.symbol,item.signed_quantity) for item in stock.positions] == [('IBKR:100','SPY','-100')]
        assert stock.raw_ref in retained and stock.positions[0].raw_ref in retained
        assert json.loads(retained[stock.raw_ref])['source'] == 'IB_ACCOUNT_PORTFOLIO_STREAM'
        assert not state.orders_complete and not state.executions_complete and not state.lifecycle_complete
        assert [(r.broker_order_session_key, r.broker_order_id) for r in state.open_order_refs] == [("IBKR_PERM_ID", "19001")]
        assert state.source_checkpoint in retained
        assert not state.cash_executions
        assert option_from_payload(type(state), dataclass_to_payload(state)) == state
        assert len(canceled_accounts) == 2
        assert not requests(ib.wrapper)
        assert "positionMulti" not in ib.wrapper.__dict__ and "openOrder" not in ib.wrapper.__dict__
        if consume_account is not None:
            await consume_account(state)
        if exercise_orders:
            await submission_flow(adapter, ib, scope, monkeypatch, gate_factory=gate_factory,
                                  consume_event=consume_event, cancel_sender=cancel_sender,
                                  preview_reader=preview_reader)
        client._connected_since = datetime.now(timezone.utc)
        with pytest.raises(BrokerContractError, match="connection changed"):
            await adapter.option_snapshot(request)
    finally:
        client._connected.clear()
        client._ib = None
        await client._shutdown_sync_executor()


async def market_data_flow(adapter, ib, snapshot_request, monkeypatch, *, calendar_reader=None):
    from ib_async import BarData, HistoricalTickLast, HistoricalTickBidAsk, TickAttribLast, TickAttribBidAsk
    from algo_trader_broker_sdk.options import QuoteSubscription, OptionHistoryRequest
    from algo_trader_broker_sdk.options_calendar import OptionCalendarQuery

    base = asdict(snapshot_request)
    base["bindings"] = snapshot_request.bindings[:1]
    first = adapter.stream_option_quotes(QuoteSubscription(**base, owner_id="owner-one", lease_seconds=30))
    second = adapter.stream_option_quotes(QuoteSubscription(**base, owner_id="owner-two", lease_seconds=30))
    try:
        q1, q2 = await asyncio.gather(anext(first), anext(second))
        async def executable(stream, quote):
            # Book and model callbacks may publish separate intermediate
            # frames. Verify eventual complete quality within the same native
            # timeout regardless of how the event loop batches callbacks.
            for _ in range(64):
                if quote.quality == 'EXECUTABLE' and quote.native_greeks is not None:
                    return quote
                quote = await anext(stream)
            raise AssertionError('Synthetic native stream never became executable')
        q1, q2 = await asyncio.wait_for(asyncio.gather(executable(first, q1), executable(second, q2)), 2)
        assert q1.canonical_id == q2.canonical_id == base["bindings"][0].canonical_id
        assert q1.quality == q2.quality == "EXECUTABLE"
        assert q1.native_greeks is not None and q2.native_greeks is not None
        await first.aclose()
        assert len(market_data(ib.wrapper)) == 2  # Owner two plus pre-existing 900.
        remaining = next(key for key in market_data(ib.wrapper) if key != 900)
        ib.wrapper.tcpDataArrived()
        ib.wrapper.priceSizeTick(remaining, 1, 1.26, 6)
        ib.wrapper.tcpDataProcessed()
        update = await asyncio.wait_for(anext(second), 2)
        assert (update.bid, update.bid_size) == ("1.26", 6)
        ib.wrapper.tcpDataArrived()
        ib.wrapper.priceSizeTick(remaining, 1, -1, 0)
        ib.wrapper.tcpDataProcessed()
        cleared = await asyncio.wait_for(anext(second), 2)
        assert cleared.quality == "MISSING" and cleared.bid is None
    finally:
        await first.aclose()
        await second.aclose()
    assert set(market_data(ib.wrapper)) == {900}

    # The broker may deliver real OI without any option book, especially
    # around a session boundary. Research consumers must receive that frame.
    def metrics_only(req_id, contract, generic, snapshot, regulatory, options):
        def receive():
            ib.wrapper.tcpDataArrived()
            ib.wrapper.marketDataType(req_id, 1)
            ib.wrapper.tickSize(req_id, 27, 15)
            ib.wrapper.tcpDataProcessed()
        asyncio.get_running_loop().call_soon(receive)

    with monkeypatch.context() as patch:
        patch.setattr(ib.client, 'reqMktData', metrics_only)
        stream = adapter.stream_option_quotes(QuoteSubscription(**{**base, 'purpose':'RESEARCH'},
            owner_id='research-oi', lease_seconds=30))
        try:
            item = await asyncio.wait_for(anext(stream), 1)
            assert item.quality == 'MISSING' and item.bid is None and item.ask is None
            assert item.oi == 15 and item.oi_observed_at and item.oi_date is None
        finally:
            await stream.aclose()

    start = datetime(2026, 10, 8, 13, 30, tzinfo=timezone.utc)
    calls = []
    def bars(req_id, contract, end, duration, bar_size, what, rth, fmt, keep, options):
        assert (contract.conId, duration, bar_size, what, rth, fmt, keep) == (1590, "1 D", "1 min", "TRADES", False, 2, False)
        calls.append("BAR")
        def receive():
            for offset in (0, 60):
                ib.wrapper.historicalData(req_id, BarData(date=str(int(start.timestamp()) + offset),
                    open=1.25, high=1.3, low=1.2, close=1.26, volume=3))
            ib.wrapper.historicalDataEnd(req_id, "", "")
        asyncio.get_running_loop().call_soon(receive)

    def ticks(req_id, contract, begin, end, count, what, rth, ignore, options):
        assert (contract.conId, begin, end, count, rth, ignore) == (1590, "20261008-13:30:00", "", 1000, False, False)
        calls.append(what)
        if what == "TRADES":
            rows = [HistoricalTickLast(start, TickAttribLast(), 1.25, qty, "CBOE", "") for qty in (1, 2, 3)]
            callback = ib.wrapper.historicalTicksLast
        else:
            rows = [HistoricalTickBidAsk(start, TickAttribBidAsk(), 1.25, 1.3, qty, 7) for qty in (5, 6)]
            callback = ib.wrapper.historicalTicksBidAsk
        asyncio.get_running_loop().call_soon(callback, req_id, rows, True)
    monkeypatch.setattr(ib.client, "reqHistoricalData", bars)
    monkeypatch.setattr(ib.client, "reqHistoricalTicks", ticks)
    for kind, count in (("BAR", 2), ("TRADE", 3), ("QUOTE", 2)):
        request = OptionHistoryRequest(**{**base, "feed": "provider_native"}, data_kind=kind,
            time_from=start.isoformat().replace("+00:00", "Z"), time_to=(start + timedelta(seconds=120 if kind == "BAR" else 1)).isoformat().replace("+00:00", "Z"),
            adjustment="raw", cursor=None, limit=1)
        output = []
        for _ in range(count):
            page = await adapter.option_history(request)
            assert page.coverage == "PARTIAL"
            assert option_from_payload(type(page), dataclass_to_payload(page)) == page
            output.extend(page.bars + page.trades + page.quotes)
            request = replace(request, cursor=page.next_cursor)
        assert page.complete and page.next_cursor is None and len(output) == count
        if kind == "TRADE":
            assert [row.contracts for row in output] == [1, 2, 3]  # Same second survives pagination.
    assert calls == ["BAR", "TRADES", "BID_ASK"] and not requests(ib.wrapper)

    empty_request = OptionHistoryRequest(**{**base, "feed": "provider_native"}, data_kind="BAR",
        time_from=start.isoformat().replace("+00:00", "Z"),
        time_to=(start + timedelta(seconds=120)).isoformat().replace("+00:00", "Z"),
        adjustment="raw", cursor=None, limit=100)
    message = ["Historical Market Data Service error message:HMDS query returned no data: SPY@SMART Trades"]
    def empty_bars(req_id, *args):
        asyncio.get_running_loop().call_soon(ib.wrapper.error, req_id, 162, message[0], "")
    monkeypatch.setattr(ib.client, "reqHistoricalData", empty_bars)
    page = await adapter.option_history(empty_request)
    assert page.bars == () and page.complete and page.next_cursor is None and page.coverage == "UNAVAILABLE"
    assert option_from_payload(type(page), dataclass_to_payload(page)) == page
    for failure in ("Trading TWS session is connected from a different IP address", "No market data permissions for SPY"):
        message[0] = "Historical Market Data Service error message:" + failure
        with pytest.raises(BrokerContractError, match="history failed: 162"):
            await adapter.option_history(empty_request)
    assert not requests(ib.wrapper)

    scope = {name: getattr(snapshot_request, name) for name in OptionScope.__dataclass_fields__}
    request = OptionCalendarQuery(**scope, bindings=snapshot_request.bindings, trade_date="2026-10-08")
    calendar = await adapter.option_calendar(request)
    assert all((row.session_open_at, row.session_close_at) == ("2026-10-08T13:30:00Z", "2026-10-08T20:15:00Z")
               for row in calendar.sessions)
    assert all(row.broker_entry_cutoff_at == row.broker_close_cutoff_at == row.session_close_at
        and row.exercise_cutoff_at is None and not row.reason_codes for row in calendar.sessions)
    async def unexpected_contract_read(_):
        raise AssertionError('The preloaded calendar must serve the order without another native request')

    with monkeypatch.context() as cached:
        cached.setattr(ib, 'reqContractDetailsAsync', unexpected_contract_read)
        assert await adapter.option_calendar(request) == calendar
        assert (await adapter.option_calendar(replace(request, trade_date='2026-10-09'))).sessions[0].broker_close_cutoff_at == '2026-10-09T17:00:00Z'
    closed = await adapter.option_calendar(replace(request, trade_date="2026-10-10"))
    assert all(not row.is_trading_day and row.reason_codes == ('MARKET_CLOSED',)
               and row.broker_close_cutoff_at is None for row in closed.sessions)
    early = await adapter.option_calendar(replace(request, trade_date="2026-10-09"))
    assert all(row.broker_close_cutoff_at == '2026-10-09T17:00:00Z' for row in early.sessions)
    for day, reason in (('2026-10-11', 'OPTION_CALENDAR_DATE_UNAVAILABLE'),
                        ('2026-10-12', 'OPTION_CALENDAR_DATE_AMBIGUOUS')):
        with pytest.raises(BrokerContractError) as caught:
            await adapter.option_calendar(replace(request, trade_date=day))
        assert caught.value.details['calendar_reason'] == reason
    if calendar_reader is not None:
        ib.client._serverVersion = ib.client.MaxClientVersion
        await calendar_reader(adapter, request)


@pytest.mark.parametrize("zone, hours, expected", [
    (" US/Eastern ", "20261127:0930-1300", "2026-11-27T18:00:00Z"),
    ("Canada/Eastern", "20261127:0930-20261127:1300", "2026-11-27T18:00:00Z"),
    ("US/Central", "20261127:0830-20261127:1215", "2026-11-27T18:15:00Z"),
    ("America/Chicago", "20261127:CLOSED", None),
])
def test_option_calendar_uses_the_explicit_exchange_timezone(zone, hours, expected):
    from types import SimpleNamespace
    from algo_trader_broker_adapter_ibkr_paper.options_calendar import session

    result = session(SimpleNamespace(canonical_id="opt_" + "a" * 64),
        SimpleNamespace(timeZoneId=zone, liquidHours=hours), SimpleNamespace(trade_date="2026-11-27"))
    assert result.is_trading_day is (expected is not None)
    assert result.session_close_at == result.broker_entry_cutoff_at == result.broker_close_cutoff_at == expected


@pytest.mark.parametrize("zone, hours, reason", [
    ("EST", "20261127:0930-1300", "OPTION_CALENDAR_TIMEZONE_UNAVAILABLE"),
    ("Europe/London", "20261127:0930-1300", "OPTION_CALENDAR_TIMEZONE_UNAVAILABLE"),
    ("US/Central", "20261127:0830-2359", "OPTION_CALENDAR_DATE_UNAVAILABLE"),
])
def test_option_calendar_rejects_unproven_zone_or_market_date(zone, hours, reason):
    from types import SimpleNamespace
    from algo_trader_broker_adapter_ibkr_paper.options_calendar import session

    with pytest.raises(BrokerContractError) as caught:
        session(SimpleNamespace(canonical_id="opt_" + "a" * 64),
            SimpleNamespace(timeZoneId=zone, liquidHours=hours), SimpleNamespace(trade_date="2026-11-27"))
    assert caught.value.details["calendar_reason"] == reason


async def submission_flow(adapter, ib, scope, monkeypatch, *, gate_factory=None, consume_event=None, cancel_sender=None, preview_reader=None):
    from algo_trader_broker_sdk.options_capabilities import OptionCapability, OptionShapeCapability
    from algo_trader_broker_sdk.submission_gate import order_fingerprint
    from algo_trader_broker_adapter_ibkr_paper.options_orders import build_order
    stored, sockets, evidence = [], [], []
    preview_sockets, previewing = [], False
    native_orders, native_fills = {}, []
    ib.client.connState = ib.client.CONNECTED
    ib.client._serverVersion = ib.client.MaxClientVersion
    ib.client.clientId = ib.wrapper.clientId = 40
    monkeypatch.setattr(ib.client, "reqIds", lambda _: ib.wrapper.nextValidId(1000))
    assert await adapter.option_certification_context(scope) == ib.client.MaxClientVersion

    def message_id(raw):
        if hasattr(ib.client, "sendProto"):
            from ib_async._pb_msgids import PROTOBUF_MSG_ID

            return int.from_bytes(raw[4:8], "big") - PROTOBUF_MSG_ID
        return int(raw[4:].split(b"\0")[0])

    commission_field = "commissionAndFees" if hasattr(ib.client, "sendProto") else "commission"

    async def sink(event):
        evidence.append(event)
        if consume_event is not None:
            await consume_event(adapter, event)
    adapter.set_option_event_handler(OptionVerifiedAccount(scope, "IBKR", "DU-OPTIONS-FIXTURE"), sink)

    def socket_send(raw):
        if previewing:
            preview_sockets.append(raw)
            return
        assert len(stored) == len(sockets) + 1  # Durable callback preceded socket I/O.
        sockets.append(raw)
        if message_id(raw) == 4:
            if hasattr(ib.client, "sendProto"):
                from ib_async._pb.CancelOrderRequest_pb2 import CancelOrderRequest

                order_id = CancelOrderRequest.FromString(raw[8:]).orderId
            else:
                order_id = int(raw[4:].split(b"\0")[2])
            native = native_orders[order_id]
            native[2].status = "Cancelled"
            order = native[1]
            asyncio.get_running_loop().call_soon(ib.wrapper.orderStatus, order.orderId, "Cancelled",
                1.0, 1.0, 999.0, order.permId, 0, 999.0, 40, "")

    def acknowledge(trade):
        native = deepcopy(trade.order)
        native.permId = 20000 + native.orderId
        if trade.contract.secType in {"OPT", "BAG"}:
            native.openClose = ""  # Actual retail option callback omits this institutional field.
        returned_contract = deepcopy(trade.contract)
        if returned_contract.secType == 'BAG':
            returned_contract.comboLegs.reverse()  # Native callback row order is not economic leg identity.
        native_orders[native.orderId] = [returned_contract, native, OrderState(status="Submitted")]
        if returned_contract.secType == 'BAG' and not gate_factory:
            ib.errorEvent.emit(native.orderId, 2109, "non-terminal warning", None)
            asyncio.get_running_loop().call_soon(ib.wrapper.openOrder, native.orderId,
                returned_contract, native, OrderState(status="PendingSubmit"))
            asyncio.get_running_loop().call_later(2.1, ib.wrapper.orderStatus, native.orderId,
                "Submitted", 0.0, float(native.totalQuantity), 0.0, native.permId, 0, 0.0, native.clientId, "")
            return
        asyncio.get_running_loop().call_soon(ib.wrapper.openOrder, native.orderId,
            returned_contract, native, OrderState(status="Submitted"))

    native_place = ib.client.placeOrder
    def place(order_id, contract, order):
        nonlocal previewing
        previewing = order.whatIf
        try:
            native_place(order_id, contract, order)
        finally:
            previewing = False
        if order.whatIf:
            state = OrderState(status="PreSubmitted", initMarginChange="310.25", commissionCurrency="USD",
                               **{commission_field: Decimal("1.30")})
            returned = deepcopy(order)
            returned.openClose = ""
            asyncio.get_running_loop().call_soon(ib.wrapper.openOrder, order_id,
                deepcopy(contract), returned, state)

    def unexpected_history(*_):
        pytest.fail("Broker result downloads are retired")

    monkeypatch.setattr(ib.client.conn, "sendMsg", socket_send)
    monkeypatch.setattr(ib.client, "placeOrder", place)
    for method in ("reqPositionsMulti", "reqAllOpenOrders", "reqCompletedOrders", "reqExecutions"):
        monkeypatch.setattr(ib.client, method, unexpected_history)
    ib.newOrderEvent += acknowledge
    try:
        bindings = tuple(adapter._option_catalog[key][0] for key in ("1590", "1595"))
        contracts = [adapter._option_catalog[key][2].contract for key in ("1590", "1595")]
        for combo in (False, True):
            native_capabilities = await adapter.option_capabilities(scope)
            shape = next(item for item in native_capabilities.shapes
                if item.structure == ("CALL_DEBIT_VERTICAL" if combo else "LONG_CALL"))
            request = OptionExecutionRequest(**asdict(scope), command_id="ib-bag" if combo else "ib-opt",
                client_order_id="ato-fixture-bag" if combo else "ato-fixture-opt", plan_hash="b" * 64,
                authorization_ref="fixture-close-permit" if combo else "fixture-reservation", quote_snapshot_ref="c" * 64,
                valid_until=(datetime.now(timezone.utc) + timedelta(seconds=30)).isoformat().replace("+00:00", "Z"),
                capability_revision="fixture-ib", groups=2, order_type="LMT", signed_limit="-1.5" if combo else "1.25",
                tif="DAY", max_slippage="0", legs=(
                    (OptionLegIntent("L1", bindings[0], "SELL", "CLOSE", 1), OptionLegIntent("L2", bindings[1], "BUY", "CLOSE", 1))
                    if combo else (OptionLegIntent("L1", bindings[0], "BUY", "OPEN", 1),)))
            from algo_trader_broker_sdk.options import OptionReplaceRequest
            replacement = option_from_payload(OptionReplaceRequest,
                {**dataclass_to_payload(request), "parent_order_ref": "fixture-existing-order"})
            with pytest.raises(BrokerCapabilityError, match="OPTION_REPLACE_UNSUPPORTED"):
                await adapter.replace_option_order(replacement)
            preview = (await adapter.preview_option_order(request) if preview_reader is None
                       else await preview_reader(adapter, request))
            assert (preview.source, preview.required_buying_power_cash, preview.estimated_fee_cash, preview.currency) == (
                "BROKER_WHAT_IF", "310.25", "1.3", "USD")
            assert "EMERGENCY_CLOSE_FEES_NOT_INCLUDED" in preview.warnings
            assert "IB_OPEN_CLOSE_NOT_REPORTED" in preview.warnings
            if gate_factory:
                request, extra_retain = await gate_factory(request, shape)
            else:
                extra_retain = None
            async def validate():
                pass  # Explicit authority fixture; no broker account is certified.
            async def retain(payload):
                if extra_retain is not None:
                    await extra_retain(payload)
                stored.append(payload)
            gate = SubmissionGate(validate, lambda: None, retain_native=retain, option_shape=shape)
            if not gate_factory:
                # Account reads can acquire the same exact metadata again after a
                # command was frozen. Current native qualification must be fresh;
                # its original request clock must never be rewritten.
                old_binding = replace(request.legs[0].binding, qualified_at=(datetime.now(timezone.utc)-timedelta(hours=1)).isoformat().replace('+00:00','Z'))
                request = replace(request, legs=(replace(request.legs[0], binding=old_binding), *request.legs[1:]))
                current_catalog = adapter._option_catalog[old_binding.broker_contract_id]
                adapter._option_catalog[old_binding.broker_contract_id] = (replace(current_catalog[0],
                    qualified_at=(datetime.now(timezone.utc)-timedelta(seconds=31)).isoformat().replace('+00:00','Z')), *current_catalog[1:])
                denied = SubmissionGate(validate, lambda: None, retain_native=retain, option_shape=shape)
                wrong = replace(old_binding, metadata_version='wrong-version')
                changed = replace(request, legs=(replace(request.legs[0], binding=wrong), *request.legs[1:]))
                with pytest.raises(BrokerContractError, match='differs from the original option binding'):
                    await adapter.submit_option_order_guarded(changed, denied)
                assert not denied.consumed
                adapter._option_catalog.pop(old_binding.broker_contract_id)
            if not gate_factory and not combo:
                async def advance_during_commit(payload):
                    # A new broker floor can arrive while the local send lock
                    # is held. Never rewrite or send this durable preparation.
                    ib.wrapper.nextValidId(json.loads(payload)["order_id"] + 1)

                stale = SubmissionGate(validate, lambda: None, retain_native=advance_during_commit, option_shape=shape)
                with pytest.raises(BrokerOrderError, match="no longer valid"):
                    await adapter.submit_option_order_guarded(request, stale)
                assert not stale.consumed and not sockets
                assert not any(event.source == 'IB_OPTION_SUBMISSION' for event in evidence)
            result = await adapter.submit_option_order_guarded(request, gate)
            if not gate_factory:
                assert request.legs[0].binding.qualified_at == old_binding.qualified_at
            assert gate.consumed and result.status == "ACKNOWLEDGED"
            assert result.parent_order_ref and all(leg.filled_contracts == 0 for leg in result.legs)
            payload = json.loads(stored[-1])
            assert payload["request_fingerprint"] == order_fingerprint(request)
            expected_contract, expected_order = build_order(request, contracts if combo else contracts[:1],
                "DU-OPTIONS-FIXTURE", 40, payload["order_id"], shape)
            from algo_trader_broker_adapter_ibkr_paper.options_account_native import raw_value
            assert payload["contract"] == raw_value(expected_contract) and payload["order"] == raw_value(expected_order)
            assert payload["order"]["lmtPrice"] == ("-1.5" if combo else "1.25")
            assert payload["order"]["action"] == "BUY" and Decimal(payload["order"]["totalQuantity"]) == 2
            assert payload["order"]["openClose"] == ("C" if combo else "O")
            from algo_trader_broker_adapter_ibkr_paper.options_orders import acknowledgement
            changed = deepcopy(payload["order"])
            changed["openClose"] = "O" if combo else "C"
            with pytest.raises(BrokerContractError, match="changed the prepared command"):
                acknowledgement(request, expected_order, [dict(kind="openOrder", order=changed,
                    contract=payload["contract"], state=dict(status="Submitted"))])
            if combo:
                for field, value in [('ratio',2),('exchange','CBOE'),('action','SELL')]:
                    changed_contract=deepcopy(payload['contract'])
                    # Mutate the BUY leg so the side mutation is a real change.
                    changed_contract['comboLegs'][1][field]=value
                    with pytest.raises(BrokerContractError,match='combo vector'):
                        acknowledgement(request,expected_order,[dict(kind='openOrder',order=payload['order'],
                            contract=changed_contract,state=dict(status='Submitted'))])
                assert [(leg["conId"], leg["ratio"], leg["action"], leg["openClose"])
                    for leg in payload["contract"]["comboLegs"]] == [(1590, 1, "SELL", 0), (1595, 1, "BUY", 0)]
            assert int.from_bytes(sockets[-1][:4], "big") == len(sockets[-1]) - 4
            assert message_id(sockets[-1]) == 3  # Actual TWS placeOrder wire message.
            # Continue the same native transaction through actual Wrapper
            # execution/commission/status callbacks after initial acknowledgement.
            from ib_async import Execution, CommissionReport
            for index, intent in enumerate(request.legs):
                execution = Execution(execId=f"0001.abcdef.{payload['order_id']:02d}{index}.01",
                    time=datetime.now(timezone.utc), acctNumber="DU-OPTIONS-FIXTURE", exchange="CBOE",
                    side="BOT" if intent.side == "BUY" else "SLD", shares=1.0 if combo else 2.0, price=1.25 + index,
                    permId=int(result.parent_order_ref), clientId=40, orderId=payload["order_id"],
                    cumQty=1.0 if combo else 2.0, avgPrice=1.25 + index, orderRef=request.client_order_id)
                native_fills.append((deepcopy(contracts[index]), deepcopy(execution)))
                ib.wrapper.execDetails(-1, contracts[index], execution)
                report = CommissionReport(execId=execution.execId, currency="USD", **{commission_field: Decimal("0.65")})
                ib.wrapper.commissionReport(report)
            if combo:
                aggregate = replace(execution, execId=f"0001.abcdef.{payload['order_id']:02d}P.01", side="BOT", price=-1.5)
                native_fills.append((deepcopy(expected_contract), deepcopy(aggregate)))
                ib.wrapper.execDetails(-1, expected_contract, aggregate)
            state = "Submitted" if combo else "Filled"
            native_orders[payload["order_id"]][2].status = state
            native_orders[payload["order_id"]][1].filledQuantity = 1.0 if combo else 2.0
            ib.wrapper.orderStatus(payload["order_id"], state, 1.0 if combo else 2.0, 1.0 if combo else 0.0,
                999.0, int(result.parent_order_ref), 0, 999.0, 40, "")
            await adapter._option_events.flush()
            if combo:
                from algo_trader_broker_sdk.options import OptionCancelRequest
                cancel_request = OptionCancelRequest(**asdict(scope), command_id="cancel-ib-bag",
                    parent_order_ref=result.parent_order_ref, authorization_ref="fixture-cancel-authority", valid_until=request.valid_until)
                async def retain_cancel(raw):
                    stored.append(raw)
                if cancel_sender is None:
                    cancel_gate = SubmissionGate(validate, lambda: None, retain_native=retain_cancel)
                    canceled = await adapter.cancel_option_order_guarded(cancel_request, cancel_gate, original=request)
                    assert cancel_gate.consumed
                else:
                    canceled = await cancel_sender(adapter, request, cancel_request, retain_cancel)
                assert canceled.status == "REQUESTED" and canceled.parent_order_ref == result.parent_order_ref
                native_cancel = json.loads(stored[-1])
                assert (native_cancel["client_id"], native_cancel["order_id"], native_cancel["parent_order_ref"]) == (
                    40, payload["order_id"], result.parent_order_ref)
                await asyncio.sleep(0)
                await adapter._option_events.flush()
        assert [message_id(raw) for raw in sockets] == [3, 3, 4]
        assert [message_id(raw) for raw in preview_sockets] == [3, 3]
        # Continue the same execution through IB's native correction version.
        # The full .02 ID is retained; it must revise, not add to, the .01 fill.
        original_contract, original_execution = native_fills[0]
        corrected = replace(original_execution, execId=original_execution.execId.rsplit(".", 1)[0] + ".02",
                            price=1.24, avgPrice=1.24)
        native_fills.append((deepcopy(original_contract), deepcopy(corrected)))
        ib.wrapper.execDetails(-1, original_contract, corrected)
        corrected_fee = CommissionReport(execId=corrected.execId, currency="USD", **{commission_field: Decimal("0.60")})
        ib.wrapper.commissionReport(corrected_fee)
        await adapter._option_events.flush()
        # The order lookup reads exactly the native bytes already received.
        assert all(event.delivery == 'PUSH' for event in evidence if event.source == 'IB_OPTION_CALLBACK')
        from algo_trader_broker_sdk.options_events import OptionNativeOrderQuery
        detail_id = str(next(order.permId for _, order, state in native_orders.values() if state.status == "Cancelled"))
        detail = await adapter.read_option_order_evidence(OptionNativeOrderQuery(**asdict(scope), order_id=detail_id))
        frame = json.loads(detail.raw_payload)
        assert detail.delivery == 'PUSH' and frame["order"]["permId"] == int(detail_id)
        assert frame["state"]["status"] == "Cancelled"
        submissions = [json.loads(event.raw_payload) for event in evidence if event.source == "IB_OPTION_SUBMISSION"]
        assert len(submissions) == 2
        for item in submissions:
            ids = item["order_id_evidence"]
            assert ids["assigned"] == json.loads(item["preparation"])["order_id"]
            assert ids["assigned"] >= ids["minimum"] >= ids["broker_next"] == 1000
        async def resolve(native_id, symbol):
            from algo_trader_broker_sdk.options import QualificationResult
            binding, contract, _ = adapter._option_catalog[native_id]
            assert symbol == binding.local_symbol
            return QualificationResult(binding.canonical_id, "EXACT", binding, contract, ())
        fills, fees = [], []
        for event in evidence:
            frame = json.loads(event.raw_payload)
            if frame.get("kind") == "openOrder" and frame["state"]["status"] == "PendingSubmit":
                # A provisional callback alone still cannot prove acceptance.
                with pytest.raises(BrokerContractError, match="needs reconciliation"):
                    await adapter.decode_option_event(event, resolve)
                continue
            fact = await adapter.decode_option_event(event, resolve)
            assert fact.session_key == "IBKR_PERM_ID"
            fills.extend(fact.executions)
            fees.extend(fact.fees)
        assert len(fills) == len(fees) == 4
        commissions = [event for event in evidence if event.source == "IB_OPTION_COMMISSION"]
        assert len(commissions) == 4
        assert all(json.loads(event.raw_payload)['kind'] == 'commissionReport' for event in commissions)
        with pytest.raises(BrokerContractError):
            await adapter.decode_option_event(replace(commissions[0], native_event_id="other"), resolve)
        unique = {fill.execution_id: fill for fill in fills}
        assert len(unique) == 4 and [fill.price for fill in unique.values()] == ["1.25", "1.25", "2.25", "1.24"]
        assert [fill.contracts for fill in unique.values()] == [2, 1, 1, 2]
        revised = unique[corrected.execId]
        assert revised.revision.original_execution_id == original_execution.execId and revised.revision.revision == 2
        assert all(fee.fee_cash == ("0.6" if fee.revision is not None else "0.65") for fee in fees)
        if gate_factory is None:
            # The native SELL/CLOSE gate still requires an actual position callback.
            from algo_trader_broker_sdk import StockOrderRequest
            from algo_trader_broker_adapter_ibkr_paper.options_account_native import PortfolioSubscription
            stock_contract = Stock("SPY", "SMART", "USD", conId=100)
            monkeypatch.setattr(ib.client, 'reqAccountUpdates', lambda subscribe, target: None)
            ib.ati_positions = PortfolioSubscription(ib, 'DU-OPTIONS-FIXTURE', lambda: None)
            ib.wrapper.updatePortfolio(stock_contract, 1, 20, 20, 20, 0, 0, 'DU-OPTIONS-FIXTURE')
            ib.wrapper.accountDownloadEnd('DU-OPTIONS-FIXTURE')
            async def cash_authority():
                stored.append(b"explicit-fixture-cash-authority")
            close_gate = SubmissionGate(cash_authority, lambda: None)
            close = StockOrderRequest(symbol="SPY", side="SELL", quantity=1, order_type="LMT", limit_price=20,
                account="DU-OPTIONS-FIXTURE", contract_id=100, client_order_id="fixture-cash-close", position_effect="CLOSE")
            sent = await adapter.place_stock_order_guarded(close, close_gate)
            assert close_gate.consumed
            closing = native_orders[int(sent.adapter_order_id)]
            assert closing[0].conId == 100 and closing[1].action == "SELL" and closing[1].openClose == "C"
            closing[1].filledQuantity, closing[2].status = 1, "Filled"
            native_fills.append((deepcopy(closing[0]), Execution(execId="0001.fixture.close.01",
                time=datetime.now(timezone.utc), acctNumber=close.account, side="SLD", shares=1., price=20.,
                permId=closing[1].permId, orderRef=close.client_order_id)))
            archive = {}
            async def archive_cash(raw):
                ref = sha256(raw).hexdigest()
                archive[ref] = raw
                return ref
            booked = await adapter.option_account_state(scope, retain_lifecycle=archive_cash)
            assert not booked.cash_executions
            ib.wrapper.updatePortfolio(stock_contract, 0, 20, 0, 20, 0, 0, 'DU-OPTIONS-FIXTURE')
            denied = SubmissionGate(cash_authority, lambda: None)
            with pytest.raises(BrokerContractError, match="exceeds the native position in its reducing direction"):
                await adapter.place_stock_order_guarded(close, denied)
            assert not denied.consumed
        if gate_factory is None:
            original_submission=next(event for event in evidence if event.source=='IB_OPTION_SUBMISSION')
            next_scope=replace(scope,expected_generation=scope.expected_generation+1)
            current_verified=OptionVerifiedAccount(next_scope,'IBKR','DU-OPTIONS-FIXTURE')
            retained_contracts=tuple(value[1] for value in adapter._option_catalog.values())
            adapter.register_option_recovery(OptionVerifiedAccount(scope,'IBKR','DU-OPTIONS-FIXTURE'),current_verified)
            await adapter.qualify_option_contracts(QualificationRequest(**asdict(next_scope),contracts=retained_contracts))
            recovered_submission=replace(original_submission,scope=next_scope)
            decoded=await adapter.decode_option_event(recovered_submission,resolve)
            assert decoded.scope==next_scope and not decoded.executions
            with pytest.raises(BrokerContractError):
                await adapter.decode_option_event(replace(original_submission,scope=replace(next_scope,expected_generation=next_scope.expected_generation+1)),resolve)
    finally:
        await adapter._option_events.flush()
        adapter.set_option_event_handler(OptionVerifiedAccount(scope, "IBKR", "DU-OPTIONS-FIXTURE"), None)
        ib.newOrderEvent -= acknowledge
        ib.client.connState = ib.client.DISCONNECTED


@pytest.mark.parametrize('right,own,other',[('C',27,28),('P',28,27)])
def test_native_oi_and_volume_are_forwarded_without_inventing_oi_business_date(right,own,other):
    from types import SimpleNamespace as N
    from algo_trader_broker_adapter_ibkr_paper.options_quotes import capture_observations,quote_from_sides
    now=datetime.now(timezone.utc); started=now-timedelta(seconds=1)
    ticker=N(contract=N(right=right),marketDataType=1,last=None,lastTimestamp=None,ticks=[
        N(tickType=own,time=now,price=-1,size=123),N(tickType=other,time=now,price=-1,size=999),
        N(tickType=8,time=now,price=-1,size=17)])
    observations={};capture_observations(ticker,observations,started)
    assert observations['oi']==123 and observations['volume']==17
    from algo_trader_broker_sdk.options import OptionContractKey
    key=OptionContractKey('SPY','2026-12-18',right,'600','USD',100,'AMERICAN','PHYSICAL','STANDARD_100_SHARES')
    quote=quote_from_sides(N(canonical_id=option_contract_id(key)),ticker,
        dict(bid=('1',10,now),ask=('1.1',10,now)),N(max_age_ms=5000,account='synthetic',feed='IBKR_LIVE'),observations=observations)
    assert quote.oi==123 and quote.oi_date is None
    assert quote.oi_observed_at==now.isoformat().replace('+00:00','Z')
    assert quote.volume==17 and quote.volume_as_of==now.isoformat().replace('+00:00','Z')
    assert observations['oi']==123,'Forwarding must not consume a retained observation'
    ticker.ticks=[N(tickType=own,time=started-timedelta(seconds=1),price=-1,size=888)]
    capture_observations(ticker,observations,started);assert observations['oi']==123


@pytest.mark.asyncio
async def test_directory_uses_bounded_strike_pairs_and_reuses_native_hours(monkeypatch):
    from algo_trader_broker_sdk.options_calendar import OptionCalendarQuery
    monkeypatch.setattr(options_reads, 'option_session_date', lambda _: '2026-11-24')
    scope = OptionScope('options/1.0', 'a'*64, 'fixture-profile', 1, 'fixture-account', 'paper')
    adapter = IBKRPaperAdapter({})
    calls = []

    def detail(k, identity, right="C"):
        return ContractDetails(contract=Option('QQQ', '20261125', k, right, 'SMART', multiplier='100',
            currency='USD', tradingClass='QQQ', conId=identity, localSymbol=f'QQQ   261125{right}{k*1000:08d}'),
            underConId=100, underSymbol='QQQ', underSecType='STK', validExchanges='SMART', minTick=.01,
            timeZoneId='US/Eastern', liquidHours='20261124:0930-20261124:1615',
            tradingHours='20261124:0930-20261124:1615')

    details = [detail(k, k*2+i, right) for k in range(450, 475) for i,right in enumerate("CP")]
    contracts = tuple(options_reads.contract_from_details(d, 'QQQ', 100) for d in details)

    async def lookup(instrument):
        calls.append(instrument)
        assert instrument.strike and not instrument.right and instrument.lastTradeDateOrContractMonth == '20261125'
        return [d for d in details if d.contract.strike == instrument.strike]

    async def connection(_, operation):
        return await operation(SimpleNamespace(reqContractDetailsAsync=lookup), SimpleNamespace(scope=scope))

    async def underlying(ib, symbol):
        return 100

    monkeypatch.setattr(adapter, '_option_read', connection)
    monkeypatch.setattr(adapter, '_underlying', underlying)
    request = QualificationRequest(**asdict(scope), contracts=contracts)
    batch = await adapter.qualify_option_contracts(request)
    bindings = tuple(r.binding for r in batch.results)
    assert len(bindings) == 50 and len({b.canonical_id for b in bindings}) == 50
    query = OptionCalendarQuery(**asdict(scope), bindings=bindings, trade_date='2026-11-24')
    calendar = await adapter.option_calendar(query)
    assert len(calendar.sessions) == 50 and calendar.observed_at == max((b.qualified_at for b in bindings), key=options_reads.timestamp)
    assert (await adapter.qualify_option_contracts(request)).results == batch.results
    assert len(calls) == 25 and len({c.strike for c in calls}) == 25
    # Requalification must still reject ambiguous or missing strikes.
    monkeypatch.setattr(options_reads, 'BULK_QUALIFICATION_REUSE', 0)
    details.pop()
    details.append(detail(450, 998))
    batch = await adapter.qualify_option_contracts(request)
    assert len(calls) == 50
    assert batch.results[0].status == 'AMBIGUOUS' and batch.results[-1].status == 'NOT_FOUND'
    assert all(r.status == 'EXACT' for r in batch.results[1:-1])


@pytest.mark.parametrize('zone', [None, '', '   ', 'EST', 'Invalid/Zone'])
def test_calendar_missing_exchange_timezone_keeps_redacted_diagnostics(zone):
    from algo_trader_broker_adapter_ibkr_paper.options_calendar import session

    contract = SimpleNamespace(conId=321, exchange='SMART', account='private')
    detail = SimpleNamespace(contract=contract, timeZoneId=zone, liquidHours='20261225:CLOSED')
    with pytest.raises(BrokerContractError) as caught:
        session(SimpleNamespace(canonical_id='opt_'+'a'*64), detail, SimpleNamespace(trade_date='2026-12-25'))
    assert caught.value.details == dict(calendar_reason='OPTION_CALENDAR_TIMEZONE_UNAVAILABLE',
        native_timezone=zone, native_contract=321, exchange='SMART', trade_date='2026-12-25')


@pytest.mark.parametrize('day,hours,close', [
    ('2026-12-25', 'CLOSED', None),
    ('2026-11-27', '0930-1300', '2026-11-27T18:00:00Z'),
    ('2026-03-06', '0930-1600', '2026-03-06T21:00:00Z'),
    ('2026-03-09', '0930-1600', '2026-03-09T20:00:00Z'),
])
def test_calendar_toronto_canonical_zone_and_link_keep_dated_native_hours(day, hours, close):
    from algo_trader_broker_adapter_ibkr_paper.options_calendar import session

    for zone in ['Canada/Eastern', 'America/Toronto']:
        detail = SimpleNamespace(timeZoneId=zone, liquidHours=day.replace('-', '')+':'+hours)
        actual = session(SimpleNamespace(canonical_id='opt_'+'b'*64), detail, SimpleNamespace(trade_date=day))
        assert actual.session_close_at == close and actual.is_trading_day == (close is not None)
