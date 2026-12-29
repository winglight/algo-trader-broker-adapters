from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as N
import asyncio
import pytest

from ._native_fixture import market_data, requests, settle_request, start_market_data
from algo_trader_broker_adapter_ibkr_paper.native_requests import start_request
from ib_async import IB, Option
from algo_trader_broker_sdk.options import OptionMarketSnapshot, OptionQuote
from algo_trader_broker_adapter_ibkr_paper.options_quote_references import closed_bindings, last_bbo, with_references

CID = 'opt_' + 'a' * 64


def adapter():
    return N(_option_reference_quotes=OrderedDict(), _option_reference_slots=asyncio.Semaphore(8),
             _option_connection='fixture-connection', _option_reference_reads={})


@pytest.mark.asyncio
async def test_qualified_strikes_share_underlying_and_complete_concurrently(monkeypatch):
    from algo_trader_broker_sdk.options import (
        BrokerOptionBinding, OptionContract, OptionContractKey, QualificationRequest, option_contract_id,
    )
    from algo_trader_broker_adapter_ibkr_paper import options_reads

    expiry = (datetime.now(timezone.utc).date() + timedelta(days=7)).isoformat()
    keys = [OptionContractKey('QQQ',expiry,'C',strike,'USD',100,'AMERICAN','PHYSICAL','STANDARD_100_SHARES')
            for strike in ('649','650')]
    contracts = tuple(OptionContract(option_contract_id(key),key,None,None,None,'UNKNOWN') for key in keys)
    request = QualificationRequest(protocol_version='options/1.0', execution_target='b'*64, profile_id='profile',
        expected_generation=1, account='account', environment='paper', contracts=contracts)
    started, running = [], asyncio.Event()
    underlying_reads = []
    a = N()
    options_reads.IBOptionReads._init_option_reads(a)

    async def read(request, operation):
        return await operation(None, None)

    async def underlying(ib, symbol):
        underlying_reads.append(symbol)
        return 123

    async def details(ib, key, *, foreground):
        assert foreground
        started.append(key)
        if len(started) == 2:
            running.set()
        await asyncio.wait_for(running.wait(), .5)
        return [contracts[keys.index(key)]]

    a._option_read, a._underlying, a._catalog_details = read, underlying, details
    a._remember_contract = lambda bound, detail, contract: BrokerOptionBinding(
        'ibkr-paper','1','paper','account',contract.canonical_id,contract.key.strike,
        'NATIVE','SMART',options_reads.now_wire(),'metadata')
    monkeypatch.setattr(options_reads, 'contract_from_details', lambda detail, symbol, under_id: detail)
    result = await options_reads.IBOptionReads.qualify_option_contracts(a, request)
    assert underlying_reads == ['QQQ']
    assert [row.contract for row in result.results] == list(contracts)
    assert all(row.status == 'EXACT' for row in result.results)


def test_references_require_native_closed_calendar_and_research_purpose():
    binding = N(canonical_id=CID, broker_contract_id='123')
    native = N(timeZoneId='US/Eastern', liquidHours='20261111:0930-20261111:1615')
    a = N(_option_catalog={'123': (None, None, native)})
    request = N(bindings=[binding], purpose='RESEARCH')
    assert closed_bindings(a, request, datetime(2026,11,12,0,tzinfo=timezone.utc)) == {CID}
    assert closed_bindings(a, request, datetime(2026,11,11,17,tzinfo=timezone.utc)) == set()
    request.purpose='ENTRY'
    assert closed_bindings(a, request, datetime(2026,11,12,0,tzinfo=timezone.utc)) == set()
    request.purpose='RESEARCH'
    native.liquidHours=''
    assert closed_bindings(a, request, datetime(2026,11,12,0,tzinfo=timezone.utc)) == set()


@pytest.mark.asyncio
async def test_latest_paired_native_quote_keeps_source_time_and_never_uses_removed_or_future_sides(monkeypatch):
    ib, a = IB(), adapter()
    now = datetime.now(timezone.utc)
    source = now-timedelta(hours=3)
    contract = Option('QQQ','20261112',688,'C','SMART',conId=123)
    monkeypatch.setattr(ib.client,'getReqId',lambda: 41)
    calls=[]
    def receive(req_id, native, start, end, count, kind, rth, ignore_size, options):
        calls.append((start,end,count,kind,rth))
        assert native is contract and not start and end and count == 32 and kind == 'BID_ASK'
        rows=[N(time=source-timedelta(seconds=1),priceBid=1.8,priceAsk=1.9,sizeBid=1,sizeAsk=1),
            N(time=source,priceBid=1.9,priceAsk=2,sizeBid=1,sizeAsk=1),
            N(time=source+timedelta(seconds=1),priceBid=0,priceAsk=0,sizeBid=0,sizeAsk=0),
            N(time=now+timedelta(days=1),priceBid=9,priceAsk=10,sizeBid=1,sizeAsk=1)]
        settle_request(ib.wrapper, req_id,result=rows)
    monkeypatch.setattr(ib.client,'reqHistoricalTicks',receive)
    value=await last_bbo(a,ib,contract,asyncio.get_running_loop().time()+1)
    assert value == ('1.9','2',1,1,source)
    assert await last_bbo(a,ib,contract,asyncio.get_running_loop().time()+1) == value
    assert len(calls)==1 and not requests(ib.wrapper)


@pytest.mark.asyncio
async def test_timeout_cleans_only_owned_request_and_never_upgrades_execution(monkeypatch):
    ib,a=IB(),adapter()
    contract=Option('QQQ','20261112',688,'C','SMART',conId=123)
    monkeypatch.setattr(ib.client,'getReqId',lambda: 41)
    monkeypatch.setattr(ib.client,'reqHistoricalTicks',lambda *args: None)
    other=start_request(ib.wrapper, 40)
    deadline = asyncio.get_running_loop().time() + .05
    assert await last_bbo(a,ib,contract,deadline,max_wait=.01) is None
    (flight,) = a._option_reference_reads.values()
    assert set(requests(ib.wrapper)) == {40, 41}
    assert await flight.task is None
    assert requests(ib.wrapper) == {40:other}
    request=N(purpose='ENTRY')
    snapshot=OptionMarketSnapshot('read',(),(CID,),False,0,datetime.now(timezone.utc).isoformat().replace('+00:00','Z'))
    assert await with_references(a,ib,request,[],snapshot,{CID},0) is snapshot
    settle_request(ib.wrapper, 40)


@pytest.mark.asyncio
async def test_shared_reference_slot_releases_after_native_result(monkeypatch):
    ib, a = IB(), adapter()
    a._option_reference_slots = asyncio.Semaphore(1)
    ids = iter((40, 41))
    at = datetime.now(timezone.utc) - timedelta(hours=1)
    sent = []
    first_sent = asyncio.Event()
    monkeypatch.setattr(ib.client, 'getReqId', lambda: next(ids))

    def historical(req_id, contract, *args):
        sent.append(contract.conId)
        if contract.conId == 1:
            first_sent.set()
        else:
            row = N(time=at, priceBid=1.9, priceAsk=2, sizeBid=1, sizeAsk=1)
            settle_request(ib.wrapper, req_id, result=[row])

    monkeypatch.setattr(ib.client, 'reqHistoricalTicks', historical)
    deadline = asyncio.get_running_loop().time() + 1
    first = Option('QQQ','20261112',687,'C','SMART',conId=1)
    second = Option('QQQ','20261112',688,'C','SMART',conId=2)
    async with asyncio.timeout(.5):
        async with asyncio.TaskGroup() as tasks:
            timed_out = tasks.create_task(last_bbo(a, ib, first, deadline, max_wait=.01))
            await first_sent.wait()
            quoted = tasks.create_task(last_bbo(a, ib, second, deadline))
            assert await timed_out is None
            assert sent == [1]
            settle_request(ib.wrapper, 40, result=[])
            assert await quoted == ('1.9','2',1,1,at)
    assert sent == [1, 2]
    assert not requests(ib.wrapper)


@pytest.mark.asyncio
async def test_reference_replaces_missing_sides_without_refreshing_oi_clock(monkeypatch):
    import algo_trader_broker_adapter_ibkr_paper.options_quote_references as module
    now=datetime.now(timezone.utc)
    at=(now-timedelta(hours=3)).isoformat().replace('+00:00','Z')
    oi_at=(now-timedelta(seconds=1)).isoformat().replace('+00:00','Z')
    quote=OptionQuote(CID,None,None,0,0,now.isoformat().replace('+00:00','Z'),now.isoformat().replace('+00:00','Z'),'IBKR','IBKR_LIVE',
        'MISSING','account',None,None,None,None,None,None,None,123,None,oi_observed_at=oi_at)
    snapshot=OptionMarketSnapshot('read',(quote,),(),True,0,now.isoformat().replace('+00:00','Z'))
    async def sourced(*args):return ('1.9','2',1,1,datetime.fromisoformat(at))
    monkeypatch.setattr(module,'last_bbo',sourced)
    result=await with_references(adapter(),None,N(purpose='RESEARCH',bindings=[N(canonical_id=CID)]),
        [N(conId=123)],snapshot,{CID},asyncio.get_running_loop().time()+1)
    reference=result.quotes[0]
    assert reference.bid=='1.9' and reference.ask=='2' and reference.quote_at==at.replace('+00:00','Z')
    assert reference.quality=='RESEARCH_ONLY' and reference.reference_pricing_allowed is True
    assert reference.oi==123 and reference.oi_observed_at==oi_at and quote.bid is None


@pytest.mark.asyncio
async def test_history_starts_alongside_full_live_observation_budget(monkeypatch):
    import algo_trader_broker_adapter_ibkr_paper.options_quote_references as references
    import algo_trader_broker_adapter_ibkr_paper.options_quotes as quotes
    from tests.test_options_reads import read_flow
    started=asyncio.Event()
    monkeypatch.setattr(references,'closed_bindings',lambda a,r,n:{b.canonical_id for b in r.bindings})
    async def history(*args):
        started.set()
        return None
    monkeypatch.setattr(references,'last_bbo',history)
    original=quotes.read_snapshot
    async def live(ib,request,contracts,*,timeout,closed):
        await asyncio.wait_for(started.wait(),.1)
        assert timeout > 2, 'Historical BBO must not truncate OI/Greek receive time'
        return await original(ib,request,contracts,timeout=timeout,closed=closed)
    monkeypatch.setattr(quotes,'read_snapshot',live)
    await read_flow(monkeypatch)


@pytest.mark.asyncio
async def test_research_reads_overlap_within_the_native_line_budget(monkeypatch):
    from dataclasses import replace
    from algo_trader_broker_sdk.options import BrokerOptionBinding, SnapshotRequest
    from algo_trader_broker_adapter_ibkr_paper.options_reads import IBOptionReads

    a = adapter()
    IBOptionReads._init_option_reads(a)
    observed = datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
    bindings = tuple(BrokerOptionBinding('ibkr-paper','1','paper','account',f'opt_{i:064x}',
        str(i),'NATIVE','SMART',observed,'metadata') for i in range(1,41))
    large = SnapshotRequest('options/1.0','b'*64,'profile',1,'account','paper',
        bindings,'IBKR_LIVE','RESEARCH',30000,2000)
    page1 = replace(large,bindings=bindings[:16])
    page2 = replace(large,bindings=bindings[16:32])
    started = asyncio.Queue()
    release = asyncio.Event()

    async def run(request, operation):
        await started.put(request)
        await release.wait()

    monkeypatch.setattr(a,'_option_read',run,raising=False)
    async with asyncio.timeout(2):
        async with asyncio.TaskGroup() as tasks:
            first = tasks.create_task(IBOptionReads.option_snapshot(a,page1))
            second = tasks.create_task(IBOptionReads.option_snapshot(a,page2))
            assert await started.get() in (page1,page2)
            assert await started.get() in (page1,page2)
            waiting = tasks.create_task(IBOptionReads.option_snapshot(a,large))
            first.cancel()
            await asyncio.gather(first,return_exceptions=True)
            assert started.empty() and not waiting.done()
            second.cancel()
            assert await started.get() == large
            release.set()
    assert a._option_research_reads == a._option_research_lines == 0


@pytest.mark.asyncio
@pytest.mark.parametrize('requested,closed,expected_timeout', [(True, True, 1.25), (True, False, 3), (False, True, 8)])
async def test_closed_display_snapshot_releases_live_lines_without_shortening_history(
        monkeypatch, requested, closed, expected_timeout):
    from algo_trader_broker_sdk.options import BrokerOptionBinding, SnapshotRequest
    from algo_trader_broker_adapter_ibkr_paper import options_quote_references as references, options_quotes
    from algo_trader_broker_adapter_ibkr_paper.options_reads import IBOptionReads

    now = datetime.now(timezone.utc)
    at = now - timedelta(hours=1)
    observed = now.isoformat().replace('+00:00', 'Z')
    binding = BrokerOptionBinding('ibkr-paper', '1', 'paper', 'account', CID, '123', 'NATIVE',
        'SMART', observed, 'metadata')
    request = SnapshotRequest(protocol_version='options/1.0', execution_target='b' * 64, profile_id='profile',
        account='account', environment='paper', expected_generation=1, bindings=(binding,),
        feed='IBKR_LIVE', purpose='RESEARCH', max_age_ms=30000, max_leg_skew_ms=2000,
        prefer_closed_reference=requested)
    a = adapter()
    IBOptionReads._init_option_reads(a)
    a._qualification_timeout = 8
    a._remember_option_book = lambda bound, quote: IBOptionReads._remember_option_book(a, bound, quote)
    a._option_bound_contracts = lambda request, fresh: [N(conId=123)]

    async def run(request, operation):
        return await operation(None, None)

    a._option_read = run
    monkeypatch.setattr(references, 'closed_bindings', lambda *args: {CID} if closed else set())

    async def live(ib, request, contracts, *, timeout, closed):
        assert timeout == expected_timeout
        assert closed == ({CID} if expected_timeout in {1.25, 8} else set())
        return OptionMarketSnapshot('test', (), (CID,), False, 0, observed)

    async def history(adapter, ib, contract, deadline, *, max_wait=None):
        assert deadline - asyncio.get_running_loop().time() > 7
        assert max_wait == (2 if requested and closed else None)
        return '1.9', '2', 1, 1, at

    monkeypatch.setattr(options_quotes, 'read_snapshot', live)
    monkeypatch.setattr(references, 'last_bbo', history)
    result = await IBOptionReads.option_snapshot(a, request)
    assert result.complete is closed
    if closed:
        assert result.quotes[0].quality == 'RESEARCH_ONLY'
        assert result.quotes[0].quote_at == at.isoformat().replace('+00:00', 'Z')


@pytest.mark.asyncio
@pytest.mark.parametrize('has_native_greeks', [False, True])
async def test_closed_research_finishes_when_metrics_arrive_without_live_book(monkeypatch, has_native_greeks):
    from algo_trader_broker_adapter_ibkr_paper.options_quotes import read_snapshot

    ib = IB()
    native = Option('QQQ', '20261209', 650, 'C', 'SMART', conId=123)
    binding = N(canonical_id=CID, broker_contract_id='123')
    request = N(bindings=(binding,), purpose='RESEARCH', prefer_closed_reference=False,
                max_age_ms=30000, account='fixture', feed='IBKR_LIVE')
    cancelled = []
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(ib.client, 'getReqId', lambda: 41)
    monkeypatch.setattr(ib.client, 'cancelMktData', cancelled.append)

    def subscribe(req_id, *args):
        def metrics():
            ib.wrapper.lastTime = datetime.now(timezone.utc)
            ib.wrapper.marketDataType(req_id, 2)
            ib.wrapper.tickSize(req_id, 27, 13)
            ib.wrapper.tickSize(req_id, 8, 0)
            ib.wrapper.tcpDataProcessed()

        def native_greeks():
            ib.wrapper.lastTime = datetime.now(timezone.utc)
            ib.wrapper.tickOptionComputation(req_id, 13, 0, .25, .55, 1.275, .01, .02, .12, -.03, 650.)
            ib.wrapper.tcpDataProcessed()

        loop.call_soon(metrics)
        if has_native_greeks:
            loop.call_later(.025, native_greeks)

    monkeypatch.setattr(ib.client, 'reqMktData', subscribe)
    snapshot = await asyncio.wait_for(read_snapshot(ib, request, [native], timeout=8, closed={CID}), 1.5)
    quote, = snapshot.quotes
    assert quote.bid is quote.ask is None
    assert (quote.oi, quote.volume) == (13, 0)
    assert quote.oi_observed_at and quote.volume_as_of
    if has_native_greeks:
        assert (quote.iv_decimal, quote.delta) == ('0.25', '0.55') and quote.greeks_as_of
    else:
        assert quote.greeks_as_of is None
    assert cancelled == [41] and not market_data(ib.wrapper)


@pytest.mark.asyncio
@pytest.mark.parametrize('fallback_mode', [None, 1, 3])
async def test_frozen_reference_reads_on_separate_socket_without_entering_live_quote_evidence(monkeypatch, fallback_mode):
    from algo_trader_broker_adapter_ibkr_paper.options_frozen_quotes import read_frozen_snapshot

    identities = tuple(f'opt_{i:064x}' for i in range(3))
    request = N(bindings=tuple(N(canonical_id=cid, broker_contract_id=str(i)) for i, cid in enumerate(identities)),
                account='fixture', prefer_closed_reference=False)
    connection = N(client=N(host='gateway', port=4004))
    calls = []
    loop = asyncio.get_running_loop()

    class FrozenSocket(IB):
        def __init__(self):
            super().__init__()
            self.client.connectAsync = self.handshake
            self.client.isReady = lambda: True

        async def handshake(self, host, port, client_id, *, timeout):
            assert (host, port) == ('gateway', 4004)
            assert client_id != 0 and self.wrapper.clientId == client_id and timeout > 0
            calls.append('connect')

        async def connectAsync(self, *args, **kwargs):
            pytest.fail('A quote socket must not run automatic account reads')

        def managedAccounts(self):
            return ('verified-account',)

        def reqMarketDataType(self, mode):
            assert mode == 2
            calls.append('frozen')

        def reqMktData(self, contract, *args):
            calls.append(contract.right)
            req_id = len(calls)
            ticker = start_market_data(self.wrapper, req_id, contract)
            def publish():
                self.wrapper.lastTime = datetime.now(timezone.utc)
                mode = 2 if contract.right == 'C' else fallback_mode
                if mode is not None:
                    self.wrapper.marketDataType(req_id, mode)
                self.wrapper.priceSizeTick(req_id, 1, 2, 10)
                self.wrapper.priceSizeTick(req_id, 2, 2.1, 12)
                self.wrapper.tickSize(req_id, 8, 126)
                self.wrapper.tickSize(req_id, 29, 9000)
                self.wrapper.tickOptionComputation(req_id, 13, 0, .31, .56, 2.05, .01, .02, .12, -.03, 650.)
                self.wrapper.tcpDataProcessed()
            loop.call_soon(publish)
            return ticker

        def disconnect(self):
            calls.append('disconnect')

    monkeypatch.setattr('ib_async.IB', FrozenSocket)
    snapshot = await read_frozen_snapshot(connection, N(native_account_ref='verified-account'), request,
        [Option('QQQ', '20261210', 650, side, 'SMART', conId=i) for i, side in enumerate(('C', 'P', 'C'), 1)],
        set(identities[:2]), timeout=.025)

    assert calls == ['connect', 'frozen', 'C', 'P', 'disconnect']
    assert snapshot.missing_contract_ids == (identities[2:] if fallback_mode == 1 else identities[1:])
    quote = snapshot.quotes[0]
    assert (quote.canonical_id, quote.bid, quote.ask, quote.feed) == (identities[0], '2', '2.1', 'IBKR_FROZEN')
    assert quote.quote_at <= quote.received_at and quote.reference_pricing_allowed is False
    assert quote.oi is None
    assert quote.volume == 126 and quote.volume_as_of and quote.volume_date is None
    assert (quote.iv_decimal, quote.delta) == ('0.31', '0.56')
    assert quote.greeks_as_of and quote.native_greeks.observed_at == quote.greeks_as_of
    if fallback_mode == 1:
        import json
        fallback = snapshot.quotes[1]
        assert fallback.canonical_id == identities[1] and fallback.quality == 'RESEARCH_ONLY'
        assert (fallback.iv_decimal, fallback.delta) == ('0.31', '0.56')
        assert fallback.bid is fallback.ask is fallback.volume is fallback.oi is None
        assert fallback.reference_pricing_allowed is False
        assert json.loads(fallback.native_greeks.raw_json)['market_data_type'] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("purpose", ["PROTECTION", "ENTRY"])
async def test_execution_snapshot_waits_for_a_live_uncrossed_book(monkeypatch, purpose):
    from algo_trader_broker_adapter_ibkr_paper.options_quotes import read_snapshot

    ib = IB()
    native = Option('QQQ', '20261209', 650, 'C', 'SMART', conId=123)
    binding = N(canonical_id=CID, broker_contract_id='123')
    request = N(bindings=(binding,), purpose=purpose, max_age_ms=1000,
                max_leg_skew_ms=250, account='fixture', feed='IBKR_LIVE')
    cancelled = []
    monkeypatch.setattr(ib.client, 'getReqId', lambda: 43)
    monkeypatch.setattr(ib.client, 'cancelMktData', cancelled.append)

    def subscribe(req_id, _, generic, *args):
        assert generic == ('' if purpose == 'PROTECTION' else '100,101')

        def publish(data_type, bid, ask):
            ib.wrapper.lastTime = datetime.now(timezone.utc)
            ib.wrapper.marketDataType(req_id, data_type)
            ib.wrapper.priceSizeTick(req_id, 1, bid, 10)
            ib.wrapper.priceSizeTick(req_id, 2, ask, 10)
            if purpose == 'ENTRY':
                ib.wrapper.tickOptionComputation(req_id, 13, 0, .25, .55, 2.1, .01, .02, .12, -.03, 650.)
            ib.wrapper.tcpDataProcessed()

        loop = asyncio.get_running_loop()
        loop.call_soon(publish, 2, 2.0, 2.1)
        loop.call_later(.02, publish, 1, 2.2, 2.1)
        loop.call_later(.04, publish, 1, 2.0, 2.15)

    monkeypatch.setattr(ib.client, 'reqMktData', subscribe)
    snapshot = await read_snapshot(ib, request, [native], timeout=.5)
    quote, = snapshot.quotes
    assert (quote.bid, quote.ask, quote.quality) == ('2', '2.15', 'EXECUTABLE')
    assert snapshot.complete and cancelled == [43] and not market_data(ib.wrapper)


@pytest.mark.asyncio
async def test_live_open_interest_snapshot_accepts_zero_and_never_returns_prices(monkeypatch):
    from algo_trader_broker_adapter_ibkr_paper.options_quotes import OPEN_INTEREST_FEED, read_snapshot

    ib = IB()
    native = Option('QQQ', '20261209', 650, 'P', 'SMART', conId=123)
    binding = N(canonical_id=CID, broker_contract_id='123')
    request = N(bindings=(binding,), purpose='RESEARCH', prefer_closed_reference=False,
                max_age_ms=30000, account='fixture', feed=OPEN_INTEREST_FEED)
    cancelled = []
    monkeypatch.setattr(ib.client, 'getReqId', lambda: 42)
    monkeypatch.setattr(ib.client, 'cancelMktData', cancelled.append)

    def subscribe(req_id, _, generic, *args):
        assert generic == '101'
        def publish():
            ib.wrapper.lastTime = datetime.now(timezone.utc)
            ib.wrapper.marketDataType(req_id, 1)
            ib.wrapper.priceSizeTick(req_id, 1, 2, 10)
            ib.wrapper.priceSizeTick(req_id, 2, 2.1, 10)
            ib.wrapper.tickSize(req_id, 27, 456)
            ib.wrapper.tickSize(req_id, 28, 0)
            ib.wrapper.tcpDataProcessed()
        asyncio.get_running_loop().call_soon(publish)

    monkeypatch.setattr(ib.client, 'reqMktData', subscribe)
    snapshot = await asyncio.wait_for(read_snapshot(ib, request, [native], timeout=8, open_interest_only=True), 1)
    quote, = snapshot.quotes
    assert (quote.oi, quote.quality) == (0, 'MISSING')
    assert quote.oi_observed_at and quote.oi_date is None
    assert quote.bid is quote.ask is quote.volume is None
    assert cancelled == [42] and not market_data(ib.wrapper)


@pytest.mark.asyncio
@pytest.mark.parametrize('disconnect', [True, False])
async def test_interest_page_shares_only_its_own_pending_ticks(monkeypatch, disconnect):
    from dataclasses import replace
    from itertools import count
    from algo_trader_broker_sdk import BrokerConnectionError
    from algo_trader_broker_sdk.options import BrokerOptionBinding, SnapshotRequest
    from algo_trader_broker_adapter_ibkr_paper.options_quotes import OPEN_INTEREST_FEED, read_snapshot
    from algo_trader_broker_adapter_ibkr_paper.options_display_reads import DisplayReads

    ib = IB()
    bindings = tuple(BrokerOptionBinding('ibkr', '1', 'paper', 'fixture', f'opt_{i:064x}', str(i),
        'test', 'SMART', '2026-12-29T01:00:00Z', 'v') for i in range(1, 9))
    request = SnapshotRequest('options/1.0', 'b'*64, 'profile', 1, 'fixture', 'paper',
                              bindings, OPEN_INTEREST_FEED, 'RESEARCH', 30000, 2000)
    contracts = [Option('QQQ', '20261230', 650+i, 'P', 'SMART', conId=i) for i in range(1, 9)]
    reads = DisplayReads()
    subscribed, cancelled = [], []
    monkeypatch.setattr(ib.client, 'getReqId', count(1).__next__)
    monkeypatch.setattr(ib.client, 'cancelMktData', cancelled.append)

    def tick(req_id, size):
        ib.wrapper.lastTime = datetime.now(timezone.utc)
        ib.wrapper.marketDataType(req_id, 1)
        ib.wrapper.tickSize(req_id, 28, size)
        ib.wrapper.tcpDataProcessed()

    def subscribe(req_id, _, generic, *args):
        assert generic == '101'
        subscribed.append(req_id)
        if req_id < 8:
            asyncio.get_running_loop().call_soon(tick, req_id, 0)

    monkeypatch.setattr(ib.client, 'reqMktData', subscribe)

    async def read(publish):
        return await read_snapshot(ib, request, contracts, timeout=3, open_interest_only=True, publish=publish)

    first = await asyncio.wait_for(reads.run(request, read), 2)
    assert [q.oi for q in first.quotes] == [0]*7 and not cancelled
    assert first.missing_contract_ids == (bindings[-1].canonical_id,)
    remaining = replace(request, bindings=bindings[-1:])

    async def unrelated(publish):
        assert publish is None
        return 'separate'

    assert await reads.run(replace(remaining, expected_generation=2), unrelated) == 'separate'
    repair = asyncio.create_task(reads.run(remaining, unrelated))
    await asyncio.sleep(0)
    if disconnect:
        reads.close()
        with pytest.raises(BrokerConnectionError):
            await repair
    else:
        tick(8, 123)
        result = await repair
        assert result.complete and result.snapshot_id != first.snapshot_id
        assert [(q.canonical_id, q.oi) for q in result.quotes] == [(bindings[-1].canonical_id, 123)]
    assert sorted(cancelled) == subscribed == list(range(1, 9))
    assert not market_data(ib.wrapper) and not reads.tasks and not reads.tails
