import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from algo_trader_broker_sdk.errors import is_transport_failure

from algo_trader_broker_adapter_ibkr_paper import client as module
from algo_trader_broker_adapter_ibkr_paper.settings import IBGatewaySettings


class Event:
    def __init__(self):
        self.handlers = []

    def __iadd__(self, callback):
        self.handlers.append(callback)
        return self

    def __isub__(self, callback):
        self.handlers.remove(callback)
        return self

    def emit(self, *args):
        for callback in list(self.handlers):
            callback(*args)


class Bars(list):
    def __init__(self, *rows):
        super().__init__(rows)
        self.updateEvent = Event()
        self.reqId = 123


@pytest.fixture
def ib_stream_client(monkeypatch):
    bars = Bars()
    ib = SimpleNamespace(reqHistoricalDataAsync=AsyncMock(return_value=bars), errorEvent=Event(),
                         disconnectedEvent=Event())
    bars.ib = ib
    client = module.IBAsyncClient(IBGatewaySettings(client_id=20))
    monkeypatch.setattr(client, 'ensure_connected', AsyncMock(return_value=ib))

    async def run(callback):
        return await callback(ib)

    async def timeout(callback, *args, **kwargs):
        return await callback(*args, **kwargs)

    monkeypatch.setattr(client, '_run_with_ib_async', run)
    monkeypatch.setattr(client, '_call_async_with_timeout', timeout)
    return client, bars


@pytest.mark.asyncio
@pytest.mark.parametrize('minutes', [1, 5])
async def test_closed_stream_waits_for_boundary_and_forwards_final_trade_corrections(
    monkeypatch, minutes, ib_stream_client
):
    start = datetime(2026, 10, 15, 14, tzinfo=timezone.utc)
    close = start + timedelta(minutes=minutes)

    class Clock:
        current = close - timedelta(milliseconds=500)

    is_closed = module._historical_bar_is_closed
    monkeypatch.setattr(module, '_historical_bar_is_closed',
                        lambda bar, size, **kwargs: is_closed(bar, size, now=Clock.current))
    client, bars = ib_stream_client
    stream = await client.stream_historical_bars(
        object(), bar_size=f'{minutes} min' if minutes == 1 else f'{minutes} mins',
        keep_up_to_date=True, emit_history=False,
    )
    row = SimpleNamespace(date=start, open=1.0, high=2.0, low=0.5, close=1.5,
                          volume=10.0, wap=None, barCount=4)
    pending = asyncio.create_task(anext(stream))
    try:
        bars.append(row)
        bars.updateEvent.emit(bars, False)
        await asyncio.sleep(0.01)
        assert not pending.done(), 'A bar must not close half a second early'
        Clock.current = close + timedelta(milliseconds=100)
        row.volume = 20.0
        bars.updateEvent.emit(bars, False)
        assert (await asyncio.wait_for(pending, 0.5)).volume == 20.0

        pending = asyncio.create_task(anext(stream))
        bars.updateEvent.emit(bars, False)
        await asyncio.sleep(0.01)
        assert not pending.done(), 'Identical updates must remain deduplicated'
        row.volume = 21.0
        row.close = 1.75
        bars.updateEvent.emit(bars, False)
        corrected = await asyncio.wait_for(pending, 0.5)
        assert corrected.volume == 21.0
        assert corrected.close == 1.75
    finally:
        if not pending.done():
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)
        await stream.aclose()
    assert bars.updateEvent.handlers == []


@pytest.mark.asyncio
async def test_daily_preview_emits_updates_and_replays_previous_session_at_rollover(ib_stream_client):
    client, bars = ib_stream_client
    stamp = datetime(2026, 11, 19, 5, tzinfo=timezone.utc)
    bars.extend(
        SimpleNamespace(date=stamp + timedelta(days=offset), open=10, high=11, low=9,
                        close=10, volume=40, wap=None, barCount=10)
        for offset in range(3)
    )
    active = bars.pop()
    stream = await client.stream_historical_bars(object(), bar_size='1 day', include_open=True)

    async def read():
        return await asyncio.wait_for(anext(stream), 1)

    try:
        assert (await read()).time == bars[-2].date
        assert (await read()).time == bars[-1].date
        bars[-1].close = 9.5
        bars.updateEvent.emit(bars, False)
        assert (await read()).close == 9.5
        bars.append(active)
        bars.updateEvent.emit(bars, True)
        assert (await read()).close == 9.5
        assert (await read()).time == active.date
    finally:
        await stream.aclose()


@pytest.mark.asyncio
async def test_intraday_stream_tags_mutable_ohlcv_and_finalizes_it_only_at_rollover(ib_stream_client):
    client, bars = ib_stream_client
    as_of = datetime.now(timezone.utc)
    start = as_of.replace(minute=as_of.minute // 5 * 5, second=0, microsecond=0)
    bars.extend(SimpleNamespace(date=stamp, open=10, high=11, low=9, close=10, volume=40, wap=None, barCount=10)
                for stamp in (start - timedelta(minutes=5), start))
    stream = await client.stream_historical_bars(object(), bar_size='5 mins', include_open=True)
    try:
        previous = await asyncio.wait_for(anext(stream), 1)
        current = await asyncio.wait_for(anext(stream), 1)
        assert previous.is_closed is True and current.is_closed is False
        bars[-1].close, bars[-1].volume = 9.5, 41
        bars.updateEvent.emit(bars, False)
        update = await asyncio.wait_for(anext(stream), 1)
        assert (update.close, update.volume, update.is_closed) == (9.5, 41, False)
        bars.append(SimpleNamespace(date=start + timedelta(minutes=5), open=10, high=10, low=10,
                                    close=10, volume=1, wap=None, barCount=1))
        bars.updateEvent.emit(bars, True)
        closed = await asyncio.wait_for(anext(stream), 1)
        next_bar = await asyncio.wait_for(anext(stream), 1)
        assert (closed.time, closed.close, closed.volume, closed.is_closed) == (start, 9.5, 41, True)
        assert next_bar.time == start + timedelta(minutes=5) and next_bar.is_closed is False
    finally:
        await stream.aclose()


@pytest.mark.asyncio
@pytest.mark.parametrize('code', [366, 10182, 1100, 1101, None])
async def test_invalid_native_historical_stream_raises_retryable_error(ib_stream_client, code):
    client, bars = ib_stream_client
    stream = await client.stream_historical_bars(object(), bar_size='5 mins')
    pending = asyncio.create_task(anext(stream))
    bars.ib.errorEvent.emit(999, 366, 'Other request', None)
    await asyncio.sleep(0)
    assert not pending.done()
    if code is None:
        bars.ib.disconnectedEvent.emit()
    else:
        bars.ib.errorEvent.emit(-1 if code in {1100, 1101} else bars.reqId, code, 'Native reset', None)
    try:
        with pytest.raises((module.IBMarketDataError, module.IBConnectionError)) as error:
            await asyncio.wait_for(pending, 1)
        assert is_transport_failure(error.value)
        if code is not None:
            assert error.value.details['nativeCode'] == code
        assert bars.ib.errorEvent.handlers == [] and bars.ib.disconnectedEvent.handlers == []
    finally:
        await stream.aclose()


@pytest.mark.asyncio
async def test_empty_intraday_live_bootstrap_reports_transport_failure(ib_stream_client):
    client, bars = ib_stream_client
    bars.ib.cancelHistoricalData = Mock()
    with pytest.raises(module.IBConnectionError):
        await client.stream_historical_bars(object(), bar_size='5 mins', include_open=True)
    bars.ib.cancelHistoricalData.assert_called_once_with(bars)


@pytest.mark.asyncio
async def test_owner_cancelled_before_activation_releases_original_native_request(ib_stream_client):
    client, bars = ib_stream_client
    bars.ib.cancelHistoricalData = Mock()
    stream = await client.stream_historical_bars(object(), bar_size='5 mins')
    assert bars.updateEvent.handlers and bars.ib.disconnectedEvent.handlers
    successor = SimpleNamespace(cancelHistoricalData=Mock())
    client._ib = successor
    await stream.aclose()
    await stream.aclose()
    bars.ib.cancelHistoricalData.assert_called_once_with(bars)
    successor.cancelHistoricalData.assert_not_called()
    assert not bars.updateEvent.handlers and not bars.ib.errorEvent.handlers and not bars.ib.disconnectedEvent.handlers


@pytest.mark.asyncio
@pytest.mark.parametrize('include_open,rollover', [(False, False), (False, True), (True, True)])
async def test_intraday_clock_tracks_live_close_not_history_or_open_bar(
    ib_stream_client, monkeypatch, caplog, include_open, rollover,
):
    client, bars = ib_stream_client
    now = datetime.now(timezone.utc)
    end = now - timedelta(seconds=6)
    row = SimpleNamespace(date=end - timedelta(minutes=5), open=1, high=2, low=1, close=1,
                          volume=5, wap=None, barCount=3)
    bars.append(row)
    bars.ib.wrapper = SimpleNamespace(lastTime=now)
    with monkeypatch.context() as m:
        m.setattr(module, '_historical_bar_is_closed', lambda *a, **kw: False)
        stream = await client.stream_historical_bars(
            SimpleNamespace(symbol='SPY'), bar_size='5 mins', include_open=include_open,
        )
        if include_open:
            assert (await asyncio.wait_for(anext(stream), 1)).is_closed is False
        bars.updateEvent.emit(bars, False)
        if include_open:
            assert (await asyncio.wait_for(anext(stream), 1)).is_closed is False
    try:
        assert not any('ib_bar_close' in r.message for r in caplog.records)
        if rollover:
            bars.append(SimpleNamespace(**{**vars(row), 'date': end}))
        bars.updateEvent.emit(bars, rollover)
        # Simulate an unrelated inbound packet before queue consumption.
        bars.ib.wrapper.lastTime = now + timedelta(seconds=10)
        final = await asyncio.wait_for(anext(stream), 1)
        assert final.time == row.date
        assert final.is_closed is (True if include_open else None)
        await asyncio.sleep(0)
        record, = [r for r in caplog.records if 'ib_bar_close' in r.message]
        assert record.levelname == 'WARNING'
        fields = dict(item.split('=', 1) for item in record.message.split()[1:])
        assert fields['symbol'] == 'SPY' and fields['interval_s'] == '300'
        assert fields['end'] == end.isoformat() and fields['has_new_bar'] == str(rollover)
        assert fields['packet_at'] == now.isoformat(timespec='microseconds')
        assert float(fields['close_to_packet_ms']) == 6000
        assert fields['previous_callback_at'] <= fields['callback_at'] <= fields['dequeued_at']
        assert float(fields['close_to_callback_ms']) >= 6000
        for name in ('packet_to_callback_ms', 'dispatch_ms', 'queue_ms'):
            assert float(fields[name]) >= 0
    finally:
        await stream.aclose()


def test_bar_trace_without_valid_batch_clock_is_debug_and_never_assumes_packet_time(caplog):
    now = datetime.now(timezone.utc)
    for stamp in (None, now.replace(tzinfo=None), now + timedelta(seconds=1)):
        ib = SimpleNamespace(wrapper=SimpleNamespace(lastTime=stamp))
        assert module._bar_packet_time(ib, now) is None
    trace = module._BarCloseTrace(
        SimpleNamespace(time=now - timedelta(minutes=1)), now, 1000, None, None, True, 2000,
    )
    with caplog.at_level('DEBUG', logger=module.LOGGER.name):
        trace.report('QQQ', timedelta(minutes=1), now, 3000)
    record, = [r for r in caplog.records if 'ib_bar_close' in r.message]
    assert record.levelname == 'DEBUG'
    assert 'packet_at=- ' in record.message and 'previous_callback_at=- ' in record.message
    assert 'close_to_packet_ms=- packet_to_callback_ms=- ' in record.message
    assert 'dispatch_ms=0.001 queue_ms=0.001' in record.message
