"""Synthetic native pages and mocked HTTP transport; no broker connections."""

from dataclasses import replace
from decimal import Decimal
import json

import httpx
import pytest

from algo_trader_broker_sdk import BrokerCapabilityError, BrokerContractError, dataclass_to_payload
from algo_trader_broker_sdk.options_backfill import OptionActivityScanPage, OptionRawActivityPage
from algo_trader_broker_sdk.options_events import OptionNativeOrderQuery
from algo_trader_broker_adapter_alpaca_paper.clients import AlpacaClients
from algo_trader_broker_adapter_alpaca_paper.options_backfill import SOURCE, index_activity_page
from algo_trader_broker_adapter_alpaca_paper.raw_stream import decode_native
from algo_trader_broker_adapter_alpaca_paper.settings import AlpacaPaperSettings
from .test_option_raw_events import Backend, SCOPE, VERIFIED
from .test_adapter import SETTINGS, connected


def query(cursor=None):
    return OptionActivityScanPage(**dataclass_to_payload(SCOPE), range_start="2026-10-01T00:00:00Z",
        range_end="2026-10-05T00:00:00Z", cursor=cursor)


def test_recovery_policy_is_the_same_for_paper_and_live_accounts():
    from algo_trader_broker_adapter_alpaca_paper import AlpacaPaperAdapter
    paper=AlpacaPaperAdapter({**SETTINGS,'alpaca_environment':'paper'},backend=Backend())
    live=AlpacaPaperAdapter({**SETTINGS,'alpaca_environment':'live'},backend=Backend())
    assert paper.option_recovery_policy()==live.option_recovery_policy()
    assert paper.option_recovery_policy().mode == "NONE"


def test_original_byte_spans_keep_numeric_spelling_unicode_full_ids_types_and_unknown_activities():
    raw = (' \n[ {"id":"time::same-uuid","activity_type":"FILL","price":1.123456789012,"note":"中😀\\\""},\n'
           '{"id":"time::same-uuid","activity_type":"OPASN","qty":"2"},'
           '{"id":"opaque-final","activity_type":"NEW_UNKNOWN","data":{"x":[1,2]}} ] \t').encode()
    index = index_activity_page(OptionRawActivityPage(query(), SOURCE, raw))
    assert index.next_cursor == "opaque-final"
    assert len(index.items) == 3
    native = [decode_native(raw[item.start:item.end]) for item in index.items]
    assert native[0]["price"] == Decimal("1.123456789012")
    assert [item.activity_type for item in index.items] == ["FILL", "OPASN", "NEW_UNKNOWN"]
    assert [item.activity_id for item in index.items][:2] == ["time::same-uuid"] * 2
    assert raw[index.items[0].start:index.items[0].end].startswith(b'{"id"')
    assert index_activity_page(OptionRawActivityPage(query(), SOURCE, b" \n[]\t")).next_cursor is None


@pytest.mark.parametrize("raw", [b"", b"{}", b"[", b"[{},]", b'[null]', b'[{}]', b'[] junk',
    b'[{"id":"a","id":"b","activity_type":"FILL"}]', b'[{"id":"a","activity_type":"FILL","qty":NaN}]',
    b'[{"id":"a","activity_type":"FILL"},]', b'[{"id":"a","activity_type":"FILL"} {"id":"b"}]',
    b'[{"id":"a","activity_type":"FILL"},{"id":"a","activity_type":"FILL"}]',
    json.dumps([dict(id=str(i), activity_type="FILL") for i in range(101)]).encode(),
    b'[{"id":123,"activity_type":"FILL"}]', b'[{"id":"a","activity_type":"FILL"}]\xff'])
def test_malformed_missing_duplicate_and_oversized_pages_are_not_silently_truncated(raw):
    with pytest.raises(BrokerContractError): index_activity_page(OptionRawActivityPage(query(), SOURCE, raw))


def test_short_nonempty_page_requires_next_request_and_cursor_echo_is_rejected():
    raw = b'[{"id":"full::native","activity_type":"FILL"}]'
    assert index_activity_page(OptionRawActivityPage(query(), SOURCE, raw)).next_cursor == "full::native"
    with pytest.raises(BrokerContractError): index_activity_page(OptionRawActivityPage(query("full::native"), SOURCE, raw))


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['/v2/orders', '/v2/orders/private-order', '/v2/orders:by_client_order_id',
    '/v2/positions', '/v2/account/activities', '/v2/account/activities/FILL', '/v2/account/activities/FEE',
    '/v2/options/contracts/../../orders', 'https://paper-api.alpaca.markets/v2/orders'])
async def test_trading_results_cannot_reach_the_native_http_transport(path):
    def handler(request):
        raise AssertionError('A trading-result read reached native transport')

    client = AlpacaClients(AlpacaPaperSettings.from_mapping(SETTINGS), option_http_transport=httpx.MockTransport(handler))
    try:
        with pytest.raises(BrokerCapabilityError) as caught:
            await client.get_option_resource(path)
        assert caught.value.code == 'ALPACA_RESOURCE_NOT_ALLOWED'
        assert not client._option_read_clients
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_legacy_recovery_ports_do_not_read_native_orders_or_activity_pages():
    adapter, backend = await connected(Backend())
    adapter.bind_option_account(VERIFIED)
    for wrong in (replace(query(), expected_generation=2), replace(query(), account='another'), replace(query(), environment='live')):
        with pytest.raises(BrokerContractError):
            await adapter.read_option_activity_page(wrong)
    with pytest.raises(BrokerCapabilityError) as activity:
        await adapter.read_option_activity_page(query())
    order = OptionNativeOrderQuery(**dataclass_to_payload(SCOPE), order_id='00000000-0000-4000-8000-000000000001')
    with pytest.raises(BrokerCapabilityError) as order_read:
        await adapter.read_option_order_evidence(order)
    assert activity.value.code == 'OPTION_ACTIVITY_DOWNLOAD_RETIRED'
    assert order_read.value.code == 'OPTION_ORDER_DOWNLOAD_RETIRED'
    assert adapter.index_option_activity_page(OptionRawActivityPage(query(), SOURCE, b'[]')).items == ()
