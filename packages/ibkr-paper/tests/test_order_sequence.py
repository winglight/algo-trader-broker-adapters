import asyncio
from types import SimpleNamespace

import pytest
from algo_trader_broker_adapter_ibkr_paper.order_sequence import reserve_order_turn, wait_for_order_turn
from algo_trader_broker_adapter_ibkr_paper.options_orders import acknowledgement
from algo_trader_broker_sdk import BrokerContractError


@pytest.mark.asyncio
async def test_preview_and_other_orders_cannot_overtake_persisting_order():
    connection = SimpleNamespace()
    sent = []

    async def preview():
        await wait_for_order_turn(connection)
        sent.append('preview')

    async with reserve_order_turn(connection) as release:
        task = asyncio.create_task(preview())
        await asyncio.sleep(0)
        await wait_for_order_turn(SimpleNamespace())  # independent socket
        assert not sent
        sent.append('submitted')
        release()
        # Waiting on a broker receipt must not block other senders.
        await asyncio.wait_for(task, 1)
        assert sent == ['submitted', 'preview']


@pytest.mark.asyncio
async def test_cancelled_preparation_releases_order_turn():
    connection = SimpleNamespace()
    with pytest.raises(asyncio.CancelledError):
        async with reserve_order_turn(connection):
            raise asyncio.CancelledError
    await asyncio.wait_for(wait_for_order_turn(connection), 1)


def test_duplicate_order_id_cannot_link_to_another_order():
    request = SimpleNamespace(command_id='fixture', client_order_id='fixture-order', groups=1, legs=())
    prepared = SimpleNamespace(orderId=11)
    error = dict(kind='error', code=103, order_id=11)
    for records in ([dict(error, order_id=12)], [error, dict(kind='openOrder', order_id=11)]):
        with pytest.raises(BrokerContractError, match='duplicate order ID conflicts'):
            acknowledgement(request, prepared, records)
