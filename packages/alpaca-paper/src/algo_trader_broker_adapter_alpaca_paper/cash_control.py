"""A guarded cash cancellation using an already retained callback."""

import json

from algo_trader_broker_sdk import SubmissionGate
from algo_trader_broker_sdk.cash_control import CashOrderEvidence, CashOrderQuery
from algo_trader_broker_sdk.options import check

from .stock_callbacks import TERMINAL, WORKING


async def cancel_from_callback(adapter, request, gate, evidence):
    check(type(request) is CashOrderQuery and type(gate) is SubmissionGate and gate.retain_native is not None
          and type(evidence) is CashOrderEvidence and evidence.state.query == request
          and evidence.state.status == 'WORKING', 'Cash cancellation needs a matching working callback.')
    bound, _, _ = await adapter._option_bound(request)
    native = json.loads(evidence.raw_payload)['message']
    check(native['account'] == bound.native_account_ref and native['cash_order']['id'] == evidence.state.broker_order_id,
          'Cash callback belongs to another account or order.')
    observed = adapter._stock_callbacks.orders.get(evidence.state.broker_order_id)
    if observed is not None:
        if observed[0] in TERMINAL:
            return 'ALREADY_TERMINAL'
        check(observed[0] in WORKING, 'Latest callback has a pending order transition.')
    prepared = json.dumps(dict(source='ALPACA_CASH_CANCEL_CALLBACK', method='DELETE',
        order_id=evidence.state.broker_order_id, client_order_id=request.client_order_id,
        observation_hash=evidence.state.raw_hash), sort_keys=True, separators=(',', ':')).encode()
    return await adapter._backend.cancel_order_raw(evidence.state.broker_order_id,
        submission_gate=gate, native_preparation=prepared)
