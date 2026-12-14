"""Native USD account fees; no invented per-fill allocation or zero fee."""

from decimal import Decimal, InvalidOperation
from hashlib import sha256

from algo_trader_broker_sdk import BrokerContractError
from algo_trader_broker_sdk.options import check
from algo_trader_broker_sdk.options_account import NativeAccountFee

from .options_codec import _time, _uuid
from .options_lifecycle import records
from .options_reads import signed_decimal


def parse_retained_fees(raw):
    """Verify a historical fee page supplied by the caller without opening a connection."""
    rows = records(raw)
    check(all(item['activity_type'] == 'FEE' for item, _ in rows), 'Retained fee page contains another activity')
    fees, reasons = [], {'FEE_SOURCE_RECONCILIATION_REQUIRED'}
    if len(rows) == 100:
        reasons.add('FEE_PAGE_INCOMPLETE')
    for item, original in rows:
        try:
            check(item.get('currency', 'USD') == 'USD' and item.get('status', 'executed') == 'executed',
                  'Unsupported fee currency or state')
            effective = _time(item['transaction_time']) if item.get('transaction_time') is not None else None
            day = item['date'] if effective is None else None
            execution = _uuid(item['execution_id']) if item.get('execution_id') is not None else None
            cash = signed_decimal(Decimal(signed_decimal(item['net_amount'])).copy_negate())
            fees.append(NativeAccountFee('ALPACA_ACCOUNT_FEE', item['id'], item.get('activity_sub_type'), cash,
                'USD', effective, day, execution, sha256(original).hexdigest()))
        except (BrokerContractError, KeyError, ValueError, TypeError, InvalidOperation):
            reasons.add('FEE_RECORDS_UNRESOLVED')
    return tuple(fees), tuple(sorted(reasons))
