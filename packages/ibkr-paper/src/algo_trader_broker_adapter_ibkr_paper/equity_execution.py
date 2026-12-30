"""Read-only on the existing session. Never place an order, including a what-if."""

import asyncio
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json

from algo_trader_broker_sdk.equity_execution import EquityExecutionEvidence, OpeningContract
from ib_async import Stock

from .research_history import contracts

# Both IB opening orders require the dedicated opening time in force.
OPENING_TRANSPORT = {"MOO": ("MKT", "OPG"), "LOO": ("LMT", "OPG")}


async def _contract(ib, symbol, timeout):
    # Only contract identity and order-type metadata; no account or market prices.
    try:
        rows = await contracts(ib, Stock(symbol, "SMART", "USD"), timeout)
        if len(rows) != 1:
            return None
        seen = datetime.now(timezone.utc)
        row = rows[0]
        c = row.contract
        if (c.symbol, c.secType, c.currency, c.exchange) != (symbol, "STK", "USD", "SMART"):
            return None
        if type(c.conId) is not int or c.conId <= 0 or not row.orderTypes:
            return None
        flags = {item.strip() for item in row.orderTypes.split(",") if item.strip()}
        source = [c.symbol, c.secType, c.currency, c.exchange, c.conId, row.orderTypes]
        return OpeningContract(
            symbol,
            tuple(sorted(flags & {"MOO", "LOO", "OPG", "MKT", "LMT"})),
            sha256(json.dumps(source, separators=(",", ":")).encode()).hexdigest(),
            seen,
            seen + timedelta(seconds=30),
        )
    except Exception:
        # A failed or ambiguous contract read must never obscure the other symbols.
        return None


async def read(adapter, *, account, symbols):
    """TWS does not provide either proceeds permission in AccountSummary or
    ContractDetails. Do not manufacture one from account type or available funds.
    """
    if adapter._configured_account and adapter._configured_account != account:
        return None

    async def on_session(ib):
        if list(ib.managedAccounts()) != [account]:
            return None
        rows = await asyncio.gather(
            *(_contract(ib, s, min(3, adapter._qualification_timeout)) for s in symbols)
        )
        if list(ib.managedAccounts()) != [account]:
            return None
        return EquityExecutionEvidence(
            account, contracts=tuple(row for row in rows if row is not None)
        )

    # Read only; this checks socket identity and connection epoch on return.
    return await adapter._client._read_connected_session(on_session)
