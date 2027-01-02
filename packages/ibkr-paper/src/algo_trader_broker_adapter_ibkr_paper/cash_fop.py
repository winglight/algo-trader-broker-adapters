"""Dedicated, market-data-only CME micro cash option connection."""

import asyncio
import math
import time
from datetime import date
from ib_async import IB, Contract, Ticker

from .native_requests import connect_native_socket, register_ticker, unregister_ticker

PRODUCTS = {"MNQ": ("MN", 2), "MES": ("MS", 5)}
CLIENT_ID = 27641


def series(product, expiry):
    if expiry.weekday() > 4:
        raise ValueError("non_weekday")
    return PRODUCTS[product][0] + str((expiry.day - 1) // 7 + 1) + "ABCDE"[expiry.weekday()]


def matches(c, product, expiry):
    return (
        c.secType == "FOP"
        and c.exchange == "CME"
        and c.currency == "USD"
        and c.tradingClass == series(product, expiry)
        and c.lastTradeDateOrContractMonth == expiry.strftime("%Y%m%d")
        and c.multiplier == str(PRODUCTS[product][1])
        and c.right in ("C", "P")
        and c.conId > 0
        and 0 < c.strike < 1000000
    )


def numeric(x):
    if isinstance(x, (float, int)) and math.isfinite(x) and abs(x) < 1e20:
        return x
    return None


class CashFopFeed:
    """One private Runner socket. No positions, accounts, startup sync or order methods."""

    def __init__(self):
        self.ib = IB()
        self.rows = {}
        self.tickets = {}
        self.contracts = {}
        self.errors = []
        self.ib.errorEvent += self._error
        self._listen()

    def _error(self, req_id, code, message, *args):
        if code in (2104, 2106, 2107, 2108, 2158, 2119):
            return
        if req_id in self.tickets:
            self.rows[self.tickets[req_id]]["partial_permission" if code == 10090 else "error"] = code
        if code in (100, 326, 1100, 1101, 1102, 1300, 2103, 2110, 10197) or (
            code == 101 and req_id not in self.tickets
        ):
            self.errors.append(code)

    def _listen(self):
        wrapper = self.ib.wrapper

        def watch(name):
            original = getattr(wrapper, name)

            def capture(req_id, *args):
                if req_id in self.tickets:
                    self._tick(self.rows[self.tickets[req_id]], name, args, time.time())
                return original(req_id, *args)

            setattr(wrapper, name, capture)

        for name in ("marketDataType", "tickOptionComputation", "priceSizeTick", "tickSize", "tickString"):
            watch(name)

    @staticmethod
    def _tick(row, name, args, now):
        code = args[0]

        def put(key, value):
            row[key] = numeric(value) if numeric(value) is not None and value >= 0 else None
            row[key + "_at"] = now

        if name == "marketDataType":
            if code != 1:
                row["error"] = "not_live"
            put("feed", code)
        elif name == "tickOptionComputation" and code == 13:
            for field, value in zip(
                ("iv", "delta", "model_price", "pv_dividend", "gamma", "vega", "theta", "under_price"),
                args[2:],
                strict=True,
            ):
                row[field] = (
                    None
                    if value == (-1 if field in ("iv", "model_price", "pv_dividend", "under_price") else -2)
                    else numeric(value)
                )
            row["greeks_at"] = now
        elif name == "priceSizeTick" and code in (1, 2, 4):
            side = {1: "bid", 2: "ask", 4: "last"}[code]
            put(side, args[1])
            put(side + "_size", args[2])
        elif name == "tickSize" and code in (0, 3, 5, 8, 27, 28):
            if code in (27, 28) and row["right"] != ("C" if code == 27 else "P"):
                return
            put(
                {0: "bid_size", 3: "ask_size", 5: "last_size", 8: "volume", 27: "oi", 28: "oi"}[code], args[1]
            )
        elif name == "tickString" and code == 45 and str(args[1]).isdigit():
            row["last_trade_epoch"] = int(args[1])

    async def connect(self, socket_path):
        # SSH's private domain socket is owned by Broker Runner, never a public TCP listener.
        conn = self.ib.client.conn

        async def local_transport(host, port):
            conn.reset()
            conn.transport, _ = await asyncio.get_running_loop().create_unix_connection(
                lambda: conn, str(socket_path)
            )

        conn.connectAsync = local_transport
        await connect_native_socket(self.ib, "localhost", 0, client_id=CLIENT_ID, timeout=15)
        if self.ib.client.serverVersion() <= 0:
            raise ConnectionError("gateway_unverified")

    async def details(self, **fields):
        contract = Contract(exchange="CME", currency="USD", **fields)
        return await asyncio.wait_for(self.ib.reqContractDetailsAsync(contract), timeout=150)

    async def catalog(self, product, expiry: date, local_symbol):
        if not local_symbol.startswith(product):
            raise ValueError("future_mismatch")
        futures = await self.details(secType="FUT", localSymbol=local_symbol, symbol=product)
        if len(futures) != 1 or futures[0].contract.localSymbol != local_symbol:
            raise ValueError("future_unresolved")
        fut = futures[0].contract
        self.contracts[fut.conId] = (product, fut)
        by_id = {}
        options = await self.details(
            secType="FOP",
            symbol=product,
            tradingClass=series(product, expiry),
            lastTradeDateOrContractMonth=expiry.strftime("%Y%m%d"),
            multiplier=str(PRODUCTS[product][1]),
        )
        for detail in options:
            c = detail.contract
            if (
                matches(c, product, expiry)
                and c.symbol == product
                and detail.underConId == fut.conId
                and detail.underSecType == "FUT"
            ):
                self.contracts[c.conId] = (product, c)
                by_id[c.conId] = dict(
                    con_id=c.conId,
                    product=product,
                    expiry=expiry.isoformat(),
                    series=c.tradingClass,
                    strike=c.strike,
                    right=c.right,
                    under_id=detail.underConId,
                    symbol=c.symbol,
                    multiplier=c.multiplier,
                )
        return dict(
            future=fut.conId,
            local_symbol=fut.localSymbol,
            product=product,
            series=series(product, expiry),
            options=list(by_id.values()),
        )

    async def start(self, ids):
        if not set(ids) <= self.contracts.keys() or len(set(ids) | self.rows.keys()) > 46:
            raise ValueError("unknown_or_excess_contract")
        for cid in ids:
            if cid in self.rows:
                continue
            if any(r.get("error") for r in self.rows.values()):
                break
            if self.errors or not self.ib.client.isReady():
                raise ConnectionError("feed_unavailable")
            product, c = self.contracts[cid]
            rid = self.ib.client.getReqId()
            register_ticker(self.ib.wrapper, rid, Ticker(contract=c, defaults=self.ib.wrapper.defaults), c)
            self.tickets[rid] = cid
            self.rows[cid] = dict(
                product=product,
                con_id=cid,
                local_symbol=c.localSymbol,
                series=c.tradingClass,
                right=c.right,
                strike=c.strike,
                expiry=c.lastTradeDateOrContractMonth,
                feed=None,
                bid=None,
                ask=None,
                last=None,
                volume=None,
                oi=None,
                iv=None,
                delta=None,
                gamma=None,
                vega=None,
                theta=None,
            )
            self.ib.client.reqMktData(rid, c, "100,101" if c.secType == "FOP" else "", False, False, [])
            await asyncio.sleep(0.25)

    async def release(self, ids):
        for rid, cid in list(self.tickets.items()):
            if cid in ids:
                if self.ib.client.isReady():
                    self.ib.client.cancelMktData(rid)
                unregister_ticker(self.ib.wrapper, rid)
                del self.rows[cid], self.tickets[rid]
                await asyncio.sleep(0.08)

    def observe(self):
        if not self.ib.client.isReady() or self.errors:
            raise ConnectionError("feed_" + str(self.errors[:3]))
        return {cid: dict(row) for cid, row in self.rows.items()}

    def close(self):
        self.ib.client.disconnect()
