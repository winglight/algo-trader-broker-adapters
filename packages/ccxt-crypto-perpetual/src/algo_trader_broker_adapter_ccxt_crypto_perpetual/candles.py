"""Retain the OKX confirmation field through CCXT's OHLCV transport."""

from algo_trader_broker_sdk import BrokerConnectionError


class ConfirmedCandles:
    def parse_ohlcv(self, raw, market=None):
        if len(raw) < 9 or raw[8] not in {"0", "1"}:
            raise BrokerConnectionError("OKX candle is missing its native confirmation state")
        return [*super().parse_ohlcv(raw, market), raw[8] == "1"]


def use_utc_candle_channels(exchange) -> None:
    # REST CCXT appends the UTC suffix itself. Only override the WS mapping.
    exchange.timeframes = {**exchange.timeframes, "6h": "6Hutc", "12h": "12Hutc"}
