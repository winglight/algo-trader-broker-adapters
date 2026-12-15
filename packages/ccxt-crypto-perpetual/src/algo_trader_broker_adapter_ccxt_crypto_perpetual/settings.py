"""Validated settings for an OKX linear swap connection."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from algo_trader_broker_sdk import BrokerContractError
from .connection_mode import okx_target_ids
from .quantizer import NATIVE_SWAPS

_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off"}
_ALLOWED_SYMBOLS = ("BTC/USDT:USDT", "ETH/USDT:USDT")


def _bool(settings: Mapping[str, Any], key: str, default: bool) -> bool:
    raw = settings.get(key)
    if raw is None:
        return default
    if isinstance(raw, bool):
        return raw
    token = str(raw).strip().lower()
    if token in _TRUE:
        return True
    if token in _FALSE:
        return False
    raise BrokerContractError(f"{key} must be an explicit boolean")


def _int(settings: Mapping[str, Any], key: str, default: int, minimum: int, maximum: int) -> int:
    try:
        value = int(str(settings.get(key, default)).strip())
    except (TypeError, ValueError) as exc:
        raise BrokerContractError(f"{key} must be an integer") from exc
    if not minimum <= value <= maximum:
        raise BrokerContractError(
            f"{key} is outside the supported range",
            details={"minimum": minimum, "maximum": maximum},
        )
    return value


@dataclass(frozen=True, slots=True)
class CCXTCryptoPerpetualSettings:
    api_key: str
    sandbox: bool
    secret: str
    passphrase: str
    allowed_symbols: tuple[str, ...]
    execution_target_id: str
    market_data_target_id: str
    account_id: str
    fixed_leverage: int
    request_timeout_ms: int
    reconcile_interval_seconds: int
    full_reconcile_interval_seconds: int
    clock_skew_block_ms: int

    @classmethod
    def from_mapping(cls, settings: Mapping[str, Any]) -> "CCXTCryptoPerpetualSettings":
        if str(settings.get("exchange_id") or "okx").strip().lower() != "okx":
            raise BrokerContractError("The perpetual context supports only OKX")
        sandbox = _bool(settings, "sandbox", True)
        live = _bool(settings, "live", False)
        if sandbox == live:
            raise BrokerContractError("OKX requires sandbox=true for Demo or live=true for production")
        if str(settings.get("position_mode") or "ONE_WAY").strip().upper() != "ONE_WAY":
            raise BrokerContractError("position_mode must remain ONE_WAY")
        if str(settings.get("margin_mode") or "ISOLATED").strip().upper() != "ISOLATED":
            raise BrokerContractError("margin_mode must remain ISOLATED")
        leverage = _int(settings, "fixed_leverage", 2, 1, 125 if live else 2)
        if sandbox and leverage != 2:
            raise BrokerContractError("The existing OKX Demo profile uses fixed 2x leverage")

        raw_symbols = settings.get("allowed_symbols", _ALLOWED_SYMBOLS)
        if isinstance(raw_symbols, str):
            symbols = tuple(item.strip().upper() for item in raw_symbols.split(",") if item.strip())
        else:
            symbols = tuple(str(item).strip().upper() for item in raw_symbols if str(item).strip())
        if not symbols or set(symbols) - set(NATIVE_SWAPS):
            raise BrokerContractError(
                "allowed_symbols must contain supported OKX linear swap products"
            )

        api_key = str(settings.get("api_key") or "").strip()
        secret = str(settings.get("secret") or "").strip()
        passphrase = str(settings.get("passphrase") or "").strip()
        if not all((api_key, secret, passphrase)):
            raise BrokerContractError("OKX credentials are required")

        execution, market_data = okx_target_ids("perpetual", sandbox=sandbox, api_key=api_key)
        execution_target_id = str(
            settings.get("execution_target_id") or execution
        ).strip()
        market_data_target_id = str(
            settings.get("market_data_target_id") or market_data
        ).strip()
        if execution_target_id != execution:
            raise BrokerContractError("execution_target_id does not match Phase 5 design")
        if market_data_target_id != market_data:
            raise BrokerContractError("market_data_target_id does not match Phase 5 design")
        if execution_target_id == market_data_target_id:
            raise BrokerContractError("execution and market-data targets must be distinct")

        return cls(
            api_key=api_key,
            sandbox=sandbox,
            secret=secret,
            passphrase=passphrase,
            allowed_symbols=symbols,
            execution_target_id=execution_target_id,
            market_data_target_id=market_data_target_id,
            account_id=str(settings.get("account_id") or (execution if live else "okx-demo-perpetual")).strip(),
            fixed_leverage=leverage,
            request_timeout_ms=_int(settings, "request_timeout_ms", 30000, 5000, 60000),
            reconcile_interval_seconds=_int(
                settings, "reconcile_interval_seconds", 60, 15, 3600
            ),
            full_reconcile_interval_seconds=_int(
                settings, "full_reconcile_interval_seconds", 900, 60, 86400
            ),
            clock_skew_block_ms=_int(settings, "clock_skew_block_ms", 1000, 250, 5000),
        )

    def redacted(self) -> dict[str, Any]:
        fingerprint = hashlib.sha256(
            f"{self.api_key}\0{self.secret}\0{self.passphrase}".encode()
        ).hexdigest()[:12]
        return {
            "exchange_id": "okx",
            "sandbox": self.sandbox,
            "live": not self.sandbox,
            "credentials_configured": True,
            "credential_fingerprint": fingerprint,
            "allowed_symbols": list(self.allowed_symbols),
            "execution_target_id": self.execution_target_id,
            "market_data_target_id": self.market_data_target_id,
            "position_mode": "ONE_WAY",
            "margin_mode": "ISOLATED",
            "fixed_leverage": self.fixed_leverage,
        }
