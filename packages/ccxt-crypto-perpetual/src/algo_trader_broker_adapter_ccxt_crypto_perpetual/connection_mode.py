"""OKX endpoint and header checks shared by the spot and swap transports."""

from hashlib import sha256
from urllib.parse import urlparse

from algo_trader_broker_sdk import BrokerContractError


def okx_target_ids(product: str, *, sandbox: bool, api_key: str) -> tuple[str, str]:
    if sandbox:
        return f"okx-{product}-demo-paper-1", f"okx-{product}-demo-market-1"
    identity = sha256(api_key.encode()).hexdigest()[:16]
    return f"okx-{product}-live-{identity}", f"okx-{product}-live-market-{identity}"


def configure_okx_connection(exchange, *, sandbox: bool, websocket: bool) -> None:
    if sandbox:
        exchange.set_sandbox_mode(True)
    verify_okx_connection(exchange, sandbox=sandbox, websocket=websocket)


def verify_okx_connection(exchange, *, sandbox: bool, websocket: bool) -> None:
    if bool(exchange.options.get("sandboxMode")) != sandbox:
        raise BrokerContractError("OKX connection mode differs from the configured mode")
    simulated = [
        str(value) for key, value in exchange.headers.items()
        if str(key).lower() == "x-simulated-trading"
    ]
    if simulated != (["1"] if sandbox else []):
        raise BrokerContractError("OKX simulated trading header differs from the configured mode")
    if not websocket:
        url = urlparse(exchange.urls.get("api", {}).get("rest", "").replace("{hostname}", exchange.hostname))
        if url.scheme != "https" or url.hostname not in {"www.okx.com", "openapi.okx.com"} or url.port not in {None, 443}:
            raise BrokerContractError("CCXT OKX REST host is outside the approved allowlist")
    else:
        expected = "wspap.okx.com" if sandbox else "ws.okx.com"
        url = urlparse(exchange.urls.get("test" if sandbox else "api", {}).get("ws", ""))
        if url.scheme != "wss" or url.hostname != expected or url.port not in {None, 443, 8443}:
            raise BrokerContractError(f"OKX WebSocket host must be {expected}")
