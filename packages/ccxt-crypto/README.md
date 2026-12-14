# CCXT Crypto Paper adapter

One public `ccxt_crypto` adapter serves OKX Demo Spot and USDT-linear
perpetual trading. The two asset classes share the broker credentials and
Runner profile, while retaining separate execution targets, market-data
targets, account observations, and risk policy.

`ccxt_crypto` is an independently installable Broker SDK 1.x package for the
Phase 4 OKX Demo Trading Spot integration. Version 0.1.0 is deliberately fixed
to OKX Demo and cannot be configured for Production.

## Supported scope

- Environment: `PAPER`; OKX Demo Trading only.
- Instruments: `BTC/USDT`, `ETH/USDT` Spot.
- Orders: Market, Limit GTC, and Cancel through the Broker V2 endpoints.
- Data: ticker, trades, OHLCV, orders, fills, and balances.
- Private Spot data comes from the account and order WebSocket channels.
  Balances become available after the last page of the current subscription's
  account snapshot. Order and execution reads cover events received since
  subscription. A quiet order channel gives no evidence of earlier orders.

Margin, borrowing, derivatives, transfer, withdrawal, deposits, order replace,
stop orders, scanners, market depth, provider fallback, and Production endpoints
are rejected before a vendor mutation.

## Required safety properties

- The exchange ID is fixed to `okx`.
- `set_sandbox_mode(True)` is executed immediately after exchange creation.
- Every Demo REST request requires `x-simulated-trading: 1`.
- Demo WebSockets must use `wspap.okx.com`; `ws.okx.com` is rejected.
- Spot orders always use `tdMode=cash`; Market amount is base currency through
  `tgtCcy=base_ccy`.
- An unknown create or cancel outcome keeps the original request pending for a
  provider callback. The adapter does not query order history or resend it.
- Installation does not enable public data, private reads, trading, or Market
  orders.

## Configuration

The host application translates its `BROKER_RUNNER_CCXT_CRYPTO_*` environment
variables into the package settings below. Secrets must be injected by a secret
store and must never appear in a tracked file.

| Setting | Default | Notes |
| --- | --- | --- |
| `exchange_id` | `okx` | Other values rejected |
| `sandbox` / `live` | `true` / `false` | Immutable safety boundary |
| `api_key`, `secret`, `passphrase` | empty | All required for an installed OKX Demo profile |
| `allowed_symbols` | BTC/USDT, ETH/USDT | Non-empty subset only |
| `execution_target_id` | `okx-spot-demo-paper-1` | Immutable Phase 4 identity |
| `market_data_target_id` | `okx-spot-demo-market-1` | Immutable Phase 4 identity |

## Offline verification

Tests use a fake CCXT exchange and make no network calls:

```bash
PYTHONPATH=../algo-trader/packages/broker-sdk/src \
  pytest packages/ccxt-crypto/tests -q
ruff check packages/ccxt-crypto
python -m build packages/ccxt-crypto
```

The installed profile uses its configured OKX Demo credentials and exposes the
real market, account, and order contracts without test-only feature gates.

## Rollback

Stop new entry, cancel orders with confirmed native identifiers, and retain
pending outcomes until their original callbacks arrive. Detach deployment
bindings and revoke the Demo key after outstanding exposure is resolved.
