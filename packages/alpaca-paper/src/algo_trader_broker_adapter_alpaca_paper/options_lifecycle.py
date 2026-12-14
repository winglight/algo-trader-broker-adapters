"""Exact option NTAs and their independently reported underlying delivery."""

from datetime import date
from decimal import Decimal, localcontext
import json

from algo_trader_broker_sdk.options import OptionLifecycleEvent, check

from .options_reads import signed_decimal, whole
from .raw_stream import decode_native, _constant, _object

KINDS = {"OPEXC": "EXERCISE", "OPASN": "ASSIGNMENT", "OPEXP": "EXPIRATION"}


def records(raw):
    data = decode_native(raw)
    check(type(data) is list and len(data) <= 100 and all(type(row) is dict for row in data), "Invalid lifecycle page")
    text = raw.decode("utf-8")
    decoder = json.JSONDecoder(parse_float=Decimal, parse_constant=_constant, object_pairs_hook=_object)
    pos, result = text.index("[") + 1, []
    for expected in data:
        while text[pos] in " \t\r\n,": pos += 1
        item, end = decoder.raw_decode(text, pos)
        check(item == expected, "Lifecycle raw span changed")
        result.append((item, text[pos:end].encode("utf-8")))
        pos = end
    check(len({(row["activity_type"], row["id"]) for row, _ in result}) == len(result), "Repeated lifecycle record")
    return result


def event(parent, delivery, contract, *, observed, raw_ref):
    kind = KINDS[parent["activity_type"]]
    day = parent["date"]
    check(date.fromisoformat(day).isoformat() == day and parent["status"] in {"executed", "correct", "canceled"},
          "Lifecycle date or status is unresolved")
    qty = Decimal(signed_decimal(parent["qty"]))
    delta = whole(qty.copy_abs()) * (-1 if qty < 0 else 1)
    check(delta != 0 and signed_decimal(parent["net_amount"]) == "0", "Unrecognized option lifecycle quantity or cash")
    check((kind != "EXERCISE" or delta < 0) and (kind != "ASSIGNMENT" or delta > 0), "Lifecycle direction changed")
    shares, cash = 0, "0"
    if kind != "EXPIRATION":
        check(delivery is not None and delivery["activity_type"] == "OPTRD"
              and (delivery["id"], delivery["date"], delivery["symbol"], delivery["status"]) ==
              (parent["id"], day, contract.key.underlying, parent["status"]), "Matching native delivery is required")
        quantity = Decimal(signed_decimal(delivery["qty"]))
        shares = whole(quantity.copy_abs()) * (-1 if quantity < 0 else 1)
        check(shares == -delta * contract.key.multiplier * (1 if contract.key.right == "C" else -1), "Delivery quantity differs from contract")
        cash = signed_decimal(delivery["net_amount"])
        with localcontext() as context:
            context.prec = 100
            check(Decimal(cash) == -Decimal(shares) * Decimal(contract.key.strike), "Delivery cash differs from strike economics")
    return OptionLifecycleEvent(kind + ":" + parent["id"], kind, contract.canonical_id, delta,
        contract.key.underlying, shares, cash, contract.key.currency, None, observed,
        "ALPACA_OPTION_NTA", 1, None, raw_ref, effective_date=day)
