"""Explicit Flex lifecycle rows and their broker-linked stock delivery."""

from collections import Counter
from dataclasses import replace
from datetime import date
import re
from decimal import Decimal, InvalidOperation, localcontext
from hashlib import sha256

from algo_trader_broker_sdk import BrokerContractError
from algo_trader_broker_sdk.options import ActivityQuery, OptionActivityPage, OptionLifecycleEvent, QualificationResult, check

from .flex import xml
from .options_account_native import raw_bytes
from .options_reads import now_wire

PARSER = "ib-flex-eae-v1"
KINDS = {"Assignment": "ASSIGNMENT", "Exercise": "EXERCISE", "Expiration": "EXPIRATION"}


def day(value):
    check(type(value) is str, "Missing Flex date")
    if len(value) == 8 and value.isdecimal():
        value = value[:4] + "-" + value[4:6] + "-" + value[6:]
    check(date.fromisoformat(value).isoformat() == value, "Invalid Flex date")
    return value


def number(value):
    check(type(value) is str and 0 < len(value) <= 64, "Missing Flex numeric field")
    result = Decimal(value)
    check(result.is_finite() and abs(result) < Decimal("1e20") and result.as_tuple().exponent >= -12,
          "Invalid Flex numeric field")
    return result


def whole(value):
    result = number(value)
    check(result == result.to_integral_value(), "Flex lifecycle quantity must be whole")
    return int(result)


def amount(value):
    if value == 0:
        return "0"
    wire = format(value, "f")
    return wire.rstrip("0").rstrip(".") if "." in wire else wire


def document(raw, account, accounts):
    root = xml(raw)
    check(root.tag == "FlexQueryResponse" and root.get("type") == "AF", "An Activity Flex statement is required")
    containers = root.findall("FlexStatements")
    check(len(containers) == 1, "Missing FlexStatements section")
    statements = list(containers[0])
    check(str(len(statements)) == containers[0].get("count") and
          all(item.tag == "FlexStatement" and item.get("accountId") in accounts for item in statements),
          "Flex statement account or count differs from configuration")
    matches = [item for item in statements if item.get("accountId") == account]
    check(len(matches) == 1, "Flex account must have exactly one statement")
    statement = matches[0]
    start, end = day(statement.get("fromDate")), day(statement.get("toDate"))
    check(start <= end and bool(statement.get("whenGenerated")), "Invalid Flex statement coverage")
    sections = [item for item in statement if item.tag == "OptionEAE"]
    check(len(sections) == 1 and not sections[0].attrib and
          all(item.tag == "OptionEAE" and not len(item) for item in sections[0]), "Missing or invalid OptionEAE section")
    rows = [dict(item.attrib) for item in sections[0]]
    check(len(rows) <= 10000 and all(item.get("accountId") == account for item in rows), "Flex lifecycle row count or account is invalid")
    # A selected empty section is different from an omitted report section.
    required = {"Trades", "OpenPositions", "CashTransactions"}
    missing = required - {item.tag for item in statement}
    metadata = {**statement.attrib, "_query_name": root.get("queryName"), "_from_date": start, "_to_date": end}
    return metadata, start, end, rows, missing


async def parse(raw, *, account, accounts, resolve_contract, retain, observed=None, statement_store=None):
    file_ref = await retain(raw)
    check(file_ref == sha256(raw).hexdigest(), "Flex archive changed original statement")
    observed = observed or now_wire()
    try:
        metadata, start, end, rows, missing = document(raw, account, accounts)
    except (BrokerContractError, ValueError, KeyError, TypeError):
        return OptionActivityPage((), None, False, observed, ("LIFECYCLE_SOURCE_INCOMPLETE:" + file_ref,))
    unresolved = ["LIFECYCLE_SOURCE_INCOMPLETE:" + name for name in sorted(missing)]
    # Every original row remains addressable by file hash + ordinal. Requiring
    # a unique native trade ID prevents ambiguous linkage and double booking.
    ids = [row.get("tradeID") for row in rows]
    duplicate = {value for value, count in Counter(ids).items() if count > 1}
    deliveries, related = {}, {}
    for i, item in enumerate(rows):
        if item.get("assetCategory") == "STK":
            deliveries.setdefault(item.get("tradeID"), []).append(i)
            if item.get("relatedTradeID"):
                related.setdefault(item["relatedTradeID"], []).append(i)
    events, consumed, lifecycle_trade_ids = [], set(), set()
    trade_sections = next(item for item in xml(raw).find("FlexStatements") if item.get("accountId") == account).findall("Trades")
    for index, row in enumerate(rows):
        if row.get("assetCategory") == "STK":
            continue
        try:
            identity = row["tradeID"]
            check(identity and len(identity) <= 128 and identity not in duplicate, "Ambiguous Flex trade ID")
            kind = KINDS[row["transactionType"]]
            effective = day(row["date"])
            check(start <= effective <= end and row["assetCategory"] == "OPT" and row["currency"] == "USD",
                  "Flex option event is outside report coverage")
            check(row["conid"].isdecimal() and int(row["conid"]) > 0 and
                  row["underlyingConid"].isdecimal() and int(row["underlyingConid"]) > 0, "Invalid Flex native contract IDs")
            # The locked EAE layout reports signed position changes. Do not
            # take abs(quantity) or infer direction from the display symbol.
            delta = whole(row["quantity"])
            check(delta != 0 and (kind != "ASSIGNMENT" or delta > 0) and (kind != "EXERCISE" or delta < 0),
                  "Flex option position change has an invalid direction")
            check(number(row["tradePrice"]) == number(row["proceeds"]) == 0,
                  "Unexpected option lifecycle premium")
            number(row["commisionsAndTax"])
            underlying, expiry, right, strike = row["underlyingSymbol"], day(row["expiry"]), row["putCall"], number(row["strike"])
            strike_code = strike * 1000
            check(bool(re.fullmatch(r"[A-Z][A-Z0-9.]{0,5}", underlying)) and right in {"C", "P"} and strike_code == int(strike_code)
                  and 0 < strike_code < 100000000 and whole(row["multiplier"]) == 100, "Nonstandard Flex option contract")
            symbol = f"{underlying:<6}{expiry.replace('-', '')[2:]}{right}{int(strike_code):08d}"
            resolved = await resolve_contract(row["conid"], symbol)
            check(type(resolved) is QualificationResult and resolved.status == "EXACT" and resolved.contract is not None
                  and resolved.binding is not None, "Flex lifecycle needs retained exact qualification")
            contract, binding = resolved.contract, resolved.binding
            key = contract.key
            check(binding.broker_contract_id == row["conid"] and binding.local_symbol == symbol
                  and row["symbol"].replace(" ", "") == symbol.replace(" ", "")
                  and (key.underlying, key.expiry, key.right, Decimal(key.strike), key.multiplier, key.currency) ==
                  (underlying, expiry, right, strike, 100, "USD"), "Flex contract differs from exact qualification")
            check(kind != "EXPIRATION" or effective == expiry, "Expiration date differs from contract")
            shares, cash, delivery_index = 0, Decimal(0), None
            if kind != "EXPIRATION":
                linked = set(related.get(identity, ()))
                if row.get("relatedTradeID"):
                    linked.update(deliveries.get(row["relatedTradeID"], ()))
                check(len(linked) == 1, "An explicit unique Flex delivery link is required")
                delivery_index = next(iter(linked))
                delivery = rows[delivery_index]
                check(delivery_index not in consumed and delivery["tradeID"] not in duplicate and
                      delivery.get("relatedTradeID", identity) == identity and
                      row.get("relatedTradeID", delivery["tradeID"]) == delivery["tradeID"] and
                      delivery["accountId"] == account and delivery["currency"] == "USD" and
                      delivery["conid"] == row["underlyingConid"] and delivery["symbol"] == underlying and
                      day(delivery["date"]) == effective, "Flex delivery identity differs")
                shares, cash = whole(delivery["quantity"]), number(delivery["proceeds"])
                check(delivery["transactionType"] == ("Buy" if shares > 0 else "Sell") and
                      shares == -delta * 100 * (1 if right == "C" else -1) and number(delivery["tradePrice"]) == strike,
                      "Flex delivery direction, quantity or price differs")
                with localcontext() as context:
                    context.prec = 100
                    check(cash == -Decimal(shares) * strike, "Flex delivery proceeds differ from strike economics")
                number(delivery["commisionsAndTax"])
            proof = raw_bytes(dict(source="IB_FLEX_EAE", parser=PARSER, account=account, option_row=row,
                delivery_row=None if delivery_index is None else rows[delivery_index]))
            raw_ref = await retain(proof)
            check(raw_ref == sha256(proof).hexdigest(), "Flex archive changed row proof")
            # Repeated rows in a rolling report keep their first-class raw
            # identity. A separate manifest links every observation to its file.
            manifest = raw_bytes(dict(parser=PARSER, file_ref=file_ref, statement=metadata, raw_ref=raw_ref,
                option_row_index=index, delivery_row_index=delivery_index))
            check(await retain(manifest) == sha256(manifest).hexdigest(), "Flex archive changed statement manifest")
            event_id = "IB_FLEX:" + sha256((account + ":" + identity).encode()).hexdigest()
            event = OptionLifecycleEvent(event_id, kind, contract.canonical_id,
                delta, underlying, shares, amount(cash), "USD", None, observed, "IB_FLEX_EAE", 1, None, raw_ref,
                effective_date=effective)
            from .options_flex_lifecycle import reverse
            event, reversed_ids = await reverse(raw, account, event, row,
                None if delivery_index is None else rows[delivery_index], retain, statement_store, trade_sections)
            events.append(event)
            lifecycle_trade_ids.update(reversed_ids)
            if delivery_index is not None:
                consumed.add(delivery_index)
        except (BrokerContractError, KeyError, ValueError, TypeError, InvalidOperation):
            unresolved.append(file_ref + ":" + str(index))
    unresolved.extend(file_ref + ":" + str(i) for i, row in enumerate(rows)
        if row.get("assetCategory") == "STK" and i not in consumed)
    page = OptionActivityPage(tuple(events), None, not unresolved, observed, tuple(unresolved))
    if statement_store is not None:
        from .options_flex_trades import cancellations, commissions
        try:
            proofs, trade_unresolved = cancellations(raw, account, lifecycle_trade_ids)
            fees, fee_unresolved = commissions(raw, account, lifecycle_trade_ids)
        except (BrokerContractError, ValueError, KeyError, TypeError):
            proofs, fees, fee_unresolved, trade_unresolved = (), (), (), ("FLEX_TRADES_INVALID:" + file_ref,)
        trade_unresolved += fee_unresolved
        if fees and day(metadata["whenGenerated"].split(";")[0].split("T")[0]) <= metadata["_to_date"]:
            trade_unresolved += ("FLEX_FEE_STATEMENT_NOT_CLOSED:" + file_ref,)
            fees = ()
        if trade_unresolved:
            page = replace(page, complete=False,
                unresolved_refs=tuple(sorted(set(page.unresolved_refs + trade_unresolved))))
        trade_unresolved = ()
        # Retain every financial work item before the statement can advance
        # coverage. A crash here leaves raw evidence/work pending, never a
        # completed day whose cancellation or fee has not been published.
        if proofs:
            trade_unresolved += tuple(await statement_store.trade_cancellations(raw, proofs))
        if fees:
            trade_unresolved += tuple(await statement_store.trade_fees(raw, metadata, fees))
        result = await statement_store.record(raw, metadata, page)
        if trade_unresolved:
            return replace(result, complete=False,
                unresolved_refs=tuple(sorted(set(result.unresolved_refs + trade_unresolved))))
        return result
    return page


async def read(adapter, request, *, state_store=None):
    check(type(request) is ActivityQuery, "Lifecycle history requires a scoped query")

    async def operation(ib, bound):
        page = None if state_store is None else await state_store.page(request.cursor, request.limit)
        if page is not None:
            return page
        check(request.cursor is None, "Lifecycle cursor has no retained report")
        return OptionActivityPage((), None, False, now_wire(), ("IB_LIFECYCLE_CALLBACK_UNAVAILABLE",))

    return await adapter._option_read(request, operation)


async def import_statement(adapter, scope, raw, *, retain_evidence, resolve_contract, state_store):
    check(retain_evidence is not None and resolve_contract is not None and state_store is not None,
          "Flex import requires durable evidence, qualifications and statement storage")
    async def operation(ib, bound):
        accounts = adapter._flex_archive_accounts or frozenset({bound.native_account_ref})
        check(bound.native_account_ref in accounts, "Flex account is outside the configured allowlist")
        # Invalid XML is retained for audit but never becomes a financial event.
        check(await retain_evidence(raw) == sha256(raw).hexdigest(), "Flex archive changed source file")
        try:
            document(raw, bound.native_account_ref, accounts)
        except (ValueError, KeyError, TypeError):
            raise BrokerContractError("Invalid Flex statement metadata") from None
        return await parse(raw, account=bound.native_account_ref, accounts=accounts,
            resolve_contract=resolve_contract, retain=retain_evidence, statement_store=state_store)
    return await adapter._option_read(scope, operation)
