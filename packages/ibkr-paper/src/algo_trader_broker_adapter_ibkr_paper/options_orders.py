"""Exact OPT/BAG preparation and one guarded IB submission, never replayed."""

import asyncio
from copy import deepcopy
from collections import Counter
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal, localcontext
import json
import logging
from time import perf_counter
from types import SimpleNamespace

from algo_trader_broker_sdk import BrokerCapabilityError, BrokerContractError, BrokerOrderError, SubmissionGate, dataclass_to_payload
from algo_trader_broker_sdk.options import (
    ActivityQuery, ExerciseInstruction, OptionReplaceRequest,
    OptionExecutionRequest, OptionLegOrderState, OptionOrderState, OptionScope, OptionVerifiedAccount,
    check, option_from_payload, timestamp,
)
from algo_trader_broker_sdk.options_capabilities import OptionShapeCapability
from algo_trader_broker_sdk.options_events import OptionNativeInterpretation, OptionNativeLeg, OptionRawEvent
from algo_trader_broker_sdk.submission_gate import order_fingerprint

from .options_account_native import observe_callbacks, raw_bytes, raw_value
from .options_reads import contract_from_details, now_wire
from .order_sequence import reserve_order_turn, track_order_ids

log = logging.getLogger(__name__)


def build_order(request, contracts, account, client_id, order_id, shape, *, preview=False):
    from ib_async import ComboLeg, Contract, Order
    from .settings import native_account_is_exact
    check(type(request) is OptionExecutionRequest and request.environment in {"paper", "live"}
          and native_account_is_exact(account)
          and request.max_slippage == "0", "IB needs an exact authorized same-environment limit request")
    check(len(contracts) == len(request.legs), "IB contract vector differs from order legs")
    if not preview:
        check(type(shape) is OptionShapeCapability and shape.route == "NATIVE"
              and shape.capability.status in {"IMPLEMENTED", "FIXTURE_VERIFIED", "PAPER_CERTIFIED", "LIVE_CERTIFIED"}
              and shape.net_tick is not None, "IB requires the Runner-selected supported execution shape")
        check(len(contracts) <= shape.max_legs and all(leg.ratio <= shape.max_ratio for leg in request.legs),
              "IB shape quantity limits exceeded")
    check(request.groups <= 2**53 - 1 and all(request.groups * leg.ratio <= 2**53 - 1 for leg in request.legs),
          "IB order quantity loses integer precision")
    price = Decimal(request.signed_limit)
    if not preview:
        with localcontext() as context:
            context.prec = 80
            check(price % Decimal(shape.net_tick) == 0, "IB net price is off its certified route tick")
        check(price != 0 or shape.zero_net_price, "IB route has no zero-price certification")
    check(type(order_id) is int and order_id > 0 and type(client_id) is int and client_id >= 0,
          "IB native order/client ID must come from the current client")
    check(len({c.symbol for c in contracts}) == 1 and all(c.secType == "OPT" and c.currency == "USD" for c in contracts),
          "IB option legs must belong to one standard USD underlying")
    for leg, contract in zip(request.legs, contracts):
        check(leg.binding.adapter_id == "ibkr_paper" and leg.binding.broker_contract_id == str(contract.conId)
              and leg.binding.local_symbol == contract.localSymbol and leg.binding.exchange == "SMART",
              "IB native contract differs from exact qualification")
    combo = len(contracts) > 1
    if combo:
        check(preview or shape.native_combo, "IB route has no native combo certification")
        contract = Contract(secType="BAG", symbol=contracts[0].symbol, currency="USD", exchange="SMART",
            comboLegs=[ComboLeg(conId=c.conId, ratio=leg.ratio, action=leg.side, exchange="SMART", openClose=0)
                       for c, leg in zip(contracts, request.legs)])
        action = "BUY"
    else:
        contract, action = deepcopy(contracts[0]), request.legs[0].side
        price = price.copy_abs()
    native_price = float(price)
    check(Decimal(str(native_price)) == price, "IB native double loses limit-price precision")
    order = Order(orderId=order_id, clientId=client_id, account=account, orderRef=request.client_order_id,
        action=action, totalQuantity=request.groups, orderType="LMT", lmtPrice=native_price, tif="DAY",
        openClose="O" if request.legs[0].position_effect == "OPEN" else "C", outsideRth=bool(request.outside_rth),
        transmit=True, whatIf=preview,
        smartComboRoutingParams=[], orderComboLegs=[])
    return contract, order


def preparation(request, contract, order):
    return dict(source="IB_OPTION_PREPARATION_V1", command_id=request.command_id,
        request_fingerprint=order_fingerprint(request), native_account_ref=order.account,
        client_id=order.clientId, order_id=order.orderId, order_ref=order.orderRef,
        contract=raw_value(contract), order=raw_value(order), request=dataclass_to_payload(request))


def transport_ready(client):
    # ib_async's sendMsg otherwise queues after the guard. Require a free slot
    # immediately before the synchronous placeOrder -> socket call instead.
    now = asyncio.get_running_loop().time()
    used = sum(now - at <= client.RequestsInterval for at in client._timeQ)
    return not client._msgQ and (not client.MaxRequests or used < client.MaxRequests)


async def wait_transport(client, request):
    while not transport_ready(client):
        check(datetime.now(timezone.utc) < timestamp(request.valid_until), "IB order expired waiting for transport")
        await asyncio.sleep(0.01)


class IBOptionOrders:
    option_native_preparation_version = 1
    option_native_cancel_preparation_version = 1

    async def _unsupported_option_operation(self, request, request_type, code):
        check(type(request) is request_type, "Unsupported operation requires its typed scoped request")
        async def reject(ib, bound):
            raise BrokerCapabilityError(code, code=code)
        return await self._option_read(request, reject)

    async def read_option_activity_page(self, request):
        from algo_trader_broker_sdk.options_backfill import OptionActivityScanPage
        # TWS recovery is callback based (reconcile_options), not a paged
        # account-activity source. Never return an empty, apparently final page.
        return await self._unsupported_option_operation(request, OptionActivityScanPage,
            "OPTION_ACTIVITY_BACKFILL_UNSUPPORTED")

    def index_option_activity_page(self, page):
        from algo_trader_broker_sdk.options_backfill import OptionRawActivityPage
        check(type(page) is OptionRawActivityPage, "Activity indexing requires a retained native page")
        raise BrokerCapabilityError("TWS has no paged account-activity source", code="OPTION_ACTIVITY_BACKFILL_UNSUPPORTED")

    async def option_lifecycle_events(self, request, *, retain_evidence=None, resolve_contract=None, flex_state=None):
        from .options_lifecycle import read
        return await read(self, request, state_store=flex_state)

    async def replace_option_order(self, request):
        return await self._unsupported_option_operation(request, OptionReplaceRequest, "OPTION_REPLACE_UNSUPPORTED")

    async def instruct_option_exercise(self, request):
        return await self._unsupported_option_operation(request, ExerciseInstruction, "OPTION_EXERCISE_UNSUPPORTED")

    async def preview_option_order(self, request):
        from .options_preview import preview_order
        return await preview_order(self, request)

    async def read_option_order_evidence(self, request):
        from .options_reconciliation import read_order
        return await read_order(self, request)

    async def cancel_option_order_guarded(self, request, gate, *, original):
        from algo_trader_broker_sdk.options import OptionCancelRequest, OptionCancelAcknowledgement
        from .options_reconciliation import validate_order
        check(type(request) is OptionCancelRequest and type(original) is OptionExecutionRequest
              and type(gate) is SubmissionGate and gate.retain_native is not None,
              "IB cancel requires the original command and durable native preparation gate")
        check((original.execution_target, original.account, original.environment) ==
              (request.execution_target, request.account, request.environment), "IB cancel changed original stable account")
        async def cancel(ib, bound):
            stream = getattr(self, "_option_events", None)
            check(stream is not None and stream.ib is ib and stream.bound == bound and not stream.closed and stream.failure is None,
                  "IB cancellation requires a current durable event sink")
            await stream.flush()
            observed = stream.orders.get(request.parent_order_ref)
            check(observed is not None, "IB cancel requires a retained order callback in the current connection")
            row = json.loads(observed)
            validate_order(original, row, bound.native_account_ref)
            order = row["order"]
            check(row["kind"] != "completedOrder" and row["state"]["status"] in {"Submitted", "PreSubmitted", "PendingSubmit"}
                  and type(order["orderId"]) is int and order["orderId"] > 0
                  and order["clientId"] == ib.client.clientId == ib.wrapper.clientId,
                  "IB cancel needs a working order owned by this API client")
            client_id, order_id, connection = order["clientId"], order["orderId"], self._option_connection
            prepared = raw_bytes(dict(source="IB_OPTION_CANCEL_PREPARATION_V1", command_id=request.command_id,
                request_fingerprint=order_fingerprint(request), original_fingerprint=order_fingerprint(original),
                native_account_ref=bound.native_account_ref, client_id=client_id, order_id=order_id,
                parent_order_ref=request.parent_order_ref, order_ref=original.client_order_id,
                observed_order=row))
            def current():
                check(self._option_account_binding == bound and self._option_event_binding == bound
                    and self._option_events is stream and not stream.closed and stream.failure is None
                    and ib.isConnected() and self._client.connection_state_snapshot().get("connected_since") == connection
                    and ib.client.clientId == ib.wrapper.clientId == client_id
                    and bound.native_account_ref in ib.managedAccounts()
                    and stream.orders.get(request.parent_order_ref) == observed
                    and datetime.now(timezone.utc) < timestamp(request.valid_until),
                    "IB cancellation connection, callback or authority changed")
            await wait_transport(ib.client, request)
            await gate.prepare()
            current()
            await gate.record_native(prepared)
            await wait_transport(ib.client, request)
            current()
            gate.consume()
            # Direct native call avoids ib_async's locally simulated status.
            # Only subsequent broker callbacks may establish cancellation.
            ib.client.cancelOrder(order_id, "")
            return OptionCancelAcknowledgement(request.command_id, request.parent_order_ref, "REQUESTED", now_wire())
        return await self._option_read(request, cancel, physical=True)

    def set_option_event_handler(self, context, handler):
        check(type(context) is OptionVerifiedAccount, "IB option events need a verified scope")
        if handler is None:
            if getattr(self, "_option_event_binding", None) == context:
                stream = getattr(self, "_option_events", None)
                if stream is not None:
                    stream.close()
                self._option_events = None
                self._option_event_binding = None
                self._option_evidence_handler = None
            return
        self.bind_option_account(context)
        from .options_events import IBOptionEventStream
        ib = self._client.option_event_connection()
        previous = getattr(self, "_option_events", None)
        if previous is not None:
            if previous.ib is ib and previous.bound == context and previous.handler is handler and not previous.closed:
                return
            previous.close()
        self._option_events = IBOptionEventStream(ib, context, handler)
        self._option_event_binding, self._option_evidence_handler = context, handler

    async def submit_option_order(self, request):
        raise BrokerCapabilityError("IB option submissions require the Runner gate", code="BROKER_SUBMISSION_GUARD_REQUIRED")

    async def decode_option_event(self, event, resolve_contract, resolve_order=None):
        from .options_events import COMMISSION_SOURCE, SOURCE, decode
        if event.source in {SOURCE, COMMISSION_SOURCE}:
            return await decode(event, resolve_contract)
        check(event.source == "IB_OPTION_SUBMISSION", "IB option source is not implemented")
        try:
            raw = json.loads(event.raw_payload)
            prepared = json.loads(raw["preparation"])
            request = option_from_payload(OptionExecutionRequest, prepared["request"])
            scope = OptionScope(**{name: getattr(request, name) for name in OptionScope.__dataclass_fields__})
            recovered = any(old.scope == scope and current.scope == event.scope
                and self._option_account_binding == current
                for old, current in self._option_recovery_bindings.items())
            check((scope == event.scope or recovered) and prepared["request_fingerprint"] == order_fingerprint(request),
                  "IB retained submission changed its observed scope or command")
            state = acknowledgement(request, SimpleNamespace(**prepared["order"]), raw["observations"])
            check(state.parent_order_ref is not None and state.status != "SUBMISSION_UNKNOWN", "IB native acknowledgement is unresolved")
            legs = []
            for intent in request.legs:
                binding = intent.binding
                resolved = await resolve_contract(binding.broker_contract_id, binding.local_symbol)
                check(resolved.status == "EXACT" and resolved.binding is not None and resolved.contract is not None
                    and (resolved.binding.adapter_id, resolved.binding.account_scope, resolved.binding.environment,
                         resolved.binding.broker_contract_id, resolved.binding.local_symbol, resolved.canonical_id) ==
                    ("ibkr_paper", scope.account, scope.environment, binding.broker_contract_id, binding.local_symbol, binding.canonical_id),
                    "IB acknowledgement lacks retained exact qualification")
                # IB has no separate BAG child-order ID. This native composite
                # identifies a leg within its permanent parent; it is not a fill.
                leg_ref = state.parent_order_ref if len(request.legs) == 1 else state.parent_order_ref + ":" + binding.broker_contract_id
                legs.append(OptionNativeLeg(leg_ref, binding.canonical_id, intent.side, resolved.contract.key.multiplier))
            return OptionNativeInterpretation(event.scope, state.parent_order_ref, request.client_order_id, "IBKR_PERM_ID",
                state.status, raw["observations"][-1]["observed_at"], tuple(legs), ())
        except (ValueError, TypeError, AttributeError, KeyError) as exc:
            raise BrokerContractError("IB submission evidence remains unresolved") from exc

    async def submit_option_order_guarded(self, request, gate):
        entered = perf_counter()
        check(type(request) is OptionExecutionRequest and type(gate) is SubmissionGate
              and gate.retain_native is not None, "IB option submission needs a durable native preparation gate")

        async def send(ib, bound):
            check(getattr(self, "_option_event_binding", None) == bound and callable(self._option_evidence_handler),
                  "IB option submission requires a durable evidence sink")
            stream = self._option_events
            check(stream is not None and stream.ib is ib and not stream.closed and stream.failure is None,
                  "IB native event retention is unavailable")
            settings = self._settings
            from collections.abc import Mapping
            read_only = settings.get("ib_read_only") if isinstance(settings, Mapping) else settings.read_only
            check(str(read_only).lower() not in {"true", "1", "yes", "on"}, "IB connection is read-only")
            sink = self._option_evidence_handler
            async def current_contract(binding):
                cached = self._option_catalog.get(binding.broker_contract_id)
                if (cached is not None and replace(cached[0], qualified_at=binding.qualified_at) == binding
                        and 0 <= (datetime.now(timezone.utc) - timestamp(cached[0].qualified_at)).total_seconds() < 30):
                    return cached[2].contract
                from ib_async import Contract
                # Orders can retain exact qualifications longer than the live
                # adapter cache. Refresh by the original native ID, never by
                # selecting a substitute strike, expiry or exchange.
                details = await asyncio.wait_for(ib.reqContractDetailsAsync(
                    Contract(conId=int(binding.broker_contract_id), secType="OPT", currency="USD", exchange="SMART")),
                    self._qualification_timeout)
                check(len(details) == 1, "IB could not refresh the exact original option contract")
                detail = details[0]
                underlying = detail.contract.symbol
                actual = contract_from_details(detail, underlying, await self._underlying(ib, underlying))
                live = self._remember_contract(bound, detail, actual)
                check(replace(live, qualified_at=binding.qualified_at) == binding,
                      "IB refreshed contract differs from the original option binding")
                return detail.contract

            contracts = await asyncio.gather(*(current_contract(leg.binding) for leg in request.legs))
            await wait_transport(ib.client, request)
            await gate.prepare()
            async with reserve_order_turn(ib) as release_turn:
                ids = track_order_ids(ib)
                remaining = (timestamp(request.valid_until) - datetime.now(timezone.utc)).total_seconds()
                broker_next = await ids.sync(min(2.0, remaining))
                contract, order = build_order(request, contracts, bound.native_account_ref,
                    ib.client.clientId, ib.client.getReqId(), gate.option_shape)
                prepared = raw_bytes(preparation(request, contract, order))
                records, ready = [], asyncio.Event()

                def current():
                    ids.verify(order.orderId)
                    check(self._option_account_binding == bound and self._option_event_binding == bound
                        and self._option_evidence_handler is sink and ib.isConnected()
                        and self._option_events is stream and stream.failure is None and not stream.closed
                        and self._client.connection_state_snapshot().get("connected_since") == self._option_connection
                        and ib.client.clientId == ib.wrapper.clientId == order.clientId
                        and bound.native_account_ref in ib.managedAccounts()
                        and datetime.now(timezone.utc) < timestamp(request.valid_until)
                        and raw_bytes(preparation(request, contract, order)) == prepared,
                        "IB connection or prepared payload changed before native send")

                def opened(order_id, native_contract, native_order, state):
                    if order_id == order.orderId and native_order.clientId == order.clientId:
                        records.append(dict(kind="openOrder", order_id=order_id, contract=raw_value(native_contract),
                            order=raw_value(native_order), state=raw_value(state), observed_at=now_wire()))
                        if native_order.permId > 0 and state.status in _NATIVE_STATES:
                            ready.set()

                def status_changed(trade):
                    # ib_async can deliver PendingSubmit in openOrder and the
                    # actual acknowledgement only via orderStatus. Match the
                    # permanent ID against the native trade, never a local draft.
                    state, native = trade.orderStatus, trade.order
                    if (state.status in _NATIVE_STATES and state.permId > 0
                            and state.permId == native.permId
                            and state.clientId == native.clientId == order.clientId
                            and state.orderId == native.orderId == order.orderId
                            and native.account == bound.native_account_ref
                            and native.orderRef == request.client_order_id):
                        records.append(dict(kind="orderStatus", order_id=state.orderId,
                            contract=raw_value(trade.contract), order=raw_value(native),
                            state=raw_value(state), observed_at=now_wire()))
                        ready.set()

                def error(req_id, code, message, *args):
                    if req_id == order.orderId:
                        records.append(dict(kind="error", order_id=req_id, code=code, message=message, observed_at=now_wire()))
                        if code in (103, 201):
                            ready.set()

                current()
                await gate.record_native(prepared)
                await wait_transport(ib.client, request)
                current()
                id_evidence = dict(broker_next=broker_next, minimum=ids.minimum, source=ids.source,
                                   assigned=order.orderId, checked_at=now_wire())
                ib.errorEvent += error
                ib.orderStatusEvent += status_changed
                try:
                    with observe_callbacks(ib.wrapper, {"openOrder": opened}):
                        gate.consume()
                        # No await/reconnect helper is permitted between the final
                        # gate and this synchronous native send.
                        ib.placeOrder(contract, order)
                        release_turn()
                        log.info('IB option socket send command=%s sent_at=%s adapter_ms=%.1f '
                                 'client=%s id=%s broker_next=%s minimum=%s source=%s',
                                 request.command_id, now_wire(), (perf_counter()-entered)*1000,
                                 order.clientId, order.orderId, broker_next, id_evidence['minimum'], id_evidence['source'])
                        try:
                            # A warning or PendingSubmit is not a receipt. Keep
                            # observing this one send, never repeat placeOrder.
                            await asyncio.wait_for(ready.wait(), 6.0)
                        except asyncio.TimeoutError:
                            pass
                except Exception as exc:
                    raise BrokerOrderError("IB option outcome is unknown; reconcile without resending",
                                           code="broker_order_outcome_unknown") from exc
                finally:
                    ib.orderStatusEvent -= status_changed
                    ib.errorEvent -= error
                    if gate.consumed:
                        await sink(OptionRawEvent(bound.scope, "IB_OPTION_SUBMISSION", raw_bytes(dict(
                            preparation=prepared.decode(), order_id_evidence=id_evidence,
                            observations=records, observed_at=now_wire())), request.client_order_id))
                return acknowledgement(request, order, records)

        return await self._option_read(request, send, physical=True)


def matches_open_close(returned, prepared):
    # IB documents this field as institutional-only. Retail openOrder and
    # what-if responses may omit it; the retained request remains the intent.
    # A reported, contradictory intent must still be rejected.
    return prepared in {"O", "C"} and returned in {"", prepared}


_NATIVE_STATES = {"Submitted": "ACKNOWLEDGED", "PreSubmitted": "ACKNOWLEDGED", "Filled": "ACKNOWLEDGED", "PendingCancel": "CANCEL_PENDING",
                      "Cancelled": "CANCELED", "ApiCancelled": "CANCELED"}


def _repeated_close_echo(request, prepared, records, index):
    """A repeated BAG openOrder can reset the parent flag to IB's default O.

    Only accept that echo between an explicit C and a corroborating C
    orderStatus for the same permanent order. The caller validates the
    complete command and leg vector of every frame, including the echo.
    """
    echo = records[index]
    if (prepared.openClose != "C" or len(request.legs) < 2
            or index == 0 or index + 1 >= len(records)
            or not all(leg.position_effect == "CLOSE" for leg in request.legs)
            or echo["kind"] != "openOrder" or echo["order"]["openClose"] != "O"
            or echo["state"]["status"] != "Submitted"):
        return False
    perm = echo["order"]["permId"]
    if type(perm) is not int or perm <= 0:
        return False
    for row in records:
        if (row["kind"] not in {"openOrder", "orderStatus"} or row["order"]["permId"] != perm
                or row["order"].get("whatIf") is not False or row["order"].get("modelCode") != ""
                or row["order_id"] != prepared.orderId):
            return False
    prior, following = records[index - 1], records[index + 1]
    return (prior["kind"] == following["kind"] == "orderStatus"
            and prior["order"]["openClose"] == following["order"]["openClose"] == "C"
            and prior["state"]["status"] == "PreSubmitted"
            and following["state"]["status"] == echo["state"]["status"]
            and all(row["state"][key] == row["order"][key] for row in (prior, following)
                    for key in ("permId", "clientId", "orderId")))


def acknowledgement(request, prepared_order, records):
    parent, status = None, "SUBMISSION_UNKNOWN"
    duplicate = any(record["kind"] == "error" and record["code"] == 103 for record in records)
    if duplicate:
        # Never attach the earlier order with the same numeric API ID. Only
        # an unambiguous error for this exact prepared send is a rejection.
        check(all(row["kind"] == "error" and row.get("order_id") == prepared_order.orderId for row in records),
              "IB duplicate order ID conflicts with another observed outcome")
        status = "REJECTED"
    for index, record in enumerate(records):
        if record["kind"] == "error":
            if record["code"] == 201:
                status = "REJECTED"
            continue
        order, contract = record["order"], record["contract"]
        check(order["account"] == prepared_order.account and order["orderRef"] == request.client_order_id
              and order["orderId"] == prepared_order.orderId and order["clientId"] == prepared_order.clientId
              and Decimal(str(order["totalQuantity"])) == request.groups
              and Decimal(order["lmtPrice"]) == Decimal(str(prepared_order.lmtPrice))
              and order["action"] == prepared_order.action
              and (matches_open_close(order["openClose"], prepared_order.openClose)
                   or _repeated_close_echo(request, prepared_order, records, index)),
              "IB acknowledgement changed the prepared command")
        check(order["orderType"] == "LMT" and order["tif"] == "DAY" and order["outsideRth"] is prepared_order.outsideRth,
              "IB acknowledgement changed its order policy")
        if len(request.legs) == 1:
            check(contract["secType"] == "OPT" and str(contract["conId"]) == request.legs[0].binding.broker_contract_id,
                  "IB acknowledgement changed its option contract")
        else:
            check(contract["secType"] == "BAG" and Counter((str(leg["conId"]), leg["ratio"], leg["action"], leg['exchange'], leg["openClose"])
                for leg in contract["comboLegs"]) == Counter((leg.binding.broker_contract_id, leg.ratio, leg.side, leg.binding.exchange, 0) for leg in request.legs),
                "IB acknowledgement changed its combo vector")
        if type(order["permId"]) is int and order["permId"] > 0:
            parent = str(order["permId"])
            # A Filled parent proves acceptance, but never supplies financial
            # leg quantities. Those still come only from exact OPT executions.
            # Fast fills can arrive inside the initial openOrder callback;
            # leaving that accepted submission UNKNOWN strands its raw receipt.
            status = _NATIVE_STATES.get(record["state"]["status"], "SUBMISSION_UNKNOWN")
    # Parent/BAG summaries never fabricate per-leg fills. Actual OPT execution
    # callbacks are reconciled by the separate event source.
    return OptionOrderState(request.command_id, request.client_order_id, parent, status, request.groups, 0, request.groups,
        tuple(OptionLegOrderState(leg.leg_id, leg.binding.canonical_id, None, 0, request.groups * leg.ratio) for leg in request.legs),
        False, now_wire(), rejection_reason="IB 103: Duplicate order ID / 券商拒绝重复订单编号" if duplicate else None)
