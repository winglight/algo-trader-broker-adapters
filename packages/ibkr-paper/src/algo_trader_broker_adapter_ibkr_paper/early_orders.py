"""IBKR 10.53 equity order flags and native acknowledgements."""

from dataclasses import replace

from .exceptions import IBOrderError

EARLY_FIELDS = ("includeEarly", "conditionsIncludeEarly")
EARLY_SERVER_VERSION = 228
# Canonical inbound IDs from the IB protobuf decoder.
_ORDER_REPLIES = (5, 101)  # openOrder, completedOrder


def set_early_fields(order, values):
    if not values:
        return
    if any(not hasattr(order, name) for name in values):
        raise IBOrderError("The native client does not expose IB EARLY fields", code="ib_early_order_unsupported")
    for name, value in values.items():
        setattr(order, name, value)
    order._ati_early_fields = tuple(values)


def explicit_early_fields(order):
    return {name: getattr(order, name) for name in getattr(order, "_ati_early_fields", ())}


def native_early_fields(order):
    return {
        name: getattr(order, name)
        for name in EARLY_FIELDS
        if type(getattr(order, name, None)) is bool
    }


def track_early_reply_presence(client):
    """Expose the current frame's field presence before decoding loses it."""
    decoder = client.decoder
    dispatch = getattr(decoder, "_protoDispatch", None)
    present = None

    def track(handler):
        def receive(frame):
            nonlocal present
            present = {name for name in (*EARLY_FIELDS, "openClose") if frame.order.HasField(name)}
            try:
                handler(frame)
            finally:
                present = None

        return receive

    if dispatch is not None:
        for message_id in _ORDER_REPLIES:
            entry = dispatch[message_id]
            dispatch[message_id] = replace(entry, handle=track(entry.handle))

    def retain_presence(order):
        if present is not None:
            # The 3.0.0 converter defaults missing fields to False. Carry
            # absence through the wrapper's copy into Trade.serverOrder.
            for name in EARLY_FIELDS:
                if name not in present:
                    setattr(order, name, None)
            # ib_async defaults omitted openClose to O. Preserve presence
            # separately without rewriting the native working order.
            return "openClose" in present

    return retain_presence


def require_early_protocol(client, values):
    if values and client.serverVersion() < EARLY_SERVER_VERSION:
        raise IBOrderError("IB EARLY fields require Gateway protocol 228", code="ib_early_order_unsupported")


def install_explicit_order_encoding(client):
    if getattr(client, "MaxClientVersion", 0) < EARLY_SERVER_VERSION:
        return
    original = client.placeOrder

    def place_order(order_id, contract, order):
        explicit = explicit_early_fields(order)
        staged = order.transmit is False
        if not explicit and not staged:
            return original(order_id, contract, order)
        require_early_protocol(client, explicit)
        from ib_async._pb_msgids import PLACE_ORDER
        from ib_async._proto.orders import createPlaceOrderRequestProto

        # Preserve explicit false values omitted by the upstream encoder.
        # A staged order must carry its untransmitted intent on the wire.
        if not order.orderType.startswith("VOL"):
            order.volatility = None
        request = createPlaceOrderRequestProto(order_id, contract, order)
        if staged:
            request.order.transmit = False
        for name, value in explicit.items():
            setattr(request.order, name, value)
        client.sendProto(PLACE_ORDER, request.SerializeToString())

    client.placeOrder = place_order
