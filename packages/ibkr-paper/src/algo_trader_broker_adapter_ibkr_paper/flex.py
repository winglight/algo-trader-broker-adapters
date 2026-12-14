"""Bounded XML parsing for retained IB Activity Flex documents."""

from xml.etree import ElementTree as ET

from algo_trader_broker_sdk import BrokerContractError
from algo_trader_broker_sdk.options import check

MAX_BYTES = 8 * 1024 * 1024


class _Tree(ET.TreeBuilder):
    def __init__(self):
        super().__init__()
        self.depth = self.nodes = 0

    def doctype(self, *args):
        raise BrokerContractError("Flex XML must not contain a DTD")

    def start(self, tag, attrs):
        self.depth += 1
        self.nodes += 1
        check(self.depth <= 32 and self.nodes <= 100000, "Flex XML structure exceeds limits")
        return super().start(tag, attrs)

    def end(self, tag):
        self.depth -= 1
        return super().end(tag)


def xml(raw):
    check(type(raw) is bytes and 0 < len(raw) <= MAX_BYTES, "Flex XML size is invalid")
    try:
        return ET.fromstring(raw, parser=ET.XMLParser(target=_Tree()))
    except (ET.ParseError, ValueError):
        raise BrokerContractError("Invalid Flex XML") from None
