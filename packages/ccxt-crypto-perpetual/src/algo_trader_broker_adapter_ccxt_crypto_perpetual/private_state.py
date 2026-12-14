"""In-memory observations from the current authenticated OKX connection."""

from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from algo_trader_broker_sdk import BrokerConnectionError

_MAX_OBSERVED_RESULTS = 4096


@dataclass
class Snapshot:
    channel: str
    rows: dict[str, Mapping[str, Any]] = field(default_factory=dict)
    page: int = 0
    ready: bool = False
    observed_at: float | None = None

    def accept(
        self, frame: Mapping[str, Any], records, *, identity: str, observed_at: float
    ) -> None:
        kind = frame.get("eventType")
        if kind == "snapshot":
            page, last = frame.get("curPage"), frame.get("lastPage")
            if (
                not isinstance(page, int)
                or isinstance(page, bool)
                or page < 1
                or not isinstance(last, bool)
            ):
                raise BrokerConnectionError(f"OKX {self.channel} snapshot has invalid pagination")
            if page == 1:
                self.rows.clear()
                self.page = 0
                self.ready = False
            if self.ready or page != self.page + 1:
                raise BrokerConnectionError(f"OKX {self.channel} snapshot skipped a page")
            self.page = page
            self.ready = last
        elif kind != "event_update" or not self.ready:
            raise BrokerConnectionError(f"OKX {self.channel} update has no complete snapshot")
        for row in records:
            key = row.get(identity) if isinstance(row, Mapping) else None
            if not isinstance(key, str) or not key:
                raise BrokerConnectionError(f"OKX {self.channel} callback has no record identity")
            if kind == "snapshot" and key in self.rows:
                raise BrokerConnectionError(f"OKX {self.channel} snapshot repeated a record")
            self.rows[key] = dict(row)
        if self.ready:
            self.observed_at = observed_at


def push_rows(frame: Mapping[str, Any], channel: str, uid: str) -> list[Mapping[str, Any]]:
    arg = frame.get("arg")
    rows = frame.get("data")
    if (
        not isinstance(arg, Mapping)
        or arg.get("channel") != channel
        or str(arg.get("uid") or "") != uid
        or (channel != "account" and arg.get("instType") != "SWAP")
        or not isinstance(rows, list)
        or any(not isinstance(row, Mapping) for row in rows)
    ):
        raise BrokerConnectionError(f"OKX {channel} callback does not match the bound subscription")
    return rows


def remember(rows: OrderedDict, key, value) -> None:
    rows[key] = value
    rows.move_to_end(key)
    if len(rows) > _MAX_OBSERVED_RESULTS:
        rows.popitem(last=False)
